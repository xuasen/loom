"""MCP server: MiniMax H3-Image / H3 video generation for Claude Code on the Baton worker.

Runs as a stdio MCP server next to Claude Code on the worker host. Every call
goes through the AWS API with the host's instance role: it submits an AWS Batch
job to the private MiniMax service (stack "minimax", same VPC), waits for it,
and downloads the result from the private S3 bucket. Nothing listens on the
network and no credentials are handled here.

Configuration (environment, set when the server is registered):
  MINIMAX_BUCKET        private bucket of the minimax stack (required)
  MINIMAX_REGION        primary region: bucket, request queue (default us-east-1)
  MINIMAX_GPU_REGIONS   regions with GPU queues, comma separated (default
                        us-east-1,us-west-2,ap-northeast-2). A server is submitted to all of
                        them; the first to get a GPU serves and cancels the rest.
  MINIMAX_QUEUE         default minimax-gpu (image server, g7e.12xlarge)
  MINIMAX_VIDEO_QUEUE   default minimax-video (video server, g7e.24xlarge)
  MINIMAX_IMAGE_SERVE_JOBDEF  default minimax-image-serve
  MINIMAX_VIDEO_SERVE_JOBDEF  default minimax-video-serve
  MINIMAX_LOG_GROUP     default /minimax/batch
  MINIMAX_SAVE_ROOT     files may only be read/written under this dir (default $HOME)
  MINIMAX_DEFAULT_DIR   default save dir (default ~/minimax-outputs)
"""
from __future__ import annotations

import asyncio
import functools
import json
import os
import re
import time
import uuid
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError
from mcp.server import MCPServer
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError

REGION = os.environ.get("MINIMAX_REGION", "us-east-1")
GPU_REGIONS = [r.strip() for r in os.environ.get("MINIMAX_GPU_REGIONS", f"{REGION},us-west-2,ap-northeast-2").split(",") if r.strip()]
BUCKET = os.environ.get("MINIMAX_BUCKET", "")
QUEUE = os.environ.get("MINIMAX_QUEUE", "minimax-gpu")
VIDEO_QUEUE = os.environ.get("MINIMAX_VIDEO_QUEUE", "minimax-video")
IMAGE_SERVE_JOBDEF = os.environ.get("MINIMAX_IMAGE_SERVE_JOBDEF", "minimax-image-serve")
VIDEO_SERVE_JOBDEF = os.environ.get("MINIMAX_VIDEO_SERVE_JOBDEF", "minimax-video-serve")
LOG_GROUP = os.environ.get("MINIMAX_LOG_GROUP", "/minimax/batch")
SAVE_ROOT = os.path.realpath(os.path.expanduser(os.environ.get("MINIMAX_SAVE_ROOT", "~")))
DEFAULT_DIR = os.path.realpath(os.path.expanduser(os.environ.get("MINIMAX_DEFAULT_DIR", "~/minimax-outputs")))

POLL_SECONDS = 15
MAX_REFS = 16
MAX_REF_BYTES = 30 * 1024 * 1024
REF_EXTS = {".png", ".jpg", ".jpeg", ".webp"}
# Credential / key locations are never read or written, even under SAVE_ROOT.
SENSITIVE = re.compile(r"/(\.aws|\.ssh|\.gnupg|\.config/loom-claude-worker|\.claude\.json)(/|$)")

@functools.cache
def _client(service: str, region: str = REGION):
    # Created on first use so the server starts (and lists its tools) even if
    # credentials are momentarily unavailable; errors surface on the tool call.
    return boto3.client(service, region_name=region)

mcp = MCPServer(
    "minimax-gen",
    instructions=(
        "Generate images (MiniMax H3-Image: text-to-image and reference-image editing) and short "
        "videos with sound (MiniMax H3: text-to-video) on a private GPU service. Images and videos "
        "each run on a server that keeps its model loaded and stays up 10 minutes after its last "
        "request: ~10-15 s per image, a few minutes per video clip, processed one at a time. "
        "Starting a server from cold takes ~10 minutes; the image and video servers run on separate "
        "GPU instances, so one does not wait for the other. Tell the user once instead of "
        "resubmitting. generate_video also animates images: first_frame/last_frame for keyframes, "
        "reference_images to keep characters consistent. For several clips, call generate_video "
        "with wait=false for each, then "
        "wait_job on each request_id. To give the file to the user, pass save_dir = your session's "
        "outputs directory. If a call returns WAITING or RUNNING, call wait_job with the returned id "
        "instead of submitting again. gpu_server shows or stops the servers."
    ),
)


# ---------------------------------------------------------------- helpers

def _require_config() -> None:
    if not BUCKET:
        raise ToolError("MINIMAX_BUCKET is not configured for this MCP server")


def _safe_path(path: str, *, must_exist: bool) -> str:
    real = os.path.realpath(os.path.expanduser(path))
    if not (real == SAVE_ROOT or real.startswith(SAVE_ROOT + os.sep)):
        raise ToolError(f"{path} is outside {SAVE_ROOT}")
    if SENSITIVE.search(real):
        raise ToolError(f"{path} is a protected location")
    if must_exist and not os.path.isfile(real):
        raise ToolError(f"{path} does not exist or is not a file")
    return real


def _out_dir(save_dir: str | None) -> str:
    d = _safe_path(save_dir, must_exist=False) if save_dir else DEFAULT_DIR
    os.makedirs(d, exist_ok=True)
    return d


def _clean_name(name: str, ext: str) -> str:
    base = re.sub(r"[^\w.-]", "_", os.path.basename(name))[:100].strip("._") or "output"
    return base if base.lower().endswith(ext) else base + ext


def _run_id(kind: str) -> str:
    return f"{kind}-{time.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"


def _upload_refs(run: str, paths: list[str]) -> list[str]:
    if len(paths) > MAX_REFS:
        raise ToolError(f"at most {MAX_REFS} reference images")
    keys = []
    for i, p in enumerate(paths):
        real = _safe_path(p, must_exist=True)
        ext = os.path.splitext(real)[1].lower()
        if ext not in REF_EXTS:
            raise ToolError(f"{p}: reference must be one of {sorted(REF_EXTS)}")
        if os.path.getsize(real) > MAX_REF_BYTES:
            raise ToolError(f"{p}: larger than {MAX_REF_BYTES // (1024 * 1024)} MB")
        key = f"io/{run}/ref/{i:02d}{ext}"
        _client("s3").upload_file(real, BUCKET, key)
        keys.append(key)
    return keys


def _submit(jobdef: str, run: str, env: dict[str, str], queue: str = QUEUE,
            region: str = REGION) -> str:
    r = _client("batch", region).submit_job(
        jobName=run,
        jobQueue=queue,
        jobDefinition=jobdef,
        containerOverrides={"environment": [{"name": k, "value": v} for k, v in env.items()]},
        tags={"app": "minimax", "client": "baton-mcp"},
    )
    return r["jobId"]


def _describe(job_id: str) -> dict[str, Any]:
    for region in GPU_REGIONS:
        jobs = _client("batch", region).describe_jobs(jobs=[job_id])["jobs"]
        if jobs:
            return {**jobs[0], "_region": region}
    raise ToolError(f"job {job_id} not found")


def _job_env(job: dict[str, Any]) -> dict[str, str]:
    return {e["name"]: e["value"] for e in (job.get("container") or {}).get("environment", [])}


def _log_tail(job: dict[str, Any], lines: int = 15) -> list[str]:
    stream = (job.get("container") or {}).get("logStreamName")
    if not stream:
        return []
    try:
        ev = _client("logs", job.get("_region", REGION)).get_log_events(logGroupName=LOG_GROUP, logStreamName=stream,
                                 limit=200, startFromHead=False)["events"]
    except Exception:  # noqa: BLE001 - logs are a diagnostic extra
        return []
    msgs = [m for e in ev for m in e["message"].splitlines()]
    keep = [m for m in msgs if "[worker]" in m or "Error" in m or "error" in m]
    return (keep or msgs)[-lines:]


def _fetch(out_key: str, dest_dir: str, filename: str | None) -> str:
    ext = os.path.splitext(out_key)[1] or ".bin"
    name = _clean_name(filename or os.path.basename(os.path.dirname(out_key)), ext)
    dest = os.path.join(dest_dir, name)
    _client("s3").download_file(BUCKET, out_key, dest)
    with open(dest, "rb") as f:
        head = f.read(64)
    if head.lstrip().startswith(b"{"):
        os.remove(dest)
        raise ToolError("the service returned an error body instead of media")
    return dest


async def _wait(ctx: Context | None, job_id: str, max_wait: int, save_dir: str | None,
                filename: str | None) -> dict[str, Any]:
    """Poll a job until it ends or max_wait passes; download the result on success."""
    t0 = time.monotonic()
    while True:
        job = await asyncio.to_thread(_describe, job_id)
        status = job["status"]
        elapsed = int(time.monotonic() - t0)
        if status == "SUCCEEDED":
            out_key = _job_env(job).get("OUT_KEY", "")
            dest_dir = _out_dir(save_dir)
            path = await asyncio.to_thread(_fetch, out_key, dest_dir, filename)
            return {"job_id": job_id, "status": status, "file": path,
                    "size_bytes": os.path.getsize(path), "s3_key": out_key}
        if status == "FAILED":
            tail = await asyncio.to_thread(_log_tail, job)
            return {"job_id": job_id, "status": status,
                    "reason": job.get("statusReason", ""), "log_tail": tail}
        if elapsed >= max_wait:
            return {"job_id": job_id, "status": status,
                    "note": f"still {status} after {elapsed}s; call wait_job with this job_id"}
        if ctx is not None:
            # Progress keeps the call from hitting Claude Code's idle-call limit.
            await ctx.report_progress(elapsed, max_wait, f"{status} ({elapsed}s)")
        await asyncio.sleep(POLL_SECONDS)


# ---------------------------------------------------------------- image server
# Images go through a long-lived server job (JOB_MODE=image-serve) that keeps
# the model loaded: a request is a JSON file in io/queue/, the server writes
# io/<run>/done.json or error.json. Loading costs ~6 min; a request ~10-15 s.

ACTIVE = ("SUBMITTED", "PENDING", "RUNNABLE", "STARTING", "RUNNING")
# kind -> (server job-name prefix, job definition, request queue prefix, Batch queue)
SERVERS = {
    "image": ("imgsrv-", IMAGE_SERVE_JOBDEF, "io/queue/", QUEUE),
    "video": ("vidsrv-", VIDEO_SERVE_JOBDEF, "io/vqueue/", VIDEO_QUEUE),
}


def _kind_of(run: str) -> str:
    return "video" if run.startswith("vid-") else "image"


def _active_servers(kind: str | None = None) -> list[dict[str, Any]]:
    found = []
    for region in GPU_REGIONS:
        b = _client("batch", region)
        for k in ([kind] if kind else list(SERVERS)):
            prefix, _, _, queue = SERVERS[k]
            for st in ACTIVE:
                for page in b.get_paginator("list_jobs").paginate(jobQueue=queue, jobStatus=st):
                    found += [{**j, "_region": region} for j in page["jobSummaryList"]
                              if j["jobName"].startswith(prefix)]
    return found


def _ensure_server(kind: str = "image") -> tuple[str, str, bool]:
    """Return (job_id, status, started_now); submit a server of this kind if none is active."""
    servers = _active_servers(kind)
    if servers:
        # Report the furthest-along copy (RUNNING beats a still-queued region).
        s = max(servers, key=lambda j: (ACTIVE.index(j["status"]), j["createdAt"]))
        return s["jobId"], s["status"], False
    prefix, jobdef, _, queue = SERVERS[kind]
    run = f"{prefix}{time.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:4]}"
    # One copy per GPU region; the first to start cancels the others.
    ids = [_submit(jobdef, run, {}, queue, region) for region in GPU_REGIONS]
    return ids[0], "SUBMITTED", True


def _enqueue(kind: str, run: str, req: dict[str, Any]) -> None:
    _client("s3").put_object(Bucket=BUCKET, Key=f"{SERVERS[kind][2]}{run}.json",
                             Body=json.dumps(req, ensure_ascii=False).encode(),
                             ContentType="application/json")


def _marker(run: str, name: str) -> dict[str, Any] | None:
    try:
        body = _client("s3").get_object(Bucket=BUCKET, Key=f"io/{run}/{name}")["Body"].read()
    except ClientError as e:
        # Without ListBucket a missing key reads as 403 rather than 404.
        if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404", "AccessDenied", "403"):
            return None
        raise
    return json.loads(body)


async def _wait_request(ctx: Context | None, run: str, max_wait: int, save_dir: str | None,
                        filename: str | None) -> dict[str, Any]:
    t0 = time.monotonic()
    server, status = "", ""
    checked = -999.0
    while True:
        elapsed = int(time.monotonic() - t0)
        done = await asyncio.to_thread(_marker, run, "done.json")
        if done:
            path = await asyncio.to_thread(_fetch, done["out_key"], _out_dir(save_dir), filename or run)
            return {"request_id": run, "status": "SUCCEEDED", "file": path,
                    "size_bytes": os.path.getsize(path), "generate_seconds": done.get("seconds"),
                    "server_job_id": done.get("server_job")}
        err = await asyncio.to_thread(_marker, run, "error.json")
        if err:
            return {"request_id": run, "status": "FAILED", "reason": err.get("error", "")}
        # Keep a server alive for the queued request (it may have just idled out).
        if time.monotonic() - checked > 30:
            server, status, _ = await asyncio.to_thread(_ensure_server, _kind_of(run))
            checked = time.monotonic()
        if elapsed >= max_wait:
            return {"request_id": run, "status": "WAITING", "server_job_id": server, "server_status": status,
                    "note": f"not done after {elapsed}s; call wait_job with this request_id"}
        if ctx is not None:
            phase = "generating" if status == "RUNNING" else f"starting GPU server ({status})"
            await ctx.report_progress(elapsed, max_wait, f"{phase}, {elapsed}s")
        await asyncio.sleep(3 if status == "RUNNING" else POLL_SECONDS)


def _tool(fn):
    """Report AWS failures (e.g. AccessDenied) to Claude as a readable tool error."""
    @functools.wraps(fn)
    async def wrapper(*args, **kwargs):
        try:
            return await fn(*args, **kwargs)
        except (ClientError, BotoCoreError) as e:
            raise ToolError(f"AWS error: {e}") from e
    return wrapper


# ---------------------------------------------------------------- tools

@mcp.tool()
@_tool
async def generate_image(
    prompt: str,
    reference_images: list[str] | None = None,
    save_dir: str | None = None,
    filename: str | None = None,
    wait: bool = True,
    max_wait_seconds: int = 1200,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Generate one image with MiniMax H3-Image (full BF16, 1024x1024 default).

    Text-to-image when reference_images is empty. Image editing when it lists 1-16
    local image paths (png/jpg/webp): the prompt is then the edit instruction, e.g.
    "add a red scarf, keep everything else the same", and parts not mentioned stay
    as they are. English prompts work best.

    Speed: requests go to a GPU server that keeps the model loaded. While it is up
    an image takes ~10-15 s; it stays up for 10 minutes after the last request,
    so iterate on edits within that window. Starting it from cold takes ~10-12
    minutes (GPU instance + model load).

    save_dir: where to write the result (use your session outputs directory to hand
    it to the user). Returns {status, file, ...}; if status is WAITING, call
    wait_job(request_id).
    """
    _require_config()
    if not prompt.strip():
        raise ToolError("prompt is empty")
    run = _run_id("edit" if reference_images else "img")
    req: dict[str, Any] = {"prompt": prompt, "out_key": f"io/{run}/out.png"}
    if reference_images:
        req["ref_keys"] = await asyncio.to_thread(_upload_refs, run, reference_images)
    await asyncio.to_thread(_enqueue, "image", run, req)
    server, status, _ = await asyncio.to_thread(_ensure_server, "image")
    if not wait:
        return {"request_id": run, "status": "QUEUED", "server_job_id": server, "server_status": status}
    return await _wait_request(ctx, run, max(60, max_wait_seconds), save_dir, filename)


@mcp.tool()
@_tool
async def generate_video(
    prompt: str,
    duration_seconds: float = 5.0,
    first_frame: str | None = None,
    last_frame: str | None = None,
    reference_images: list[str] | None = None,
    width: int | None = None,
    height: int | None = None,
    seed: int | None = None,
    save_dir: str | None = None,
    filename: str | None = None,
    wait: bool = True,
    max_wait_seconds: int = 2400,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Generate a short MP4 with synchronized audio (MiniMax H3). Three modes:

    - text only: text-to-video (default 1344x768).
    - first_frame and/or last_frame (local image paths): the clip starts on
      first_frame, ends on last_frame, or moves from one to the other. Without
      width/height the clip keeps the image's aspect ratio (768 px short edge).
      Use this to animate an image made with generate_image.
    - reference_images (1-9 local image paths of characters, objects, places):
      the clip shows those subjects consistently, in a new scene described by the
      prompt; refer to them as "Image 1", "Image 2" in the prompt. Good for keeping
      one character the same across several shots. Cannot be combined with
      first_frame/last_frame.

    duration_seconds must be 4-15. Images: png/jpg/webp up to 30 MB. Requests go
    to a video server on 8 GPUs that keeps the model loaded and handles clips one
    at a time; switching between frame mode and reference mode reloads the model
    (a few minutes), so group clips of the same mode. Starting from cold takes
    ~10-15 minutes (the first reference-mode clip also downloads its weights once).
    Describe the scene, motion and sound in English.

    For a batch of clips, call this with wait=false for each clip, then wait_job
    on each request_id. save_dir: where to write the MP4 (use your session outputs
    directory to hand it to the user). If status is WAITING, call wait_job(request_id).
    """
    _require_config()
    if not prompt.strip():
        raise ToolError("prompt is empty")
    if not 4 <= duration_seconds <= 15:
        raise ToolError("duration_seconds must be between 4 and 15")
    if (width is None) != (height is None):
        raise ToolError("give both width and height, or neither")
    if width is not None and (width % 32 or height % 32 or not (256 <= width <= 2048 and 256 <= height <= 2048)):
        raise ToolError("width/height must be multiples of 32 between 256 and 2048")
    refs = list(reference_images or [])
    frames = [f for f in (first_frame, last_frame) if f]
    if refs and frames:
        raise ToolError("use either reference_images or first_frame/last_frame, not both")
    if len(refs) > 9:
        raise ToolError("at most 9 reference images")
    run = _run_id("vid")
    req: dict[str, Any] = {"prompt": prompt, "out_key": f"io/{run}/out.mp4",
                           "duration": float(duration_seconds), "task": "t2va"}
    if width is not None:
        req.update(width=width, height=height)
    if frames:
        req["task"] = "fl2va"
        req["frame_indices"] = ([0] if first_frame else []) + ([-1] if last_frame else [])
        req["ref_keys"] = await asyncio.to_thread(_upload_refs, run, frames)
    elif refs:
        req["task"] = "ref2va"
        req["ref_keys"] = await asyncio.to_thread(_upload_refs, run, refs)
    if seed is not None:
        req["seed"] = int(seed)
    await asyncio.to_thread(_enqueue, "video", run, req)
    server, status, _ = await asyncio.to_thread(_ensure_server, "video")
    if not wait:
        return {"request_id": run, "status": "QUEUED", "server_job_id": server, "server_status": status}
    return await _wait_request(ctx, run, max(60, max_wait_seconds), save_dir, filename)


@mcp.tool()
@_tool
async def wait_job(
    job_id: str,
    save_dir: str | None = None,
    filename: str | None = None,
    max_wait_seconds: int = 1200,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Wait for a result and download it: pass the request_id returned by generate_image
    or generate_video (a Batch job id from older calls also works)."""
    _require_config()
    if re.fullmatch(r"(img|edit|vid)-\d{8}-\d{6}-[0-9a-f]{6}", job_id):
        return await _wait_request(ctx, job_id, max(30, max_wait_seconds), save_dir, filename)
    return await _wait(ctx, job_id, max(30, max_wait_seconds), save_dir, filename)


@mcp.tool()
@_tool
async def gpu_server(action: str = "status", kind: str = "all") -> dict[str, Any]:
    """Show ("status") or stop ("stop") the GPU servers; kind is "image", "video" or "all".
    Each stops by itself 10 minutes after its last request; stop it early when the user
    is done, to stop GPU billing. Stopping the video server leaves queued clips queued."""
    if kind not in ("all", *SERVERS):
        raise ToolError('kind must be "image", "video" or "all"')
    servers = await asyncio.to_thread(_active_servers, None if kind == "all" else kind)
    if action == "stop":
        for s in servers:
            await asyncio.to_thread(_client("batch", s["_region"]).terminate_job, jobId=s["jobId"],
                                    reason="stopped from Claude Code")
        return {"stopped": [s["jobId"] for s in servers]}
    if action != "status":
        raise ToolError('action must be "status" or "stop"')
    return {"servers": [{"job_id": s["jobId"], "status": s["status"], "region": s["_region"]}
                        for s in servers]}


@mcp.tool()
@_tool
async def job_status(job_id: str) -> dict[str, Any]:
    """Current state of a generation job, with recent log lines if it failed."""
    job = await asyncio.to_thread(_describe, job_id)
    out = {"job_id": job_id, "status": job["status"], "name": job.get("jobName"),
           "reason": job.get("statusReason", "")}
    if job["status"] == "FAILED":
        out["log_tail"] = await asyncio.to_thread(_log_tail, job)
    return out


@mcp.tool()
@_tool
async def cancel_job(job_id: str, reason: str = "cancelled from Claude Code") -> dict[str, Any]:
    """Stop a queued or running generation job (frees the GPU)."""
    job = await asyncio.to_thread(_describe, job_id)
    if job.get("jobQueue", "").split("/")[-1] not in (QUEUE, VIDEO_QUEUE):
        raise ToolError("not a minimax generation job")
    await asyncio.to_thread(_client("batch", job["_region"]).terminate_job, jobId=job_id,
                            reason=reason[:200])
    return {"job_id": job_id, "status": "TERMINATING"}


if __name__ == "__main__":
    mcp.run()

"""MCP server: MiniMax H3-Image / H3 video generation for Claude Code on the Baton worker.

Runs as a stdio MCP server next to Claude Code on the worker host. Every call
goes through the AWS API with the host's instance role: it submits an AWS Batch
job to the private MiniMax service (stack "minimax", same VPC), waits for it,
and downloads the result from the private S3 bucket. Nothing listens on the
network and no credentials are handled here.

Configuration (environment, set when the server is registered):
  MINIMAX_BUCKET        private bucket of the minimax stack (required)
  MINIMAX_REGION        default us-east-1
  MINIMAX_QUEUE         default minimax-gpu
  MINIMAX_IMAGE_JOBDEF  default minimax-image
  MINIMAX_VIDEO_JOBDEF  default minimax-video
  MINIMAX_LOG_GROUP     default /minimax/batch
  MINIMAX_SAVE_ROOT     files may only be read/written under this dir (default $HOME)
  MINIMAX_DEFAULT_DIR   default save dir (default ~/minimax-outputs)
"""
from __future__ import annotations

import asyncio
import functools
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
BUCKET = os.environ.get("MINIMAX_BUCKET", "")
QUEUE = os.environ.get("MINIMAX_QUEUE", "minimax-gpu")
IMAGE_JOBDEF = os.environ.get("MINIMAX_IMAGE_JOBDEF", "minimax-image")
VIDEO_JOBDEF = os.environ.get("MINIMAX_VIDEO_JOBDEF", "minimax-video")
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
def _client(service: str):
    # Created on first use so the server starts (and lists its tools) even if
    # credentials are momentarily unavailable; errors surface on the tool call.
    return boto3.client(service, region_name=REGION)

mcp = MCPServer(
    "minimax-gen",
    instructions=(
        "Generate images (MiniMax H3-Image: text-to-image and reference-image editing) and short "
        "videos with sound (MiniMax H3: text-to-video) on a private GPU service. GPUs start on "
        "demand: the first call after idle takes about 10-15 minutes to start (image generation "
        "itself is ~10 s, a 5 s video ~4 min). To give the file to the user, pass save_dir = your "
        "session's outputs directory. If a call returns status RUNNING, call wait_job with the "
        "returned job_id instead of submitting again."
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


def _submit(jobdef: str, run: str, env: dict[str, str]) -> str:
    r = _client("batch").submit_job(
        jobName=run,
        jobQueue=QUEUE,
        jobDefinition=jobdef,
        containerOverrides={"environment": [{"name": k, "value": v} for k, v in env.items()]},
        tags={"app": "minimax", "client": "baton-mcp"},
    )
    return r["jobId"]


def _describe(job_id: str) -> dict[str, Any]:
    jobs = _client("batch").describe_jobs(jobs=[job_id])["jobs"]
    if not jobs:
        raise ToolError(f"job {job_id} not found")
    return jobs[0]


def _job_env(job: dict[str, Any]) -> dict[str, str]:
    return {e["name"]: e["value"] for e in (job.get("container") or {}).get("environment", [])}


def _log_tail(job: dict[str, Any], lines: int = 15) -> list[str]:
    stream = (job.get("container") or {}).get("logStreamName")
    if not stream:
        return []
    try:
        ev = _client("logs").get_log_events(logGroupName=LOG_GROUP, logStreamName=stream,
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

    save_dir: where to write the result (use your session outputs directory to hand
    it to the user). Returns {status, file, ...}; if status is not SUCCEEDED or
    FAILED, call wait_job(job_id).
    """
    _require_config()
    if not prompt.strip():
        raise ToolError("prompt is empty")
    run = _run_id("edit" if reference_images else "img")
    env = {"PROMPT": prompt, "OUT_KEY": f"io/{run}/out.png"}
    if reference_images:
        keys = await asyncio.to_thread(_upload_refs, run, reference_images)
        env["REF_KEYS"] = ",".join(keys)
    job_id = await asyncio.to_thread(_submit, IMAGE_JOBDEF, run, env)
    if not wait:
        return {"job_id": job_id, "status": "SUBMITTED"}
    return await _wait(ctx, job_id, max(60, max_wait_seconds), save_dir, filename)


@mcp.tool()
@_tool
async def generate_video(
    prompt: str,
    duration_seconds: float = 5.0,
    width: int = 1344,
    height: int = 768,
    seed: int | None = None,
    save_dir: str | None = None,
    filename: str | None = None,
    wait: bool = True,
    max_wait_seconds: int = 1500,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Generate a short MP4 with synchronized audio from text (MiniMax H3, text-to-video).

    duration_seconds must be 4-15. The service currently runs on 4 GPUs with
    layerwise offload at 16 denoise steps: a 5 s 768p clip takes about 4 minutes
    once the GPUs are up. Describe the scene, motion and sound in English.

    save_dir: where to write the MP4 (use your session outputs directory to hand it
    to the user). If status is not SUCCEEDED or FAILED, call wait_job(job_id).
    """
    _require_config()
    if not prompt.strip():
        raise ToolError("prompt is empty")
    if not 4 <= duration_seconds <= 15:
        raise ToolError("duration_seconds must be between 4 and 15")
    if width % 32 or height % 32 or not (256 <= width <= 2048 and 256 <= height <= 2048):
        raise ToolError("width/height must be multiples of 32 between 256 and 2048")
    run = _run_id("vid")
    env = {"PROMPT": prompt, "OUT_KEY": f"io/{run}/out.mp4",
           "DURATION": str(float(duration_seconds)), "WIDTH": str(width), "HEIGHT": str(height)}
    if seed is not None:
        env["SEED"] = str(int(seed))
    job_id = await asyncio.to_thread(_submit, VIDEO_JOBDEF, run, env)
    if not wait:
        return {"job_id": job_id, "status": "SUBMITTED"}
    return await _wait(ctx, job_id, max(60, max_wait_seconds), save_dir, filename)


@mcp.tool()
@_tool
async def wait_job(
    job_id: str,
    save_dir: str | None = None,
    filename: str | None = None,
    max_wait_seconds: int = 1200,
    ctx: Context | None = None,
) -> dict[str, Any]:
    """Wait for a job from generate_image / generate_video and download its result."""
    _require_config()
    return await _wait(ctx, job_id, max(30, max_wait_seconds), save_dir, filename)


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
    if job.get("jobQueue", "").split("/")[-1] != QUEUE:
        raise ToolError("not a minimax generation job")
    await asyncio.to_thread(_client("batch").terminate_job, jobId=job_id, reason=reason[:200])
    return {"job_id": job_id, "status": "TERMINATING"}


if __name__ == "__main__":
    mcp.run()

# minimax-gen MCP server

Gives Claude Code sessions on the Baton worker image and video generation through
the private MiniMax service (AWS Batch on g6e Spot GPUs, stack `minimax`):

| Tool | What it does |
|---|---|
| `generate_image` | MiniMax H3-Image text-to-image, or reference-image editing when `reference_images` is set (1-16 local paths) |
| `generate_video` | MiniMax H3 text-to-video with audio, 4-15 s |
| `wait_job` | Keep waiting for a request that was still running when a call returned |
| `gpu_server` | Show or stop the image / video GPU servers |
| `job_status` | Status of a Batch job, with log lines if it failed |
| `cancel_job` | Stop a queued or running Batch job |

It is a stdio server started by Claude Code. It calls the AWS API with the
worker's instance role (policy `MinimaxGenClient` in the `loom-worker` stack:
`io/*` in the minimax bucket, `minimax-gpu` queue, `minimax-image*` /
`minimax-video*` job definitions only). It opens no port and reads no credential
files. Paths it reads or writes must be under `$HOME`; `~/.aws`, `~/.ssh` and
the worker's own config are refused.

Requests are JSON files in the bucket (`io/queue/` for images, `io/vqueue/` for
videos). A server job per kind (`minimax-image-serve`, `minimax-video-serve`)
loads its model once, works through its queue in order and exits 10 minutes
after the last request, so the GPUs scale to zero when idle. Weights are cached
on the instance disk (`/var/minimax-models`), so a later server on the same
instance skips the 130 GB S3 copy. The first request after a quiet period waits
about 10-12 minutes for an instance and model load; after that an image takes
about 10 s and a 5 s video about 4-7 minutes. Only one server runs at a time
(Spot quota), so an image request waits while the video server is busy. Calls
report progress while they wait; a call that hits `max_wait_seconds` returns the
`request_id` for `wait_job`.

## Install (on the worker, as `ubuntu`)

```bash
bash worker/mcp/minimax_gen/install.sh minimax-<account-id>-us-east-1 us-east-1
```

This creates `~/.local/share/minimax-gen-mcp/venv` and registers the server in
Claude Code's user scope (`claude mcp add --scope user`). New Baton sessions pick
it up; a live session gets it after it is released (idle) or restarted.

Unattended sessions (schedules) deny MCP tools unless allowed: add
`UNATTENDED_MCP_ALLOW=^mcp__minimax-gen__` to the worker's environment if
scheduled runs should generate media.

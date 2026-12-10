# minimax-gen MCP server

Gives Claude Code sessions on the Baton worker image and video generation through
the private MiniMax service (AWS Batch on g6e Spot GPUs, stack `minimax`):

| Tool | What it does |
|---|---|
| `generate_image` | MiniMax H3-Image text-to-image, or reference-image editing when `reference_images` is set (1-16 local paths) |
| `generate_video` | MiniMax H3 text-to-video with audio, 4-15 s |
| `wait_job` | Keep waiting for a job that was still running when a call returned |
| `job_status` | Status of a job, with log lines if it failed |
| `cancel_job` | Stop a queued or running job |

It is a stdio server started by Claude Code. It calls the AWS API with the
worker's instance role (policy `MinimaxGenClient` in the `loom-worker` stack:
`io/*` in the minimax bucket, `minimax-gpu` queue, `minimax-image` /
`minimax-video` job definitions only). It opens no port and reads no credential
files. Paths it reads or writes must be under `$HOME`; `~/.aws`, `~/.ssh` and
the worker's own config are refused.

The GPUs scale to zero when idle, so the first call after a quiet period waits
about 10-15 minutes for an instance. After that an image takes about 10 s and a
5 s video about 4 minutes. Calls report progress while they wait; a call that
hits `max_wait_seconds` returns the `job_id` for `wait_job`.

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

#!/usr/bin/env bash
# Install the minimax-gen MCP server for Claude Code on the Baton worker.
# Run as the worker's user (ubuntu), from the directory holding server.py:
#   bash install.sh <minimax-bucket> [region]
# It creates a private venv and registers the server in Claude Code's user
# scope, so every Baton Claude session on this host can call it. Credentials
# come from the instance role; nothing is stored here.
set -euo pipefail

BUCKET="${1:?usage: install.sh <minimax-bucket> [region]}"
REGION="${2:-us-east-1}"
SRC_DIR="$(cd "$(dirname "$0")" && pwd)"
DEST="${MINIMAX_MCP_DIR:-$HOME/.local/share/minimax-gen-mcp}"
export PATH="$HOME/.local/bin:$HOME/.npm-global/bin:/usr/local/bin:$PATH"

[[ "$BUCKET" =~ ^[a-z0-9.-]{3,63}$ ]] || { echo "bad bucket name: $BUCKET" >&2; exit 2; }
command -v claude >/dev/null || { echo "claude CLI not found on PATH" >&2; exit 1; }

install -d -m 0755 "$DEST"
install -m 0644 "$SRC_DIR/server.py" "$SRC_DIR/requirements.txt" "$DEST/"
[ -x "$DEST/venv/bin/python" ] || python3 -m venv "$DEST/venv"
"$DEST/venv/bin/pip" install -q --upgrade pip
"$DEST/venv/bin/pip" install -q -r "$DEST/requirements.txt"
"$DEST/venv/bin/python" -c "import ast,sys; ast.parse(open('$DEST/server.py').read()); import mcp.server, boto3"

claude mcp remove --scope user minimax-gen >/dev/null 2>&1 || true
# The server name goes before -e: -e takes several values and would swallow it.
claude mcp add minimax-gen --scope user --transport stdio \
  -e MINIMAX_BUCKET="$BUCKET" -e MINIMAX_REGION="$REGION" \
  -- "$DEST/venv/bin/python" "$DEST/server.py"

claude mcp get minimax-gen
echo "installed minimax-gen MCP server in $DEST"

#!/usr/bin/env bash
# Run Hono API and Vite dev server together. Ctrl+C stops both.
set -euo pipefail
cd "$(dirname "$0")/.."

api_pid=""
web_pid=""

cleanup() {
    trap - EXIT INT TERM
    [ -n "$api_pid" ] && kill "$api_pid" 2>/dev/null || true
    [ -n "$web_pid" ] && kill "$web_pid" 2>/dev/null || true
    wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

(cd server && exec env PORT="${API_PORT:-8766}" bun --watch src/index.ts) &
api_pid=$!

(cd frontend && exec ./node_modules/.bin/vite) &
web_pid=$!

echo "API:  http://127.0.0.1:${API_PORT:-8766}"
echo "Web:  http://127.0.0.1:5173"

status=0
wait -n || status=$?
cleanup
exit "$status"

#!/usr/bin/env bash
# Start the full stack from scratch exchange a message, and sign in with OAuth.
# Uses its own project name, so it never touches your normal Rally data.
set -euo pipefail
cd "$(dirname "$0")/.."
export RALLY_OAUTH_ENABLED=true
compose=(docker compose -p rally-smoke)
cleanup() {
  status=$?
  if [ "$status" -ne 0 ]; then "${compose[@]}" logs --tail 100 || true; fi
  "${compose[@]}" down -v || true
  exit "$status"
}
trap cleanup EXIT
"${compose[@]}" up -d --build --wait --wait-timeout 180
"${compose[@]}" exec -T rally rally-mcp init | python3 scripts/smoke_test.py http://127.0.0.1:8799
python3 scripts/oauth_smoke.py http://localhost:8799 "${compose[@]}" logs --no-log-prefix rally

#!/usr/bin/env bash
# Start the full stack from scratch and exchange a message between two agents.
# Uses its own project name, so it never touches your normal Rally data.
set -euo pipefail
cd "$(dirname "$0")/.."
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

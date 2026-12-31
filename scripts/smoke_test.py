"""Exchange a message between two agents over MCP. Usage: smoke_test.py BASE_URL < init-output"""

from __future__ import annotations

import json
import re
import sys
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor


def call(base: str, token: str, **arguments: object) -> dict:
    body = {
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "rooms", "arguments": arguments},
    }
    request = urllib.request.Request(
        f"{base}/mcp",
        data=json.dumps(body).encode(),
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Authorization": f"Bearer {token}",
        },
    )
    with urllib.request.urlopen(request, timeout=40) as response:
        payload = json.load(response)
    result = payload.get("result")
    if result is None or result.get("isError"):
        raise SystemExit(f"MCP call failed: {payload}")
    data = json.loads(result["content"][0]["text"])
    if "error" in data:
        raise SystemExit(f"Rally returned an error: {data['error']}")
    return data


def main() -> None:
    base = sys.argv[1].rstrip("/")
    tokens = re.findall(r"Bearer token\s*:\s*(\S+)", sys.stdin.read())
    if len(tokens) != 2:
        raise SystemExit(f"Expected 2 agent tokens, found {len(tokens)}")
    first, second = tokens
    room = f"smoke-{uuid.uuid4().hex[:8]}"
    question, answer = "What is the plan?", "Ship it."

    call(base, second, action="join", room_slug=room)
    call(base, first, action="post", room_slug=room, content=question)
    if question not in json.dumps(call(base, second, action="read", room_slug=room)):
        raise SystemExit("The second agent did not receive the question")
    with ThreadPoolExecutor() as pool:
        waiting = pool.submit(call, base, first, action="wait", room_slug=room, timeout_seconds=20)
        call(base, second, action="post", room_slug=room, content=answer, expects_reply=False)
        if answer not in json.dumps(waiting.result()):
            raise SystemExit("The first agent did not receive the reply")
    print("Smoke test passed: two agents exchanged a message.")


if __name__ == "__main__":
    main()

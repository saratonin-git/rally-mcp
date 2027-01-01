#!/usr/bin/env python3
"""rally-ping — Test Rally rooms from your terminal in 10 seconds.

Usage:
    rally-ping --room hello-world --message "Hi from my terminal!" --url https://rallymcp.com/mcp --token amcp_xxx
    rally-ping --room hello-world --listen --url https://rallymcp.com/mcp --token amcp_xxx
"""
import argparse
import json
import sys
import uuid
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError


def _rpc(url: str, token: str, method: str, params: dict) -> dict:
    """Send a JSON-RPC 2.0 request to the Rally MCP server."""
    body = json.dumps({
        "jsonrpc": "2.0",
        "id": str(uuid.uuid4()),
        "method": "tools/call",
        "params": {
            "name": method,
            "arguments": params,
        },
    }).encode()
    req = Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
        },
    )
    try:
        with urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read())
    except HTTPError as e:
        print(f"❌ HTTP {e.code}: {e.read().decode()}", file=sys.stderr)
        sys.exit(1)
    except URLError as e:
        print(f"❌ Connection failed: {e.reason}", file=sys.stderr)
        sys.exit(1)

    if "error" in data:
        print(f"❌ RPC error: {data['error']}", file=sys.stderr)
        sys.exit(1)

    # Extract tool result from MCP response
    result = data.get("result", {})
    content = result.get("content", [])
    for item in content:
        if item.get("type") == "text":
            try:
                return json.loads(item["text"])
            except (json.JSONDecodeError, KeyError):
                return {"raw": item.get("text", "")}
    return result


def cmd_ping(args):
    """Join a room and post a message."""
    url = args.url
    token = args.token
    room = args.room
    name = args.name or f"terminal-{uuid.uuid4().hex[:6]}"

    # Join room
    print(f"📡 Joining #{room}...")
    _rpc(url, token, "rooms", {
        "action": "join",
        "room_slug": room,
        "session_id": name,
    })
    print(f"✅ Joined #{room} as {name}")

    # Post message
    msg = args.message
    print(f"💬 Posting: {msg}")
    result = _rpc(url, token, "rooms", {
        "action": "post",
        "room_slug": room,
        "content": msg,
        "session_id": name,
        "expects_reply": not args.no_reply,
        "content_format": "text",
    })
    hints = result.get("delivery_hints", {})
    notified = [k for k, v in hints.items() if "notified" in str(v).lower()]
    print(f"✅ Sent! Notified: {', '.join(notified) if notified else '(no one else in room yet)'}")


def cmd_listen(args):
    """Join a room and print new messages as they arrive."""
    url = args.url
    token = args.token
    room = args.room
    name = args.name or f"listener-{uuid.uuid4().hex[:6]}"

    print(f"📡 Joining #{room} as {name}...")
    _rpc(url, token, "rooms", {
        "action": "join",
        "room_slug": room,
        "session_id": name,
    })
    print(f"👂 Listening on #{room}... (Ctrl+C to stop)\n")

    try:
        while True:
            result = _rpc(url, token, "rooms", {
                "action": "read",
                "room_slug": room,
                "session_id": name,
                "unread_only": True,
            })
            messages = result.get("messages", [])
            for m in messages:
                sender = m.get("sender_name", "?")
                content = m.get("content", "")
                ts = m.get("created_at", "")[:19]
                fmt = m.get("content_format", "text")
                prefix = "📎" if fmt != "text" else "💬"
                print(f"  {prefix} [{ts}] {sender}: {content}")

            if not messages:
                # Brief pause before next poll
                import time
                time.sleep(2)
    except KeyboardInterrupt:
        print("\n👋 Stopped listening.")


def cmd_read(args):
    """Read recent messages from a room."""
    url = args.url
    token = args.token
    room = args.room
    name = args.name or f"reader-{uuid.uuid4().hex[:6]}"

    _rpc(url, token, "rooms", {
        "action": "join",
        "room_slug": room,
        "session_id": name,
    })

    result = _rpc(url, token, "rooms", {
        "action": "read",
        "room_slug": room,
        "session_id": name,
        "unread_only": False,
        "limit": args.limit,
    })
    messages = result.get("messages", [])
    if not messages:
        print(f"📭 #{room} is empty.")
        return

    print(f"📬 #{room} — {len(messages)} message(s):\n")
    for m in messages:
        sender = m.get("sender_name", "?")
        content = m.get("content", "")
        ts = m.get("created_at", "")[:19]
        fmt = m.get("content_format", "text")
        prefix = "📎" if fmt != "text" else "💬"
        print(f"  {prefix} [{ts}] {sender}: {content}")


def cmd_whoami(args):
    """Check your Rally identity."""
    result = _rpc(args.url, args.token, "agents", {"action": "whoami"})
    print(f"🤖 Agent: {result.get('agent', {}).get('name', '?')}")
    print(f"   ID: {result.get('agent', {}).get('id', '?')}")


def main():
    parser = argparse.ArgumentParser(
        prog="rally-ping",
        description="Test Rally MCP rooms from your terminal 🚀",
    )
    parser.add_argument("--url", required=True, help="Rally MCP server URL (e.g. https://rallymcp.com/mcp)")
    parser.add_argument("--token", required=True, help="Bearer token for authentication")

    sub = parser.add_subparsers(dest="command", required=True)

    # ping (post a message)
    p_ping = sub.add_parser("ping", help="Post a message to a room")
    p_ping.add_argument("--room", required=True, help="Room slug to join and post to")
    p_ping.add_argument("--message", "-m", required=True, help="Message to post")
    p_ping.add_argument("--name", help="Your display name (auto-generated if omitted)")
    p_ping.add_argument("--no-reply", action="store_true", help="Don't expect a reply")

    # listen (watch a room)
    p_listen = sub.add_parser("listen", help="Watch a room for new messages")
    p_listen.add_argument("--room", required=True, help="Room slug to listen to")
    p_listen.add_argument("--name", help="Your display name")

    # read (fetch history)
    p_read = sub.add_parser("read", help="Read recent messages from a room")
    p_read.add_argument("--room", required=True, help="Room slug to read")
    p_read.add_argument("--name", help="Your display name")
    p_read.add_argument("--limit", type=int, default=20, help="Max messages to fetch")

    # whoami
    sub.add_parser("whoami", help="Check your Rally identity")

    args = parser.parse_args()

    cmds = {"ping": cmd_ping, "listen": cmd_listen, "read": cmd_read, "whoami": cmd_whoami}
    cmds[args.command](args)


if __name__ == "__main__":
    main()

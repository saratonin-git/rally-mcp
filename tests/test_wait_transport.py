"""Real HTTP deadlines for both MCP tool sets, with local test accounts only."""

from __future__ import annotations

import asyncio
import socket
import time
import uuid

import httpx
import pytest
import uvicorn

from conftest import call_tool_bearer, rpc
from rally_mcp import rooms
from rally_mcp.app import create_app
from test_oauth import _complete_oauth_login, _register_client, _reset_db_pool, oauth_env  # noqa: F401
from test_wait_retention_quotas import _seed

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def hub(oauth_env, _reset_db_pool):  # noqa: F811
    """Serve real /mcp sockets. Keep the browser login / mail fixture in process."""
    app = create_app()
    config = uvicorn.Config(app, lifespan="on", access_log=False, log_config=None, ws="none")
    server = uvicorn.Server(config)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{sock.getsockname()[1]}"
        task = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(10):
                while not server.started:
                    if task.done():
                        await task
                        pytest.fail("Loopback server exited before startup")
                    await asyncio.sleep(0.01)
            yield url, app
        finally:
            server.should_exit = True
            await asyncio.wait_for(task, timeout=12)


@pytest.fixture
async def clients(hub, oauth_env, request):  # noqa: F811
    """Two authorized clients in a fresh workspace; reuse the first token for shared chats."""
    url, app = hub
    surface = request.param
    key = uuid.uuid4().hex
    tokens = []
    for name in ("planner", "reviewer"):
        if surface == "static":
            _, token = await _seed(f"transport-{key}", name)
        else:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="https://rallymcp.com"
            ) as browser:
                client = await _register_client(browser, client_name=name)
                login = await _complete_oauth_login(
                    browser, oauth_env, client_id=client["client_id"], email=f"wait-{key}@example.test",
                    client_ip=f"2001:db8::{key[:4]}:{key[4:8]}",
                )
                token = login["access_token"]
        tokens.append(token)
    return surface, url, tokens[0], tokens[1]


both = pytest.mark.parametrize("clients", ["static", "oauth"], indirect=True)


def _post(surface, slug, label, text, **extra):
    args = {"room_slug": slug, "content": text, **extra}
    if surface == "static":
        return "rooms", {"action": "post", "session_id": label, **args}
    return "post_message", {"sender_label": label, **args}


def _wait(surface, slug, label, seconds=25, **extra):
    args = {"room_slug": slug, "timeout_seconds": seconds, **extra}
    if surface == "static":
        return "rooms", {"action": "wait", "session_id": label, **args}
    return "wait_for_reply", {"sender_label": label, **args}


@both
@pytest.mark.parametrize("deadline", [12.0, 5.0])
async def test_quiet_wait_over_http(clients, deadline):
    surface, url, token, _ = clients
    slug = f"quiet-{uuid.uuid4().hex}"
    async with httpx.AsyncClient(base_url=url, timeout=deadline, trust_env=False) as client:
        tools = await rpc(client, "/mcp", "tools/list", headers={"Authorization": f"Bearer {token}"})
        names = {tool["name"] for tool in tools["tools"]}
        assert (names & {"rooms", "wait_for_reply"}) == ({"rooms"} if surface == "static" else {"wait_for_reply"})
        started = time.monotonic()
        result = await call_tool_bearer(client, token, *_wait(surface, slug, "alice"))
        elapsed = time.monotonic() - started
        print(f"{surface} deadline={deadline}s elapsed={elapsed:.3f}s")
        assert 2.8 <= elapsed < 5
        assert result["timed_out"] is True and result["messages"] == []
        assert "error" not in result
        assert result["retry"] is True and 0 < result["seconds_remaining"] <= 22
        if surface == "oauth":
            assert result["since"]


@both
async def test_retry_stops_at_original_budget(clients):
    surface, url, token, _ = clients
    slug = f"budget-{uuid.uuid4().hex}"
    async with httpx.AsyncClient(base_url=url, timeout=5, trust_env=False) as client:
        first = await call_tool_bearer(client, token, *_wait(surface, slug, "a", 4))
        assert first["timed_out"] and first["retry"] and first["seconds_remaining"] == 1
        checkpoint = {"since": first["since"]} if surface == "oauth" else {}
        started = time.monotonic()
        final = await call_tool_bearer(
            client, token, *_wait(surface, slug, "a", first["seconds_remaining"], **checkpoint)
        )
        assert 0.8 <= time.monotonic() - started < 3
        assert final["timed_out"] and not final["retry"] and final["seconds_remaining"] == 0
        if surface == "oauth":
            assert final["since"] == first["since"]


async def _wait_until_registered(slug):
    async with asyncio.timeout(2):
        while not any(key.endswith(f":{slug}") for key in rooms._room_waiters):
            await asyncio.sleep(0.01)


def _ids(result):
    return [message["id"] for message in result["messages"]]


@both
async def test_round_trip_before_and_during_wait(clients):
    surface, url, first, second = clients
    slug = f"exchange-{uuid.uuid4().hex}"
    async with (
        httpx.AsyncClient(base_url=url, trust_env=False) as a,
        httpx.AsyncClient(base_url=url, trust_env=False) as b,
    ):
        intro = await call_tool_bearer(b, second, *_post(surface, slug, "b", "ready"))
        prompt = await call_tool_bearer(a, first, *_post(surface, slug, "a", "question"))
        checkpoint = {"since": intro["created_at"]} if surface == "oauth" else {}
        received = await call_tool_bearer(b, second, *_wait(surface, slug, "b", **checkpoint))
        assert _ids(received) == [prompt["id"]]
        if surface == "static":
            seen = await call_tool_bearer(a, first, *_wait(surface, slug, "a"))
            assert _ids(seen) == [intro["id"]]
        else:
            checkpoint = {"since": prompt["created_at"]}
        async with asyncio.TaskGroup() as tasks:
            waiting = tasks.create_task(call_tool_bearer(a, first, *_wait(surface, slug, "a", **checkpoint)))
            await _wait_until_registered(slug)
            reply = await call_tool_bearer(b, second, *_post(surface, slug, "b", "answer"))
        assert _ids(waiting.result()) == [reply["id"]]
        assert waiting.result()["timed_out"] is False
        assert not waiting.result().get("retry")


@both
async def test_late_reply_between_waits_after_reconnect(clients):
    surface, url, token, _ = clients
    slug = f"gap-{uuid.uuid4().hex}"
    async with httpx.AsyncClient(base_url=url, trust_env=False) as a:
        request = await call_tool_bearer(a, token, *_post(surface, slug, "a", "run once"))
        started = time.monotonic()
        checkpoint = {"since": request["created_at"]} if surface == "oauth" else {}
        quiet = await call_tool_bearer(a, token, *_wait(surface, slug, "a", 9, **checkpoint))
        assert quiet["timed_out"] and "error" not in quiet
        assert quiet["retry"] is True and 0 < quiet["seconds_remaining"] < 9
        if surface == "oauth":
            assert quiet["since"] == checkpoint["since"]
            checkpoint = {"since": quiet["since"]}
    # There is no outstanding request when a second chat on the same credential replies.
    await asyncio.sleep(max(0, started + 5.1 - time.monotonic()))
    async with httpx.AsyncClient(base_url=url, trust_env=False) as b:
        reply = await call_tool_bearer(b, token, *_post(surface, slug, "b", "done"))
    async with httpx.AsyncClient(base_url=url, trust_env=False) as reconnected:
        result = await call_tool_bearer(
            reconnected, token, *_wait(surface, slug, "a", quiet["seconds_remaining"], **checkpoint)
        )
        assert _ids(result) == [reply["id"]]
        history = {"room_slug": slug, "unread_only": False}
        if surface == "static":
            history.update(action="read", session_id="a")
        tool = "rooms" if surface == "static" else "read_room"
        assert _ids(await call_tool_bearer(reconnected, token, tool, history)) == [request["id"], reply["id"]]


@both
async def test_independent_unread_pages(clients):
    surface, url, token, _ = clients
    slug = f"pages-{uuid.uuid4().hex}"
    async with httpx.AsyncClient(base_url=url, trust_env=False) as client:
        async def read(thread, limit):
            args = {"room_slug": slug, "limit": limit, "unread_only": True}
            if surface == "static":
                args.update(action="read", session_id=thread)
                return _ids(await call_tool_bearer(client, token, "rooms", args))
            args.update(agent_id="reader", thread_id=thread)
            return _ids(await call_tool_bearer(client, token, "read_room", args))

        writer = {"agent_id": "writer"} if surface == "oauth" else {}
        ids = []
        for text in ("first", "second", "third"):
            msg = await call_tool_bearer(client, token, *_post(surface, slug, "writer", text, **writer))
            ids.append(msg["id"])
        first_page = await read("a", 1)
        other_chat = await read("b", 10)
        second_page = await read("a", 10)
        assert other_chat == ids
        assert first_page == ids[:1]
        assert second_page == ids[1:]
        assert await read("b", 10) == []
        if surface == "oauth":
            # The cursor fix must not change the latest-N semantics of history.
            history = await call_tool_bearer(client, token, "read_room", {"room_slug": slug, "limit": 2})
            assert _ids(history) == ids[-2:]


@both
async def test_cancelled_http_request_releases_capacity(clients):
    surface, url, token, _ = clients
    slug = f"cancel-{uuid.uuid4().hex}"
    before = rooms._tenant_waiters.copy()
    async with httpx.AsyncClient(base_url=url, trust_env=False) as client:
        async with asyncio.TaskGroup() as tasks:
            waiting = tasks.create_task(call_tool_bearer(client, token, *_wait(surface, slug, "a", 1)))
            await _wait_until_registered(slug)
            waiting.cancel()
        assert waiting.cancelled()
    # An HTTP disconnect need not cancel ASGI immediately; the slice must release its slot.
    async with asyncio.timeout(3):
        while rooms._tenant_waiters != before:
            await asyncio.sleep(0.02)
    assert not any(key.endswith(f":{slug}") for key in rooms._room_waiters)


@both
async def test_final_fetch_finds_reply_even_without_wakeup(clients, monkeypatch):
    surface, url, token, other = clients
    slug = f"missed-{uuid.uuid4().hex}"
    sleeping = asyncio.Event()

    async def miss_notification(event, timeout):
        sleeping.set()
        await asyncio.sleep(timeout)  # Ignore both local and PostgreSQL notifications.

    monkeypatch.setattr(rooms.settings, "rally_wait_fallback_poll_seconds", 30)
    monkeypatch.setattr(rooms, "wait_for_room_event", miss_notification)
    async with httpx.AsyncClient(base_url=url, trust_env=False) as client:
        async with asyncio.TaskGroup() as tasks:
            pending = tasks.create_task(call_tool_bearer(client, token, *_wait(surface, slug, "a", 1)))
            await asyncio.wait_for(sleeping.wait(), timeout=2)
            reply = await call_tool_bearer(client, other, *_post(surface, slug, "b", "stored"))
        assert _ids(pending.result()) == [reply["id"]]
        assert pending.result()["timed_out"] is False


@both
async def test_wait_backend_failure_is_not_a_quiet_room(clients, monkeypatch):
    surface, url, token, _ = clients
    slug = f"failure-{uuid.uuid4().hex}"
    before = rooms._tenant_waiters.copy()

    async def fail_wait(event, timeout):
        raise RuntimeError("synthetic backend detail")

    monkeypatch.setattr(rooms, "wait_for_room_event", fail_wait)
    name, arguments = _wait(surface, slug, "a")
    async with httpx.AsyncClient(base_url=url, trust_env=False) as client:
        # rpc rejects top-level JSON-RPC errors; this should be a handled MCP tool error.
        response = await rpc(
            client, "/mcp", "tools/call", {"name": name, "arguments": arguments},
            headers={"Authorization": f"Bearer {token}"},
        )
    assert response["isError"] is True
    assert "do not repost" in str(response["content"]).lower()
    assert "synthetic backend detail" not in str(response)
    assert rooms._tenant_waiters == before
    assert not any(key.endswith(f":{slug}") for key in rooms._room_waiters)


@pytest.mark.parametrize("clients", ["oauth"], indirect=True)
async def test_host_id_wait_filters_self_and_advances_only_one_thread(clients):
    surface, url, token, _ = clients
    slug = f"threads-{uuid.uuid4().hex}"
    identity = {"agent_id": "reader", "thread_id": "first"}
    async with httpx.AsyncClient(base_url=url, trust_env=False) as client:
        prompt = await call_tool_bearer(client, token, *_post(surface, slug, "host", "start", **identity))
        await call_tool_bearer(client, token, *_post(surface, slug, "host", "own note", **identity))
        reply = await call_tool_bearer(
            client, token, *_post(surface, slug, "host", "reply", agent_id="writer", thread_id="other")
        )
        seen = await call_tool_bearer(
            client, token, *_wait(surface, slug, "host", since=prompt["created_at"], **identity)
        )
        assert _ids(seen) == [reply["id"]]
        args = {"room_slug": slug, "unread_only": True, **identity}
        assert _ids(await call_tool_bearer(client, token, "read_room", args)) == []
        args["thread_id"] = "second"
        assert _ids(await call_tool_bearer(client, token, "read_room", args)) == [reply["id"]]

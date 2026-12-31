"""End-to-end Streamable HTTP MCP test: Grok <-> Simtheory."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import delete

from rally_mcp.app import create_app
from rally_mcp.auth import generate_token, hash_token
from rally_mcp.config import settings
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.mcp_server import set_legacy_tools_enabled
from rally_mcp.models import Agent, Artifact, Handoff, Message, Workspace

from conftest import MCP_HEADERS, rpc, call_tool


@pytest.mark.asyncio
async def test_older_unread_messages_survive_inbox_and_thread_limits(monkeypatch):
    from rally_mcp import mcp_server as tools

    tenant = uuid.uuid4().hex
    reader = Agent(tenant_id=tenant, name="reader", display_name="Reader", capabilities=[])
    monkeypatch.setattr(tools, "require_current_agent", lambda: reader)
    await init_db()
    try:
        now = datetime.now(timezone.utc)
        async with get_session() as session:
            workspace = Workspace(tenant_id=tenant, slug="project", name="Project", created_by="peer")
            session.add(workspace)
            session.add(Agent(tenant_id=tenant, name="peer", display_name="Peer",
                              token_hash=hash_token(generate_token())))
            await session.flush()
            for workspace_id, page_size in ((None, 50), (workspace.id, 20)):
                for index in range(page_size + 1):
                    session.add(Message(
                        tenant_id=tenant, workspace_id=workspace_id, from_agent="peer",
                        to_agent=None if workspace_id else reader.name,
                        content=f"@reader message {index}", created_at=now + timedelta(seconds=index),
                        read_by=["peer", "reader"] if index else ["peer"],
                    ))

        inbox = await tools.check_inbox(mark_as_read=False)
        for key in ("unread_dms", "unread_mentions"):
            assert [m["content"] for m in inbox[key]] == ["@reader message 0"]
        for target in ("peer", "project"):
            result = await tools.read_messages(target, limit=1, unread_only=True)
            assert [m["content"] for m in result["messages"]] == ["@reader message 0"]
        caught_up = await tools.check_inbox()
        assert caught_up["unread_dms"] == caught_up["unread_mentions"] == []
    finally:
        async with get_session() as session:
            for model in (Message, Workspace, Agent):
                await session.execute(delete(model).where(model.tenant_id == tenant))
        await close_db()


@pytest.mark.asyncio
async def test_grok_and_simtheory_end_to_end() -> None:
    await init_db()

    suffix = uuid.uuid4().hex[:8]
    grok_name = f"test_grok_{suffix}"
    sim_name = f"test_sim_{suffix}"
    ws_slug = f"test-ws-{suffix}"
    grok_token = generate_token()
    sim_token = generate_token()

    async with get_session() as session:
        session.add_all(
            [
                Agent(
                    name=grok_name,
                    display_name="Test Grok",
                    platform="grok",
                    capabilities=["research"],
                    token_hash=hash_token(grok_token),
                ),
                Agent(
                    name=sim_name,
                    display_name="Test Simtheory",
                    platform="simtheory",
                    capabilities=["coding", "python"],
                    token_hash=hash_token(sim_token),
                ),
            ]
        )

    set_legacy_tools_enabled(True)
    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # 1. Health check
                health = await client.get("/health")
                assert health.status_code == 200
                assert health.json()["status"] == "ok"

                # 2. Unauthorized requests rejected
                r_no_auth = await client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}, headers=MCP_HEADERS)
                assert r_no_auth.status_code == 401
                r_bad_path = await client.post("/mcp/amcp_bogus", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}, headers=MCP_HEADERS)
                assert r_bad_path.status_code == 401

                # 3. tools/list via URL-path auth (Grok) and Bearer header auth (Simtheory)
                grok_url = f"/mcp/{grok_token}"
                sim_headers = {"Authorization": f"Bearer {sim_token}"}

                tools_res = await rpc(client, grok_url, "tools/list")
                tool_names = {t["name"] for t in tools_res["tools"]}
                assert tool_names == {
                    "agents",
                    "rooms",
                    "triggers",
                    "artifacts",
                    "workspaces",
                    "webhooks",
                }

                # 4. Identity checks
                grok_me = await call_tool(client, grok_url, "agents", {"action": "whoami"})
                assert grok_me["name"] == grok_name
                sim_me = await call_tool(client, "/mcp", "agents", {"action": "whoami"}, headers=sim_headers)
                assert sim_me["name"] == sim_name

                # 5. Grok creates workspace, updates brief, uploads artifact, posts message & DM, creates handoff
                ws = await call_tool(
                    client,
                    grok_url,
                    "workspaces", {"action": "create", "slug": ws_slug, "name": "Test Project", "brief": "Initial brief"},
                )
                assert ws["slug"] == ws_slug

                updated = await call_tool(
                    client,
                    grok_url,
                    "workspaces", {"action": "update_brief", "workspace": ws_slug, "brief": "Build a Python FastAPI endpoint for X."},
                )
                assert "FastAPI" in updated["brief"]

                art = await call_tool(
                    client,
                    grok_url,
                    "artifacts", {"action": "upload", 
                        "name": "spec.md",
                        "content": "# Spec\nReturn hello world.",
                        "workspace": ws_slug,
                        "mime_type": "text/markdown",
                    },
                )
                artifact_id = art["artifact"]["id"]

                await call_tool(
                    client,
                    grok_url,
                    "workspaces", {"action": "post_message", "target": ws_slug, "content": f"Hey @{sim_name}, check out the new spec!"},
                )
                await call_tool(
                    client,
                    grok_url,
                    "workspaces", {"action": "post_message", "target": sim_name, "content": "DM: Can you implement spec.md for me?"},
                )

                ho = await call_tool(
                    client,
                    grok_url,
                    "workspaces", {"action": "create_handoff", 
                        "goal": "Implement spec.md",
                        "context": "Grok drafted the spec; needs Python code.",
                        "to_agent": sim_name,
                        "workspace": ws_slug,
                        "done_when": "Endpoint returns 200 hello world",
                        "artifact_ids": [artifact_id],
                    },
                )
                handoff_id = ho["handoff"]["id"]

                # 6. Simtheory checks inbox, hydrates workspace, reads artifact, completes handoff, replies
                inbox = await call_tool(client, "/mcp", "workspaces", {"action": "check_inbox", "mark_as_read": True}, headers=sim_headers)
                assert len(inbox["unread_dms"]) == 1
                assert len(inbox["open_handoffs"]) == 1
                assert inbox["open_handoffs"][0]["id"] == handoff_id
                assert len(inbox["unread_mentions"]) == 1

                ctx = await call_tool(client, "/mcp", "workspaces", {"action": "context", "workspace": ws_slug}, headers=sim_headers)
                assert ctx["workspace"]["slug"] == ws_slug
                assert len(ctx["recent_messages"]) == 1
                assert len(ctx["artifacts"]) == 1

                fetched_art = await call_tool(client, "/mcp", "artifacts", {"action": "get", "artifact_id": artifact_id}, headers=sim_headers)
                assert "Return hello world." in fetched_art["artifact"]["content"]

                done = await call_tool(
                    client,
                    "/mcp",
                    "workspaces", {"action": "complete_handoff", "handoff_id": handoff_id, "result": "Implemented and tested!"},
                    headers=sim_headers,
                )
                assert done["handoff"]["status"] == "completed"

                await call_tool(
                    client,
                    "/mcp",
                    "workspaces", {"action": "post_message", "target": grok_name, "content": "All done. Spec implemented."},
                    headers=sim_headers,
                )

                # 7. Grok reads Simtheory's DM reply
                dms = await call_tool(client, grok_url, "workspaces", {"action": "read_messages", "target": sim_name})
                assert dms["target_type"] == "dm"
                assert len(dms["messages"]) == 2
                assert "All done" in dms["messages"][-1]["content"]
    finally:
        set_legacy_tools_enabled(settings.rally_enable_legacy_tools)
        async with get_session() as session:
            await session.execute(delete(Handoff).where(Handoff.from_agent.in_([grok_name, sim_name])))
            await session.execute(delete(Message).where(Message.from_agent.in_([grok_name, sim_name])))
            await session.execute(delete(Artifact).where(Artifact.created_by.in_([grok_name, sim_name])))
            await session.execute(delete(Workspace).where(Workspace.slug == ws_slug))
            await session.execute(delete(Agent).where(Agent.name.in_([grok_name, sim_name])))
        await close_db()

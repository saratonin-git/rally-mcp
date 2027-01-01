"""Command-line interface for rally (init, create-agent, list-agents, serve)."""

from __future__ import annotations

import argparse
import logging
import re
import asyncio
import sys

import uvicorn
from sqlalchemy import select

from rally_mcp.auth import generate_token, hash_token
from rally_mcp.config import settings
from rally_mcp.db import close_db, get_session, init_db
from rally_mcp.models import Agent, Workspace



_MCP_PATH_TOKEN_RE = re.compile(r"(/mcp/)[^\s/?#]+")


class _RedactMcpPathTokenFilter(logging.Filter):
    """Redact legacy /mcp/<token> bearer tokens from uvicorn access logs."""

    @classmethod
    def redact(cls, value: str) -> str:
        return _MCP_PATH_TOKEN_RE.sub(r"\1[REDACTED]", value)

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str) and "/mcp/" in record.msg:
            record.msg = self.redact(record.msg)
        if isinstance(record.args, tuple):
            record.args = tuple(
                self.redact(a) if isinstance(a, str) and "/mcp/" in a else a
                for a in record.args
            )
        elif isinstance(record.args, dict):
            record.args = {
                k: (self.redact(v) if isinstance(v, str) and "/mcp/" in v else v)
                for k, v in record.args.items()
            }
        return True


def _install_access_log_redaction() -> None:
    access_logger = logging.getLogger("uvicorn.access")
    if not any(isinstance(f, _RedactMcpPathTokenFilter) for f in access_logger.filters):
        access_logger.addFilter(_RedactMcpPathTokenFilter())


async def _ensure_agent(
    name: str,
    display_name: str,
    platform: str,
    capabilities: list[str],
    description: str,
    rotate: bool = False,
    tenant_id: str = "default",
) -> tuple[Agent, str | None]:
    """Create an agent (or optionally rotate its token). Returns (agent, raw_token_or_None)."""
    async with get_session() as session:
        res = await session.execute(
            select(Agent).where(Agent.tenant_id == tenant_id, Agent.name == name)
        )
        existing = res.scalar_one_or_none()
        if existing is not None:
            if not rotate:
                return existing, None
            raw_token = generate_token()
            existing.token_hash = hash_token(raw_token)
            return existing, raw_token

        raw_token = generate_token()
        agent = Agent(
            tenant_id=tenant_id,
            name=name,
            display_name=display_name,
            platform=platform,
            capabilities=capabilities,
            description=description,
            token_hash=hash_token(raw_token),
        )
        session.add(agent)
        await session.flush()
        return agent, raw_token


async def _cmd_init(rotate: bool) -> None:
    await init_db()

    # Ensure default 'general' workspace exists
    async with get_session() as session:
        res = await session.execute(
            select(Workspace).where(Workspace.tenant_id == "default", Workspace.slug == "general")
        )
        if res.scalar_one_or_none() is None:
            session.add(
                Workspace(
                    slug="general",
                    name="General",
                    brief="Default shared workspace.",
                    created_by="system",
                )
            )

    # Default seed agents — customise this list or use `rally-mcp create-agent` for ad-hoc additions.
    DEFAULT_AGENTS = [
        {"name": "agent-a", "display_name": "Agent A", "platform": "mcp",
         "capabilities": ["general"], "description": "First default Rally agent."},
        {"name": "agent-b", "display_name": "Agent B", "platform": "mcp",
         "capabilities": ["general"], "description": "Second default Rally agent."},
    ]

    results: list[tuple[Agent, str | None]] = []
    for spec in DEFAULT_AGENTS:
        agent, token = await _ensure_agent(rotate=rotate, **spec)
        results.append((agent, token))

    await close_db()

    print("\n=== Rally initialized ===")
    print("Workspace ready: general")
    _print_connection()
    print("Use a different token for each app. Save new tokens now; Rally won't show them again.\n")

    for agent, token in results:
        print(f"[{agent.name}] ({agent.display_name} / {agent.platform})")
        if token:
            print(f"  Bearer token : {token}")
        else:
            print(f"  Already exists. To replace only this token: rally-mcp create-agent {agent.name} --rotate")
    if any(token is None for _, token in results):
        print("Only use rally-mcp init --rotate to replace BOTH default tokens. Old tokens stop working.")


def _print_connection() -> None:
    print(f"MCP URL: {settings.rally_base_url.rstrip('/')}/mcp")
    print("Header: Authorization: Bearer <token>")


async def _cmd_create_agent(args: argparse.Namespace) -> None:
    await init_db()
    caps = [c.strip() for c in (args.capabilities or "").split(",") if c.strip()]
    agent, token = await _ensure_agent(
        name=args.name.strip().lower(),
        display_name=args.display_name or args.name,
        platform=args.platform,
        capabilities=caps,
        description=args.description or "",
        rotate=args.rotate,
        tenant_id=(args.tenant or "default").strip(),
    )
    await close_db()

    if token is None:
        print(f"Agent '{agent.name}' already exists. Rerun this command with --rotate to replace only its token.")
        return

    print(f"\nAgent '{agent.name}' ready:")
    _print_connection()
    print(f"  Bearer token : {token}")
    print("Save this token now. Update the app that uses this agent.")


async def _cmd_list_agents(tenant_id: str | None = None) -> None:
    await init_db()
    async with get_session() as session:
        stmt = select(Agent).order_by(Agent.tenant_id.asc(), Agent.name.asc())
        if tenant_id:
            stmt = stmt.where(Agent.tenant_id == tenant_id.strip())
        res = await session.execute(stmt)
        agents = res.scalars().all()
    await close_db()

    if not agents:
        print("No agents registered yet. Run `rally-mcp init` to seed default agents.")
        return

    for a in agents:
        caps = ", ".join(a.capabilities or []) or "-"
        seen = a.last_seen_at.isoformat() if a.last_seen_at else "never"
        print(f"- [{a.tenant_id}] {a.name} ({a.display_name} | platform={a.platform} | caps=[{caps}] | last_seen={seen})")


def _identifier(value: str) -> str:
    value = value.strip()
    if not value or len(value) > 100:
        raise argparse.ArgumentTypeError("must contain 1 to 100 characters after trimming spaces")
    return value


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="rally-mcp", description="Cross-platform MCP hub for AI agents.")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Initialize DB, create 'general' workspace, and seed default agents.")
    p_init.add_argument("--rotate", action="store_true", help="Replace both default tokens, invalidating the old ones.")

    p_create = sub.add_parser("create-agent", help="Create one agent and show its bearer token.")
    p_create.add_argument("name", type=_identifier, help="Unique agent slug (e.g. claude, cursor, reviewer).")
    p_create.add_argument("--display-name", default=None, help="Human-readable display name.")
    p_create.add_argument("--platform", default="mcp", help="Platform identifier (e.g. claude, cursor, chatgpt).")
    p_create.add_argument("--capabilities", default="", help="Comma-separated capabilities (e.g. coding,python).")
    p_create.add_argument("--description", default="", help="Short description of this agent.")
    p_create.add_argument("--tenant", type=_identifier, default="default", help="Tenant ID to isolate this agent within.")
    p_create.add_argument("--rotate", action="store_true", help="Replace only this agent's token. Its old token stops working.")

    p_list = sub.add_parser("list-agents", help="List all registered agents.")
    p_list.add_argument("--tenant", type=_identifier, default=None, help="Optional tenant ID filter.")

    p_serve = sub.add_parser("serve", help="Run the rally HTTP server.")
    p_serve.add_argument("--host", default=settings.rally_host, help="Bind host.")
    p_serve.add_argument("--port", type=int, default=settings.rally_port, help="Bind port.")

    args = parser.parse_args(argv)

    if args.command == "init":
        asyncio.run(_cmd_init(rotate=args.rotate))
    elif args.command == "create-agent":
        asyncio.run(_cmd_create_agent(args))
    elif args.command == "list-agents":
        asyncio.run(_cmd_list_agents(tenant_id=args.tenant))
    elif args.command == "serve":
        # Uvicorn only configures its own loggers. Send Rally's own log records, such as
        # the RALLY_MAIL_FALLBACK marker, to stderr so container logs and alerts see them.
        app_logger = logging.getLogger("rally_mcp")
        if not app_logger.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
            app_logger.addHandler(handler)
        app_logger.setLevel(logging.INFO)
        _install_access_log_redaction()
        uvicorn.run("rally_mcp.app:app", host=args.host, port=args.port, log_level="info",
            # Rally applies RALLY_TRUSTED_PROXIES itself and needs the real socket peer.
            proxy_headers=False,
        )
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()

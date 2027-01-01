"""FastAPI ASGI application wrapping the rally Streamable HTTP MCP server."""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, Response
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from sqlalchemy import text

from rally_mcp import __version__
from rally_mcp.auth import authenticate_token, current_agent_var, current_session_id_var
from rally_mcp.config import settings
from rally_mcp.db import get_session, init_db
from rally_mcp.mcp_oauth_server import oauth_mcp
from rally_mcp.mcp_server import mcp
from rally_mcp.oauth import get_protected_resource_metadata_url, mount_oauth_routes
from rally_mcp.rooms import start_room_listener, stop_room_listener
from rally_mcp.tool_usage import ToolUsageMiddleware
from rally_mcp.webhooks import close_webhook_client
from rally_mcp.website import WebsiteMiddleware, serve_core


def _build_mcp_asgi_app(server: MCPServer) -> Any:
    # Reset mcp 2.x's cached session manager if a previous app lifespan already ran (e.g. across tests).
    sm = getattr(server, "_session_manager", None)
    if sm is not None and getattr(sm, "_has_started", False):
        server._session_manager = None
    return server.streamable_http_app(
        streamable_http_path="/mcp",
        stateless_http=True,
        json_response=True,
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )


def _extract_token_and_rewrite_path(scope: dict[str, Any]) -> tuple[str | None, dict[str, Any]]:
    """Support both:
    - /mcp with Authorization: Bearer <token>
    - /mcp/<token> (URL-path token for web MCP clients without custom headers)
    """
    path: str = scope.get("path", "")
    new_scope = dict(scope)

    # 1. Check URL path /mcp/<token>
    if path.startswith("/mcp/") and len(path) > len("/mcp/"):
        remainder = path[len("/mcp/") :].strip("/")
        if remainder and "/" not in remainder:
            new_scope["path"] = "/mcp"
            new_scope["raw_path"] = b"/mcp"
            return remainder, new_scope

    # 2. Check Authorization: Bearer <token>
    headers = dict(scope.get("headers") or [])
    auth_bytes = headers.get(b"authorization", b"")
    if auth_bytes:
        auth_str = auth_bytes.decode("latin-1").strip()
        if auth_str.lower().startswith("bearer "):
            return auth_str[7:].strip(), new_scope

    return None, new_scope


def _unauthorized_headers() -> dict[str, str]:
    if not settings.rally_oauth_enabled:
        return {}
    metadata_url = get_protected_resource_metadata_url()
    return {"WWW-Authenticate": f'Bearer resource_metadata="{metadata_url}"'}


def _usage_identity() -> tuple[str, str]:
    """Tenant and client name for usage counters, from the authenticated caller."""
    agent = current_agent_var.get()
    if agent is None:
        return "default", "unknown"
    if agent.auth_method == "oauth":
        return agent.tenant_id or "default", agent.oauth_client_name or "oauth"
    return agent.tenant_id or "default", agent.platform or "mcp"


class DualAuthMCPApp:
    """ASGI wrapper that authenticates every /mcp and /mcp/<token> request,
    binds current_agent_var, and routes OAuth users to the streamlined OAuth MCP surface
    while keeping static-token users on the legacy surface unchanged."""

    def __init__(self, inner_app: Any, oauth_inner_app: Any | None = None) -> None:
        self.inner_app = inner_app
        self.oauth_inner_app = oauth_inner_app or inner_app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.inner_app(scope, receive, send)
            return

        if scope.get("method", "").upper() == "OPTIONS":
            resp = Response(
                status_code=204,
                headers={
                    "Access-Control-Allow-Origin": "*",
                    "Access-Control-Allow-Methods": "GET, POST, DELETE, OPTIONS",
                    "Access-Control-Allow-Headers": "Authorization, Content-Type, Accept, Mcp-Session-Id, Last-Event-Id",
                    "Access-Control-Expose-Headers": "Mcp-Session-Id",
                    "Access-Control-Max-Age": "86400",
                },
            )
            await resp(scope, receive, send)
            return

        token, rewritten_scope = _extract_token_and_rewrite_path(scope)
        if not token:
            resp = JSONResponse(
                status_code=401,
                headers=_unauthorized_headers(),
                content={
                    "error": "missing_token",
                    "detail": "Provide 'Authorization: Bearer <token>' or connect via '/mcp/<token>'.",
                },
            )
            await resp(scope, receive, send)
            return

        agent = await authenticate_token(token)
        if agent is None:
            resp = JSONResponse(
                status_code=401,
                headers=_unauthorized_headers(),
                content={"error": "invalid_token", "detail": "Agent token is not recognized."},
            )
            await resp(scope, receive, send)
            return

        # Extract Mcp-Session-Id header for automatic multi-chat identity
        headers = dict(rewritten_scope.get("headers") or [])
        mcp_sid = (headers.get(b"mcp-session-id", b"")).decode("latin-1").strip() or None

        target_app = self.oauth_inner_app if agent.auth_method == "oauth" else self.inner_app

        ctx_token = current_agent_var.set(agent)
        sid_token = current_session_id_var.set(mcp_sid)
        try:
            await ToolUsageMiddleware(target_app, _usage_identity)(rewritten_scope, receive, send)
        finally:
            current_session_id_var.reset(sid_token)
            current_agent_var.reset(ctx_token)



class SecurityHeadersMiddleware:
    """Add baseline HTTP security headers without overwriting stricter route-level headers."""

    _DEFAULTS: tuple[tuple[bytes, bytes], ...] = (
        (b"x-content-type-options", b"nosniff"),
        (b"referrer-policy", b"strict-origin-when-cross-origin"),
        (b"x-frame-options", b"DENY"),
    )

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        async def send_with_headers(message: dict[str, Any]) -> None:
            if message.get("type") == "http.response.start":
                headers = list(message.get("headers") or [])
                present = {k.lower() for k, _ in headers}
                for key, value in self._DEFAULTS:
                    if key not in present:
                        headers.append((key, value))
                message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, send_with_headers)


def create_app() -> FastAPI:
    mcp_asgi_app = _build_mcp_asgi_app(mcp)
    oauth_mcp_asgi_app = _build_mcp_asgi_app(oauth_mcp)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await init_db()
        cleanup_task = None
        if settings.rally_oauth_enabled:
            from rally_mcp.mailer import validate_mailer_config
            from rally_mcp.oauth import cleanup_expired_oauth_rows, oauth_cleanup_loop

            validate_mailer_config()
            await cleanup_expired_oauth_rows()
            cleanup_task = asyncio.create_task(oauth_cleanup_loop())
        from rally_mcp.rooms import prune_expired_room_messages, room_message_cleanup_loop

        try:
            await prune_expired_room_messages()
        except Exception:
            logging.getLogger(__name__).exception("Expired room message cleanup failed at startup")
        room_cleanup_task = asyncio.create_task(room_message_cleanup_loop())
        await start_room_listener()
        try:
            async with mcp.session_manager.run(), oauth_mcp.session_manager.run():
                yield
        finally:
            if cleanup_task is not None:
                cleanup_task.cancel()
            room_cleanup_task.cancel()
            await stop_room_listener()
            await close_webhook_client()

    application = FastAPI(
        title="rally",
        version=__version__,
        description="Cross-platform MCP hub for AI agents — no more handovers.",
        lifespan=lifespan,
        docs_url="/docs" if settings.rally_enable_api_docs else None,
        redoc_url="/redoc" if settings.rally_enable_api_docs else None,
        openapi_url="/openapi.json" if settings.rally_enable_api_docs else None,
    )

    @application.get("/health")
    async def health() -> dict[str, Any]:
        """Health check verifying PostgreSQL connectivity."""
        async with get_session() as session:
            await session.execute(text("SELECT 1"))
        return {
            "status": "ok",
            "service": "rally",
            "version": __version__,
        }

    # Optional website content, served from RALLY_WEB_DIR or RALLY_WEB_BUNDLE.
    application.add_api_route("/", serve_core, methods=["GET"], response_class=HTMLResponse)
    application.add_api_route("/.well-known/mcp.json", serve_core, methods=["GET"], response_class=JSONResponse)
    application.add_api_route("/llms.txt", serve_core, methods=["GET"], response_class=PlainTextResponse)
    application.add_api_route("/robots.txt", serve_core, methods=["GET"], response_class=PlainTextResponse)
    application.add_api_route("/sitemap.xml", serve_core, methods=["GET"], response_class=Response)
    application.add_middleware(WebsiteMiddleware)
    application.add_middleware(SecurityHeadersMiddleware)

    if settings.rally_oauth_enabled:
        mount_oauth_routes(application)

    # Mount the dual-auth MCP ASGI app at root so both /mcp and /mcp/<token> route cleanly.
    application.mount("/", DualAuthMCPApp(mcp_asgi_app, oauth_mcp_asgi_app))
    return application


app = create_app()

"""Serve the separately maintained public website bundle (rally-web)."""

from __future__ import annotations

import os
import tarfile
import zlib
from pathlib import Path, PurePosixPath

from fastapi import Request
from fastapi.responses import HTMLResponse, PlainTextResponse, Response

from rally_mcp import __version__
from rally_mcp.config import settings

TYPES = {
    ".html": "text/html; charset=utf-8",
    ".htm": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".mjs": "text/javascript; charset=utf-8",
    ".json": "application/json",
    ".txt": "text/plain; charset=utf-8",
    ".md": "text/markdown; charset=utf-8",
    ".xml": "application/xml",
    ".svg": "image/svg+xml",
    ".webmanifest": "application/manifest+json",
    ".map": "application/json",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".webp": "image/webp",
    ".avif": "image/avif",
    ".ico": "image/x-icon",
    ".woff": "font/woff",
    ".woff2": "font/woff2",
    ".ttf": "font/ttf",
    ".pdf": "application/pdf",
    ".mp4": "video/mp4",
    ".webm": "video/webm",
}
TEXT = {".html", ".htm", ".css", ".js", ".mjs", ".json", ".txt", ".xml", ".svg", ".webmanifest", ".md", ".map"}
RESERVED = {"mcp", "health", "docs", "redoc", "openapi.json", "sse", "oauth", "api"}
# Extracted-size cap for bundle mode (directory mode streams files and has no cap).
MAX_SITE_BYTES = 200 * 1024 * 1024

_cache_key: object = None
_cache: dict[str, bytes] = {}


def _files() -> dict[str, bytes]:
    global _cache_key, _cache
    bundle = os.environ.get("RALLY_WEB_BUNDLE", "")
    directory = os.environ.get("RALLY_WEB_DIR", "")
    base = settings.rally_base_url.rstrip("/")
    try:
        files: dict[str, bytes] = {}
        if bundle:
            path = Path(bundle)
            st = path.stat()
            key = (bundle, st.st_ino, st.st_mtime_ns, st.st_size, base)
            if key == _cache_key:
                return _cache
            with tarfile.open(path, mode="r:gz") as tar:
                total = 0
                for member in tar:
                    parts = member.name.split("/")
                    if (
                        not member.isfile()
                        or member.name.startswith("/")
                        or any(p in ("", ".", "..") for p in parts)
                    ):
                        raise ValueError("Invalid website bundle entry")
                    total += member.size
                    if total > MAX_SITE_BYTES:
                        raise ValueError("Website bundle is too large")
                    extracted = tar.extractfile(member)
                    if extracted is not None:
                        files[member.name] = extracted.read()
        elif directory:
            root = Path(directory)
            key = None
            for path in root.rglob("*"):
                if path.is_file() and not path.is_symlink():
                    name = path.relative_to(root).as_posix()
                    parts = name.split("/")
                    if any(p.startswith(".") for p in parts[1:]) or (
                        parts[0].startswith(".") and parts[0] != ".well-known"
                    ):
                        continue
                    files[name] = path.read_bytes()
        else:
            return {}

        for name, data in files.items():
            if PurePosixPath(name).suffix.lower() in TEXT:
                files[name] = (
                    data.decode("utf-8")
                    .replace("{{base_url}}", base)
                    .replace("{{version}}", __version__)
                    .encode("utf-8")
                )
        if "index.html" not in files:
            raise ValueError("Website bundle has no index.html")
        _cache_key, _cache = key, files
        return files
    except (OSError, ValueError, tarfile.TarError, EOFError, zlib.error):
        # Keep serving the last valid bundle if an update cannot be read.
        return _cache


def _render(name: str, data: bytes) -> bytes:
    if PurePosixPath(name).suffix.lower() in TEXT:
        base = settings.rally_base_url.rstrip("/")
        return (
            data.decode("utf-8")
            .replace("{{base_url}}", base)
            .replace("{{version}}", __version__)
            .encode("utf-8")
        )
    return data


def _candidates(path: str) -> list[str]:
    name = path[1:]
    parts = name.split("/")
    if parts[0] in RESERVED:
        return []
    if any(p in (".", "..") for p in parts) or chr(92) in name:
        return []
    if not name:
        return ["index.html"]
    if name.endswith("/"):
        return [name + "index.html"]
    return [name, name + "/index.html", name + ".html"]


def _hidden(name: str) -> bool:
    parts = name.split("/")
    return any(p.startswith(".") for p in parts[1:]) or (
        parts[0].startswith(".") and parts[0] != ".well-known"
    )


def _directory_file(name: str) -> Path | None:
    """Return the on-disk file for a directory-mode site without loading other files."""
    directory = os.environ.get("RALLY_WEB_DIR", "")
    if not directory or _hidden(name):
        return None
    root = Path(directory)
    target = root / name
    try:
        if not target.is_file():
            return None
        resolved_root = root.resolve()
        resolved = target.resolve()
        if resolved_root != resolved and resolved_root not in resolved.parents:
            return None
    except OSError:
        return None
    return target


def lookup(path: str) -> tuple[str, bytes] | None:
    if not path.startswith("/"):
        return None
    candidates = _candidates(path)
    if os.environ.get("RALLY_WEB_BUNDLE", ""):
        files = _files()
        for candidate in candidates:
            if candidate in files:
                return candidate, files[candidate]
        return None
    for candidate in candidates:
        target = _directory_file(candidate)
        if target is not None:
            try:
                return candidate, _render(candidate, target.read_bytes())
            except OSError:
                return None
    return None


def response(path: str, head: bool = False, range_header: str | None = None) -> Response | None:
    if not path.startswith("/"):
        return None
    headers = {
        "Cache-Control": "no-cache",
        "X-Content-Type-Options": "nosniff",
    }
    bundle_mode = bool(os.environ.get("RALLY_WEB_BUNDLE", ""))
    if not bundle_mode:
        for candidate in _candidates(path):
            target = _directory_file(candidate)
            if target is None:
                continue
            ext = PurePosixPath(candidate).suffix.lower()
            media = TYPES.get(ext, "application/octet-stream")
            if ext in TEXT:
                try:
                    data = _render(candidate, target.read_bytes())
                except OSError:
                    return None
                if head:
                    headers["Content-Length"] = str(len(data))
                return Response(content=b"" if head else data, media_type=media, headers=headers)
            # Binary assets (videos, images, fonts) stream from disk with Range support.
            return _ranged(target, media, head, range_header, headers)
        return None
    found = lookup(path)
    if found is None:
        return None
    name, data = found
    ext = PurePosixPath(name).suffix.lower()
    if head:
        headers["Content-Length"] = str(len(data))
    return Response(
        content=b"" if head else data,
        media_type=TYPES.get(ext, "application/octet-stream"),
        headers=headers,
    )


def _ranged(target: Path, media: str, head: bool, range_header: str | None, headers: dict[str, str]) -> Response:
    from starlette.responses import FileResponse

    headers = dict(headers)
    headers["Accept-Ranges"] = "bytes"
    size = target.stat().st_size
    start, end = 0, size - 1
    status = 200
    if range_header and range_header.startswith("bytes=") and "," not in range_header and size > 0:
        spec = range_header[6:].strip()
        first, _, last = spec.partition("-")
        try:
            if first == "":
                length = int(last)
                if length <= 0:
                    raise ValueError
                start = max(size - length, 0)
            else:
                start = int(first)
                end = int(last) if last else size - 1
            if start >= size or start < 0 or end < start:
                return Response(status_code=416, headers={**headers, "Content-Range": f"bytes */{size}"})
            end = min(end, size - 1)
            status = 206
            headers["Content-Range"] = f"bytes {start}-{end}/{size}"
        except ValueError:
            start, end, status = 0, size - 1, 200
    length = max(end - start + 1, 0)
    headers["Content-Length"] = str(length)
    if head:
        return Response(content=b"", status_code=status, media_type=media, headers=headers)
    return _StreamFile(target, start, length, status, media, headers)


class _StreamFile(Response):
    """Stream a byte range from disk in chunks so large videos are never fully loaded."""

    def __init__(self, target: Path, start: int, length: int, status: int, media: str, headers: dict[str, str]):
        self.target = target
        self.start = start
        self.length = length
        super().__init__(content=b"", status_code=status, media_type=media, headers=headers)

    async def __call__(self, scope, receive, send):
        await send({
            "type": "http.response.start",
            "status": self.status_code,
            "headers": self.raw_headers,
        })
        remaining = self.length
        finished = False
        with open(self.target, "rb") as fh:
            fh.seek(self.start)
            while remaining > 0:
                chunk = fh.read(min(256 * 1024, remaining))
                if not chunk:
                    break
                remaining -= len(chunk)
                if remaining <= 0:
                    await send({"type": "http.response.body", "body": chunk, "more_body": False})
                    finished = True
                    break
                await send({"type": "http.response.body", "body": chunk, "more_body": True})
        if not finished:
            await send({"type": "http.response.body", "body": b"", "more_body": False})


def _range_from_scope(scope) -> str | None:
    for key, value in scope.get("headers", []):
        if key == b"range":
            return value.decode("latin-1")
    return None


OAUTH_WELL_KNOWN_PATHS = {
    "/.well-known/oauth-authorization-server",
    "/.well-known/oauth-protected-resource",
    "/.well-known/oauth-protected-resource/mcp",
}
OAUTH_PREFIXES = {"authorize", "token", "register", "revoke", "oauth"}


def _is_backend_path(path: str) -> bool:
    first = path[1:].split("/", 1)[0]
    if first in RESERVED or first in {"health", "docs", "redoc"}:
        return True
    if settings.rally_oauth_enabled:
        if path in OAUTH_WELL_KNOWN_PATHS or first in OAUTH_PREFIXES:
            return True
    return False


def _header(scope, name: bytes) -> str:
    for key, value in scope.get("headers", []):
        if key == name:
            return value.decode("latin-1")
    return ""


def _plain_http_redirect(scope) -> str | None:
    """Return the https URL when the visitor reached the edge over plain HTTP.

    Only Cloudflare's CF-Visitor header is trusted. Behind the Cloudflare tunnel
    Traefik sets X-Forwarded-Proto: http on every request, including HTTPS
    visitors, so redirecting on that header would loop forever.
    """
    if scope.get("method") not in ("GET", "HEAD"):
        return None
    visitor = _header(scope, b"cf-visitor").replace(" ", "").lower()
    if '"scheme":"http"' not in visitor:
        return None
    host = _header(scope, b"x-forwarded-host") or _header(scope, b"host")
    if not host:
        return None
    target = "https://" + host + scope.get("path", "/")
    query = scope.get("query_string", b"")
    if query:
        target += "?" + query.decode("latin-1")
    return target


def not_found(path: str, head: bool = False) -> Response:
    """Return the website's HTML 404, preserving plain 404s for assets and older bundles."""
    headers = {"X-Content-Type-Options": "nosniff", "Cache-Control": "no-cache"}
    suffix = PurePosixPath(path).suffix.lower()
    if not path.startswith("/assets/") and suffix in {"", ".html", ".htm"}:
        found = lookup("/404.html")
        if found is not None:
            data = found[1]
            headers["X-Robots-Tag"] = "noindex"
            if head:
                headers["Content-Length"] = str(len(data))
            return Response(
                content=b"" if head else data,
                status_code=404,
                media_type="text/html; charset=utf-8",
                headers=headers,
            )
    return PlainTextResponse("Not found", status_code=404, headers=headers)


class WebsiteMiddleware:
    """Serve additional pages and assets without changing backend endpoints."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            target = _plain_http_redirect(scope)
            if target is not None:
                from starlette.responses import RedirectResponse
                await RedirectResponse(target, status_code=301)(scope, receive, send)
                return
        if scope["type"] == "http" and scope.get("method") in ("GET", "HEAD"):
            path = scope.get("path", "")
            # Core GET routes remain registered in app.py.
            core = {"/", "/.well-known/mcp.json", "/llms.txt", "/robots.txt", "/sitemap.xml"}
            if scope["method"] == "HEAD" or path not in core:
                result = response(path, head=scope["method"] == "HEAD", range_header=_range_from_scope(scope))
                if result is not None:
                    await result(scope, receive, send)
                    return
            if path not in core and not _is_backend_path(path):
                # Unknown public URL: 404 instead of falling through to MCP auth (401).
                missing = not_found(path, head=scope["method"] == "HEAD")
                await missing(scope, receive, send)
                return
        await self.app(scope, receive, send)


DEFAULT_HOME = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Rally MCP</title></head>
<body><h1>Rally MCP is running</h1>
<p>Connect your MCP client to <code>/mcp</code>. Server status is at <a href="/health">/health</a>.</p>
</body></html>"""


async def serve_core(request: Request) -> Response:
    if not os.environ.get("RALLY_WEB_BUNDLE") and not os.environ.get("RALLY_WEB_DIR"):
        if request.scope["path"] == "/":
            return HTMLResponse(DEFAULT_HOME)
        return PlainTextResponse("Not found", status_code=404)
    result = response(request.scope["path"], range_header=request.headers.get("range"))
    if result is None:
        return PlainTextResponse("Website temporarily unavailable", status_code=503)
    return result

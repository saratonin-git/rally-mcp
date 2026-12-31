"""Optional read-only Slack/Discord webhook debug mirror for Rally events."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx

from rally_mcp.config import settings

logger = logging.getLogger("rally_mcp.debug_mirror")

_mirror_tasks: set[asyncio.Task[Any]] = set()


async def _post_mirror(url: str, text: str) -> None:
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            await client.post(url, json={"text": text, "content": text})
    except Exception:
        logger.debug("Debug mirror post failed for %s", url, exc_info=True)


def mirror_debug_event(
    event_type: str,
    summary: str,
    details: dict[str, Any] | None = None,
) -> None:
    """Fire-and-forget mirror to RALLY_DEBUG_MIRROR_WEBHOOK_URL if configured."""
    url = settings.rally_debug_mirror_webhook_url
    if not url:
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return

    suffix = ""
    if details:
        compact = ", ".join(f"{k}={v}" for k, v in details.items() if v is not None)
        if compact:
            suffix = f" ({compact})"
    text = f"[rally:{event_type}] {summary}{suffix}"

    task = loop.create_task(_post_mirror(url, text))
    _mirror_tasks.add(task)
    task.add_done_callback(_mirror_tasks.discard)

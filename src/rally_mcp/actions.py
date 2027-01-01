"""Cross-environment action requests, trust/TTL enforcement, and event triggers."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from mcp.server.mcpserver.exceptions import ToolError
from sqlalchemy import func, select, text
from sqlalchemy.orm.attributes import flag_modified

from rally_mcp.config import settings
from rally_mcp.db import get_session
from rally_mcp.debug_mirror import mirror_debug_event
from rally_mcp.identity import normalize_identity, resolve_target_agent, touch_sub_agent
from rally_mcp.models import ActionRequest, Agent, AgentTrigger, RallyRoom, RoomMember, SubAgent, Workspace
from rally_mcp.webhooks import dispatch_tenant_webhook_event, emit_targeted_event

VALID_ACTION_TYPES = {"read", "write", "trigger"}
VALID_OFFLINE_POLICIES = {
    "queue_until_ttl",
    "fail_fast",
    "notify_human",
    "resume_on_reconnect_with_warning",
}
VALID_RESPONSE_STATUSES = {"in_progress", "completed", "denied", "failed"}


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt is not None else None


def parse_timestamp(value: str, field: str) -> datetime:
    try:
        dt = datetime.fromisoformat(value.strip())
    except ValueError:
        raise ToolError(
            f"{field} must be an ISO 8601 timestamp, e.g. 2026-01-01T12:00:00Z."
        ) from None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _same_json(left: Any, right: Any) -> bool:
    """Compare JSON like JSONB: object order is irrelevant and booleans aren't numbers."""
    if isinstance(left, bool) or isinstance(right, bool):
        return left is right
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(_same_json(v, right[k]) for k, v in left.items())
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(_same_json(a, b) for a, b in zip(left, right))
    return left == right


def _serialize_action(
    action: ActionRequest,
    *,
    requires_human_approval: bool | None = None,
) -> dict[str, Any]:
    data: dict[str, Any] = {
        "id": str(action.id),
        "workspace_id": str(action.workspace_id) if action.workspace_id else None,
        "from_agent": action.from_agent,
        "to_agent": action.to_agent,
        "action_type": action.action_type,
        "resource": action.resource,
        "instruction": action.instruction,
        "params": dict(action.params or {}),
        "idempotency_key": action.idempotency_key,
        "status": action.status,
        "ttl_seconds": action.ttl_seconds,
        "offline_policy": action.offline_policy,
        "resume_warning": action.resume_warning,
        "expires_at": _iso(action.expires_at),
        "result": action.result,
        "error": action.error,
        "loop_depth": action.loop_depth,
        "max_loop_depth": action.max_loop_depth,
        "created_at": _iso(action.created_at),
        "updated_at": _iso(action.updated_at),
    }
    if action.from_agent_id is not None:
        data["from_agent_id"] = action.from_agent_id
        data["from_agent_name"] = action.from_agent_name
        data["from_thread_id"] = action.from_thread_id
    if action.to_agent_id is not None:
        data["to_agent_id"] = action.to_agent_id
        data["to_thread_id"] = action.to_thread_id
    if requires_human_approval is not None:
        data["requires_human_approval"] = requires_human_approval
    return data


def _serialize_trigger(trigger: AgentTrigger) -> dict[str, Any]:
    return {
        "id": str(trigger.id),
        "workspace_id": str(trigger.workspace_id) if trigger.workspace_id else None,
        "name": trigger.name,
        "created_by": trigger.created_by,
        "source_agent": trigger.source_agent,
        "target_agent": trigger.target_agent,
        "event_type": trigger.event_type,
        "filter_expr": dict(trigger.filter_expr or {}),
        "payload_template": dict(trigger.payload_template or {}),
        "enabled": trigger.enabled,
        "fire_count": trigger.fire_count,
        "last_fired_at": _iso(trigger.last_fired_at),
        "created_at": _iso(trigger.created_at),
    }


async def _compute_requires_human_approval(
    session: Any,
    *,
    from_agent: str,
    to_agent: str,
    action_type: str,
    tenant_id: str = "default",
) -> bool:
    if action_type == "read":
        return False

    to_members = (
        await session.execute(
            select(RoomMember)
            .join(RallyRoom, RoomMember.room_id == RallyRoom.id)
            .where(RallyRoom.tenant_id == tenant_id, RoomMember.agent_name == to_agent)
        )
    ).scalars().all()
    if not to_members:
        return True

    # If target agent explicitly configured auto_approve_writes in any shared device_group, allow auto-approve.
    from_groups = {
        m.device_group
        for m in (
            await session.execute(
                select(RoomMember)
                .join(RallyRoom, RoomMember.room_id == RallyRoom.id)
                .where(RallyRoom.tenant_id == tenant_id, RoomMember.agent_name == from_agent)
            )
        ).scalars().all()
        if m.device_group
    }

    for member in to_members:
        if member.permission_scope == "auto_approve_writes":
            if not member.device_group or member.device_group in from_groups:
                return False
    return True


async def request_action_service(
    agent: Agent,
    *,
    to_agent: str,
    action_type: str,
    resource: str,
    instruction: str,
    params: dict[str, Any] | None = None,
    idempotency_key: str | None = None,
    ttl_seconds: int | None = None,
    offline_policy: str = "resume_on_reconnect_with_warning",
    loop_depth: int = 0,
    max_loop_depth: int | None = None,
    workspace_slug: str | None = None,
    lookup_tool: str = "agents(action='find')",
    agent_id: str | None = None,
    agent_name: str | None = None,
    thread_id: str | None = None,
) -> dict[str, Any]:
    clean_id, clean_name, clean_thread = normalize_identity(agent_id, agent_name, thread_id)
    effective_max_depth = (
        max_loop_depth if max_loop_depth is not None else settings.rally_action_max_loop_depth
    )
    if loop_depth >= effective_max_depth:
        raise ToolError(
            f"LoopDepthExceededError: loop_depth={loop_depth} reached or exceeded "
            f"max_loop_depth={effective_max_depth}."
        )

    if action_type not in VALID_ACTION_TYPES:
        return {
            "error": f"Invalid action_type '{action_type}'. Must be one of {sorted(VALID_ACTION_TYPES)}."
        }
    if offline_policy not in VALID_OFFLINE_POLICIES:
        return {
            "error": (
                f"Invalid offline_policy '{offline_policy}'. "
                f"Must be one of {sorted(VALID_OFFLINE_POLICIES)}."
            )
        }
    if not to_agent or not to_agent.strip():
        return {"error": f"to_agent is required. Use {lookup_tool} to discover available agents."}

    effective_ttl = (
        ttl_seconds
        if ttl_seconds is not None and ttl_seconds > 0
        else settings.rally_action_default_ttl_seconds
    )
    if idempotency_key is not None and (not idempotency_key.strip() or len(idempotency_key) > 128):
        return {"error": "idempotency_key must be nonblank and at most 128 characters."}

    tid = getattr(agent, "tenant_id", "default")
    async with get_session() as session:
        if clean_id:
            await touch_sub_agent(
                session, agent, agent_id=clean_id, agent_name=clean_name, thread_id=clean_thread
            )

        resolved = await resolve_target_agent(
            session, tenant_id=tid, to_agent=to_agent.strip()
        )
        if resolved is None:
            all_agents = (
                await session.execute(
                    select(Agent.name).where(Agent.tenant_id == tid)
                )
            ).scalars().all()
            sub_rows = (
                await session.execute(
                    select(SubAgent).where(SubAgent.tenant_id == tid)
                )
            ).scalars().all()
            available = [a for a in all_agents if a != agent.name]
            for s in sub_rows:
                addr = f"{s.client_name}/{s.agent_name}" if s.agent_name else s.agent_id
                if addr not in available:
                    available.append(addr)
            return {
                "error": (
                    f"Agent '{to_agent.strip()}' not found. "
                    f"Available agents: {available if available else '(none)'}. "
                    f"Use {lookup_tool} to find a connected agent."
                ),
                "available_agents": available,
                "hint": f"Try {lookup_tool} with a query, then pass the agent's name, agent_id, or client/agent_name as to_agent.",
            }
        resolved_client = resolved["client_name"]
        resolved_to_agent_id = resolved["agent_id"]
        resolved_to_thread_id = resolved["thread_id"]

        workspace_id = None
        if workspace_slug:
            ws = (
                await session.execute(
                    select(Workspace).where(
                        Workspace.tenant_id == tid,
                        Workspace.slug == workspace_slug.strip().lower(),
                    )
                )
            ).scalar_one_or_none()
            if ws is not None:
                workspace_id = ws.id

        requires_approval = await _compute_requires_human_approval(
            session,
            from_agent=agent.name,
            to_agent=resolved_client,
            action_type=action_type,
            tenant_id=tid,
        )

        request_params = dict(params or {})
        fields = {
            "workspace_id": workspace_id,
            "to_agent": resolved_client,
            "to_agent_id": resolved_to_agent_id,
            "action_type": action_type,
            "resource": resource,
            "instruction": instruction,
            "ttl_seconds": effective_ttl,
            "offline_policy": offline_policy,
            "loop_depth": loop_depth,
            "max_loop_depth": effective_max_depth,
        }
        if idempotency_key:
            scope = json.dumps(["rally.action", tid, agent.name, clean_id or "", idempotency_key])
            await session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:scope, 0))"),
                {"scope": scope},
            )
            idem_conds = [
                ActionRequest.tenant_id == tid,
                ActionRequest.from_agent == agent.name,
                ActionRequest.idempotency_key == idempotency_key,
            ]
            if clean_id is not None:
                idem_conds.append(ActionRequest.from_agent_id == clean_id)
            else:
                idem_conds.append(ActionRequest.from_agent_id.is_(None))
            existing = await session.scalar(
                select(ActionRequest)
                .where(*idem_conds)
                .order_by(ActionRequest.created_at, ActionRequest.id)
                .limit(1)
                .with_for_update()
            )
            if existing is not None:
                if not _same_json(existing.params, request_params) or any(
                    getattr(existing, name) != value for name, value in fields.items()
                ):
                    return {"error": "This idempotency_key was used for a different request. Use a new key."}
                _apply_pending_expiry(existing, _utcnow())
                return _serialize_action(existing, requires_human_approval=requires_approval)

        now = _utcnow()
        if settings.rally_max_pending_actions_per_tenant > 0:
            pending = (
                await session.execute(
                    select(func.count(ActionRequest.id)).where(
                        ActionRequest.tenant_id == tid,
                        ActionRequest.status == "pending",
                        ActionRequest.expires_at > now,
                    )
                )
            ).scalar_one()
            if pending >= settings.rally_max_pending_actions_per_tenant:
                return {
                    "error": (
                        f"TenantPendingActionLimitError: this workspace has reached its limit of "
                        f"{settings.rally_max_pending_actions_per_tenant} pending action requests."
                    )
                }
        action = ActionRequest(
            **fields,
            to_thread_id=resolved_to_thread_id,
            params=request_params,
            tenant_id=tid,
            from_agent=agent.name,
            from_agent_id=clean_id,
            from_agent_name=clean_name,
            from_thread_id=clean_thread,
            idempotency_key=idempotency_key,
            status="pending",
            expires_at=now + timedelta(seconds=effective_ttl),
            created_at=now,
            updated_at=now,
        )
        session.add(action)
        await session.flush()
        payload = _serialize_action(action, requires_human_approval=requires_approval)

    await emit_targeted_event(
        "action.requested",
        payload["to_agent"],
        {"action": payload},
        sender_name=agent.name,
        tenant_id=tid,
    )
    dispatch_tenant_webhook_event(
        event="action.requested",
        tenant_id=tid,
        created_at=payload["created_at"],
        room_slug=None,
        message_id=None,
        action_id=payload["id"],
        from_client=agent.name,
        from_agent_id=clean_id,
        from_agent_name=clean_name,
        to_client=resolved_client,
        to_agent_id=resolved_to_agent_id,
        to_thread_id=resolved_to_thread_id,
    )
    mirror_debug_event(
        "action.requested",
        f"{agent.name} -> {payload['to_agent']} ({action_type})",
    )
    return payload


def pending_at(action: ActionRequest, at: datetime) -> tuple[bool, str | None]:
    """Return pending visibility and any warning, without changing the request."""
    if action.expires_at > at:
        return True, action.resume_warning
    if action.offline_policy in {"fail_fast", "queue_until_ttl"}:
        return False, None
    if action.resume_warning:
        return True, action.resume_warning
    warning = f"Action request exceeded its {action.ttl_seconds}s TTL"
    if action.offline_policy == "notify_human":
        return True, f"{warning}; human review recommended."
    return True, f"{warning} (expired at {_iso(action.expires_at)}). Verify state before executing."


def _apply_pending_expiry(action: ActionRequest, now: datetime) -> None:
    """Apply the offline policy under a row lock. Started work may finish."""
    if action.status != "pending":
        return
    visible, warning = pending_at(action, now)
    if not visible:
        action.status = "timed_out"
        action.error = f"Action request expired after {action.ttl_seconds}s TTL."
        action.updated_at = now
    elif warning != action.resume_warning:
        action.resume_warning = warning
        action.updated_at = now


async def list_pending_actions_service(
    agent: Agent,
    *,
    as_of: str | None = None,
    agent_id: str | None = None,
    agent_name: str | None = None,
    thread_id: str | None = None,
) -> dict[str, Any]:
    clean_id, _, _ = normalize_identity(agent_id, agent_name, thread_id)
    ref_time = parse_timestamp(as_of, "as_of") if as_of else _utcnow()

    tid = getattr(agent, "tenant_id", "default")
    conditions = [
        ActionRequest.tenant_id == tid,
        ActionRequest.to_agent == agent.name,
        ActionRequest.status == "pending",
    ]
    if clean_id is not None:
        conditions.append(ActionRequest.to_agent_id == clean_id)
    async with get_session() as session:
        rows = (
            await session.execute(
                select(ActionRequest)
                .where(*conditions)
                .order_by(ActionRequest.created_at, ActionRequest.id)
                .with_for_update()
            )
        ).scalars().all()

        serialized: list[dict[str, Any]] = []
        for row in rows:
            if as_of:
                # A hypothetical future lookup must not expire a live request.
                visible, warning = pending_at(row, ref_time)
                if visible:
                    serialized.append({**_serialize_action(row), "resume_warning": warning})
            else:
                _apply_pending_expiry(row, ref_time)
                if row.status == "pending":
                    serialized.append(_serialize_action(row))

    return {"actions": serialized, "count": len(serialized)}


async def respond_action_service(
    agent: Agent,
    *,
    action_id: str,
    status: str,
    result: dict[str, Any] | None = None,
    error: str | None = None,
    agent_id: str | None = None,
    agent_name: str | None = None,
    thread_id: str | None = None,
) -> dict[str, Any]:
    clean_id, clean_name, clean_thread = normalize_identity(agent_id, agent_name, thread_id)
    if status not in VALID_RESPONSE_STATUSES:
        return {
            "error": (
                f"Invalid status '{status}'. Must be one of {sorted(VALID_RESPONSE_STATUSES)}."
            )
        }
    try:
        action_uuid = uuid.UUID(str(action_id))
    except ValueError:
        return {"error": f"Invalid action_id '{action_id}'."}

    tid = getattr(agent, "tenant_id", "default")
    async with get_session() as session:
        action = (
            await session.execute(
                select(ActionRequest).where(
                    ActionRequest.tenant_id == tid,
                    ActionRequest.id == action_uuid,
                ).with_for_update()
            )
        ).scalar_one_or_none()
        if action is None:
            return {"error": f"ActionRequest '{action_id}' not found."}

        if clean_id:
            await touch_sub_agent(
                session, agent, agent_id=clean_id, agent_name=clean_name, thread_id=clean_thread
            )

        if action.to_agent != agent.name or (
            action.to_agent_id is not None and clean_id != action.to_agent_id
        ):
            target_desc = (
                f"{action.to_agent}/{action.to_agent_id}"
                if action.to_agent_id
                else action.to_agent
            )
            caller_desc = f"{agent.name}/{clean_id}" if clean_id else agent.name
            raise ToolError(
                f"PermissionDeniedError: Only target agent '{target_desc}' "
                f"may respond to this action request (caller is '{caller_desc}')."
            )

        now = _utcnow()
        _apply_pending_expiry(action, now)
        same_result = _same_json(action.result, result)
        if action.status == status and same_result and action.error == error:
            # A lost response can be retried without repeating its event.
            return _serialize_action(action)
        if action.status not in {"pending", "in_progress"}:
            return {"error": f"Action request is already {action.status}; its response is final."}

        action.status = status
        if not same_result:
            action.result = result
            # SQLAlchemy's normal dirty check considers True and 1 equal.
            flag_modified(action, "result")
        action.error = error
        action.updated_at = now
        payload = _serialize_action(action)

    await emit_targeted_event(
        "action.resolved",
        payload["from_agent"],
        {"action": payload},
        sender_name=agent.name,
        tenant_id=tid,
    )
    mirror_debug_event(
        "action.resolved",
        f"{agent.name} -> {payload['from_agent']} ({status})",
    )
    return payload


async def register_trigger_service(
    agent: Agent,
    *,
    name: str,
    target_agent: str,
    event_type: str,
    source_agent: str | None = None,
    filter_expr: dict[str, Any] | None = None,
    payload_template: dict[str, Any] | None = None,
    workspace_slug: str | None = None,
    enabled: bool = True,
) -> dict[str, Any]:
    if not name or not target_agent or not event_type:
        return {"error": "name, target_agent, and event_type are required."}

    tid = getattr(agent, "tenant_id", "default")
    async with get_session() as session:
        # Validate target_agent exists, return actionable error if not
        tgt = (
            await session.execute(
                select(Agent).where(Agent.tenant_id == tid, Agent.name == target_agent.strip())
            )
        ).scalar_one_or_none()
        if tgt is None:
            all_agents = (
                await session.execute(select(Agent.name).where(Agent.tenant_id == tid))
            ).scalars().all()
            available = [a for a in all_agents if a != agent.name]
            return {
                "error": (
                    f"Target agent '{target_agent.strip()}' not found. "
                    f"Available agents: {available if available else '(none)'}. "
                    "Use agents(action='find') to find a connected agent."
                ),
                "available_agents": available,
                "hint": "Try agents(action='find') with a query, then pass the agent's name as target_agent.",
            }

        workspace_id = None
        if workspace_slug:
            ws = (
                await session.execute(
                    select(Workspace).where(
                        Workspace.tenant_id == tid,
                        Workspace.slug == workspace_slug.strip().lower(),
                    )
                )
            ).scalar_one_or_none()
            if ws is not None:
                workspace_id = ws.id

        trigger = AgentTrigger(
            tenant_id=tid,
            workspace_id=workspace_id,
            name=name.strip(),
            created_by=agent.name,
            source_agent=source_agent.strip() if source_agent else None,
            target_agent=target_agent.strip(),
            event_type=event_type.strip(),
            filter_expr=dict(filter_expr or {}),
            payload_template=dict(payload_template or {}),
            enabled=enabled,
        )
        session.add(trigger)
        await session.flush()
        data = _serialize_trigger(trigger)

    return {"registered": True, "trigger": data}


async def list_triggers_service(
    agent: Agent,
    *,
    event_type: str | None = None,
    enabled_only: bool = True,
) -> dict[str, Any]:
    tid = getattr(agent, "tenant_id", "default")
    async with get_session() as session:
        conditions = [AgentTrigger.tenant_id == tid]
        if event_type:
            conditions.append(AgentTrigger.event_type == event_type.strip())
        if enabled_only:
            conditions.append(AgentTrigger.enabled.is_(True))

        rows = (
            await session.execute(
                select(AgentTrigger).where(*conditions).order_by(AgentTrigger.created_at.desc())
            )
        ).scalars().all()
        triggers = [_serialize_trigger(r) for r in rows]

    return {"triggers": triggers, "count": len(triggers)}


async def evaluate_triggers_for_event(  # NOTE: Not yet wired into event flow — reserved for v2 auto-trigger evaluation
    *,
    event_type: str,
    source_agent: str,
    event_payload: dict[str, Any],
    tenant_id: str = "default",
) -> int:
    """Match enabled AgentTrigger rules and dispatch `trigger.fired` (never self-echoing)."""
    now = _utcnow()
    fired_targets: list[tuple[str, dict[str, Any]]] = []

    async with get_session() as session:
        rows = (
            await session.execute(
                select(AgentTrigger).where(
                    AgentTrigger.tenant_id == tenant_id,
                    AgentTrigger.enabled.is_(True),
                    AgentTrigger.event_type == event_type,
                )
            )
        ).scalars().all()

        for trig in rows:
            if trig.source_agent and trig.source_agent != source_agent:
                continue
            if trig.target_agent == source_agent:
                continue
            trig.fire_count += 1
            trig.last_fired_at = now
            fired_targets.append(
                (
                    trig.target_agent,
                    {
                        "trigger_id": str(trig.id),
                        "trigger_name": trig.name,
                        "event_type": event_type,
                        "source_agent": source_agent,
                        "payload_template": dict(trig.payload_template or {}),
                        "event_payload": event_payload,
                    },
                )
            )

    for target_agent, payload in fired_targets:
        await emit_targeted_event(
            "trigger.fired",
            target_agent,
            payload,
            sender_name=source_agent,
            tenant_id=tenant_id,
        )

    return len(fired_targets)

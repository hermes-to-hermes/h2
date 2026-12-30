"""Gateway-side internal bridge for H2 M0.

This is the only module that imports private Hermes internals. It isolates the
compatibility surface so a future public plugin API can replace it without
touching the CLI, IPC server, or manifest.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import json
import logging
import time
import uuid
from pathlib import Path

from agent.turn_author import bot_author_id, local_origin, parse_turn_author
from gateway.config import Platform
from gateway.platforms.event import MessageEvent, MessageType
from gateway.session_authorities import (
    admission_owner,
    all_authorities,
    served_profile_name,
)
from gateway.session_persistence import authority_persistence
from persistence.core.errors import AuthorityRefusal

logger = logging.getLogger("h2")

H2_PRODUCER = "h2"
_TERMINAL_STATUSES = frozenset({"done", "failed", "cancelled", "unknown"})


def get_runner():
    """The live GatewayRunner, or None outside a gateway process."""
    import sys

    for name in ("gateway.run", "__main__"):
        mod = sys.modules.get(name)
        ref = getattr(mod, "_gateway_runner_ref", None)
        if not callable(ref):
            continue
        try:
            runner = ref()
        except Exception:  # noqa: BLE001
            continue
        if runner is not None:
            return runner
    return None


def _authority_for_session(runner, session_id: str):
    for authority in all_authorities(runner):
        if session_id in getattr(authority, "sessions", {}):
            return authority
        try:
            row = authority_persistence(authority).sessions.get(session_id)
        except Exception:  # noqa: BLE001 - a foreign/closed store is simply not the owner
            row = None
        if row is not None:
            return authority
    raise AuthorityRefusal("not_found", field="session_id", detail="no served session with that id")


def _resolve_local_target(authority, session_id: str):
    """``(session_id, live, entry, adapter)`` for a local session, restoring cold sessions."""
    runner = authority.runner
    sid = admission_owner(authority, session_id) or session_id
    if sid not in authority.sessions:
        from gateway.session_local_recovery import restore_local_session

        try:
            restore_local_session(authority, sid)
        except AuthorityRefusal:
            raise
        except (KeyError, TypeError, ValueError) as exc:
            raise AuthorityRefusal(
                "not_found", field="session_id", detail="no bound local session receipt"
            ) from exc
    live = authority.sessions.get(sid)
    if live is None or live.source is None:
        raise AuthorityRefusal("not_found", field="session_id", detail="session has no live source")
    source = live.source
    if source.platform != Platform.LOCAL:
        raise AuthorityRefusal(
            "permission_denied", field="session_id", detail="M0 targets local sessions only"
        )
    adapter = runner._adapter_for_source(source)
    if adapter is None:
        raise AuthorityRefusal(
            "runtime_draining", field="session_id", detail="no adapter for the target session"
        )
    entry = runner.session_store.lookup_by_session_key(live.route)
    if entry is None:
        raise AuthorityRefusal(
            "admission_conflict", field="session_id", detail="session route has no entry"
        )
    return sid, live, entry, adapter


def _message_identity(sender_id: str, message_id: str) -> str:
    return json.dumps([H2_PRODUCER, sender_id, message_id], separators=(",", ":"))


async def deliver_to_session(
    runner,
    session_id: str,
    body: str,
    *,
    sender_name: str | None = None,
    sender_id: str | None = None,
    message_id: str | None = None,
    thread_id: str | None = None,
    reply_to: str | None = None,
    delivery: str = "queue",
    kind: str = "request",
) -> dict:
    """Admit one attributed H2 message into an existing local session's FIFO."""
    if not isinstance(session_id, str) or not session_id.strip():
        raise AuthorityRefusal("invalid_params", field="session_id")
    if not isinstance(body, str) or not body.strip():
        raise AuthorityRefusal("invalid_params", field="body")
    session_id = session_id.strip()
    authority = _authority_for_session(runner, session_id)

    scope = contextlib.nullcontext()
    if getattr(getattr(runner, "config", None), "multiplex_profiles", False) is True:
        from gateway.run import _async_profile_runtime_scope

        scope = _async_profile_runtime_scope(Path(authority.profile_id))

    async with scope:
        target_id, live, entry, adapter = _resolve_local_target(authority, session_id)
        profile_name = served_profile_name(authority.profile_id)
        origin = local_origin()
        sender_id = sender_id or bot_author_id(profile_name, origin)
        sender_name = sender_name or (f"{profile_name}@{origin}" if origin else profile_name)
        author = parse_turn_author({"id": sender_id, "name": sender_name, "is_bot": True})
        if author is None:
            raise AuthorityRefusal("invalid_params", field="sender")
        message_id = message_id or f"h2-{uuid.uuid4().hex}"
        identity = _message_identity(sender_id, message_id)
        refs = [f"msg={message_id}"]
        if thread_id:
            refs.append(f"thread={thread_id}")
        if reply_to:
            refs.append(f"reply_to={reply_to}")
        if kind == "request":
            guidance = (
                f"\n\nThis is an H2 request from {sender_name}. Your final response to this turn will be "
                "delivered back to the sender automatically — do not call h2_send just to reply."
            )
        elif kind == "notify":
            guidance = f"\n\nThis is an H2 notification from {sender_name}; no reply is expected."
        else:
            guidance = ""
        text = f"Message from 🤖 {sender_name} ({sender_id}) via H2 [{', '.join(refs)}]:\n\n{body}{guidance}"
        delivery = str(delivery or "queue").strip().lower()
        if delivery not in ("queue", "steer", "interrupt"):
            raise AuthorityRefusal("invalid_params", field="delivery", detail="queue, steer or interrupt")
        if delivery in ("steer", "interrupt"):
            from gateway.session_contract import SessionRef
            from gateway.session_authority import admission_row

            ref = SessionRef(authority.profile_id, target_id)
            handle = authority._handle(ref)
            if handle.execution_state == "running":
                generation = handle.execution_generation
                actor = _owner_actor(authority)
                if delivery == "steer":
                    authority.authorize(actor, ref, "session:control")

                    def apply():
                        agent, latched = authority.steer_agent(ref, generation, text)
                        if latched:
                            return {"status": "queued", "latched": True}
                        if agent is None:
                            return {"status": "rejected"}
                        method = getattr(agent, "steer", None)
                        if not callable(method):
                            raise AuthorityRefusal("execution_not_ready")
                        from agent.interrupt_control import InterruptControlMixin

                        named = {"submission": uuid.uuid4().hex} if isinstance(agent, InterruptControlMixin) else {}
                        accepted = method(text, **named)
                        return {"status": "queued" if accepted else "rejected", "submission_id": named.get("submission")}

                    result = await authority.with_running_generation_async(target_id, generation, apply)
                    if result.get("status") == "queued":
                        running_admission = _running_admission_id(authority, target_id, generation)
                        if running_admission:
                            logger.info(
                                "H2 message steered into running turn: message_id=%s admission_id=%s session_id=%s",
                                message_id, running_admission, target_id,
                            )
                            return {
                                "message_id": message_id,
                                "admission_id": running_admission,
                                "session_id": target_id,
                                "target_session_id": entry.session_id,
                                "sender_id": sender_id,
                                "sender_name": sender_name,
                                "status": "running",
                                "delivery": "steer",
                                "steered": True,
                            }
                elif delivery == "interrupt":
                    authority.authorize(actor, ref, "session:control")
                    try:
                        await authority.interrupt(actor, ref, generation)
                    except AuthorityRefusal as exc:
                        if exc.reason != "stale_generation":
                            raise
        event = MessageEvent(
            text=text,
            message_type=MessageType.TEXT,
            source=live.source,
            internal=True,
            allow_gateway_control=False,
            message_id=identity,
            metadata={
                "gateway_session_key": live.route,
                "gateway_session_id": entry.session_id,
                "turn_author": author,
            },
        )
        receipt = await authority.admit_automation(adapter, event, identity)
        admission_id = getattr(receipt, "admission_id", None)
        if not admission_id and isinstance(receipt, dict):
            admission_id = receipt.get("admission_id")
        if not admission_id:
            raise AuthorityRefusal(
                "storage_unavailable", field="admission_id", detail="admission returned no id"
            )
        status = getattr(receipt, "status", None)
        if status is None and isinstance(receipt, dict):
            status = receipt.get("status")
        logger.info(
            "H2 message admitted: message_id=%s admission_id=%s session_id=%s",
            message_id,
            admission_id,
            target_id,
        )
        return {
            "message_id": message_id,
            "admission_id": admission_id,
            "session_id": target_id,
            "target_session_id": entry.session_id,
            "sender_id": sender_id,
            "sender_name": sender_name,
            "status": _normalize_receipt_status(status),
            "delivery": delivery,
            "steered": False,
        }


def _running_admission_id(authority, session_id: str, generation) -> str | None:
    """The admission id of the turn currently running as *generation* in *session_id*."""
    from gateway.session_authority import admission_row

    live = getattr(authority, "sessions", {}).get(session_id)
    if live is not None:
        try:
            with live.event_stream.lock:
                current = dict(getattr(live.event_stream, "execution", {}) or {})
            admission_id = current.get("admission_id")
            if admission_id and (
                generation is None or current.get("execution_generation") in (None, generation)
            ):
                return str(admission_id)
        except Exception:  # noqa: BLE001
            pass
    try:
        rows = authority_persistence(authority).admissions.list(session_id=session_id, pending_only=False)
    except Exception:  # noqa: BLE001
        return None
    found = None
    for record in rows:
        row = admission_row(record)
        if row.get("status") == "started" and (generation is None or row.get("generation") == generation):
            if found is None or (row.get("seq") or 0) > (found.get("seq") or 0):
                found = row
    return found.get("admission_id") if found is not None else None


def _normalize_receipt_status(status) -> str:
    return {
        "queued": "queued",
        "started": "running",
        "terminal": "settling",
        "unknown": "unknown",
    }.get(str(status or ""), str(status or "unknown"))


def _find_admission(runner, admission_id: str, session_id: str | None = None):
    authorities = []
    if session_id:
        try:
            authorities.append(_authority_for_session(runner, session_id))
        except AuthorityRefusal:
            pass
    for authority in (*authorities, *[a for a in all_authorities(runner) if a not in authorities]):
        try:
            row = authority_persistence(authority).admissions.get(admission_id=admission_id)
        except Exception:  # noqa: BLE001
            row = None
        if row is not None:
            return authority, row
    raise AuthorityRefusal("not_found", field="admission_id")


def _status_of(row: dict) -> str:
    raw = row.get("status")
    if raw in ("queued", "started", "unknown"):
        return {"queued": "queued", "started": "running", "unknown": "unknown"}[raw]
    if raw == "terminal":
        outcome = row.get("outcome")
        if outcome == "completed":
            return "done"
        if outcome in ("cancelled", "interrupted"):
            return "cancelled"
        return "failed"
    return str(raw or "unknown")


def read_admission(runner, admission_id: str, *, session_id: str | None = None) -> dict:
    from gateway.session_authority import admission_row
    from gateway.session_results import admission_result

    authority, row = _find_admission(runner, admission_id, session_id)
    row = admission_row(row)
    status = _status_of(row)
    out = {
        "admission_id": admission_id,
        "session_id": row.get("target_session_id") or "",
        "status": status,
        "outcome": row.get("outcome"),
        "reply": "",
        "error": None,
    }
    if status in _TERMINAL_STATUSES or row.get("status") == "terminal":
        saved = admission_result(authority_persistence(authority), admission_id)
        inner = saved.get("result") if isinstance(saved, dict) else None
        if isinstance(inner, dict):
            out["reply"] = inner.get("final_response") or ""
            out["error"] = inner.get("error")
    return out


async def wait_for_admission(
    runner,
    admission_id: str,
    *,
    timeout: float = 120.0,
    session_id: str | None = None,
    poll: float = 0.25,
) -> dict:
    deadline = time.monotonic() + max(0.0, float(timeout))
    last = None
    while True:
        last = read_admission(runner, admission_id, session_id=session_id)
        if last["status"] in _TERMINAL_STATUSES or last.get("outcome") == "completed":
            return last
        if time.monotonic() >= deadline:
            return last
        await asyncio.sleep(poll)


def _run_on_loop(runner, coro, timeout: float):
    loop = getattr(runner, "_gateway_loop", None)
    if loop is None or loop.is_closed() or not getattr(runner, "_running", False):
        coro.close()
        raise RuntimeError("Hermes gateway is not running or has no event loop")
    future = asyncio.run_coroutine_threadsafe(coro, loop)
    try:
        return future.result(timeout=timeout)
    except concurrent.futures.TimeoutError:
        future.cancel()
        raise TimeoutError("H2 request timed out waiting for the gateway") from None


def _error(exc: Exception) -> dict:
    if isinstance(exc, AuthorityRefusal):
        return {
            "error": "refused",
            "reason": exc.reason,
            "field": exc.field,
            "detail": exc.detail,
        }
    logger.exception("H2 request failed")
    return {"error": type(exc).__name__, "detail": str(exc)[:300]}


def handle_request(request: dict, *, ctx=None) -> dict:
    """Execute one IPC request in the gateway process (thread-safe)."""
    runner = get_runner()
    if runner is None:
        return {"ok": False, "error": "gateway_unavailable", "detail": "no live gateway runner"}
    op = request.get("op")
    params = request.get("params") or {}
    if not isinstance(params, dict):
        return {"ok": False, "error": "invalid_params"}
    try:
        service_ops = {
            "handle_send": lambda: _service_call("handle_send", params, {"session_id": params.get("calling_session") or "cli"}),
            "handle_status": lambda: _service_call("handle_status", params, {}),
            "handle_await": lambda: _service_call("handle_await", params, {}),
            "handle_await_many": lambda: _service_call("handle_await_many", params, {}),
            "handle_cancel": lambda: _service_call("handle_cancel", params, {}),
            "handle_read": lambda: _service_call("handle_read", params, {}),
            "handle_thread": lambda: _service_call("handle_thread", params, {}),
            "handle_list": lambda: _service_call("handle_list", params, {}, sessions=getattr(ctx, "sessions", None)),
        }
        if op in service_ops:
            try:
                return {"ok": True, "result": service_ops[op]()}
            except Exception as exc:  # noqa: BLE001
                return {"ok": False, **_error(exc)}
        if op == "send":
            timeout = min(30.0, float(params.get("timeout") or 10.0))
            result = _run_on_loop(
                runner,
                deliver_to_session(
                    runner,
                    params.get("session_id"),
                    params.get("message"),
                    sender_name=params.get("sender_name") or None,
                    sender_id=params.get("sender_id") or None,
                    message_id=params.get("message_id") or None,
                    delivery=params.get("delivery") or "queue",
                ),
                timeout,
            )
            return {"ok": True, "result": result}
        if op == "status":
            result = read_admission(
                runner,
                str(params.get("admission_id") or ""),
                session_id=params.get("session_id") or None,
            )
            return {"ok": True, "result": result}
        if op == "wait":
            timeout = max(0.0, min(600.0, float(params.get("timeout") or 120.0)))
            coro = wait_for_admission(
                runner,
                str(params.get("admission_id") or ""),
                timeout=timeout,
                session_id=params.get("session_id") or None,
            )
            result = _run_on_loop(runner, coro, timeout + 10.0)
            return {"ok": True, "result": result}
        if op == "open":
            result = _service_call(
                "handle_open",
                {k: v for k, v in params.items() if k in ("title", "agent", "host")},
                {},
            )
            return {"ok": True, "result": result}
        return {"ok": False, "error": "unknown_op", "detail": str(op)}
    except Exception as exc:  # noqa: BLE001 - IPC boundary reports errors as data
        return {"ok": False, **_error(exc)}


# ── M1: session creation, cancellation, ambient context ─────────────────────

def _owner_actor(authority):
    from gateway.owner_identity import host_owner_subject
    from gateway.session_contract import SessionActor

    return SessionActor(
        host_owner_subject(),
        authority.profile_id,
        frozenset({"session:create", "session:read", "session:submit", "session:control"}),
        "h2-plugin",
    )


def _pick_authority(runner, agent: str | None = None):
    from gateway.session_authorities import active_authority, serving_authorities

    authorities = list(serving_authorities(runner))
    if agent:
        matches = [a for a in authorities if served_profile_name(a.profile_id) == agent]
        if not matches:
            raise AuthorityRefusal("not_found", field="agent", detail="no served agent/profile with that name")
        return matches[0]
    active = active_authority(runner)
    if active is not None and active in authorities:
        return active
    if not authorities:
        raise AuthorityRefusal("runtime_draining", detail="no served profile authority")
    return authorities[0]


async def create_local_session(runner, *, title: str | None = None, agent: str | None = None) -> dict:
    """Mint a normal local gateway session (visible in Desktop/mobile session lists)."""
    import asyncio
    from functools import partial

    from gateway.session_local import commit_local_session, stage_local_session
    from gateway.session_local_recovery import restore_local_session
    from gateway.session_local_title import title_new_session, validate_title
    from gateway.session_runtime_workers import tracked_write

    authority = _pick_authority(runner, agent)
    scope = contextlib.nullcontext()
    if getattr(getattr(runner, "config", None), "multiplex_profiles", False) is True:
        from gateway.run import _async_profile_runtime_scope

        scope = _async_profile_runtime_scope(Path(authority.profile_id))
    async with scope:
        actor = _owner_actor(authority)
        store = authority_persistence(authority)
        lock = getattr(authority, "_titled_create_lock", None)
        if lock is None:
            lock = authority._titled_create_lock = asyncio.Lock()
        async with lock:
            request_id = f"h2-open-{uuid.uuid4().hex}"
            params = {
                "request_id": request_id,
                "source": "gui",
                "cwd": str(Path.home()),
                "follow_profile_config": True,
            }
            ref = stage_local_session(authority, actor, params)
            if isinstance(ref, dict):
                await tracked_write(
                    authority, partial(commit_local_session, store, epoch=authority.epoch, receipt=ref)
                )
                ref = restore_local_session(authority, ref["session_id"])
            base = validate_title(title) if title else "H2 session"
            chosen = base
            index = 2
            while store.sessions.get_by_title(chosen) is not None:
                chosen = f"{base} #{index}"
                index += 1
            await tracked_write(authority, partial(title_new_session, authority, ref, chosen))
            if ref.session_id not in authority.sessions:
                restore_local_session(authority, ref.session_id)
            row = store.sessions.get(ref.session_id)
        return {
            "session_id": ref.session_id,
            "title": chosen,
            "agent": served_profile_name(authority.profile_id),
            "host": local_origin() or "local",
            "source": "gui",
            "status": "created",
            "message_count": getattr(row, "message_count", None) if row is not None else None,
        }


async def cancel_admission(runner, admission_id: str, *, session_id: str | None = None, interrupt: bool = False) -> dict:
    """Cancel a queued admission, or interrupt the running turn when *interrupt* is true."""
    from gateway.session_authority import admission_row
    from gateway.session_contract import SessionRef

    authority, row = _find_admission(runner, admission_id, session_id)
    rowd = admission_row(row)
    status = _status_of(rowd)
    if status in _TERMINAL_STATUSES:
        return read_admission(runner, admission_id, session_id=session_id)
    ref = SessionRef(authority.profile_id, rowd.get("target_session_id") or "")
    actor = _owner_actor(authority)
    if rowd.get("status") == "queued":
        await authority.cancel_queued(actor, ref, admission_id)
    elif rowd.get("status") == "started":
        if not interrupt:
            raise AuthorityRefusal(
                "permission_denied", field="interrupt", detail="turn is running; pass interrupt=true to stop it"
            )
        generation = rowd.get("generation")
        if generation is None:
            generation = authority._handle(ref).execution_generation
        await authority.interrupt(actor, ref, generation)
    return read_admission(runner, admission_id, session_id=session_id)


async def wake_sender_session(runner, session_id: str, message_id: str, *, text: str,
                              display_text: str) -> dict:
    """Deliver an H2 completion notice as a background-result turn in the sender session."""
    authority = _authority_for_session(runner, session_id)
    from gateway.session_authorities import admission_owner
    from gateway.response_filters import INTERNAL_NOTIFICATION_DISPLAY_KIND

    sid = admission_owner(authority, session_id) or session_id
    try:
        from gateway.session_completion_notes import _closed_by_user

        if _closed_by_user(authority, sid):
            return {"outcome": "skipped", "reason": "sender_session_closed"}
    except Exception:  # noqa: BLE001 - policy probe is best effort
        pass
    scope = contextlib.nullcontext()
    if getattr(getattr(runner, "config", None), "multiplex_profiles", False) is True:
        from gateway.run import _async_profile_runtime_scope

        scope = _async_profile_runtime_scope(Path(authority.profile_id))
    async with scope:
        target_id, live, entry, adapter = _resolve_local_target(authority, sid)
        try:
            from gateway.session_completion_notes import _closed_by_user

            if _closed_by_user(authority, target_id):
                return {"outcome": "skipped", "reason": "sender_session_closed"}
        except Exception:  # noqa: BLE001
            pass
        profile = served_profile_name(authority.profile_id)
        origin = local_origin()
        author = parse_turn_author({
            "id": f"{bot_author_id(profile, origin)}/h2-notify",
            "name": f"H2 completion ({profile})",
            "is_bot": True,
        })
        identity = json.dumps(["h2-notify", message_id], separators=(",", ":"))
        event = MessageEvent(
            text=text,
            message_type=MessageType.TEXT,
            source=live.source,
            internal=True,
            allow_gateway_control=False,
            message_id=identity,
            metadata={
                "gateway_session_key": live.route,
                "gateway_session_id": entry.session_id,
                "turn_author": author,
                "notification_category": "result",
                "display_kind": INTERNAL_NOTIFICATION_DISPLAY_KIND,
                "display_text": display_text[:2000],
            },
        )
        receipt = await authority.admit_automation(adapter, event, identity)
        admission_id = getattr(receipt, "admission_id", None)
        if not admission_id and isinstance(receipt, dict):
            admission_id = receipt.get("admission_id")
        status = getattr(receipt, "status", None)
        if status is None and isinstance(receipt, dict):
            status = receipt.get("status")
        return {"outcome": "admitted", "admission_id": admission_id,
                "status": _normalize_receipt_status(status)}


def list_local_sessions(runner, *, limit: int = 20, offset: int = 0, include_preview: bool = True) -> list[dict]:
    """List sessions across every profile served by this gateway (host-wide multi-agent view)."""
    from pathlib import Path

    from gateway.session_authorities import serving_authorities
    from persistence.conversation.sessions import (
        INTERNAL_LISTING_SOURCES,
        SessionOrder,
        SessionQuery,
        SessionWindow,
    )
    from persistence_assembly import open_persistence_reader, profile_scope, store_exists

    query = SessionQuery(
        sources=None,
        exclude_sources=tuple(INTERNAL_LISTING_SOURCES),
        order=SessionOrder.LAST_ACTIVE,
        include_archived=False,
        include_hidden=False,
    )
    rows: list[dict] = []
    try:
        from hermes_cli.plugin_sdk.sessions import _listed

        viewer = _listed
    except Exception:  # noqa: BLE001
        viewer = None
    for authority in serving_authorities(runner):
        prof_dir = Path(authority.profile_id)
        try:
            scope = profile_scope(home=prof_dir)
            if not store_exists(scope):
                continue
            with open_persistence_reader(scope.profile_dir) as reader:
                entries = reader.sessions.list_sessions(
                    query, SessionWindow(max(limit + offset, 1), 0), compact_rows=True,
                    include_preview=include_preview,
                )
                for entry in entries:
                    if not reader.sessions.owns_session(entry.session.session_id):
                        continue
                    if viewer is not None:
                        row = viewer(reader, entry, include_preview)
                    else:
                        rec = entry.session
                        row = {
                            "session_id": str(rec.session_id), "source": rec.source, "title": rec.title,
                            "model": rec.model, "started_at": rec.started_at,
                            "last_active": entry.last_active,
                            "message_count": rec.message_count,
                            "preview": entry.preview if include_preview else None,
                        }
                    row["agent"] = served_profile_name(authority.profile_id)
                    rows.append(row)
        except Exception:  # noqa: BLE001 - one closed/unreadable profile store must not break the list
            continue
    rows.sort(key=lambda r: r.get("last_active") or 0, reverse=True)
    return rows[offset:offset + limit]


def local_agents(runner=None) -> list[str]:
    """Every profile name served by this gateway (host-wide pairing advertises them)."""
    runner = runner or get_runner()
    if runner is None:
        return ["default"]
    try:
        from gateway.session_authorities import serving_authorities

        names = sorted({
            served_profile_name(authority.profile_id)
            for authority in serving_authorities(runner)
        })
        return names or ["default"]
    except Exception:  # noqa: BLE001
        return ["default"]


def active_inbound_message_id(runner, session_id: str) -> str | None:
    """The H2 message id of the turn currently running in *session_id*, if any."""
    if not session_id:
        return None
    try:
        authority = _authority_for_session(runner, session_id)
    except AuthorityRefusal:
        return None
    from gateway.session_authority import admission_row
    from gateway.session_authorities import admission_owner

    sid = admission_owner(authority, session_id) or session_id
    try:
        rows = authority_persistence(authority).admissions.list(session_id=sid, pending_only=False)
    except Exception:  # noqa: BLE001
        return None
    best = None
    for record in rows:
        row = admission_row(record)
        if row.get("status") != "started" or not str(row.get("request_id") or "").startswith('["h2"'):
            continue
        if best is None or (row.get("seq") or 0) > (best.get("seq") or 0):
            best = row
    if best is None:
        return None
    try:
        parts = json.loads(best["request_id"])
    except ValueError:
        return None
    return parts[2] if isinstance(parts, list) and len(parts) >= 3 else None


def _service_call(name: str, args: dict, kwargs: dict, **extra):
    from . import service

    if name == "handle_send":
        clean = {k: v for k, v in (args or {}).items() if k not in ("calling_session", "session_id")}
        return service.handle_send(clean, kwargs)
    fn = getattr(service, name)
    return fn(args or {}, kwargs, **extra)


def profile_for_session(runner, session_id: str) -> str:
    try:
        authority = _authority_for_session(runner, session_id)
    except AuthorityRefusal:
        return "default"
    return served_profile_name(authority.profile_id)


def local_agent_name(runner) -> str:
    return served_profile_name(_pick_authority(runner).profile_id)


async def read_admission_async(runner, admission_id: str, *, session_id: str | None = None) -> dict:
    return read_admission(runner, admission_id, session_id=session_id)


async def active_inbound_message_id_async(runner, session_id: str) -> str | None:
    return active_inbound_message_id(runner, session_id)

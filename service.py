"""H2 M1 tool service: store-backed handles, bounded reads, session ops."""
from __future__ import annotations

import json
import logging
import threading
import time
import uuid
from pathlib import Path

from . import audit, gateway_bridge as bridge, pairing, remote
from .config import host_name as local_host_name, settings
from .store import READ_DEFAULT, READ_MAX, Store, db_path

logger = logging.getLogger("h2")

_STORES: dict[str, Store] = {}
_STORES_LOCK = threading.Lock()


def get_store() -> Store:
    path = str(db_path())
    with _STORES_LOCK:
        store = _STORES.get(path)
        if store is None:
            store = _STORES[path] = Store(Path(path))
        return store


def _run(runner, coro, timeout: float):
    return bridge._run_on_loop(runner, coro, timeout)


def _runner() -> object:
    runner = bridge.get_runner()
    if runner is None:
        raise RuntimeError("H2 tools need the live gateway process (no GatewayRunner here)")
    return runner


def _error(exc: Exception) -> dict:
    from persistence.core.errors import AuthorityRefusal

    if isinstance(exc, AuthorityRefusal):
        out = {"error": exc.reason, "reason": exc.reason}
        if exc.field:
            out["field"] = exc.field
        if exc.detail:
            out["detail"] = exc.detail
        return out
    return {"error": f"{type(exc).__name__}: {str(exc)[:300]}"}


def _tool(fn):
    def wrapped(args: dict, **kwargs):
        try:
            return json.dumps(fn(args or {}, kwargs or {}), ensure_ascii=False)
        except Exception as exc:  # noqa: BLE001 - plugin tool contract: never raise
            return json.dumps(_error(exc), ensure_ascii=False)

    wrapped.__name__ = getattr(fn, "__name__", "h2_tool")
    return wrapped


# ── handle status/refresh ────────────────────────────────────────────────────

def _refresh_row(store: Store, runner, row: dict | None) -> dict | None:
    if row is None:
        return row
    if row.get("is_group"):
        children = store.group_children(row["id"])
        refreshed = []
        for child in children:
            try:
                refreshed.append(_refresh_row(store, runner, child) or child)
            except Exception:  # noqa: BLE001
                refreshed.append(store.get_message(child["id"]) or child)
        status, outcome = _group_status(refreshed)
        if row.get("status") != status or row.get("outcome") != outcome:
            store.update_status(row["id"], status=status, outcome=outcome,
                                error="" if status in ("done",) else (row.get("error") or ""))
        return store.get_message(row["id"]) or row
    if row.get("kind") == "reply" and not row.get("target_host") and not row.get("target_admission_id"):
        return row
    if row.get("target_host"):
        return remote.status_remote(store, row)
    if not row.get("target_admission_id"):
        return row
    admission_id = row["target_admission_id"]
    session_id = row.get("target_session_id")
    res = _run(
        runner,
        bridge.read_admission_async(runner, admission_id, session_id=session_id),
        15.0,
    )
    status = res.get("status") or "unknown"
    if status == "done":
        reply_body = res.get("reply") or ""
        if row.get("kind") == "request" and reply_body and not row.get("reply_message_id"):
            reply = store.record_reply(
                parent_id=row["id"],
                body=reply_body,
                sender_host=local_host_name(),
                sender_agent=bridge.profile_for_session(runner, session_id or ""),
                sender_session=session_id or "",
            )
            if reply is not None:
                append_thread_row(store, store.get_message(reply["id"]) or reply)
        else:
            store.update_status(row["id"], status="done", outcome="completed", error="")
    elif status in ("failed", "cancelled", "unknown"):
        store.update_status(
            row["id"],
            status=status,
            outcome=res.get("outcome") or status,
            error=res.get("error") or "",
        )
    else:
        store.update_status(row["id"], status=status)
    return store.get_message(row["id"])


def _summary(store: Store, row: dict) -> dict:
    out = store.public_row(row)
    out["handle"] = row["id"]
    notes = store.list_notifications(message_id=row["id"])
    if notes:
        note = notes[-1]
        out["notification"] = {"state": note.get("state"), "attempts": note.get("attempts")}
    if row.get("reply_message_id"):
        reply = store.get_message(row["reply_message_id"])
        if reply is not None:
            out["reply"] = {
                "message_id": reply["id"],
                "preview": reply["preview"],
                "chars": reply["body_len"],
            }
    return out


def _handle_arg(args: dict) -> str:
    handle = args.get("handle") or args.get("message_id") or args.get("id")
    if not isinstance(handle, str) or not handle.strip():
        raise ValueError("handle is required")
    return handle.strip()


# ── h2_send ──────────────────────────────────────────────────────────────────

def _new_message_id() -> str:
    return f"h2-{int(time.time() * 1000):012x}{uuid.uuid4().hex[:10]}"


def _trace_depth(row: dict | None) -> int:
    if row is None:
        return -1
    try:
        trace = json.loads(row.get("trace_json") or "{}")
    except ValueError:
        trace = {}
    return int(trace.get("depth") or 0)


def _thread_home_for(store: Store, parent: dict | None, thread_id: str | None) -> str:
    if parent is not None and parent.get("thread_home"):
        return str(parent["thread_home"])
    if thread_id:
        home = store.thread_home_local(thread_id)
        if home:
            return home
    return local_host_name()


def _check_thread_caps(store: Store, *, home: str, thread_id: str | None, reply_to: str | None) -> None:
    cfg = settings()
    max_depth = int(cfg.get("max_trace_depth") or 8)
    parent = store.get_message(reply_to) if reply_to else None
    if parent is not None:
        depth = _trace_depth(parent) + 1
        if depth > max_depth:
            raise ValueError(f"loop_guard_trace_depth: reply depth {depth} exceeds {max_depth}")
    if thread_id:
        max_turns = int(cfg.get("max_thread_turns") or 50)
        if home == local_host_name():
            summary = store.thread_log_summary(thread_id)
            turns = int(summary.get("turns_used") or 0)
        else:
            try:
                data = remote.thread_summary(store, home, thread_id)
                turns = int(data.get("turns_used") or 0)
            except Exception as exc:  # noqa: BLE001
                raise ValueError(f"thread_home_unreachable: {exc}") from None
        if turns >= max_turns:
            raise ValueError(f"loop_guard_thread_turns: thread {thread_id} already has {turns}/{max_turns} turns")


def _canonical_thread_parent(store: Store, row: dict) -> tuple[str | None, dict | None]:
    reply_to = row.get("reply_to")
    trace = None
    if reply_to:
        parent = store.get_message(reply_to)
        if parent is not None and parent.get("group_id") and not parent.get("is_group"):
            reply_to = parent["group_id"]
            try:
                parent_trace = json.loads(parent.get("trace_json") or "{}")
            except ValueError:
                parent_trace = {}
            trace = {
                "root": parent_trace.get("root") or reply_to,
                "via": list(parent_trace.get("via") or []) + [reply_to],
                "depth": 1,
            }
    return reply_to, trace


def append_thread_row(store: Store, row: dict, *, strict: bool = False) -> dict | None:
    """Append one logical message to its thread-home shared log (deduped by message id)."""
    if row.get("group_id") and not row.get("is_group"):
        return None  # fan-out delivery rows are represented by their group envelope
    thread_id = row.get("thread_id")
    if not thread_id:
        return None
    home = row.get("thread_home") or Thread_home_fallback(store, thread_id)
    reply_to, trace = _canonical_thread_parent(store, row)
    try:
        if home == local_host_name():
            return store.append_thread_message(
                thread_id, row, max_turns=int(settings().get("max_thread_turns") or 50),
                reply_to=reply_to, trace=trace,
            )
        return remote.thread_append(store, row, home, reply_to=reply_to, trace=trace)
    except Exception as exc:  # noqa: BLE001
        logger.warning("H2 thread append failed for %s: %s", row.get("id"), exc)
        if strict:
            raise
        return None


def Thread_home_fallback(store: Store, thread_id: str) -> str:
    return store.thread_home_local(thread_id) or local_host_name()


def _parse_targets(value) -> list[tuple[str | None, str]]:
    values = value if isinstance(value, list) else [value]
    if not values:
        raise ValueError("to is required: the target session address")
    out: list[tuple[str | None, str]] = []
    seen = set()
    for raw in values:
        if not isinstance(raw, str) or not raw.strip():
            raise ValueError("to must contain session address strings")
        host, session = remote.split_address(raw, local_host_name())
        if not session:
            raise ValueError("to is required: the target session address")
        key = (host, session)
        if key not in seen:
            seen.add(key)
            out.append(key)
    return out


def _one_target(value) -> tuple[str | None, str]:
    if isinstance(value, list):
        if len(value) != 1:
            raise ValueError("M1/M2 supports exactly one target per send")
        value = value[0]
    if not isinstance(value, str) or not value.strip():
        raise ValueError("to is required: the target session address")
    host, session = remote.split_address(value, local_host_name())
    if not session:
        raise ValueError("to is required: the target session address")
    return host, session


def _send_group(store: Store, runner, *, session_id: str, sender_host: str, sender_agent: str,
                targets: list[tuple[str | None, str]], body: str, kind: str, notify: bool,
                reply_to: str | None, thread_id: str | None, thread_home: str, refs: list[str],
                delivery: str, idempotency_key: str | None) -> dict:
    group_id = _new_message_id()
    addrs = [ts if th is None else f"{th}/{ts}" for th, ts in targets]
    group_row, created = store.create_message(
        sender_host=sender_host,
        sender_agent=sender_agent,
        sender_session=session_id,
        to_sessions=addrs,
        kind=kind,
        body=body,
        target_session_id=None,
        target_host=None,
        status="queued",
        notify=notify,
        reply_to=reply_to,
        thread_id=thread_id,
        thread_home=thread_home,
        is_group=True,
        refs=refs,
        idempotency_key=idempotency_key,
        message_id=group_id,
    )
    if not created:
        out = _summary(store, group_row)
        out["delivery"] = delivery
        out["deduped"] = True
        return out
    try:
        append_thread_row(store, group_row, strict=True)
    except Exception as exc:  # noqa: BLE001 - thread home rejected (cap/unreachable)
        store.update_status(group_id, status="failed", outcome="failed", error=str(exc)[:300])
        raise ValueError(str(exc)) from None
    try:
        trace = json.loads(group_row.get("trace_json") or "{}")
    except ValueError:
        trace = {}
    final_thread_home = group_row.get("thread_home") or thread_home
    for th, ts in targets:
        addr = ts if th is None else f"{th}/{ts}"
        child_id = _new_message_id()
        if th is None:
            try:
                receipt = _run(
                    runner,
                    bridge.deliver_to_session(
                        runner, ts, body, message_id=child_id,
                        thread_id=group_row["thread_id"], reply_to=group_id,
                        delivery=delivery, kind=kind,
                    ),
                    20.0,
                )
                status = receipt.get("status") or "queued"
                store.create_message(
                    sender_host=sender_host, sender_agent=sender_agent, sender_session=session_id,
                    to_sessions=[addr], kind=kind, body=body,
                    target_session_id=receipt.get("session_id") or ts, target_host=None,
                    target_admission_id=receipt.get("admission_id"), status=status,
                    notify=False, reply_to=group_id, thread_id=group_row["thread_id"],
                    thread_home=final_thread_home, group_id=group_id, refs=refs,
                    message_id=child_id, trace=trace,
                )
            except Exception as exc:  # noqa: BLE001 - record per-delivery failure
                store.create_message(
                    sender_host=sender_host, sender_agent=sender_agent, sender_session=session_id,
                    to_sessions=[addr], kind=kind, body=body, target_session_id=ts,
                    target_host=None, status="failed", outcome="failed", error=str(exc)[:300],
                    notify=False, reply_to=group_id, thread_id=group_row["thread_id"],
                    thread_home=final_thread_home, group_id=group_id, refs=refs,
                    message_id=child_id, trace=trace,
                )
        else:
            child, _ = store.create_message(
                sender_host=sender_host, sender_agent=sender_agent, sender_session=session_id,
                to_sessions=[addr], kind=kind, body=body, target_session_id=ts,
                target_host=th, status="queued", notify=False, reply_to=group_id,
                thread_id=group_row["thread_id"], thread_home=final_thread_home,
                group_id=group_id, refs=refs, message_id=child_id, trace=trace,
            )
            try:
                remote.send_remote(store, child)
            except Exception as exc:  # noqa: BLE001
                store.update_status(child_id, status="failed", outcome="failed", error=str(exc)[:300])
    refreshed = _refresh_row(store, runner, group_row) or store.get_message(group_id) or group_row
    out = _summary(store, refreshed)
    out["delivery"] = delivery
    return out


def handle_send(args: dict, kwargs: dict) -> dict:
    runner = _runner()
    store = get_store()
    session_id = str(kwargs.get("session_id") or kwargs.get("conversation_id") or "").strip()
    if not session_id:
        raise ValueError("h2_send needs the calling session id")
    targets = _parse_targets(args.get("to"))
    if len(targets) > int(settings().get("max_recipients") or 16):
        raise ValueError(f"too many recipients (max {settings().get('max_recipients') or 16})")
    for th, ts in targets:
        if th is None and ts == session_id:
            raise ValueError("refusing to send an H2 message to the calling session itself")
        if th is not None and store.peer_get(th) is None:
            raise ValueError(f"host {th!r} is not paired; pair it with h2_pair first")
    target_host, target = targets[0] if len(targets) == 1 else (None, None)
    body = args.get("body", args.get("message"))
    if not isinstance(body, str) or not body.strip():
        raise ValueError("body is required")
    if len(body) > 100_000:
        raise ValueError("body exceeds 100000 characters")
    kind = str(args.get("kind") or "request").strip().lower()
    if kind not in ("request", "notify", "reply"):
        raise ValueError("kind must be request, reply or notify")
    notify_raw = args.get("notify")
    if notify_raw is None:
        notify = kind != "notify"
    elif isinstance(notify_raw, bool):
        notify = notify_raw
    else:
        raise ValueError("notify must be a boolean")
    refs = args.get("refs") or []
    if isinstance(refs, str):
        refs = [refs]
    if not isinstance(refs, list) or any(not isinstance(r, str) for r in refs) or len(refs) > 20:
        raise ValueError("refs must be a list of up to 20 message ids")
    idempotency_key = args.get("idempotency_key")
    delivery = str(args.get("delivery") or "queue").strip().lower()
    if delivery not in ("queue", "steer", "interrupt"):
        raise ValueError("delivery must be queue, steer or interrupt")
    if idempotency_key is not None:
        idempotency_key = str(idempotency_key).strip()
        if not idempotency_key or len(idempotency_key) > 255:
            raise ValueError("idempotency_key must be 1-255 characters")
        existing = store.find_idempotent(session_id, idempotency_key)
        if existing is not None:
            out = _summary(store, existing)
            out["deduped"] = True
            return out

    reply_to = args.get("reply_to") or None
    thread_id = args.get("thread") or args.get("thread_id") or None
    if not reply_to or not thread_id:
        try:
            active_id = _run(runner, bridge.active_inbound_message_id_async(runner, session_id), 10.0)
        except Exception:  # noqa: BLE001
            active_id = None
        if active_id:
            active_row = store.get_message(active_id)
            if active_row is not None:
                thread_id = thread_id or active_row["thread_id"]
                reply_to = reply_to or active_row["id"]
    message_id = _new_message_id()
    sender_agent = bridge.profile_for_session(runner, session_id)
    sender_host = local_host_name()
    # Header needs the thread even before the row is written (reply inherits the parent thread).
    header_thread = thread_id
    parent = store.get_message(reply_to) if reply_to else None
    if header_thread is None and parent is not None:
        header_thread = parent["thread_id"]
    existing_thread = thread_id or (parent["thread_id"] if parent is not None else None)
    thread_home = _thread_home_for(store, parent, existing_thread)
    _check_thread_caps(store, home=thread_home, thread_id=existing_thread, reply_to=reply_to)
    if len(targets) > 1:
        return _send_group(
            store, runner, session_id=session_id, sender_host=sender_host, sender_agent=sender_agent,
            targets=targets, body=body, kind=kind, notify=notify, reply_to=reply_to,
            thread_id=thread_id, thread_home=thread_home, refs=refs, delivery=delivery,
            idempotency_key=idempotency_key,
        )
    if target_host is not None:
        row, created = store.create_message(
            sender_host=sender_host,
            sender_agent=sender_agent,
            sender_session=session_id,
            to_sessions=[f"{target_host}/{target}"],
            kind=kind,
            body=body,
            target_session_id=target,
            target_host=target_host,
            status="queued",
            notify=notify,
            reply_to=reply_to,
            thread_id=thread_id,
            thread_home=thread_home,
            refs=refs,
            idempotency_key=idempotency_key,
            message_id=message_id,
        )
        if created:
            append_thread_row(store, row)
            try:
                row = remote.send_remote(store, row)
            except ConnectionError as exc:
                store.update_status(row["id"], status="queued", error=str(exc)[:200])
                row = store.get_message(row["id"]) or row
        out = _summary(store, row)
        out["delivery"] = delivery
        out["target_host"] = target_host
        if not created:
            out["deduped"] = True
        return out
    receipt = _run(
        runner,
        bridge.deliver_to_session(
            runner,
            target,
            body,
            message_id=message_id,
            thread_id=header_thread,
            reply_to=reply_to,
            delivery=delivery,
            kind=kind,
        ),
        20.0,
    )
    status = receipt.get("status") if isinstance(receipt, dict) else "queued"
    row, created = store.create_message(
        sender_host=sender_host,
        sender_agent=sender_agent,
        sender_session=session_id,
        to_sessions=[target],
        kind=kind,
        body=body,
        target_session_id=receipt.get("session_id") or target,
        target_admission_id=receipt.get("admission_id"),
        status=status or "queued",
        notify=notify,
        reply_to=reply_to,
        thread_id=thread_id,
        thread_home=thread_home,
        refs=refs,
        idempotency_key=idempotency_key,
        message_id=message_id,
    )
    if created:
        append_thread_row(store, row)
    out = _summary(store, row)
    out["delivery"] = delivery
    if isinstance(receipt, dict) and receipt.get("steered"):
        out["steered"] = True
    if not created:
        out["deduped"] = True
    return out


# ── await / status / cancel ──────────────────────────────────────────────────

def _wait_for_row(store: Store, runner, row: dict, timeout: float, mode: str = "all") -> dict:
    if row.get("is_group"):
        deadline = time.monotonic() + max(0.0, float(timeout))
        while True:
            row = _refresh_row(store, runner, row) or row
            children = store.group_children(row["id"])
            statuses = [str(c.get("status") or "unknown") for c in children]
            done_list = [s for s in statuses if s in _TERMINAL]
            if (mode == "any" and done_list) or (len(done_list) == len(statuses)):
                return row
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return row
            time.sleep(min(0.3, remaining))
    if row.get("target_host"):
        deadline = time.monotonic() + max(0.0, float(timeout))
        while True:
            try:
                row = remote.status_remote(store, row) or row
            except Exception as exc:  # noqa: BLE001 - surface as error on row after timeout
                row = store.get_message(row["id"]) or row
                if time.monotonic() >= deadline:
                    if row.get("status") not in ("done", "failed", "cancelled", "unknown"):
                        store.update_status(row["id"], error=str(exc)[:200])
                    return store.get_message(row["id"]) or row
            if row.get("status") in ("done", "failed", "cancelled", "unknown"):
                return row
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return row
            time.sleep(min(0.5, remaining))
    if not row.get("target_admission_id"):
        return row
    admission_id = row["target_admission_id"]
    res = _run(
        runner,
        bridge.wait_for_admission(
            runner,
            admission_id,
            timeout=timeout,
            session_id=row.get("target_session_id"),
        ),
        timeout + 15.0,
    )
    refreshed = _refresh_row(store, runner, row)
    if refreshed is None:
        refreshed = store.get_message(row["id"])
    return refreshed


_TERMINAL = ("done", "failed", "cancelled", "unknown", "partial")


def _group_status(children: list[dict]) -> tuple[str, str | None]:
    statuses = [str(c.get("status") or "unknown") for c in children]
    if not statuses:
        return "failed", "failed"
    open_states = [s for s in statuses if s not in _TERMINAL]
    if open_states:
        return ("running" if any(s == "running" for s in open_states) else "queued"), None
    if all(s == "done" for s in statuses):
        return "done", "completed"
    if all(s == "failed" for s in statuses):
        return "failed", "failed"
    if all(s == "cancelled" for s in statuses):
        return "cancelled", "cancelled"
    if all(s == "unknown" for s in statuses):
        return "unknown", "unknown"
    return "partial", "partial"


def _summary(store: Store, row: dict) -> dict:
    out = store.public_row(row)
    out["handle"] = row["id"]
    if row.get("is_group"):
        children = store.group_children(row["id"])
        status, outcome = _group_status(children)
        out["status"] = status
        out["outcome"] = outcome
        out["complete"] = status in _TERMINAL
        deliveries = []
        for child in children:
            item = {
                "delivery_id": child["id"],
                "to": json.loads(child.get("to_json") or "[]"),
                "status": child.get("status"),
                "outcome": child.get("outcome"),
                "error": child.get("error") or None,
            }
            if child.get("reply_message_id"):
                reply = store.get_message(child["reply_message_id"])
                if reply is not None:
                    item["reply"] = {"message_id": reply["id"], "preview": reply["preview"],
                                     "chars": reply["body_len"]}
            deliveries.append(item)
        out["deliveries"] = deliveries
    notes = store.list_notifications(message_id=row["id"])
    if notes:
        note = notes[-1]
        out["notification"] = {"state": note.get("state"), "attempts": note.get("attempts")}
    if row.get("reply_message_id"):
        reply = store.get_message(row["reply_message_id"])
        if reply is not None:
            out["reply"] = {
                "message_id": reply["id"],
                "preview": reply["preview"],
                "chars": reply["body_len"],
            }
    return out


def _row_complete(store: Store, row: dict, mode: str = "all") -> bool:
    if row.get("is_group"):
        statuses = [str(c.get("status") or "unknown") for c in store.group_children(row["id"])]
        if mode == "any":
            return any(s in _TERMINAL for s in statuses)
        return bool(statuses) and all(s in _TERMINAL for s in statuses)
    return row.get("status") in _TERMINAL


def _consume_if_sender(store: Store, row: dict | None, kwargs: dict) -> dict | None:
    if row is None:
        return row
    sid = str((kwargs or {}).get("session_id") or (kwargs or {}).get("conversation_id") or "").strip()
    if (sid and sid == str(row.get("sender_session") or "")
            and row.get("status") in _TERMINAL and not row.get("consumed_at")):
        store.mark_consumed(row["id"], sid)
        row = store.get_message(row["id"]) or row
    return row


def handle_await(args: dict, kwargs: dict) -> dict:
    runner = _runner()
    store = get_store()
    handle = _handle_arg(args)
    row = store.get_message(handle)
    if row is None:
        raise ValueError(f"unknown handle: {handle}")
    timeout = max(0.0, min(600.0, float(args.get("timeout") or 60.0)))
    mode = str(args.get("mode") or "all").strip().lower()
    if mode not in ("all", "any"):
        raise ValueError("mode must be 'all' or 'any'")
    row = _wait_for_row(store, runner, row, timeout, mode)
    row = _consume_if_sender(store, row, kwargs) or row
    return _summary(store, row)


def handle_await_many(args: dict, kwargs: dict) -> dict:
    runner = _runner()
    store = get_store()
    handles = args.get("handles") or args.get("handle")
    if not isinstance(handles, list) or not handles or any(not isinstance(h, str) for h in handles):
        raise ValueError("handles must be a non-empty list of handles")
    mode = str(args.get("mode") or "all").strip().lower()
    if mode not in ("all", "any"):
        raise ValueError("mode must be 'all' or 'any'")
    timeout = max(0.0, min(600.0, float(args.get("timeout") or 60.0)))
    deadline = time.monotonic() + timeout
    rows = {}
    for h in handles:
        row = store.get_message(h)
        if row is None:
            raise ValueError(f"unknown handle: {h}")
        rows[h] = row
    if mode == "any":
        while True:
            done = []
            for h, row in list(rows.items()):
                row = _refresh_row(store, runner, row) or row
                row = _consume_if_sender(store, row, kwargs) or row
                rows[h] = row
                if _row_complete(store, row, "any"):
                    done.append(h)
            remaining = deadline - time.monotonic()
            if done or remaining <= 0:
                return {"mode": "any", "complete": bool(done),
                        "results": [_summary(store, rows[h]) for h in handles]}
            time.sleep(min(0.25, remaining))
    results = []
    for h in handles:
        row = rows[h]
        remaining = max(0.0, deadline - time.monotonic())
        if _row_complete(store, row, "all"):
            row = _consume_if_sender(store, _refresh_row(store, runner, row) or row, kwargs) or row
            results.append(_summary(store, row))
            continue
        waited = _wait_for_row(store, runner, row, remaining, "all")
        waited = _consume_if_sender(store, waited, kwargs) or waited
        results.append(_summary(store, waited))
    return {"mode": "all", "results": results}


def handle_status(args: dict, kwargs: dict) -> dict:
    runner = _runner()
    store = get_store()
    handle = _handle_arg(args)
    row = store.get_message(handle)
    if row is None:
        raise ValueError(f"unknown handle: {handle}")
    row = _refresh_row(store, runner, row) or row
    row = _consume_if_sender(store, row, kwargs) or row
    return _summary(store, row)


def handle_cancel(args: dict, kwargs: dict) -> dict:
    runner = _runner()
    store = get_store()
    handle = _handle_arg(args)
    row = store.get_message(handle)
    if row is None:
        raise ValueError(f"unknown handle: {handle}")
    row = _refresh_row(store, runner, row) or row
    if row["status"] in _TERMINAL:
        return _summary(store, row)
    interrupt = bool(args.get("interrupt") is True)
    if row.get("is_group"):
        for child in store.group_children(row["id"]):
            if child.get("status") in _TERMINAL:
                continue
            try:
                handle_cancel({"handle": child["id"], "interrupt": interrupt}, {})
            except Exception:  # noqa: BLE001 - report aggregate, keep canceling the rest
                pass
        row = _refresh_row(store, runner, row) or store.get_message(row["id"]) or row
        return _summary(store, _consume_if_sender(store, row, kwargs) or row)
    if row.get("target_host"):
        row = remote.cancel_remote(store, row, interrupt=interrupt)
        return _summary(store, _consume_if_sender(store, row, kwargs) or row)
    if not row.get("target_admission_id"):
        return _summary(store, row)
    res = _run(
        runner,
        bridge.cancel_admission(runner, row["target_admission_id"],
                                session_id=row.get("target_session_id"), interrupt=interrupt),
        25.0,
    )
    if isinstance(res, dict) and res.get("status") == "running":
        # The interrupt settles the turn shortly; wait briefly for the receipt to settle.
        try:
            res = _run(
                runner,
                bridge.wait_for_admission(runner, row["target_admission_id"], timeout=5.0,
                                          session_id=row.get("target_session_id")),
                12.0,
            )
        except Exception:  # noqa: BLE001
            pass
    row = _refresh_row(store, runner, row) or store.get_message(row["id"]) or row
    row = _consume_if_sender(store, row, kwargs) or row
    return _summary(store, row)


# ── bounded content reads ───────────────────────────────────────────────────

def handle_read(args: dict, kwargs: dict) -> dict:
    store = get_store()
    message_id = str(args.get("message_id") or args.get("handle") or "").strip()
    if not message_id:
        raise ValueError("message_id is required")
    offset = int(args.get("offset") or 0)
    limit = int(args.get("limit") or READ_DEFAULT)
    limit = max(1, min(limit, READ_MAX))
    page = store.read_body(message_id, offset=offset, limit=limit)
    if page is None:
        raise ValueError(f"unknown message: {message_id}")
    return page


def handle_thread(args: dict, kwargs: dict) -> dict:
    store = get_store()
    thread_id = str(args.get("thread") or args.get("thread_id") or "").strip()
    if not thread_id:
        raise ValueError("thread_id is required")
    limit = max(1, min(int(args.get("limit") or 20), 100))
    before = args.get("before")
    since = args.get("since")
    home = store.thread_home_local(thread_id) or local_host_name()
    max_turns = int(settings().get("max_thread_turns") or 50)
    if home == local_host_name():
        rows = store.thread_log_rows(
            thread_id, limit=limit,
            before=int(before) if before is not None else None,
            since=int(since) if since is not None else None,
        )
        summary = store.thread_log_summary(thread_id)
        messages = []
        for r in rows:
            try:
                trace = json.loads(r.get("trace_json") or "{}")
                refs = json.loads(r.get("refs_json") or "[]")
                to = json.loads(r.get("to_json") or "[]")
            except ValueError:
                trace, refs, to = {}, [], []
            messages.append({
                "id": r["message_id"], "thread": r["thread_id"], "seq": r["seq"],
                "from": {"host": r["sender_host"], "agent": r["sender_agent"],
                         "session": r["sender_session"]},
                "to": to, "kind": r["kind"], "reply_to": r.get("reply_to"),
                "trace": trace, "refs": refs, "preview": r.get("preview") or "",
                "body_chars": r.get("body_len") or 0, "created_at": r.get("created_at"),
            })
        return {
            "thread_id": thread_id, "home": home, "partial": False,
            "participants": summary.get("participants") or [],
            "turns_used": summary.get("turns_used") or 0, "max_turns": max_turns,
            "messages": messages, "count": len(messages),
            "oldest_seq": messages[0]["seq"] if messages else None,
            "newest_seq": messages[-1]["seq"] if messages else None,
        }
    try:
        data = remote.thread_fetch(
            store, home, thread_id, limit=limit,
            before=int(before) if before is not None else None,
            since=int(since) if since is not None else None,
        )
        data["home"] = home
        data["partial"] = False
        data["max_turns"] = data.get("max_turns") or max_turns
        return data
    except Exception as exc:  # noqa: BLE001 - offline home fallback to local known messages
        logger.warning("H2 thread fetch from home %s failed: %s", home, exc)
        rows = store.list_thread(
            thread_id, limit=limit,
            before=int(before) if before is not None else None,
            since=int(since) if since is not None else None,
        )
        return {
            "thread_id": thread_id, "home": home, "partial": True,
            "participants": [], "turns_used": len(rows), "max_turns": max_turns,
            "messages": [store.public_row(r) for r in rows], "count": len(rows),
            "oldest_seq": rows[0]["seq"] if rows else None,
            "newest_seq": rows[-1]["seq"] if rows else None,
        }


# ── discovery / session ops ─────────────────────────────────────────────────

def handle_list(args: dict, kwargs: dict, *, sessions) -> dict:
    runner = _runner()
    host = str(args.get("host") or "").strip()
    if host and host != local_host_name():
        return remote.remote_list(get_store(), host, args)
    limit = int(args.get("limit") or 20)
    limit = max(1, min(limit, 100))
    try:
        offset = int(args.get("cursor") or args.get("offset") or 0)
    except (TypeError, ValueError):
        raise ValueError("cursor must be a non-negative integer")
    offset = max(0, offset)
    query = str(args.get("query") or args.get("filter") or "").strip().lower()
    if sessions is None:
        raise RuntimeError("h2_list needs the plugin context session store")
    fetch = min(100, max(limit + offset, limit if not query else max(limit * 3, 60)))
    rows = bridge.list_local_sessions(runner, limit=fetch, offset=0, include_preview=True)
    if not rows:
        rows = sessions.list_sessions(
            limit=fetch, offset=0, include_archived=False, include_hidden=False,
            include_internal=False, include_preview=True,
        )
    matches = []
    for row in rows:
        if query:
            hay = " ".join(str(row.get(k) or "") for k in ("session_id", "title", "source", "preview")).lower()
            if query not in hay:
                continue
        matches.append({
            "session_id": row.get("session_id"),
            "host": bridge.local_origin() or "local",
            "agent": row.get("agent") or bridge.local_agent_name(runner),
            "title": row.get("title"),
            "source": row.get("source"),
            "model": row.get("model"),
            "last_active": row.get("last_active"),
            "message_count": row.get("message_count"),
            "preview": (row.get("preview") or "")[:200] or None,
        })
        if len(matches) >= limit + offset:
            break
    page = matches[offset:offset + limit] if query else matches[:limit]
    next_cursor = str(offset + fetch) if len(matches) >= limit else None
    return {"sessions": page, "count": len(page), "next_cursor": next_cursor}


def handle_open(args: dict, kwargs: dict) -> dict:
    runner = _runner()
    title = args.get("title")
    agent = args.get("agent")
    host = str(args.get("host") or "").strip()
    if title is not None and not isinstance(title, str):
        raise ValueError("title must be a string")
    if agent is not None and not isinstance(agent, str):
        raise ValueError("agent must be a string")
    if host and host != local_host_name():
        return remote.remote_open(get_store(), host, title=title or None, agent=agent or None)
    return _run(
        runner,
        bridge.create_local_session(runner, title=title or None, agent=agent or None),
        25.0,
    )


# ── M3: background settlement + completion notifications ────────────────────

def _notification_backoff(attempts: int) -> float:
    return min(60.0, 2.0 * (2 ** max(0, min(attempts - 1, 5))))


def _notification_text(store: Store, row: dict) -> tuple[str, str]:
    reply = store.get_message(row["reply_message_id"]) if row.get("reply_message_id") else None
    preview = str((reply or {}).get("preview") or row.get("preview") or "")
    status = str(row.get("status") or "unknown")
    outcome = str(row.get("outcome") or status)
    peer = row.get("target_host") or "local"
    reply_id = reply["id"] if reply else None
    summary = (
        f"H2 reply from {peer} ({row['id']}): {preview[:160]}"
        if reply else
        f"H2 {row['id']} {status} ({outcome})"
    )
    lines = [
        "H2 completion notice",
        f"handle: {row['id']}",
        f"thread: {row.get('thread_id')}",
        f"status: {status} ({outcome})",
        f"peer: {peer}",
        f"reply_message_id: {reply_id or '(none)'}",
        f"preview: {preview[:500]}",
        "",
        f"Use h2_status(handle={row['id']!r}) or h2_read(message_id={reply_id!r}) for details.",
        "This is a background completion notice for an H2 message you sent. Your final response "
        "to this notice goes to the user; it is not sent back over H2.",
    ]
    return "\n".join(lines), summary


def process_notifications(runner) -> None:
    store = get_store()
    now = time.time()
    try:
        for row in store.terminal_messages_needing_notification(local_host_name()):
            store.enqueue_notification(row)
    except Exception:  # noqa: BLE001
        logger.warning("H2 notification enqueue pass failed", exc_info=True)
    from persistence.core.errors import AuthorityRefusal

    for note in store.claim_due_notifications(now=now):
        row = store.get_message(note["message_id"])
        attempts = int(note.get("attempts") or 1)
        if row is None:
            store.finish_notification(note["id"], state="failed", error="message_missing")
            continue
        if row.get("consumed_at") or not int(row.get("notify", 1) or 0):
            store.finish_notification(note["id"], state="consumed")
            continue
        if row.get("status") not in _TERMINAL:
            store.finish_notification(note["id"], state="pending",
                                      next_attempt_at=time.time() + 5.0)
            continue
        text, display_text = _notification_text(store, row)
        try:
            result = bridge._run_on_loop(
                runner,
                bridge.wake_sender_session(
                    runner, note["target_session"], row["id"], text=text, display_text=display_text
                ),
                30.0,
            )
        except AuthorityRefusal as exc:
            if exc.reason in ("not_found", "invalid_params"):
                store.finish_notification(note["id"], state="skipped", error=exc.reason)
                audit.record("notify_skipped", message_id=row["id"], reason=exc.reason)
            else:
                store.finish_notification(
                    note["id"], state="pending", error=str(exc)[:200],
                    next_attempt_at=time.time() + _notification_backoff(attempts),
                )
            continue
        except Exception as exc:  # noqa: BLE001
            store.finish_notification(
                note["id"], state="pending", error=str(exc)[:200],
                next_attempt_at=time.time() + _notification_backoff(attempts),
            )
            continue
        outcome = result.get("outcome")
        if outcome == "admitted":
            store.finish_notification(
                note["id"], state="delivered", admission_id=result.get("admission_id"),
                error="", next_attempt_at=0, delivered_at=time.time(),
            )
            audit.record("notify_delivered", message_id=row["id"],
                         admission_id=result.get("admission_id"))
        elif outcome == "skipped":
            store.finish_notification(note["id"], state="skipped",
                                      error=str(result.get("reason") or "skipped"))
            audit.record("notify_skipped", message_id=row["id"], reason=result.get("reason"))
        else:
            store.finish_notification(
                note["id"], state="pending", error=str(outcome or "unknown"),
                next_attempt_at=time.time() + _notification_backoff(attempts),
            )


def worker_pass() -> None:
    """One outbox worker pass: settle handles, push remote completions, wake senders."""
    try:
        runner = _runner()
    except Exception:  # noqa: BLE001
        return
    store = get_store()
    for group in store.open_group_rows():
        try:
            _refresh_row(store, runner, group)
        except Exception:  # noqa: BLE001
            logger.debug("H2 group refresh failed for %s", group.get("id"), exc_info=True)
    for row in store.local_open_rows():
        try:
            _refresh_row(store, runner, row)
        except Exception:  # noqa: BLE001
            logger.debug("H2 local row refresh failed for %s", row.get("id"), exc_info=True)
    try:
        remote.refresh_pending(store)
    except Exception:  # noqa: BLE001
        logger.debug("H2 remote refresh pass failed", exc_info=True)
    try:
        remote.push_completed_inbound(store)
    except Exception:  # noqa: BLE001
        logger.debug("H2 remote push pass failed", exc_info=True)
    try:
        process_notifications(runner)
    except Exception:  # noqa: BLE001
        logger.warning("H2 notification pass failed", exc_info=True)


# ── pairing tools ────────────────────────────────────────────────────────────

def _confirm(ctx, details: str, summary: str = "H2 pairing consent") -> bool:
    """Ask the human with the standard approval card (no free-form choice row).

    Runs through Hermes's human-approval gate so Desktop/mobile show their normal
    Approve/Deny prompt (and unattended contexts fail closed). ``display_target`` carries the
    concrete request details (host, URL, fingerprint, agents) because Desktop renders that as
    the card body; ``description`` is the short summary. `once_only` + `require_human`
    keep pairing consent one-action-at-a-time and never auto-approved by approvals.mode=off
    or sticky grants.
    """
    try:
        from approval.gate import _run_approval_gate
        from tools.terminal_tool import _get_approval_callback

        result = _run_approval_gate(
            pattern_key="h2:pairing-consent",
            description=summary,
            display_target=details,
            approval_callback=_get_approval_callback(),
            subject=f"H2 pairing consent required: {summary}",
            noun="H2 pairing actions",
            advice="Ask the user directly whether to pair or unpair this host.",
            autoapprove_log_prefix="H2 pairing consent without an interactive user",
            fail_closed_when_no_human=True,
            once_only=True,
            require_human=True,
            no_human_block_message=(
                "BLOCKED: H2 pairing consent requires an interactive user or gateway; "
                "no approval prompt could be shown."
            ),
        )
        return bool(result.get("approved"))
    except Exception as exc:  # noqa: BLE001 - never auto-approve on prompt transport failure
        raise ValueError(f"approval_unavailable: {exc}") from None


def _pair_question(doc: dict, action: str) -> str:
    agents = ", ".join(doc.get("agents") or []) or "(none advertised)"
    return (
        f"H2 {action}: {doc.get('host')}\n"
        f"URL: {doc.get('url')}\n"
        f"Fingerprint: {doc.get('fingerprint')}\n"
        f"Agents: {agents}"
    )


def handle_pair(args: dict, kwargs: dict, *, ctx=None) -> dict:
    host = str(args.get("host") or "").strip()
    url = str(args.get("url") or "").strip()
    if not host or not url:
        raise ValueError("host and url are required")
    store = get_store()
    doc = pairing.fetch_target(url)
    if doc.get("host") != host:
        raise ValueError(f"host mismatch: {url} identifies as {doc.get('host')!r}, not {host!r}")
    if str(doc.get("url") or "").rstrip("/") != url.rstrip("/"):
        # peer's advertised url may be different; trust the advertised one for later requests
        pass
    if not _confirm(ctx, _pair_question(doc, "pair with host"), f"H2 pairing consent: {host}"):
        return {"status": "denied", "host": host, "fingerprint": doc.get("fingerprint")}
    pending = pairing.send_request(store, url, doc)
    timeout = args.get("timeout")
    state = pairing.wait_for_pair(
        store, pending["request_id"],
        timeout=float(timeout) if timeout is not None else None,
    )
    out = {
        "host": host,
        "fingerprint": doc.get("fingerprint"),
        "request_id": pending["request_id"],
        "status": state.get("state"),
        "state": state.get("state"),
    }
    if state.get("state") == "approved":
        peer = store.peer_get(host)
        if peer is not None:
            out["peer"] = pairing.peer_public(peer)
    elif state.get("error"):
        out["error"] = state["error"]
    return out


def handle_pending_pairs(args: dict, kwargs: dict) -> dict:
    return pairing.pending(get_store(), refresh_outbound=bool(args.get("refresh", True)))


def handle_pair_accept(args: dict, kwargs: dict, *, ctx=None) -> dict:
    target = str(args.get("host") or args.get("request_id") or "").strip()
    if not target:
        raise ValueError("host or request_id is required")
    store = get_store()
    row = pairing.find_inbound(store, target)
    if row is None:
        raise ValueError(f"no inbox pairing request for {target!r}")
    if row.get("state") != "pending":
        raise ValueError(f"pairing request is already {row.get('state')}")
    doc = {
        "host": row["host"],
        "url": row.get("url"),
        "fingerprint": row.get("fingerprint"),
        "agents": json.loads(row.get("agents_json") or "[]"),
    }
    if not _confirm(ctx, _pair_question(doc, "accept pairing with host"),
                    f"H2 pairing consent: {row['host']}"):
        return {"status": "denied", "host": row["host"], "request_id": row["request_id"]}
    return pairing.accept(store, row["request_id"])


def handle_pair_deny(args: dict, kwargs: dict) -> dict:
    target = str(args.get("host") or args.get("request_id") or "").strip()
    if not target:
        raise ValueError("host or request_id is required")
    return pairing.deny(get_store(), target)


def handle_unpair(args: dict, kwargs: dict, *, ctx=None) -> dict:
    host = str(args.get("host") or "").strip()
    if not host:
        raise ValueError("host is required")
    store = get_store()
    peer = store.peer_get_any(host)
    if peer is None:
        return {"host": host, "removed": False}
    if ctx is not None:
        agents = ", ".join(json.loads(peer.get("agents_json") or "[]")) or "(none advertised)"
        details = (
            f"H2 unpair host: {host}\n"
            f"URL: {peer.get('url')}\n"
            f"Fingerprint: {peer.get('fingerprint')}\n"
            f"Agents: {agents}"
        )
        if not _confirm(ctx, details, f"H2 unpair consent: {host}"):
            return {"host": host, "removed": False, "status": "denied"}
    return pairing.unpair(store, host)


def handle_peers(args: dict, kwargs: dict) -> dict:
    return {"peers": pairing.list_peers(get_store())}


def handle_identity(args: dict, kwargs: dict) -> dict:
    return {"identity": pairing.identity_doc()["document"], "listener": settings()}


def make_ctx_tool(fn, ctx):
    def handler(args: dict, **kwargs) -> str:
        try:
            return json.dumps(fn(args or {}, kwargs or {}, ctx=ctx), ensure_ascii=False)
        except Exception as exc:  # noqa: BLE001
            return json.dumps(_error(exc), ensure_ascii=False)

    handler.__name__ = getattr(fn, "__name__", "h2_tool")
    return handler


def make_list_handler(ctx):
    def handler(args: dict, **kwargs) -> str:
        try:
            return json.dumps(
                handle_list(args or {}, kwargs or {}, sessions=ctx.sessions), ensure_ascii=False
            )
        except Exception as exc:  # noqa: BLE001 - plugin tool contract: never raise
            return json.dumps(_error(exc), ensure_ascii=False)

    handler.__name__ = "h2_list"
    return handler

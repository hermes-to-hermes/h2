"""Cross-host message send/status/sessions over signed H2 HTTP requests."""
from __future__ import annotations

import json
import logging
import time
import urllib.parse

from . import audit, http_client
from .config import host_name as local_host_name, settings
from .store import Store

logger = logging.getLogger("h2")

_BACKOFF_BASE_S = 2.0
_BACKOFF_CAP_S = 60.0


def _backoff_seconds(attempts: int) -> float:
    return min(_BACKOFF_CAP_S, _BACKOFF_BASE_S * (2 ** max(0, attempts - 1)))


def split_address(target: str, local_host: str) -> tuple[str | None, str]:
    """``host/session`` -> ``(host, session)``; local-only id returns ``(None, id)``."""
    target = str(target or "").strip()
    if not target:
        raise ValueError("to is required: the target session address")
    if "/" not in target:
        return None, target
    host, _, session = target.partition("/")
    host, session = host.strip(), session.strip()
    if not host or not session:
        raise ValueError("address must be <host>/<session-id>")
    if host == local_host:
        return None, session
    return host, session


def _peer_or_error(store: Store, host: str) -> dict:
    peer = store.peer_get(host)
    if peer is None:
        raise ValueError(f"host {host!r} is not paired; pair it first with h2_pair")
    return peer


def _status_from_remote(data: dict) -> str:
    status = str(data.get("status") or "queued")
    return {
        "queued": "queued",
        "running": "running",
        "done": "done",
        "failed": "failed",
        "cancelled": "cancelled",
        "unknown": "unknown",
    }.get(status, status)


def send_remote(store: Store, row: dict, *, timeout: float = 15.0) -> dict:
    """Deliver (or re-deliver, idempotently) an outbound row to its remote peer."""
    peer = _peer_or_error(store, row["target_host"])
    payload = {
        "protocol": "h2-message-v1",
        "message_id": row["id"],
        "thread_id": row["thread_id"],
        "seq": row["seq"],
        "sender_host": row["sender_host"],
        "sender_agent": row["sender_agent"],
        "sender_session": row["sender_session"],
        "target_session": row["target_session_id"],
        "target_host": row["target_host"],
        "kind": row["kind"],
        "body": row["body"],
        "reply_to": row["reply_to"],
        "refs": json.loads(row["refs_json"] or "[]"),
        "trace": json.loads(row["trace_json"] or "{}"),
        "notify": bool(int(row.get("notify", 1) if row.get("notify") is not None else 1)),
        "thread_home": row.get("thread_home") or "",
        "group_id": row.get("group_id") or "",
    }
    try:
        status, data = http_client.signed_request(
            peer["url"], "POST", "/h2/v1/messages", payload, timeout=timeout
        )
    except ConnectionError as exc:
        attempts = int(row.get("attempts") or 0) + 1
        store.update_status(row["id"], status="queued", error=str(exc)[:200], attempts=attempts,
                            next_attempt_at=time.time() + _backoff_seconds(attempts))
        audit.record("message_send_queued", message_id=row["id"], peer=peer["host"], attempts=attempts)
        return store.get_message(row["id"]) or row
    if status != 200 or not isinstance(data, dict) or not data.get("ok"):
        if isinstance(data, dict):
            error = data.get("detail") or data.get("error") or f"HTTP {status}"
        else:
            error = f"HTTP {status}"
        store.update_status(row["id"], status="failed", outcome="failed", error=str(error)[:300])
        raise RuntimeError(f"peer {peer['host']} rejected message (HTTP {status}): {error}")
    remote_status = _status_from_remote(data)
    store.update_status(
        row["id"],
        status=remote_status,
        admission_id=data.get("admission_id"),
        error="",
        attempts=0,
        next_attempt_at=0,
    )
    audit.record("message_sent", message_id=row["id"], peer=peer["host"],
                 admission_id=data.get("admission_id"))
    return store.get_message(row["id"]) or row


def status_remote(store: Store, row: dict, *, timeout: float = 15.0) -> dict:
    """Refresh a remote outbound row: retry delivery if needed, else poll peer status."""
    if not row.get("target_admission_id"):
        try:
            row = send_remote(store, row, timeout=timeout)
        except Exception as exc:  # noqa: BLE001 - keep queued/error visible on the row
            current = store.get_message(row["id"]) or row
            if current.get("status") not in ("failed",):
                store.update_status(row["id"], status="queued", error=str(exc)[:200])
            return store.get_message(row["id"]) or row
    if row.get("status") in ("done", "failed", "cancelled", "unknown"):
        return row
    peer = _peer_or_error(store, row["target_host"])
    path = "/h2/v1/messages/" + urllib.parse.quote(row["id"], safe="")
    try:
        status, data = http_client.signed_request(peer["url"], "GET", path, None, timeout=timeout)
    except ConnectionError as exc:
        attempts = int(row.get("attempts") or 0) + 1
        store.update_status(row["id"], error=str(exc)[:200], attempts=attempts,
                            next_attempt_at=time.time() + _backoff_seconds(attempts))
        return store.get_message(row["id"]) or row
    if status != 200 or not isinstance(data, dict) or not data.get("ok"):
        error = (data or {}).get("error") if isinstance(data, dict) else f"HTTP {status}"
        if status in (401, 403):
            store.update_status(row["id"], status="failed", outcome="failed", error=str(error)[:200])
            raise RuntimeError(f"peer {peer['host']} refused status: {error}")
        store.update_status(row["id"], error=str(error)[:200])
        return store.get_message(row["id"]) or row
    remote_status = _status_from_remote(data)
    if remote_status == "done":
        reply = data.get("reply") or {}
        reply_id = reply.get("message_id") or data.get("reply_message_id")
        if reply_id and not row.get("reply_message_id"):
            body = str(reply.get("body") or "")
            existing = store.get_message(str(reply_id))
            if existing is None:
                created = store.create_message(
                    sender_host=peer["host"],
                    sender_agent=str(reply.get("sender_agent") or (json.loads(peer.get("agents_json") or "[]") or ["default"])[0]),
                    sender_session=str(reply.get("sender_session") or row["target_session_id"]),
                    to_sessions=[row["sender_session"]],
                    kind="reply",
                    body=body,
                    target_session_id=row["sender_session"],
                    target_host="",
                    status="done",
                    outcome="completed",
                    notify=False,
                    reply_to=row["id"],
                    thread_id=row["thread_id"],
                    thread_home=row.get("thread_home"),
                    message_id=str(reply_id),
                )
                try:
                    from . import service as _svc
                    _svc.append_thread_row(store, created[0])
                except Exception:  # noqa: BLE001
                    pass
            store.update_status(row["id"], status="done", outcome="completed", error="",
                                reply_message_id=str(reply_id), attempts=0, next_attempt_at=0)
        else:
            store.update_status(row["id"], status="done", outcome="completed", error="",
                                reply_message_id=reply_id, attempts=0, next_attempt_at=0)
    elif remote_status in ("failed", "cancelled", "unknown"):
        store.update_status(row["id"], status=remote_status,
                            outcome=data.get("outcome") or remote_status,
                            error=data.get("error") or "", attempts=0, next_attempt_at=0)
    else:
        store.update_status(row["id"], status=remote_status, error="", attempts=0, next_attempt_at=0)
    return store.get_message(row["id"]) or row


def thread_append(store: Store, row: dict, home: str, *, reply_to: str | None = None,
                  trace: dict | None = None) -> dict:
    peer = _peer_or_error(store, home)
    payload = {
        "protocol": "h2-thread-v1",
        "thread_id": row["thread_id"],
        "message_id": row["id"],
        "sender_host": row.get("sender_host") or "",
        "sender_agent": row.get("sender_agent") or "",
        "sender_session": row.get("sender_session") or "",
        "to": json.loads(row.get("to_json") or "[]"),
        "kind": row.get("kind") or "request",
        "reply_to": reply_to if reply_to is not None else row.get("reply_to"),
        "trace": trace if trace is not None else json.loads(row.get("trace_json") or "{}"),
        "refs": json.loads(row.get("refs_json") or "[]"),
        "preview": row.get("preview") or "",
        "body": row.get("body") or "",
        "body_len": int(row.get("body_len") or 0),
        "created_at": row.get("created_at") or time.time(),
    }
    path = "/h2/v1/threads/" + urllib.parse.quote(row["thread_id"], safe="") + "/messages"
    status, data = http_client.signed_request(peer["url"], "POST", path, payload, timeout=10.0)
    if status != 200 or not isinstance(data, dict) or not data.get("ok"):
        detail = (data or {}).get("detail") or (data or {}).get("error") if isinstance(data, dict) else f"HTTP {status}"
        raise ValueError(str(detail) if status == 400 else f"thread_home_error: HTTP {status} {detail}")
    return data


def thread_fetch(store: Store, home: str, thread_id: str, *, limit: int = 20,
                 before: int | None = None, since: int | None = None) -> dict:
    peer = _peer_or_error(store, home)
    query = {"limit": limit}
    if before is not None:
        query["before"] = before
    if since is not None:
        query["since"] = since
    path = "/h2/v1/threads/" + urllib.parse.quote(thread_id, safe="") + "?" + urllib.parse.urlencode(query)
    status, data = http_client.signed_request(peer["url"], "GET", path, None, timeout=10.0)
    if status != 200 or not isinstance(data, dict) or not data.get("ok"):
        raise RuntimeError(f"thread fetch failed (HTTP {status})")
    return data


def thread_summary(store: Store, home: str, thread_id: str) -> dict:
    return thread_fetch(store, home, thread_id, limit=1)


def _append_thread_message(store: Store, row: dict, home: str, *, reply_to: str | None = None,
                           trace: dict | None = None) -> dict:
    return thread_append(store, row, home, reply_to=reply_to, trace=trace)


def cancel_remote(store: Store, row: dict, *, interrupt: bool = False, timeout: float = 25.0) -> dict:
    """Ask the peer to cancel its queued admission or interrupt the running turn."""
    peer = _peer_or_error(store, row["target_host"])
    path = "/h2/v1/messages/" + urllib.parse.quote(row["id"], safe="") + "/cancel"
    try:
        status, data = http_client.signed_request(
            peer["url"], "POST", path, {"interrupt": bool(interrupt)}, timeout=timeout
        )
    except ConnectionError:
        raise RuntimeError(f"could not reach peer {peer['host']} to cancel {row['id']}") from None
    if status != 200 or not isinstance(data, dict) or not data.get("ok"):
        detail = data.get("detail") or data.get("error") if isinstance(data, dict) else f"HTTP {status}"
        raise RuntimeError(f"peer {peer['host']} refused cancel (HTTP {status}): {detail}")
    new_status = _status_from_remote(data)
    store.update_status(
        row["id"],
        status=new_status,
        outcome=data.get("outcome") or (new_status if new_status in ("done", "failed", "cancelled") else None),
        error=data.get("error") or "",
        attempts=0,
        next_attempt_at=0,
    )
    return store.get_message(row["id"]) or row


def remote_list(store: Store, host: str, params: dict) -> dict:
    peer = _peer_or_error(store, host)
    query = {k: params[k] for k in ("query", "filter", "limit", "cursor", "offset") if params.get(k) is not None}
    path = "/h2/v1/sessions"
    if query:
        path += "?" + urllib.parse.urlencode(query)
    status, data = http_client.signed_request(peer["url"], "GET", path, None, timeout=15.0)
    if status != 200 or not isinstance(data, dict) or not data.get("ok"):
        raise RuntimeError(f"remote session list failed (HTTP {status}): {data}")
    out = dict(data)
    out.pop("ok", None)
    for item in out.get("sessions") or []:
        item["host"] = host
    return out


def remote_open(store: Store, host: str, *, title: str | None = None, agent: str | None = None) -> dict:
    peer = _peer_or_error(store, host)
    payload = {}
    if title:
        payload["title"] = title
    if agent:
        payload["agent"] = agent
    status, data = http_client.signed_request(peer["url"], "POST", "/h2/v1/sessions", payload, timeout=25.0)
    if status != 200 or not isinstance(data, dict) or not data.get("ok"):
        raise RuntimeError(f"remote session create failed (HTTP {status}): {data}")
    out = dict(data)
    out.pop("ok", None)
    out["host"] = host
    return out


def push_completed_inbound(store: Store) -> int:
    """Target side: push a signed completion signal to remote senders (best effort, retried)."""
    now = time.time()
    pushed = 0
    for row in store.inbound_rows_needing_push(local_host_name(), now=now):
        peer = store.peer_get(row["sender_host"])
        if peer is None:
            store.update_remote_push(row["id"], state="skipped", error="sender_not_paired")
            continue
        payload = {
            "protocol": "h2-notify-v1",
            "message_id": row["id"],
            "status": row["status"],
            "outcome": row.get("outcome"),
            "reply_message_id": row.get("reply_message_id"),
            "preview": row.get("reply_message_id") and (
                (store.get_message(row["reply_message_id"]) or {}).get("preview") or ""
            ) or row.get("preview") or "",
            "error": row.get("error") or "",
            "sent_at": now,
        }
        path = "/h2/v1/messages/" + urllib.parse.quote(row["id"], safe="") + "/notify"
        try:
            status, data = http_client.signed_request(peer["url"], "POST", path, payload, timeout=6.0)
        except ConnectionError as exc:
            attempts = int(row.get("remote_push_attempts") or 0) + 1
            store.update_remote_push(
                row["id"], state="pending", attempts=attempts,
                next_at=time.time() + _backoff_seconds(attempts), error=str(exc)[:200],
            )
            continue
        if status == 200 and isinstance(data, dict) and data.get("ok"):
            store.update_remote_push(row["id"], state="done", attempts=0, next_at=0, error="")
            audit.record("notify_pushed", message_id=row["id"], peer=peer["host"])
            pushed += 1
        elif status == 404:
            store.update_remote_push(row["id"], state="skipped", error="sender_row_not_found")
        else:
            attempts = int(row.get("remote_push_attempts") or 0) + 1
            detail = (data or {}).get("detail") or (data or {}).get("error") if isinstance(data, dict) else f"HTTP {status}"
            store.update_remote_push(
                row["id"], state="pending", attempts=attempts,
                next_at=time.time() + _backoff_seconds(attempts), error=str(detail)[:200],
            )
    return pushed


def refresh_pending(store: Store) -> int:
    """Outbox worker pass: retry undelivered or poll unfinished remote messages (with backoff)."""
    changed = 0
    now = time.time()
    for row in store.remote_pending_messages():
        if row.get("status") in ("done", "failed", "cancelled", "unknown"):
            continue
        if not store.peer_get(row.get("target_host") or ""):
            continue
        due = row.get("next_attempt_at")
        if due and float(due) > now:
            continue
        try:
            before = row.get("status")
            after = status_remote(store, row)
            if after.get("status") != before:
                changed += 1
        except Exception as exc:  # noqa: BLE001 - transient peer errors retry later
            logger.debug("H2 outbox retry failed for %s: %s", row.get("id"), exc)
    return changed


class OutboxWorker:
    """Background retry/poll thread for pending cross-host messages."""

    def __init__(self, *, interval: float = 2.0) -> None:
        import threading

        self.interval = interval
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="h2-outbox", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def close(self) -> None:
        self._stop.set()

    def _run(self) -> None:
        from . import service

        while not self._stop.wait(self.interval):
            try:
                service.worker_pass()
            except Exception:  # noqa: BLE001
                logger.debug("H2 outbox pass failed", exc_info=True)

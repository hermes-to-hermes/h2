"""H2 cross-host HTTP(S) listener: identity, pairing, signed messages/sessions."""
from __future__ import annotations

import json
import logging
import ssl
import threading
import time
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import audit, crypto, pairing
from .config import settings

logger = logging.getLogger("h2")

_MAX_BODY = 2 * 1024 * 1024


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, handler, *, store, ctx, cfg):
        super().__init__(addr, handler)
        self.store = store
        self.ctx = ctx
        self.cfg = cfg
        self.replay_cache: dict[str, float] = {}
        self.replay_lock = threading.Lock()


def _json(handler: BaseHTTPRequestHandler, status: int, payload) -> None:
    body = json.dumps(payload, default=str).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    try:
        handler.wfile.write(body)
    except OSError:
        pass


class _Handler(BaseHTTPRequestHandler):
    server: _Server

    def log_message(self, *args):
        pass

    def _read_body(self) -> bytes:
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length < 0 or length > _MAX_BODY:
            raise ValueError("body too large")
        return self.rfile.read(length) if length else b""

    def _verify_signed(self, public_key: str, body: bytes) -> tuple[bool, str]:
        headers = {key: value for key, value in self.headers.items()}
        with self.server.replay_lock:
            now = time.time()
            for nonce, expiry in list(self.server.replay_cache.items()):
                if expiry <= now:
                    del self.server.replay_cache[nonce]
            ok, why = crypto.verify_request_headers(
                headers=headers,
                method=self.command,
                path=self.path,
                body=body,
                peer_public_key=public_key,
                replay_cache=self.server.replay_cache,
            )
        return ok, why

    def _peer(self, body: bytes):
        host = self.headers.get("X-H2-Host") or ""
        peer = self.server.store.peer_get(host)
        if peer is None:
            return None, "unknown_host"
        ok, why = self._verify_signed(peer["public_key"], body)
        if not ok:
            return None, why
        self.server.store.peer_touch(host)
        return peer, None

    def _path(self) -> tuple[str, dict]:
        parsed = urllib.parse.urlsplit(self.path)
        return parsed.path, {k: v[-1] for k, v in urllib.parse.parse_qs(parsed.query).items()}

    def _json_body(self, body: bytes):
        if not body:
            return {}
        try:
            data = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return None
        return data if isinstance(data, dict) else None

    # ── GET ──────────────────────────────────────────────────────────────
    def do_GET(self):
        path, query = self._path()
        try:
            if path == "/h2/v1/identity":
                return _json(self, 200, pairing.identity_doc())
            if path == "/h2/v1/pair/status":
                return self._pair_status(query)
            if path == "/h2/v1/messages" or path.startswith("/h2/v1/messages/"):
                return self._message_status(path)
            if path == "/h2/v1/sessions":
                return self._list_sessions(query)
            if path.startswith("/h2/v1/threads/"):
                return self._get_thread(path, query)
            return _json(self, 404, {"ok": False, "error": "not_found"})
        except Exception as exc:  # noqa: BLE001
            logger.warning("H2 GET %s failed: %s", path, exc)
            return _json(self, 500, {"ok": False, "error": "server_error", "detail": str(exc)[:200]})

    def _pair_status(self, query: dict):
        request_id = query.get("request_id") or ""
        row = self.server.store.pair_request_get(request_id)
        if row is None or row["direction"] != "inbound":
            return _json(self, 404, {"ok": False, "error": "not_found"})
        host = self.headers.get("X-H2-Host") or ""
        if host != row["host"]:
            return _json(self, 403, {"ok": False, "error": "host_mismatch"})
        ok, why = self._verify_signed(row["public_key"], b"")
        if not ok:
            audit.record("auth_failed", path=self.path, host=host, reason=why)
            return _json(self, 401, {"ok": False, "error": why})
        state = row["state"]
        if state == "pending" and time.time() > float(row.get("expires_at") or 0):
            row = self.server.store.pair_request_update(request_id, state="expired")
            state = "expired"
        payload = {"ok": True, "request_id": request_id, "state": state}
        if state == "approved" and row.get("acceptance_json"):
            try:
                payload["acceptance"] = json.loads(row["acceptance_json"])
            except ValueError:
                payload["state"] = "error"
        if row.get("error"):
            payload["error"] = row["error"]
        return _json(self, 200, payload)

    def _message_status(self, path: str):
        message_id = path[len("/h2/v1/messages/"):] if path.startswith("/h2/v1/messages/") else ""
        if not message_id:
            return _json(self, 400, {"ok": False, "error": "message_id_required"})
        peer, why = self._peer(b"")
        if peer is None:
            return _json(self, 401 if why != "unknown_host" else 403, {"ok": False, "error": why})
        store = self.server.store
        row = store.get_message(message_id)
        if row is None or row.get("sender_host") != peer["host"]:
            return _json(self, 404, {"ok": False, "error": "not_found"})
        from . import service

        try:
            row = service._refresh_row(store, service._runner(), row) or row
        except Exception as exc:  # noqa: BLE001
            return _json(self, 500, {"ok": False, "error": "status_failed", "detail": str(exc)[:200]})
        out = {
            "ok": True,
            "message_id": row["id"],
            "status": row["status"],
            "outcome": row.get("outcome"),
            "error": row.get("error") or None,
            "session_id": row.get("target_session_id"),
            "reply_message_id": row.get("reply_message_id"),
            "preview": row.get("preview") or "",
        }
        if row.get("reply_message_id"):
            reply = store.get_message(row["reply_message_id"])
            if reply is not None:
                out["reply"] = {
                    "message_id": reply["id"],
                    "body": reply["body"],
                    "preview": reply["preview"],
                    "chars": reply["body_len"],
                    "sender_host": reply.get("sender_host"),
                    "sender_agent": reply.get("sender_agent"),
                    "sender_session": reply.get("sender_session"),
                }
        return _json(self, 200, out)

    def _list_sessions(self, query: dict):
        peer, why = self._peer(b"")
        if peer is None:
            return _json(self, 401 if why != "unknown_host" else 403, {"ok": False, "error": why})
        from . import service

        try:
            result = service.handle_list(
                {k: v for k, v in query.items() if k in ("query", "filter", "limit", "cursor", "offset")},
                {},
                sessions=getattr(self.server.ctx, "sessions", None),
            )
        except Exception as exc:  # noqa: BLE001
            return _json(self, 400, {"ok": False, "error": str(exc)[:200]})
        return _json(self, 200, {"ok": True, **result})

    # ── POST ─────────────────────────────────────────────────────────────
    def do_POST(self):
        path, _query = self._path()
        try:
            body = self._read_body()
        except ValueError as exc:
            return _json(self, 413, {"ok": False, "error": str(exc)})
        try:
            if path == "/h2/v1/pair/request":
                return self._pair_request(body)
            if path == "/h2/v1/messages":
                return self._post_message(body)
            if path.startswith("/h2/v1/messages/") and path.endswith("/cancel"):
                return self._cancel_message(path, body)
            if path.startswith("/h2/v1/messages/") and path.endswith("/notify"):
                return self._notify_message(path, body)
            if path.startswith("/h2/v1/threads/") and path.endswith("/messages"):
                return self._append_thread(path, body)
            if path == "/h2/v1/sessions":
                return self._create_session(body)
            if path == "/h2/v1/pair/unpair":
                return self._pair_unpair(body)
            return _json(self, 404, {"ok": False, "error": "not_found"})
        except Exception as exc:  # noqa: BLE001
            from persistence.core.errors import AuthorityRefusal

            if isinstance(exc, AuthorityRefusal):
                status = {
                    "not_found": 404,
                    "permission_denied": 403,
                    "runtime_draining": 503,
                }.get(exc.reason, 400)
                payload = {"ok": False, "error": exc.reason}
                if exc.field:
                    payload["field"] = exc.field
                if exc.detail:
                    payload["detail"] = exc.detail
                return _json(self, status, payload)
            logger.warning("H2 POST %s failed: %s", path, exc)
            return _json(self, 500, {"ok": False, "error": "server_error", "detail": str(exc)[:200]})

    def _pair_request(self, body: bytes):
        payload = self._json_body(body)
        if payload is None or payload.get("protocol") != pairing.PROTOCOL:
            return _json(self, 400, {"ok": False, "error": "invalid_pair_request"})
        initiator_envelope = payload.get("initiator")
        doc = crypto.verify_identity_doc(initiator_envelope)
        if doc is None:
            return _json(self, 400, {"ok": False, "error": "invalid_initiator_identity"})
        ok, why = self._verify_signed(doc["public_key"], body)
        if not ok:
            audit.record("auth_failed", path=self.path, host=doc.get("host"), reason=why)
            return _json(self, 401, {"ok": False, "error": why})
        request_id = str(payload.get("request_id") or "").strip()
        nonce = str(payload.get("nonce") or "").strip()
        if not request_id or not nonce or len(request_id) > 128:
            return _json(self, 400, {"ok": False, "error": "invalid_pair_request"})
        store = self.server.store
        existing = store.pair_request_get(request_id)
        if existing is None:
            cfg = self.server.cfg
            existing = store.pair_request_create(
                request_id=request_id,
                direction="inbound",
                host=doc["host"],
                url=str(doc.get("url") or "").rstrip("/"),
                public_key=doc["public_key"],
                fingerprint=doc["fingerprint"],
                agents=list(doc.get("agents") or []),
                nonce=nonce,
                state="pending",
                ttl=float(cfg.get("pair_ttl_seconds") or 600),
            )
            audit.record("pair_requested", host=doc["host"], fingerprint=doc["fingerprint"],
                         direction="inbound", request_id=request_id)
        return _json(self, 200, {"ok": True, "request_id": request_id, "state": existing["state"],
                                "host": self.server.cfg["host_name"]})

    def _pair_unpair(self, body: bytes):
        peer, why = self._peer(body)
        if peer is None:
            return _json(self, 401 if why != "unknown_host" else 403, {"ok": False, "error": why})
        self.server.store.peer_remove(peer["host"])
        audit.record("pair_unpaired", host=peer["host"], fingerprint=peer["fingerprint"], direction="inbound")
        return _json(self, 200, {"ok": True})

    def _post_message(self, body: bytes):
        peer, why = self._peer(body)
        if peer is None:
            return _json(self, 401 if why != "unknown_host" else 403, {"ok": False, "error": why})
        payload = self._json_body(body)
        if payload is None or payload.get("protocol") != "h2-message-v1":
            return _json(self, 400, {"ok": False, "error": "invalid_message"})
        try:
            tdepth = int((payload.get("trace") or {}).get("depth") or 0)
        except Exception:  # noqa: BLE001
            tdepth = 0
        max_depth = int(self.server.cfg.get("max_trace_depth") or 8)
        if tdepth > max_depth:
            return _json(self, 400, {"ok": False, "error": "loop_guard_trace_depth",
                                     "detail": f"trace depth {tdepth} exceeds {max_depth}"})
        store = self.server.store
        message_id = str(payload.get("message_id") or "").strip()
        target_session = str(payload.get("target_session") or "").strip()
        msg_body = payload.get("body")
        if not message_id or not target_session or not isinstance(msg_body, str) or not msg_body.strip():
            return _json(self, 400, {"ok": False, "error": "invalid_message"})
        existing = store.get_message(message_id)
        if existing is not None:
            return _json(self, 200, {
                "ok": True,
                "message_id": message_id,
                "admission_id": existing.get("target_admission_id"),
                "session_id": existing.get("target_session_id"),
                "target_session_id": existing.get("target_session_id"),
                "status": existing.get("status"),
                "duplicate": True,
            })
        if target_session == "cli":
            return _json(self, 400, {
                "ok": False,
                "error": "target_not_a_session",
                "detail": "target session 'cli' is not a deliverable session; the reply to an H2 request "
                          "is delivered automatically via your final response — do not call h2_send to reply",
            })
        from . import gateway_bridge as bridge

        runner = bridge.get_runner()
        if runner is None:
            return _json(self, 503, {"ok": False, "error": "gateway_unavailable"})
        sender_host = str(payload.get("sender_host") or peer["host"])
        if sender_host != peer["host"]:
            return _json(self, 400, {"ok": False, "error": "sender_host_mismatch"})
        sender_agent = str(payload.get("sender_agent") or "default")
        sender_session = str(payload.get("sender_session") or "")
        thread_id = payload.get("thread_id") or None
        reply_to = payload.get("reply_to") or None
        refs = payload.get("refs") or []
        kind = str(payload.get("kind") or "request")
        sender_id = f"bot:{sender_host}/{sender_agent}"
        sender_name = f"{sender_agent}@{sender_host}"
        try:
            receipt = bridge._run_on_loop(
                runner,
                bridge.deliver_to_session(
                    runner,
                    target_session,
                    msg_body,
                    sender_name=sender_name,
                    sender_id=sender_id,
                    message_id=message_id,
                    thread_id=thread_id,
                    reply_to=reply_to,
                    delivery="queue",
                    kind=kind,
                ),
                20.0,
            )
        except Exception as exc:  # noqa: BLE001
            from persistence.core.errors import AuthorityRefusal

            if isinstance(exc, AuthorityRefusal):
                status = {
                    "not_found": 404,
                    "permission_denied": 403,
                    "runtime_draining": 503,
                }.get(exc.reason, 400)
                detail = exc.detail or f"target session {target_session!r} is not available on this host"
                if exc.reason == "not_found":
                    detail = (
                        f"target session {target_session!r} was not found on this host "
                        f"({exc.detail or 'unknown session'}); check the address or reply from your final response"
                    )
                return _json(self, status, {"ok": False, "error": exc.reason, "detail": detail})
            raise
        try:
            store.create_message(
                sender_host=sender_host,
                sender_agent=sender_agent,
                sender_session=sender_session,
                to_sessions=[target_session],
                kind=kind,
                body=msg_body,
                target_session_id=receipt.get("session_id") or target_session,
                target_host="",
                target_admission_id=receipt.get("admission_id"),
                status=receipt.get("status") or "queued",
                notify=bool(payload.get("notify", True)),
                reply_to=reply_to,
                thread_id=thread_id,
                thread_home=str(payload.get("thread_home") or ""),
                group_id=str(payload.get("group_id") or "") or None,
                refs=refs,
                trace=payload.get("trace"),
                message_id=message_id,
            )
            try:
                from . import service as _svc
                _svc.append_thread_row(store, store.get_message(message_id) or {})
            except Exception:  # noqa: BLE001
                pass
        except Exception:  # noqa: BLE001 - duplicate message id raced; return existing
            existing = store.get_message(message_id)
            if existing is None:
                raise
        audit.record("message_in", message_id=message_id, peer=peer["host"], session=target_session)
        return _json(self, 200, {
            "ok": True,
            "message_id": message_id,
            "admission_id": receipt.get("admission_id"),
            "session_id": receipt.get("session_id") or target_session,
            "target_session_id": receipt.get("target_session_id") or target_session,
            "status": receipt.get("status") or "queued",
        })

    def _cancel_message(self, path: str, body: bytes):
        peer, why = self._peer(body)
        if peer is None:
            return _json(self, 401 if why != "unknown_host" else 403, {"ok": False, "error": why})
        message_id = path[len("/h2/v1/messages/"):-len("/cancel")].strip("/")
        store = self.server.store
        row = store.get_message(message_id)
        if row is None or row.get("sender_host") != peer["host"]:
            return _json(self, 404, {"ok": False, "error": "not_found"})
        payload = self._json_body(body) or {}
        from . import service

        try:
            result = service.handle_cancel(
                {"handle": message_id, "interrupt": bool(payload.get("interrupt"))}, {}
            )
        except Exception as exc:  # noqa: BLE001
            return _json(self, 409, {"ok": False, "error": "cancel_refused", "detail": str(exc)[:200]})
        return _json(self, 200, {
            "ok": True,
            "message_id": message_id,
            "status": result.get("status"),
            "outcome": result.get("outcome"),
            "error": result.get("error"),
        })

    def _get_thread(self, path: str, query: dict):
        peer, why = self._peer(b"")
        if peer is None:
            return _json(self, 401 if why != "unknown_host" else 403, {"ok": False, "error": why})
        thread_id = urllib.parse.unquote(path[len("/h2/v1/threads/"):].strip("/"))
        store = self.server.store
        limit = max(1, min(int(query.get("limit") or 20), 100))
        before = int(query["before"]) if query.get("before") else None
        since = int(query["since"]) if query.get("since") else None
        rows = store.thread_log_rows(thread_id, limit=limit, before=before, since=since)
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
        return _json(self, 200, {
            "ok": True, "thread_id": thread_id, "home": self.server.cfg["host_name"],
            "participants": summary.get("participants") or [],
            "turns_used": summary.get("turns_used") or 0,
            "max_turns": int(self.server.cfg.get("max_thread_turns") or 50),
            "messages": messages, "count": len(messages),
            "oldest_seq": messages[0]["seq"] if messages else None,
            "newest_seq": messages[-1]["seq"] if messages else None,
        })

    def _append_thread(self, path: str, body: bytes):
        peer, why = self._peer(body)
        if peer is None:
            return _json(self, 401 if why != "unknown_host" else 403, {"ok": False, "error": why})
        thread_id = urllib.parse.unquote(path[len("/h2/v1/threads/"):-len("/messages")].strip("/"))
        payload = self._json_body(body)
        if payload is None or payload.get("protocol") != "h2-thread-v1" or not payload.get("message_id"):
            return _json(self, 400, {"ok": False, "error": "invalid_thread_message"})
        store = self.server.store
        reply_to = payload.get("reply_to")
        if reply_to:
            parent = store.get_message(reply_to)
            if parent is not None and parent.get("group_id") and not parent.get("is_group"):
                reply_to = parent["group_id"]
        row = {
            "id": payload["message_id"], "thread_id": thread_id,
            "sender_host": payload.get("sender_host") or peer["host"],
            "sender_agent": payload.get("sender_agent") or "",
            "sender_session": payload.get("sender_session") or "",
            "to_json": json.dumps(payload.get("to") or []),
            "kind": payload.get("kind") or "request",
            "reply_to": reply_to,
            "trace_json": json.dumps(payload.get("trace") or {}),
            "refs_json": json.dumps(payload.get("refs") or []),
            "preview": payload.get("preview") or "",
            "body": payload.get("body") or "",
            "body_len": int(payload.get("body_len") or 0),
        }
        try:
            saved = store.append_thread_message(
                thread_id, row, max_turns=int(self.server.cfg.get("max_thread_turns") or 50),
                reply_to=reply_to,
            )
        except ValueError as exc:
            return _json(self, 400, {"ok": False, "error": str(exc), "detail": str(exc)})
        summary = store.thread_log_summary(thread_id)
        return _json(self, 200, {"ok": True, "seq": saved["seq"],
                                 "turns_used": summary.get("turns_used") or 0})

    def _notify_message(self, path: str, body: bytes):
        peer, why = self._peer(body)
        if peer is None:
            return _json(self, 401 if why != "unknown_host" else 403, {"ok": False, "error": why})
        message_id = path[len("/h2/v1/messages/"):-len("/notify")].strip("/")
        store = self.server.store
        row = store.get_message(message_id)
        if row is None or row.get("target_host") != peer["host"]:
            return _json(self, 404, {"ok": False, "error": "not_found"})
        from . import remote

        try:
            row = remote.status_remote(store, row, timeout=10.0)
        except Exception as exc:  # noqa: BLE001
            return _json(self, 502, {"ok": False, "error": "status_refresh_failed", "detail": str(exc)[:200]})
        return _json(self, 200, {
            "ok": True,
            "message_id": message_id,
            "status": row.get("status"),
            "outcome": row.get("outcome"),
        })

    def _create_session(self, body: bytes):
        peer, why = self._peer(body)
        if peer is None:
            return _json(self, 401 if why != "unknown_host" else 403, {"ok": False, "error": why})
        payload = self._json_body(body) or {}
        from . import gateway_bridge as bridge

        runner = bridge.get_runner()
        if runner is None:
            return _json(self, 503, {"ok": False, "error": "gateway_unavailable"})
        try:
            result = bridge._run_on_loop(
                runner,
                bridge.create_local_session(
                    runner, title=payload.get("title") or None, agent=payload.get("agent") or None
                ),
                25.0,
            )
        except Exception as exc:  # noqa: BLE001
            return _json(self, 400, {"ok": False, "error": str(exc)[:200]})
        return _json(self, 200, {"ok": True, **result})


class H2HTTPServer:
    """Threaded H2 peer-to-peer listener (HTTP or HTTPS)."""

    def __init__(self, ctx=None) -> None:
        self.ctx = ctx
        self.cfg = settings()
        self._server: _Server | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> bool:
        host = self.cfg["listen_host"]
        port = int(self.cfg["listen_port"])
        if port <= 0:
            return False
        try:
            from . import service

            store = service.get_store()
            httpd = _Server((host, port), _Handler, store=store, ctx=self.ctx, cfg=self.cfg)
            cert, key = self.cfg.get("tls_cert"), self.cfg.get("tls_key")
            if cert and key:
                ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                ctx.load_cert_chain(certfile=cert, keyfile=key)
                httpd.socket = ctx.wrap_socket(httpd.socket, server_side=True)
        except Exception:  # noqa: BLE001
            logger.warning("H2 listener could not bind %s:%s", host, port, exc_info=True)
            return False
        self._server = httpd
        self._thread = threading.Thread(
            target=httpd.serve_forever, kwargs={"poll_interval": 0.5}, name="h2-http", daemon=True
        )
        self._thread.start()
        scheme = "https" if (self.cfg.get("tls_cert") and self.cfg.get("tls_key")) else "http"
        logger.info("H2 HTTP%s listener started at %s://%s:%s (host=%s)",
                    "S" if scheme == "https" else "", scheme, host, port, self.cfg["host_name"])
        return True

    def close(self) -> None:
        if self._server is not None:
            try:
                self._server.shutdown()
                self._server.server_close()
            except Exception:  # noqa: BLE001
                pass
            self._server = None

"""H2 plugin-owned message store (SQLite, separate from Hermes state.db).

Stores envelope rows (requests, replies, notifications), thread correlation and
paged bodies. The store is deliberately independent of Hermes core storage so
the plugin can evolve without schema conflicts.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path


def db_path() -> Path:
    from hermes_constants import get_hermes_home

    return Path(get_hermes_home()) / "h2" / "h2.db"


def _connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path.parent, 0o700)
    except OSError:
        pass
    conn = sqlite3.connect(str(path), timeout=10.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=10000")
    except sqlite3.Error:
        pass
    return conn


_SCHEMA = """
CREATE TABLE IF NOT EXISTS h2_messages (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    sender_host TEXT NOT NULL,
    sender_agent TEXT NOT NULL,
    sender_session TEXT NOT NULL,
    to_json TEXT NOT NULL,
    kind TEXT NOT NULL,
    reply_to TEXT,
    trace_json TEXT NOT NULL,
    refs_json TEXT NOT NULL,
    idempotency_key TEXT,
    body TEXT NOT NULL,
    preview TEXT NOT NULL,
    body_len INTEGER NOT NULL,
    target_session_id TEXT,
    target_admission_id TEXT,
    status TEXT NOT NULL,
    outcome TEXT,
    error TEXT,
    reply_message_id TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_h2_messages_thread ON h2_messages(thread_id, seq);
CREATE INDEX IF NOT EXISTS idx_h2_messages_target ON h2_messages(target_session_id);
CREATE INDEX IF NOT EXISTS idx_h2_messages_admission ON h2_messages(target_admission_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_h2_messages_idem
    ON h2_messages(sender_session, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
CREATE TABLE IF NOT EXISTS h2_peers (
    host TEXT PRIMARY KEY,
    url TEXT NOT NULL,
    public_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    agents_json TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'active',
    direction TEXT,
    paired_at REAL NOT NULL,
    last_seen REAL
);
CREATE TABLE IF NOT EXISTS h2_pair_requests (
    request_id TEXT PRIMARY KEY,
    direction TEXT NOT NULL,
    host TEXT NOT NULL,
    url TEXT,
    public_key TEXT,
    fingerprint TEXT,
    agents_json TEXT NOT NULL DEFAULT '[]',
    state TEXT NOT NULL,
    nonce TEXT,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    acceptance_json TEXT,
    error TEXT
);
CREATE TABLE IF NOT EXISTS h2_notifications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL,
    target_host TEXT,
    target_agent TEXT,
    target_session TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL NOT NULL DEFAULT 0,
    admission_id TEXT,
    created_at REAL NOT NULL,
    delivered_at REAL,
    last_error TEXT,
    UNIQUE(message_id, target_session)
);
CREATE INDEX IF NOT EXISTS idx_h2_notifications_due ON h2_notifications(state, next_attempt_at);
CREATE TABLE IF NOT EXISTS h2_thread_log (
    thread_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    message_id TEXT NOT NULL,
    sender_host TEXT NOT NULL,
    sender_agent TEXT NOT NULL,
    sender_session TEXT NOT NULL,
    to_json TEXT NOT NULL DEFAULT '[]',
    kind TEXT NOT NULL DEFAULT 'request',
    reply_to TEXT,
    trace_json TEXT NOT NULL DEFAULT '{}',
    refs_json TEXT NOT NULL DEFAULT '[]',
    preview TEXT NOT NULL DEFAULT '',
    body TEXT NOT NULL DEFAULT '',
    body_len INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    PRIMARY KEY (thread_id, message_id),
    UNIQUE (thread_id, seq)
);
"""

PREVIEW_CHARS = 600
READ_DEFAULT = 2000
READ_MAX = 8000


def _preview(text: str, limit: int = PREVIEW_CHARS) -> str:
    collapsed = " ".join(str(text or "").split())
    if len(collapsed) <= limit:
        return collapsed
    return collapsed[: max(0, limit - 1)].rstrip() + "…"


def _row(row: sqlite3.Row | None) -> dict | None:
    return dict(row) if row is not None else None


class Store:
    def __init__(self, path: Path | None = None) -> None:
        self.path = Path(path) if path is not None else db_path()
        self._lock = threading.RLock()
        self._conn = _connect(self.path)
        with self._lock:
            self._conn.executescript(_SCHEMA)
            self._migrate()
            self._conn.commit()

    def _migrate(self) -> None:
        cols = {row[1] for row in self._conn.execute("PRAGMA table_info(h2_messages)")}
        for name, ddl in (
            ("target_host", "TEXT"),
            ("remote_state", "TEXT"),
            ("attempts", "INTEGER DEFAULT 0"),
            ("next_attempt_at", "REAL"),
            ("notify", "INTEGER DEFAULT 1"),
            ("consumed_at", "REAL"),
            ("consumed_by", "TEXT"),
            ("remote_push_state", "TEXT"),
            ("remote_push_attempts", "INTEGER DEFAULT 0"),
            ("remote_push_next_at", "REAL"),
            ("remote_push_error", "TEXT"),
            ("thread_home", "TEXT"),
            ("group_id", "TEXT"),
            ("is_group", "INTEGER DEFAULT 0"),
        ):
            if name not in cols:
                self._conn.execute(f"ALTER TABLE h2_messages ADD COLUMN {name} {ddl}")

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except sqlite3.Error:
                pass

    # ── writes ────────────────────────────────────────────────────────────
    def create_message(
        self,
        *,
        sender_host: str,
        sender_agent: str,
        sender_session: str,
        to_sessions: list[str],
        kind: str,
        body: str,
        target_session_id: str | None = None,
        target_host: str | None = None,
        target_admission_id: str | None = None,
        status: str = "queued",
        outcome: str | None = None,
        notify: bool = True,
        reply_to: str | None = None,
        thread_id: str | None = None,
        thread_home: str | None = None,
        group_id: str | None = None,
        is_group: bool = False,
        refs: list[str] | None = None,
        idempotency_key: str | None = None,
        trace: dict | None = None,
        message_id: str | None = None,
    ) -> tuple[dict, bool]:
        """Insert a message row. Returns ``(row, created)``; an idempotent retry
        returns the existing row with ``created=False``."""
        now = time.time()
        body = str(body or "")
        if idempotency_key is not None:
            idempotency_key = str(idempotency_key).strip() or None
        with self._lock:
            conn = self._conn
            if idempotency_key is not None:
                existing = conn.execute(
                    "SELECT * FROM h2_messages WHERE sender_session = ? AND idempotency_key = ?",
                    (sender_session, idempotency_key),
                ).fetchone()
                if existing is not None:
                    return dict(existing), False
            mid = message_id or f"h2-{uuid.uuid4().hex}"
            if thread_id is None:
                thread_id = f"thr-{uuid.uuid4().hex}"
            if reply_to:
                parent = conn.execute("SELECT thread_id, trace_json FROM h2_messages WHERE id = ?", (reply_to,)).fetchone()
                if parent is not None:
                    thread_id = parent["thread_id"]
                    if trace is None:
                        try:
                            parent_trace = json.loads(parent["trace_json"])
                        except ValueError:
                            parent_trace = {}
                        root = parent_trace.get("root") or reply_to
                        via = list(parent_trace.get("via") or [])
                        via.append(reply_to)
                        trace = {"root": root, "via": via, "depth": len(via)}
            if trace is None:
                trace = {"root": mid, "via": [], "depth": 0}
            seq = int(conn.execute(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM h2_messages WHERE thread_id = ?", (thread_id,)
            ).fetchone()[0])
            conn.execute(
                "INSERT INTO h2_messages (id, thread_id, seq, sender_host, sender_agent, sender_session,"
                " to_json, kind, reply_to, trace_json, refs_json, idempotency_key, body, preview, body_len,"
                " target_session_id, target_host, target_admission_id, status, outcome, notify,"
                " thread_home, group_id, is_group, created_at, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    mid, thread_id, seq, sender_host, sender_agent, sender_session,
                    json.dumps(list(to_sessions)), kind, reply_to,
                    json.dumps(trace, separators=(",", ":")),
                    json.dumps(list(refs or [])), idempotency_key,
                    body, _preview(body), len(body), target_session_id, target_host,
                    target_admission_id, status, outcome, 1 if notify else 0,
                    thread_home, group_id, 1 if is_group else 0, now, now,
                ),
            )
            conn.commit()
            return dict(conn.execute("SELECT * FROM h2_messages WHERE id = ?", (mid,)).fetchone()), True

    def update_status(
        self,
        message_id: str,
        *,
        status: str | None = None,
        outcome: str | None = None,
        error: str | None = None,
        admission_id: str | None = None,
        reply_message_id: str | None = None,
        target_host: str | None = None,
        attempts: int | None = None,
        next_attempt_at: float | None = None,
    ) -> dict | None:
        with self._lock:
            sets: list[str] = ["updated_at = ?"]
            vals: list[object] = [time.time()]
            for col, val in (("status", status), ("outcome", outcome), ("error", error),
                             ("target_admission_id", admission_id), ("reply_message_id", reply_message_id),
                             ("target_host", target_host), ("attempts", attempts),
                             ("next_attempt_at", next_attempt_at)):
                if val is not None:
                    sets.append(f"{col} = ?")
                    vals.append(val)
            vals.append(message_id)
            self._conn.execute(f"UPDATE h2_messages SET {', '.join(sets)} WHERE id = ?", vals)
            self._conn.commit()
            return _row(self._conn.execute("SELECT * FROM h2_messages WHERE id = ?", (message_id,)).fetchone())

    def record_reply(
        self,
        *,
        parent_id: str,
        body: str,
        sender_host: str,
        sender_agent: str,
        sender_session: str,
    ) -> dict | None:
        """Store a reply message under the parent's thread and settle the parent."""
        parent = self.get_message(parent_id)
        if parent is None:
            return None
        reply, _ = self.create_message(
            sender_host=sender_host,
            sender_agent=sender_agent,
            sender_session=sender_session,
            to_sessions=[parent["sender_session"]],
            kind="reply",
            body=body,
            target_session_id=parent["sender_session"],
            status="done",
            outcome="completed",
            notify=False,
            reply_to=parent_id,
            thread_id=parent["thread_id"],
            thread_home=parent.get("thread_home"),
            group_id=None,
        )
        self.update_status(parent_id, status="done", outcome="completed", error="", reply_message_id=reply["id"])
        return reply

    # ── reads ─────────────────────────────────────────────────────────────
    def get_message(self, message_id: str) -> dict | None:
        with self._lock:
            return _row(self._conn.execute("SELECT * FROM h2_messages WHERE id = ?", (message_id,)).fetchone())

    def get_by_admission(self, admission_id: str) -> dict | None:
        with self._lock:
            return _row(self._conn.execute(
                "SELECT * FROM h2_messages WHERE target_admission_id = ?", (admission_id,)
            ).fetchone())

    def find_idempotent(self, sender_session: str, idempotency_key: str | None) -> dict | None:
        if not idempotency_key:
            return None
        with self._lock:
            return _row(self._conn.execute(
                "SELECT * FROM h2_messages WHERE sender_session = ? AND idempotency_key = ?",
                (sender_session, idempotency_key),
            ).fetchone())

    def latest_inbound(self, session_id: str) -> dict | None:
        """Latest H2 message targeted at *session_id* (for ambient context defaults)."""
        with self._lock:
            return _row(self._conn.execute(
                "SELECT * FROM h2_messages WHERE target_session_id = ? AND kind != 'reply'"
                " ORDER BY created_at DESC LIMIT 1",
                (session_id,),
            ).fetchone())

    def list_thread(
        self,
        thread_id: str,
        *,
        limit: int = 20,
        before: int | None = None,
        since: int | None = None,
    ) -> list[dict]:
        sql = "SELECT * FROM h2_messages WHERE thread_id = ?"
        vals: list[object] = [thread_id]
        if before is not None:
            sql += " AND seq < ?"
            vals.append(int(before))
        if since is not None:
            sql += " AND seq > ?"
            vals.append(int(since))
        sql += " ORDER BY seq DESC LIMIT ?"
        vals.append(int(limit))
        with self._lock:
            rows = self._conn.execute(sql, vals).fetchall()
        return list(reversed([dict(r) for r in rows]))

    def read_body(self, message_id: str, *, offset: int = 0, limit: int = READ_DEFAULT) -> dict | None:
        row = self.get_message(message_id)
        if row is None:
            return None
        body = row["body"]
        limit = max(1, min(int(limit), READ_MAX))
        offset = max(0, int(offset))
        text = body[offset:offset + limit]
        next_offset = offset + len(text)
        return {
            "message_id": message_id,
            "offset": offset,
            "limit": limit,
            "total_chars": len(body),
            "text": text,
            "truncated": next_offset < len(body),
            "next_offset": next_offset if next_offset < len(body) else None,
        }

    # ── peers / pairing ──────────────────────────────────────────────────────
    def peer_upsert(
        self,
        *,
        host: str,
        url: str,
        public_key: str,
        fingerprint: str,
        agents: list[str] | None = None,
        direction: str | None = None,
    ) -> dict:
        now = time.time()
        with self._lock:
            self._conn.execute(
                "INSERT INTO h2_peers (host, url, public_key, fingerprint, agents_json, status, direction,"
                " paired_at, last_seen) VALUES (?, ?, ?, ?, ?, 'active', ?, ?, ?)"
                " ON CONFLICT(host) DO UPDATE SET url=excluded.url, public_key=excluded.public_key,"
                " fingerprint=excluded.fingerprint, agents_json=excluded.agents_json, status='active',"
                " direction=COALESCE(excluded.direction, h2_peers.direction), paired_at=excluded.paired_at",
                (host, url, public_key, fingerprint, json.dumps(sorted(agents or [])), direction, now, now),
            )
            self._conn.commit()
            return dict(self._conn.execute("SELECT * FROM h2_peers WHERE host = ?", (host,)).fetchone())

    def peer_get(self, host: str) -> dict | None:
        with self._lock:
            return _row(self._conn.execute(
                "SELECT * FROM h2_peers WHERE host = ? AND status = 'active'", (host,)
            ).fetchone())

    def peer_get_any(self, host: str) -> dict | None:
        with self._lock:
            return _row(self._conn.execute("SELECT * FROM h2_peers WHERE host = ?", (host,)).fetchone())

    def peer_list(self) -> list[dict]:
        with self._lock:
            return [dict(r) for r in self._conn.execute("SELECT * FROM h2_peers ORDER BY host")]

    def peer_remove(self, host: str) -> bool:
        with self._lock:
            cur = self._conn.execute("DELETE FROM h2_peers WHERE host = ?", (host,))
            self._conn.commit()
            return cur.rowcount > 0

    def peer_touch(self, host: str) -> None:
        with self._lock:
            self._conn.execute("UPDATE h2_peers SET last_seen = ? WHERE host = ?", (time.time(), host))
            self._conn.commit()

    def pair_request_create(
        self,
        *,
        request_id: str,
        direction: str,
        host: str,
        url: str | None,
        public_key: str | None,
        fingerprint: str | None,
        agents: list[str] | None = None,
        nonce: str | None = None,
        state: str = "pending",
        ttl: float = 600.0,
    ) -> dict:
        now = time.time()
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO h2_pair_requests (request_id, direction, host, url, public_key,"
                " fingerprint, agents_json, state, nonce, created_at, expires_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (request_id, direction, host, url, public_key, fingerprint,
                 json.dumps(sorted(agents or [])), state, nonce, now, now + ttl),
            )
            self._conn.commit()
            return dict(self._conn.execute(
                "SELECT * FROM h2_pair_requests WHERE request_id = ?", (request_id,)
            ).fetchone())

    def pair_request_get(self, request_id: str) -> dict | None:
        with self._lock:
            return _row(self._conn.execute(
                "SELECT * FROM h2_pair_requests WHERE request_id = ?", (request_id,)
            ).fetchone())

    def pair_request_update(self, request_id: str, *, state: str, acceptance=None, error: str | None = None) -> dict | None:
        with self._lock:
            self._conn.execute(
                "UPDATE h2_pair_requests SET state = ?, acceptance_json = COALESCE(?, acceptance_json),"
                " error = COALESCE(?, error) WHERE request_id = ?",
                (state, json.dumps(acceptance) if acceptance is not None else None, error, request_id),
            )
            self._conn.commit()
            return _row(self._conn.execute(
                "SELECT * FROM h2_pair_requests WHERE request_id = ?", (request_id,)
            ).fetchone())

    def pair_requests(self, *, direction: str | None = None, state: str | None = None) -> list[dict]:
        sql = "SELECT * FROM h2_pair_requests"
        clauses, vals = [], []
        if direction:
            clauses.append("direction = ?")
            vals.append(direction)
        if state:
            clauses.append("state = ?")
            vals.append(state)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY created_at DESC"
        with self._lock:
            return [dict(r) for r in self._conn.execute(sql, vals)]

    def pair_find_inbound(self, host: str, fingerprint: str | None = None) -> dict | None:
        sql = "SELECT * FROM h2_pair_requests WHERE direction = 'inbound' AND host = ?"
        vals: list[object] = [host]
        if fingerprint:
            sql += " AND fingerprint = ?"
            vals.append(fingerprint)
        sql += " ORDER BY created_at DESC LIMIT 1"
        with self._lock:
            return _row(self._conn.execute(sql, vals).fetchone())

    def mark_consumed(self, message_id: str, session_id: str) -> None:
        now = time.time()
        with self._lock:
            self._conn.execute(
                "UPDATE h2_messages SET consumed_at = COALESCE(consumed_at, ?), consumed_by = COALESCE(consumed_by, ?)"
                " WHERE id = ?",
                (now, session_id, message_id),
            )
            self._conn.execute(
                "UPDATE h2_notifications SET state = 'consumed' WHERE message_id = ? AND state = 'pending'",
                (message_id,),
            )
            self._conn.commit()

    def enqueue_notification(self, row: dict) -> dict | None:
        target = str(row.get("sender_session") or "").strip()
        if not target or target == "cli":
            return None
        now = time.time()
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO h2_notifications (message_id, target_host, target_agent,"
                " target_session, state, attempts, next_attempt_at, created_at)"
                " VALUES (?, ?, ?, ?, 'pending', 0, 0, ?)",
                (row["id"], row.get("sender_host") or "", row.get("sender_agent") or "", target, now),
            )
            self._conn.commit()
            return _row(self._conn.execute(
                "SELECT * FROM h2_notifications WHERE message_id = ? AND target_session = ?",
                (row["id"], target),
            ).fetchone())

    def terminal_messages_needing_notification(self, local_host: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT m.* FROM h2_messages m"
                " LEFT JOIN h2_notifications n ON n.message_id = m.id AND n.target_session = m.sender_session"
                " WHERE m.status IN ('done', 'failed', 'cancelled', 'unknown', 'partial')"
                " AND m.notify = 1 AND m.sender_host = ?"
                " AND m.sender_session != '' AND m.sender_session != 'cli'"
                " AND m.consumed_at IS NULL AND n.id IS NULL",
                (local_host,),
            ).fetchall()
        return [dict(r) for r in rows]

    def claim_due_notifications(self, *, now: float, limit: int = 20) -> list[dict]:
        lease = now + 60.0
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM h2_notifications WHERE"
                " (state = 'pending' AND next_attempt_at <= ?)"
                " OR (state = 'notifying' AND next_attempt_at <= ?)"
                " ORDER BY id LIMIT ?",
                (now, now, limit),
            ).fetchall()
            claimed = []
            for row in rows:
                self._conn.execute(
                    "UPDATE h2_notifications SET state = 'notifying', attempts = attempts + 1,"
                    " next_attempt_at = ? WHERE id = ?",
                    (lease, row["id"]),
                )
                claimed.append({**dict(row), "state": "notifying", "attempts": row["attempts"] + 1,
                                "next_attempt_at": lease})
            self._conn.commit()
        return claimed

    def finish_notification(self, notification_id: int, *, state: str,
                            admission_id: str | None = None, error: str | None = None,
                            next_attempt_at: float | None = None,
                            delivered_at: float | None = None) -> None:
        with self._lock:
            sets = ["state = ?"]
            vals: list[object] = [state]
            for col, value in (("admission_id", admission_id), ("last_error", error),
                               ("next_attempt_at", next_attempt_at), ("delivered_at", delivered_at)):
                if value is not None:
                    sets.append(f"{col} = ?")
                    vals.append(value)
            vals.append(notification_id)
            self._conn.execute(f"UPDATE h2_notifications SET {', '.join(sets)} WHERE id = ?", vals)
            self._conn.commit()

    def list_notifications(self, *, message_id: str | None = None) -> list[dict]:
        sql = "SELECT * FROM h2_notifications"
        vals: list[object] = []
        if message_id:
            sql += " WHERE message_id = ?"
            vals.append(message_id)
        sql += " ORDER BY id"
        with self._lock:
            return [dict(r) for r in self._conn.execute(sql, vals).fetchall()]

    def local_open_rows(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM h2_messages WHERE (target_host IS NULL OR target_host = '')"
                " AND target_admission_id IS NOT NULL"
                " AND status NOT IN ('done', 'failed', 'cancelled', 'unknown') ORDER BY created_at"
            ).fetchall()
        return [dict(r) for r in rows]

    def inbound_rows_needing_push(self, local_host: str, *, now: float) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM h2_messages WHERE sender_host != ? AND sender_host != ''"
                " AND (target_host IS NULL OR target_host = '') AND notify = 1"
                " AND status IN ('done', 'failed', 'cancelled', 'unknown')"
                " AND COALESCE(remote_push_state, '') NOT IN ('done', 'skipped')"
                " AND (remote_push_next_at IS NULL OR remote_push_next_at <= ?)"
                " ORDER BY created_at",
                (local_host, now),
            ).fetchall()
        return [dict(r) for r in rows]

    def update_remote_push(self, message_id: str, *, state: str, attempts: int = 0,
                           next_at: float | None = None, error: str | None = None) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE h2_messages SET remote_push_state = ?, remote_push_attempts = ?,"
                " remote_push_next_at = COALESCE(?, remote_push_next_at),"
                " remote_push_error = COALESCE(?, remote_push_error) WHERE id = ?",
                (state, attempts, next_at, error, message_id),
            )
            self._conn.commit()

    # ── M4: threads / groups ─────────────────────────────────────────────────
    def append_thread_message(self, thread_id: str, row: dict, *, max_turns: int | None = None,
                              reply_to: str | None = None, trace: dict | None = None) -> dict:
        now = time.time()
        mid = row["id"]
        with self._lock:
            existing = self._conn.execute(
                "SELECT * FROM h2_thread_log WHERE thread_id = ? AND message_id = ?", (thread_id, mid)
            ).fetchone()
            if existing is not None:
                return dict(existing)
            seq = int(self._conn.execute(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM h2_thread_log WHERE thread_id = ?", (thread_id,)
            ).fetchone()[0])
            if max_turns is not None and seq > int(max_turns):
                raise ValueError("loop_guard_thread_turns")
            self._conn.execute(
                "INSERT INTO h2_thread_log (thread_id, seq, message_id, sender_host, sender_agent,"
                " sender_session, to_json, kind, reply_to, trace_json, refs_json, preview, body,"
                " body_len, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    thread_id, seq, mid, row.get("sender_host") or "", row.get("sender_agent") or "",
                    row.get("sender_session") or "", row.get("to_json") or "[]", row.get("kind") or "request",
                    reply_to if reply_to is not None else row.get("reply_to"),
                    json.dumps(trace if trace is not None else json.loads(row.get("trace_json") or "{}"),
                               separators=(",", ":")),
                    row.get("refs_json") or "[]", row.get("preview") or "", row.get("body") or "",
                    int(row.get("body_len") or len(row.get("body") or "")), now,
                ),
            )
            self._conn.commit()
            return dict(self._conn.execute(
                "SELECT * FROM h2_thread_log WHERE thread_id = ? AND message_id = ?", (thread_id, mid)
            ).fetchone())

    def thread_log_rows(self, thread_id: str, *, limit: int = 20, before: int | None = None,
                        since: int | None = None) -> list[dict]:
        sql = "SELECT * FROM h2_thread_log WHERE thread_id = ?"
        vals: list[object] = [thread_id]
        if before is not None:
            sql += " AND seq < ?"
            vals.append(int(before))
        if since is not None:
            sql += " AND seq > ?"
            vals.append(int(since))
        sql += " ORDER BY seq DESC LIMIT ?"
        vals.append(int(limit))
        with self._lock:
            rows = self._conn.execute(sql, vals).fetchall()
        return list(reversed([dict(r) for r in rows]))

    def thread_log_summary(self, thread_id: str) -> dict:
        with self._lock:
            rows = self._conn.execute(
                "SELECT sender_host, sender_agent, sender_session, to_json FROM h2_thread_log WHERE thread_id = ?",
                (thread_id,),
            ).fetchall()
            max_seq = self._conn.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM h2_thread_log WHERE thread_id = ?", (thread_id,)
            ).fetchone()[0]
        participants = {}
        for row in rows:
            key = (row["sender_host"], row["sender_agent"], row["sender_session"])
            participants[key] = True
            for target in json.loads(row["to_json"] or "[]"):
                if isinstance(target, str) and "/" in target:
                    host, _, session = target.partition("/")
                    participants[(host, "", session)] = True
        return {
            "turns_used": int(max_seq),
            "participants": [
                {"host": h, "agent": a, "session": s} for (h, a, s) in sorted(participants)
            ],
        }

    def thread_home_local(self, thread_id: str) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT thread_home FROM h2_messages WHERE thread_id = ? AND thread_home IS NOT NULL"
                " ORDER BY created_at LIMIT 1",
                (thread_id,),
            ).fetchone()
        return row["thread_home"] if row is not None else None

    def group_children(self, group_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM h2_messages WHERE group_id = ? AND COALESCE(is_group, 0) = 0"
                " ORDER BY created_at, id",
                (group_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    def open_group_rows(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM h2_messages WHERE is_group = 1"
                " AND status NOT IN ('done', 'partial', 'failed', 'cancelled', 'unknown')"
            ).fetchall()
        return [dict(r) for r in rows]

    def remote_pending_messages(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM h2_messages WHERE target_host IS NOT NULL AND target_host != ''"
                " ORDER BY created_at"
            ).fetchall()
        return [dict(r) for r in rows]

    @staticmethod
    def public_row(row: dict, *, with_preview: bool = True) -> dict:
        out = {
            "id": row["id"],
            "thread": row["thread_id"],
            "seq": row["seq"],
            "from": {
                "host": row["sender_host"],
                "agent": row["sender_agent"],
                "session": row["sender_session"],
            },
            "to": json.loads(row["to_json"]),
            "kind": row["kind"],
            "reply_to": row["reply_to"],
            "refs": json.loads(row["refs_json"] or "[]"),
            "trace": json.loads(row["trace_json"] or "{}"),
            "status": row["status"],
            "outcome": row["outcome"],
            "error": row["error"] or None,
            "created_at": row["created_at"],
            "body_chars": row["body_len"],
            "reply_message_id": row["reply_message_id"],
            "target_host": row.get("target_host") or None,
            "notify": bool(int(row.get("notify", 1) if row.get("notify") is not None else 1)),
            "consumed": bool(row.get("consumed_at")),
        }
        if with_preview:
            out["preview"] = row["preview"]
        return out

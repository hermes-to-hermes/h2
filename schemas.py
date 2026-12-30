"""Tool schemas for the H2 toolset."""
from __future__ import annotations

from typing import Any


def _schema(name: str, description: str, properties: dict[str, Any], required: list[str] | None = None) -> dict:
    params: dict[str, Any] = {"type": "object", "properties": properties}
    if required:
        params["required"] = required
    return {"name": name, "description": description, "parameters": params}


_STR = {"type": "string"}
_INT = {"type": "integer"}
_NUM = {"type": "number"}
_BOOL = {"type": "boolean"}

SEND = _schema(
    "h2_send",
    "Send an H2 message to an existing session of this Hermes host or a paired remote host "
    "('to' is an explicit session id or '<host>/<session-id>'; no default recipient). Prefer H2 "
    "for peers that are H2-paired. Returns a handle immediately; use h2_await/h2_status for the reply "
    "and h2_read for the full body.",
    {
        "to": {"anyOf": [{"type": "string"}, {"type": "array", "items": {"type": "string"}}],
               "description": "Target session id(s): explicit session id(s) or '<host>/<session-id>' (no default)."},
        "body": {**_STR, "description": "Message body."},
        "kind": {**_STR, "enum": ["request", "notify", "reply"], "description": "Message kind (default request)."},
        "reply_to": {**_STR, "description": "Parent message id (optional)."},
        "thread": {**_STR, "description": "Thread id (optional; inherited from reply_to/ambient context)."},
        "refs": {"type": "array", "items": _STR, "description": "Optional cited message ids."},
        "idempotency_key": {**_STR, "description": "Retry key: the same key returns the original handle."},
        "notify": {
            **_BOOL,
            "description": "Wake the sender session when the handle finishes (default true for request/reply, false for notify).",
        },
        "delivery": {
            **_STR,
            "enum": ["queue", "steer", "interrupt"],
            "description": "Busy target behavior: queue (default), steer into the running turn, or interrupt it before queuing.",
        },
    },
    required=["to", "body"],
)

AWAIT = _schema(
    "h2_await",
    "Wait for an H2 handle to complete and return a bounded summary (status, preview, reply message id). "
    "The full reply body is fetched with h2_read(reply.message_id).",
    {
        "handle": {**_STR, "description": "Handle returned by h2_send."},
        "mode": {**_STR, "enum": ["all", "any"], "description": "For fan-out group handles: wait for all deliveries (default) or any."},
        "timeout": {**_NUM, "description": "Seconds to wait (default 60, max 600)."},
    },
    required=["handle"],
)

AWAIT_MANY = _schema(
    "h2_await_many",
    "Wait for several H2 handles. mode='all' waits for every handle (up to timeout), "
    "mode='any' returns when at least one completes.",
    {
        "handles": {"type": "array", "items": _STR, "description": "Handles returned by h2_send."},
        "mode": {**_STR, "enum": ["all", "any"], "description": "Aggregation mode (default all)."},
        "timeout": {**_NUM, "description": "Seconds to wait (default 60, max 600)."},
    },
    required=["handles"],
)

STATUS = _schema(
    "h2_status",
    "Read the current status of one H2 handle (queued/running/done/failed/cancelled) with a bounded preview.",
    {"handle": {**_STR, "description": "Handle returned by h2_send."}},
    required=["handle"],
)

CANCEL = _schema(
    "h2_cancel",
    "Cancel a queued H2 message, or interrupt its running turn when interrupt=true. "
    "By default a running turn is left alone and the call reports that interrupt=true is needed.",
    {
        "handle": {**_STR, "description": "Handle returned by h2_send."},
        "interrupt": {**_BOOL, "description": "Stop the running turn if the handle is already running."},
    },
    required=["handle"],
)

READ = _schema(
    "h2_read",
    "Read a bounded page of an H2 message body (requests and replies). Use offset/limit to page "
    "through long bodies, like terminal output.",
    {
        "message_id": {**_STR, "description": "Message id (the handle or a reply message id)."},
        "offset": {**_INT, "description": "Character offset (default 0)."},
        "limit": {**_INT, "description": "Characters to return (default 2000, max 8000)."},
    },
    required=["message_id"],
)

THREAD = _schema(
    "h2_thread",
    "Read a compact, paged view of an H2 thread (message ids, senders, kinds, previews — not full bodies).",
    {
        "thread_id": {**_STR, "description": "Thread id."},
        "limit": {**_INT, "description": "Messages to return (default 20, max 100)."},
        "before": {**_INT, "description": "Only messages with seq < before."},
        "since": {**_INT, "description": "Only messages with seq > since."},
    },
    required=["thread_id"],
)

LIST = _schema(
    "h2_list",
    "List Hermes sessions for explicit H2 addressing. Defaults to this host; pass host=<peer> to list "
    "a paired remote host's sessions (see h2_peers; prefer H2 for peers that are H2-paired). "
    "Cursor-paged and bounded.",
    {
        "host": {**_STR, "description": "Optional paired host name (default local host)."},
        "query": {**_STR, "description": "Optional substring filter over id/title/source/preview."},
        "limit": {**_INT, "description": "Sessions to return (default 20, max 100)."},
        "cursor": {**_STR, "description": "Cursor from a previous h2_list result."},
    },
)

OPEN = _schema(
    "h2_open",
    "Create a new normal Hermes session (Desktop-visible, human can open and interject) on this host "
    "or a paired remote host, and return its session id.",
    {
        "host": {**_STR, "description": "Optional paired host name (default local host)."},
        "title": {**_STR, "description": "Optional title (unique names get a #N suffix)."},
        "agent": {**_STR, "description": "Optional named profile/agent."},
    },
)

PAIR = _schema(
    "h2_pair",
    "Pair with another Hermes host (host-wide trust). Fetches the host's self-signed identity, asks "
    "the user to approve the host name/url/fingerprint/agents, sends a signed request and waits for "
    "the peer's approval (signed acceptance).",
    {
        "host": {**_STR, "description": "Host name the peer identifies as."},
        "url": {**_STR, "description": "Peer H2 base URL, e.g. https://host:9950."},
        "timeout": {**_NUM, "description": "Seconds to wait for the peer's decision (default config)."},
    },
    required=["host", "url"],
)

PENDING_PAIRS = _schema(
    "h2_pending_pairs",
    "List pending inbound pairing requests (and outbound requests awaiting the peer).",
    {"refresh": {**_BOOL, "description": "Also poll outbound requests (default true)."}},
)

PAIR_ACCEPT = _schema(
    "h2_pair_accept",
    "Approve a pending inbound pairing request after user confirmation; stores the signed acceptance "
    "and activates host-wide trust.",
    {
        "host": {**_STR, "description": "Initiating host name."},
        "request_id": {**_STR, "description": "Pairing request id (alternative to host)."},
    },
)

PAIR_DENY = _schema(
    "h2_pair_deny",
    "Deny a pending inbound pairing request.",
    {
        "host": {**_STR, "description": "Initiating host name."},
        "request_id": {**_STR, "description": "Pairing request id (alternative to host)."},
    },
)

UNPAIR = _schema(
    "h2_unpair",
    "Revoke a paired host (after user confirmation). Removes the peer and cancels outbound messages to it.",
    {"host": {**_STR, "description": "Paired host name to revoke."}},
    required=["host"],
)

PEERS = _schema(
    "h2_peers",
    "List active H2-paired hosts. Prefer H2 for peers that are H2-paired; use the H2 toolset for "
    "session messaging, discovery, threads, and pairing.",
    {},
)

IDENTITY = _schema(
    "h2_identity",
    "Show this host's H2 identity (host name, public URL, fingerprint, advertised agents, listener settings).",
    {},
)

ALL = {
    "h2_send": SEND,
    "h2_await": AWAIT,
    "h2_await_many": AWAIT_MANY,
    "h2_status": STATUS,
    "h2_cancel": CANCEL,
    "h2_read": READ,
    "h2_thread": THREAD,
    "h2_list": LIST,
    "h2_open": OPEN,
    "h2_pair": PAIR,
    "h2_pending_pairs": PENDING_PAIRS,
    "h2_pair_accept": PAIR_ACCEPT,
    "h2_pair_deny": PAIR_DENY,
    "h2_unpair": UNPAIR,
    "h2_peers": PEERS,
    "h2_identity": IDENTITY,
}

DESCRIPTIONS = {
    "h2_send": "Send an H2 message to a session",
    "h2_await": "Wait for an H2 handle",
    "h2_await_many": "Wait for several H2 handles",
    "h2_status": "H2 handle status",
    "h2_cancel": "Cancel/interrupt an H2 handle",
    "h2_read": "Read a bounded page of an H2 message body",
    "h2_thread": "Read an H2 thread view",
    "h2_list": "List sessions for H2 addressing (local or paired host)",
    "h2_open": "Create a session for H2 (local or paired host)",
    "h2_pair": "Pair with another Hermes host",
    "h2_pending_pairs": "List pending H2 pairing requests",
    "h2_pair_accept": "Accept an H2 pairing request",
    "h2_pair_deny": "Deny an H2 pairing request",
    "h2_unpair": "Revoke a paired H2 host",
    "h2_peers": "List paired H2 hosts",
    "h2_identity": "Show this host's H2 identity",
}

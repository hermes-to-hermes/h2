"""``hermes h2`` CLI for the H2 plugin.

Runs in the CLI process and talks to the live gateway's H2 listener over a
private Unix socket. Mirrors the M1 tool surface (plus the M0 admission-id
wait/status paths).
"""
from __future__ import annotations

import argparse
import json
import socket
import sys
from pathlib import Path


def _socket_path() -> Path:
    from hermes_constants import get_hermes_home

    return Path(get_hermes_home()) / "h2" / "gateway.sock"


def _query(op: str, params: dict, *, timeout: float = 30.0) -> dict | None:
    path = _socket_path()
    request = json.dumps({"op": op, "params": params}).encode("utf-8") + b"\n"
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
            peer.settimeout(timeout)
            peer.connect(str(path))
            peer.sendall(request)
            with peer.makefile("rb") as stream:
                raw = stream.readline()
    except (FileNotFoundError, ConnectionRefusedError):
        print(
            "H2: no gateway listener at "
            f"{path}. Is the gateway running with the h2 plugin enabled?",
            file=sys.stderr,
        )
        return None
    except (OSError, TimeoutError) as exc:
        print(f"H2: gateway IPC failed: {exc}", file=sys.stderr)
        return None
    if not raw:
        print("H2: gateway closed the connection without a response.", file=sys.stderr)
        return None
    try:
        reply = json.loads(raw.decode("utf-8"))
    except ValueError:
        print("H2: malformed gateway response.", file=sys.stderr)
        return None
    if not isinstance(reply, dict):
        print("H2: malformed gateway response.", file=sys.stderr)
        return None
    if reply.get("ok") is False:
        reason = reply.get("reason") or reply.get("error") or "refused"
        detail = reply.get("detail") or ""
        field = reply.get("field") or ""
        parts = [str(reason)]
        if field:
            parts.append(f"field={field}")
        if detail:
            parts.append(str(detail))
        print("H2 refused: " + " ".join(parts), file=sys.stderr)
        return None
    result = reply.get("result")
    return result if isinstance(result, dict) else None


def _message_from_args(args) -> str:
    message = (getattr(args, "message", None) or "").strip()
    if not message and not sys.stdin.isatty():
        message = sys.stdin.read().strip()
    return message


def _read_full(message_id: str, *, max_chars: int = 500_000) -> str:
    chunks: list[str] = []
    offset = 0
    total = 0
    while total < max_chars:
        page = _query(
            "handle_read",
            {"message_id": message_id, "offset": offset, "limit": 8000},
            timeout=15,
        )
        if page is None:
            return "".join(chunks)
        text = str(page.get("text") or "")
        chunks.append(text)
        total += len(text)
        nxt = page.get("next_offset")
        if not page.get("truncated") or nxt is None or not text:
            break
        offset = int(nxt)
    return "".join(chunks)


def _print_handle(result: dict, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(result))
        return
    head = (
        f"handle {result.get('handle') or result.get('id')} status={result.get('status')} "
        f"outcome={result.get('outcome')} thread={result.get('thread')}"
    )
    print(head)
    if result.get("preview"):
        print(f"preview: {result['preview']}")
    reply = result.get("reply")
    if isinstance(reply, dict):
        print(
            f"reply: {reply.get('preview') or ''} "
            f"(id={reply.get('message_id')}, {reply.get('chars')} chars)"
        )


def _finalize_await(result: dict) -> dict:
    """Attach the full reply body as a string ``reply``."""
    out = dict(result)
    meta = out.get("reply")
    out["reply"] = ""
    if isinstance(meta, dict) and meta.get("message_id"):
        out["reply_message_id"] = meta["message_id"]
        out["reply_preview"] = meta.get("preview")
        out["reply"] = _read_full(str(meta["message_id"]))
    elif isinstance(meta, str):
        out["reply"] = meta
    return out


def _await_handle(handle: str, timeout: float, *, mode: str = "all") -> dict | None:
    result = _query("handle_await", {"handle": handle, "timeout": timeout, "mode": mode},
                    timeout=timeout + 15)
    if result is None:
        return None
    return _finalize_await(result)


def _h2_send(args) -> int:
    targets = list(getattr(args, "to_targets", None) or [])
    message = (getattr(args, "message", None) or "").strip()
    if targets:
        if not message and getattr(args, "session_id", None):
            message = str(args.session_id).strip()
    else:
        raw = str(getattr(args, "session_id", None) or "").strip()
        targets = [t.strip() for t in raw.split(",") if t.strip()]
    if not message and not sys.stdin.isatty():
        message = sys.stdin.read().strip()
    if not message:
        print("Message required (argument or stdin).", file=sys.stderr)
        return 2
    if not targets:
        print("At least one target session id is required (positional or --to).", file=sys.stderr)
        return 2
    params = {"to": targets if len(targets) > 1 else targets[0], "body": message}
    for key in ("kind", "reply_to", "thread", "idempotency_key", "delivery"):
        value = getattr(args, key, None)
        if value:
            params[key] = value
    if getattr(args, "no_notify", False):
        params["notify"] = False
    result = _query("handle_send", params, timeout=20)
    if result is None:
        return 1
    if args.wait:
        handle = result.get("handle") or result.get("id")
        if not handle:
            print(json.dumps(result) if args.json else "H2: send returned no handle", file=sys.stderr)
            return 1
        final = _await_handle(handle, float(args.timeout or 120.0), mode=getattr(args, "mode", "all"))
        if final is None:
            return 1
        if args.json:
            print(json.dumps(final))
        else:
            _print_handle(final, as_json=False)
            print(final.get("reply") or "(no reply)")
        return 0 if final.get("status") == "done" else 1
    _print_handle(result, as_json=args.json)
    return 0


def _h2_status(args) -> int:
    arg = args.admission_id
    if arg.startswith("h2-") or arg.startswith("thr-"):
        result = _query("handle_status", {"handle": arg}, timeout=15)
        if result is None:
            return 1
        _print_handle(result, as_json=args.json)
        return 0
    params = {"admission_id": arg}
    if args.session_id:
        params["session_id"] = args.session_id
    result = _query("status", params, timeout=10)
    if result is None:
        return 1
    if args.json:
        print(json.dumps(result))
    else:
        print(
            f"{result.get('status')} outcome={result.get('outcome')} "
            f"admission={result.get('admission_id')}"
        )
        if result.get("reply"):
            print(result["reply"])
    return 0


def _h2_wait(args) -> int:
    arg = args.admission_id
    if arg.startswith("h2-") or arg.startswith("thr-"):
        timeout = float(getattr(args, "timeout", 120.0) or 120.0)
        final = _await_handle(arg, timeout)
        if final is None:
            return 1
        if args.json:
            print(json.dumps(final))
        else:
            _print_handle(final, as_json=False)
            print(final.get("reply") or "(no reply)")
        return 0 if final.get("status") == "done" else 1
    timeout = float(getattr(args, "timeout", 120.0) or 120.0)
    params = {"admission_id": arg, "timeout": timeout}
    if args.session_id:
        params["session_id"] = args.session_id
    result = _query("wait", params, timeout=timeout + 15)
    if result is None:
        return 1
    if args.json:
        print(json.dumps(result))
    else:
        print(result.get("reply") or f"status: {result.get('status')}")
    return 0 if result.get("status") == "done" else 1


def _h2_await(args) -> int:
    timeout = float(args.timeout or 60.0)
    final = _await_handle(args.handle, timeout, mode=getattr(args, "mode", "all"))
    if final is None:
        return 1
    if args.json:
        print(json.dumps(final))
    else:
        _print_handle(final, as_json=False)
        if final.get("reply"):
            print(final["reply"])
    return 0 if final.get("status") == "done" else 1


def _h2_cancel(args) -> int:
    result = _query(
        "handle_cancel",
        {"handle": args.handle, "interrupt": bool(args.interrupt)},
        timeout=30,
    )
    if result is None:
        return 1
    _print_handle(result, as_json=args.json)
    return 0


def _h2_read(args) -> int:
    result = _query(
        "handle_read",
        {"message_id": args.message_id, "offset": args.offset, "limit": args.limit},
        timeout=15,
    )
    if result is None:
        return 1
    if args.json:
        print(json.dumps(result))
        return 0
    sys.stdout.write(result.get("text") or "")
    if result.get("truncated") and result.get("next_offset") is not None:
        print(f"\n[truncated; next_offset={result['next_offset']}]", file=sys.stderr)
        return 0
    if not (result.get("text") or "").endswith("\n"):
        print()
    return 0


def _h2_thread(args) -> int:
    params = {"thread_id": args.thread_id, "limit": args.limit}
    if args.before is not None:
        params["before"] = args.before
    if args.since is not None:
        params["since"] = args.since
    result = _query("handle_thread", params, timeout=15)
    if result is None:
        return 1
    if args.json:
        print(json.dumps(result))
        return 0
    for row in result.get("messages") or []:
        sender = row.get("from") or {}
        print(
            f"{row.get('seq')} {row.get('kind')} {row.get('id')} "
            f"{sender.get('agent')}@{sender.get('host')}: {row.get('preview') or ''}"
        )
    return 0


def _h2_list(args) -> int:
    params = {"limit": args.limit}
    if getattr(args, "host", ""):
        params["host"] = args.host
    if args.query:
        params["query"] = args.query
    if args.cursor:
        params["cursor"] = args.cursor
    result = _query("handle_list", params, timeout=15)
    if result is None:
        return 1
    if args.json:
        print(json.dumps(result))
        return 0
    for s in result.get("sessions") or []:
        print(
            f"{s.get('session_id')}  {s.get('agent')}@{s.get('host')}  "
            f"[{s.get('source')}]  {s.get('title') or ''}"
        )
    if result.get("next_cursor"):
        print(f"next_cursor: {result['next_cursor']}", file=sys.stderr)
    return 0


def _h2_open(args) -> int:
    params = {}
    if getattr(args, "host", ""):
        params["host"] = args.host
    if args.title:
        params["title"] = args.title
    if args.agent:
        params["agent"] = args.agent
    result = _query("open", params, timeout=30)
    if result is None:
        return 1
    if args.json:
        print(json.dumps(result))
    else:
        print(
            f"created {result.get('session_id')} ({result.get('agent')}@{result.get('host')}) "
            f"title={result.get('title')!r}"
        )
    return 0


def _prompt(question: str) -> bool:
    sys.stderr.write(question + "\nApprove? [y/N] ")
    sys.stderr.flush()
    try:
        answer = sys.stdin.readline().strip().lower()
    except Exception:  # noqa: BLE001
        return False
    return answer in ("y", "yes")


def _h2_pair(args) -> int:
    from . import pairing, service

    try:
        doc = pairing.fetch_target(args.url)
    except Exception as exc:  # noqa: BLE001
        print(f"H2 pair failed: {exc}", file=sys.stderr)
        return 1
    if doc.get("host") != args.host:
        print(
            f"H2 pair refused: {args.url} identifies as {doc.get('host')!r}, not {args.host!r}",
            file=sys.stderr,
        )
        return 1
    agents = ", ".join(doc.get("agents") or []) or "(none)"
    question = (
        f"Pair with H2 host {doc.get('host')} at {doc.get('url')}?\n"
        f"Fingerprint: {doc.get('fingerprint')}\nAgents: {agents}"
    )
    if not _prompt(question):
        print("Pairing denied.")
        return 1
    store = service.get_store()
    try:
        pending = pairing.send_request(store, args.url, doc)
    except Exception as exc:  # noqa: BLE001
        print(f"H2 pair failed: {exc}", file=sys.stderr)
        return 1
    if args.no_wait:
        if args.json:
            print(json.dumps(pending))
        else:
            print(f"pairing request {pending['request_id']} sent to {args.host} (pending)")
        return 0
    state = pairing.wait_for_pair(
        store, pending["request_id"], timeout=args.timeout if args.timeout is not None else None
    )
    out = dict(state)
    if state.get("state") == "approved":
        peer = store.peer_get(args.host)
        if peer:
            out = {**out, "peer": pairing.peer_public(peer)}
    if args.json:
        print(json.dumps(out))
    else:
        print(f"pairing {args.host}: {state.get('state')}")
        if state.get("state") == "approved" and out.get("peer"):
            peer = out["peer"]
            print(f"paired with {peer['host']} ({peer['fingerprint']}) at {peer['url']}")
    if state.get("state") == "approved":
        return 0
    if state.get("error"):
        print(f"H2 pair: {state['error']}", file=sys.stderr)
    return 1


def _h2_pending(args) -> int:
    from . import pairing, service

    result = pairing.pending(service.get_store())
    if args.json:
        print(json.dumps(result))
        return 0
    for direction in ("inbound", "outbound"):
        rows = result.get(direction) or []
        if not rows:
            continue
        print(f"{direction}:")
        for row in rows:
            print(
                f"  {row.get('request_id')} host={row.get('host')} url={row.get('url')} "
                f"fingerprint={row.get('fingerprint')} agents={','.join(row.get('agents') or [])}"
            )
    if not (result.get("inbound") or result.get("outbound")):
        print("No pending pairing requests.")
    return 0


def _h2_accept(args) -> int:
    from . import pairing, service

    store = service.get_store()
    row = pairing.find_inbound(store, args.target)
    if row is None:
        print(f"H2 accept: no inbound pairing request for {args.target!r}", file=sys.stderr)
        return 1
    question = (
        f"Accept pairing with H2 host {row['host']} at {row.get('url') or ''}?\n"
        f"Fingerprint: {row.get('fingerprint')}\nAgents: {', '.join(json.loads(row.get('agents_json') or '[]'))}"
    )
    if not _prompt(question):
        print("Pairing denied.")
        return 1
    result = pairing.accept(store, args.target)
    print(json.dumps(result) if args.json else
          f"paired with {result['host']} ({result['fingerprint']})")
    return 0


def _h2_deny(args) -> int:
    from . import pairing, service

    result = pairing.deny(service.get_store(), args.target)
    print(json.dumps(result) if args.json else f"denied pairing request from {result['host']}")
    return 0


def _h2_unpair(args) -> int:
    from . import pairing, service

    store = service.get_store()
    peer = store.peer_get_any(args.host)
    if peer is None:
        print(f"H2 unpair: no paired host {args.host!r}", file=sys.stderr)
        return 1
    if not _prompt(f"Unpair H2 host {args.host} ({peer.get('fingerprint')})?"):
        print("Unpair cancelled.")
        return 1
    result = pairing.unpair(store, args.host)
    print(json.dumps(result) if args.json else f"unpaired {args.host}")
    return 0


def _h2_peers(args) -> int:
    from . import pairing, service

    peers = pairing.list_peers(service.get_store())
    if args.json:
        print(json.dumps({"peers": peers}))
        return 0
    for peer in peers:
        print(
            f"{peer['host']}  {peer['url']}  {peer['fingerprint']}  "
            f"agents={','.join(peer.get('agents') or [])}"
        )
    if not peers:
        print("No paired hosts.")
    return 0


def _h2_identity(args) -> int:
    from . import config, pairing

    doc = pairing.identity_doc()["document"]
    cfg = config.settings()
    if args.json:
        print(json.dumps({"identity": doc, "listener": cfg}))
        return 0
    print(f"host: {doc['host']}\nurl: {doc['url']}\nfingerprint: {doc['fingerprint']}")
    print(f"agents: {', '.join(doc.get('agents') or [])}")
    print(f"listener: {cfg['listen_host']}:{cfg['listen_port']} (tls={'yes' if cfg.get('tls_cert') and cfg.get('tls_key') else 'no'})")
    return 0


def setup_cli(parser) -> None:
    """Argparse tree for ``hermes h2``."""
    parser.description = (
        "Hermes to Hermes messaging (M1). Send attributed messages into local sessions, "
        "await replies, read bounded bodies and manage sessions."
    )
    parser.epilog = (
        "Examples:\n"
        '  hermes h2 list --query "build"\n'
        '  hermes h2 open --title "H2 session"\n'
        '  hermes h2 send <session-id> --wait "check the build"\n'
        "  hermes h2 thread <thread-id>\n"
        "  hermes h2 read <message-id> --offset 0 --limit 2000\n"
        "  hermes h2 cancel <handle> [--interrupt]\n"
        "\n"
        "Exit codes: 0 ok, 1 delivery error, 2 usage error."
    )
    parser.formatter_class = argparse.RawDescriptionHelpFormatter
    actions = parser.add_subparsers(dest="h2_action")

    send_p = actions.add_parser("send", help="Send an H2 message (single or fan-out targets)")
    send_p.add_argument("session_id", nargs="?", default=None,
                        help="Target session id (comma-separated targets allowed) or message when --to is used")
    send_p.add_argument("message", nargs="?", default=None, help="Message text (or stdin)")
    send_p.add_argument("--to", action="append", dest="to_targets", default=[],
                        help="Target address (repeatable for fan-out; replaces positional session_id)")
    send_p.add_argument("--wait", action="store_true", help="Wait for the reply after admitting")
    send_p.add_argument("--timeout", type=float, default=120.0, help="--wait timeout in seconds")
    send_p.add_argument("--sender-name", default="", help="Attribution name (display only)")
    send_p.add_argument("--sender-id", default="", help="Attribution id (display only)")
    send_p.add_argument("--kind", default="", choices=["", "request", "reply", "notify"])
    send_p.add_argument("--reply-to", default="")
    send_p.add_argument("--thread", default="")
    send_p.add_argument("--idempotency-key", default="")
    send_p.add_argument("--delivery", default="", choices=["", "queue", "steer", "interrupt"])
    send_p.add_argument("--no-notify", action="store_true",
                        help="Do not wake the sender session when the handle finishes")
    send_p.add_argument("--mode", default="all", choices=["all", "any"],
                        help="For --wait on fan-out: wait for all deliveries or any")
    send_p.add_argument("--json", action="store_true", help="Emit JSON")

    status_p = actions.add_parser("status", help="Status of an H2 handle or M0 admission")
    status_p.add_argument("admission_id", help="H2 handle (h2-…) or M0 admission id")
    status_p.add_argument("--session-id", default="", help="Target session id (M0 lookup hint)")
    status_p.add_argument("--json", action="store_true", help="Emit JSON")

    wait_p = actions.add_parser("wait", help="Wait for an H2 handle or M0 admission")
    wait_p.add_argument("admission_id", help="H2 handle (h2-…) or M0 admission id")
    wait_p.add_argument("--session-id", default="", help="(M0) target session id hint")
    wait_p.add_argument("--timeout", type=float, default=120.0, help="Timeout in seconds")
    wait_p.add_argument("--json", action="store_true", help="Emit JSON")

    await_p = actions.add_parser("await", help="Await an H2 handle and print the reply")
    await_p.add_argument("handle", help="Handle returned by send")
    await_p.add_argument("--timeout", type=float, default=60.0, help="Timeout in seconds")
    await_p.add_argument("--mode", default="all", choices=["all", "any"],
                         help="For fan-out group handles: wait for all deliveries or any")
    await_p.add_argument("--json", action="store_true", help="Emit JSON")

    cancel_p = actions.add_parser("cancel", help="Cancel a queued H2 handle or interrupt a running turn")
    cancel_p.add_argument("handle", help="Handle returned by send")
    cancel_p.add_argument("--interrupt", action="store_true", help="Interrupt the turn if already running")
    cancel_p.add_argument("--json", action="store_true", help="Emit JSON")

    read_p = actions.add_parser("read", help="Read a bounded page of an H2 message body")
    read_p.add_argument("message_id", help="Message id (handle or reply id)")
    read_p.add_argument("--offset", type=int, default=0)
    read_p.add_argument("--limit", type=int, default=2000)
    read_p.add_argument("--json", action="store_true", help="Emit JSON")

    thread_p = actions.add_parser("thread", help="Read a compact H2 thread view")
    thread_p.add_argument("thread_id", help="Thread id")
    thread_p.add_argument("--limit", type=int, default=20)
    thread_p.add_argument("--before", type=int, default=None)
    thread_p.add_argument("--since", type=int, default=None)
    thread_p.add_argument("--json", action="store_true", help="Emit JSON")

    list_p = actions.add_parser("list", help="List sessions with H2 session ids (local or paired host)")
    list_p.add_argument("--host", default="", help="Optional paired host name (default local)")
    list_p.add_argument("--query", default="", help="Substring filter")
    list_p.add_argument("--limit", type=int, default=20)
    list_p.add_argument("--cursor", default="", help="Cursor from a previous list")
    list_p.add_argument("--json", action="store_true", help="Emit JSON")

    open_p = actions.add_parser("open", help="Create a new normal session (local or paired host)")
    open_p.add_argument("--host", default="", help="Optional paired host name (default local)")
    open_p.add_argument("--title", default="", help="Optional title")
    open_p.add_argument("--agent", default="", help="Optional profile/agent name")
    open_p.add_argument("--json", action="store_true", help="Emit JSON")

    pair_p = actions.add_parser("pair", help="Pair with another Hermes host (host-wide)")
    pair_p.add_argument("host", help="Host name the peer identifies as")
    pair_p.add_argument("--url", required=True, help="Peer H2 base URL, e.g. https://host:9950")
    pair_p.add_argument("--timeout", type=float, default=None, help="Seconds to wait for peer approval")
    pair_p.add_argument("--no-wait", action="store_true", help="Send request and return pending")
    pair_p.add_argument("--json", action="store_true", help="Emit JSON")

    pending_p = actions.add_parser("pending", help="List pending H2 pairing requests")
    pending_p.add_argument("--json", action="store_true", help="Emit JSON")

    accept_p = actions.add_parser("accept", help="Accept an inbound H2 pairing request")
    accept_p.add_argument("target", help="Initiating host name or request id")
    accept_p.add_argument("--json", action="store_true", help="Emit JSON")

    deny_p = actions.add_parser("deny", help="Deny an inbound H2 pairing request")
    deny_p.add_argument("target", help="Initiating host name or request id")
    deny_p.add_argument("--json", action="store_true", help="Emit JSON")

    unpair_p = actions.add_parser("unpair", help="Revoke a paired H2 host")
    unpair_p.add_argument("host", help="Paired host name")
    unpair_p.add_argument("--json", action="store_true", help="Emit JSON")

    peers_p = actions.add_parser("peers", help="List paired H2 hosts")
    peers_p.add_argument("--json", action="store_true", help="Emit JSON")

    id_p = actions.add_parser("identity", help="Show this host's H2 identity")
    id_p.add_argument("--json", action="store_true", help="Emit JSON")


_ACTIONS = {
    "send": _h2_send,
    "status": _h2_status,
    "wait": _h2_wait,
    "await": _h2_await,
    "cancel": _h2_cancel,
    "read": _h2_read,
    "thread": _h2_thread,
    "list": _h2_list,
    "open": _h2_open,
    "pair": _h2_pair,
    "pending": _h2_pending,
    "accept": _h2_accept,
    "deny": _h2_deny,
    "unpair": _h2_unpair,
    "peers": _h2_peers,
    "identity": _h2_identity,
}


def dispatch(args) -> int:
    action = getattr(args, "h2_action", None)
    handler = _ACTIONS.get(action)
    if handler is None:
        print("hermes h2: choose send, status, wait, await, cancel, read, thread, list or open "
              "(see 'hermes h2 --help')", file=sys.stderr)
        return 2
    return handler(args)

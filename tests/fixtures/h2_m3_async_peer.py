"""M3 probe: async H2 completion notifications and wake turns (temp HERMES_HOME)."""
import asyncio
import json
import os
import shutil
import socket
import sqlite3
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

REPO = Path(os.environ.get("H2_HERMES_REPO") or (Path(os.environ.get("HERMES_HOME", str(Path.home() / ".hermes"))) / "hermes-agent"))
PLUGIN_SRC = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "tests/gateway/fixtures"))

from local_recovery_probe import daemon, rpc, websocket  # noqa: E402
from tests.fixtures.child_env import hermes_child_env  # noqa: E402
from tests.waiting import async_wait_until  # noqa: E402


def _text(value) -> str:
    if isinstance(value, list):
        return "\n".join(str(p.get("text", "")) for p in value if isinstance(p, dict))
    return str(value or "")


def _tool(messages):
    return [m for m in messages if m.get("role") == "tool"]


def _last_result(messages):
    tools = _tool(messages)
    if not tools:
        return {}
    try:
        data = json.loads(_text(tools[-1].get("content")))
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def _call(name, args):
    return {
        "role": "assistant", "content": None,
        "tool_calls": [{"id": f"call-{name}", "type": "function",
                        "function": {"name": name, "arguments": json.dumps(args)}}],
    }


class Model(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        messages = body.get("messages", [])
        if messages:
            self.server.requests.append(body)
        last = _text(next((m.get("content", "") for m in reversed(messages) if m["role"] == "user"), ""))
        reply = self._reply(messages, last)
        if not reply.get("tool_calls") and "H2 completion notice" in last:
            self.server.notifies.append(last)
        if not reply.get("tool_calls"):
            self.server.finals.append(_text(reply.get("content")))
        payload = json.dumps({
            "id": "local",
            "choices": [{"index": 0, "message": reply,
                         "finish_reason": "tool_calls" if reply.get("tool_calls") else "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
        }).encode()
        kind = "application/json"
        if body.get("stream"):
            delta = dict(reply)
            if delta.get("tool_calls"):
                delta["tool_calls"] = [{**delta["tool_calls"][0], "index": 0}]
            payload = ("data: " + json.dumps({
                "id": "local",
                "choices": [{"index": 0, "delta": delta,
                             "finish_reason": "stop" if not reply.get("tool_calls") else "tool_calls"}],
            }) + "\n\ndata: [DONE]\n\n").encode()
            kind = "text/event-stream"
        self.send_response(200)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _reply(self, messages, last):
        if "H2 completion notice" in last:
            return {"role": "assistant", "content": "M3_NOTIFY_ACK"}
        if "HOLD_TARGET" in last:
            self.server.hold_blocked.set()
            self.server.hold_release.wait(60)
            return {"role": "assistant", "content": "HOLD_DONE"}
        if "TARGET_REPLY" in last:
            return {"role": "assistant", "content": "M3_TARGET_REPLY"}
        if last.startswith("RUN_M3_ASYNC_LOCAL:"):
            sid = last.split(":", 1)[1].strip()
            step = len(_tool(messages))
            if step == 0:
                return _call("h2_send", {"to": sid, "body": "TARGET_REPLY async"})
            if step == 1:
                return {"role": "assistant", "content": "M3_ASYNC_SENT"}
        if last.startswith("RUN_M3_AWAIT_LOCAL:"):
            sid = last.split(":", 1)[1].strip()
            step = len(_tool(messages))
            if step == 0:
                return _call("h2_send", {"to": sid, "body": "TARGET_REPLY awaited"})
            if step == 1:
                handle = _last_result(messages).get("handle")
                return _call("h2_await", {"handle": handle, "timeout": 60})
            if step == 2:
                preview = ((_last_result(messages).get("reply") or {}) or {}).get("preview")
                return {"role": "assistant", "content": f"M3_AWAIT_DONE:{preview}"}
        if last.startswith("RUN_M3_TIMEOUT_LOCAL:"):
            sid = last.split(":", 1)[1].strip()
            step = len(_tool(messages))
            if step == 0:
                return _call("h2_send", {"to": sid, "body": "TARGET_REPLY timeout"})
            if step == 1:
                handle = _last_result(messages).get("handle")
                return _call("h2_await", {"handle": handle, "timeout": 0.3})
            if step == 2:
                return {"role": "assistant", "content": "M3_TIMEOUT_DONE"}
        return {"role": "assistant", "content": "DEFAULT_OK"}


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _db_rows(home: Path, sql: str, args=()):
    with sqlite3.connect(f"file:{home / 'h2' / 'h2.db'}?mode=ro", uri=True) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(sql, args)]


async def _run_cli(env: dict, *args, timeout: float = 30.0) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "hermes_cli.main", "h2", *args,
        cwd=str(REPO), env={k: v for k, v in env.items() if k != "_HERMES_GATEWAY"},
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    return proc.returncode, out.decode(), err.decode()


def _insert_pending_notification(home: Path, *, source_id: str, sender_session: str) -> str:
    """Duplicate a settled row as a never-consumed done handle with a pending notification."""
    conn = sqlite3.connect(str(home / "h2" / "h2.db"), timeout=10)
    conn.row_factory = sqlite3.Row
    old = dict(conn.execute("SELECT * FROM h2_messages WHERE id = ?", (source_id,)).fetchone())
    now = time.time()
    new_id = f"h2-restart-{uuid.uuid4().hex}"
    old.update({
        "id": new_id, "thread_id": f"thr-{uuid.uuid4().hex}", "seq": 1,
        "sender_host": "host-a", "sender_agent": "default", "sender_session": sender_session,
        "to_json": '["local"]', "kind": "request", "reply_to": None,
        "trace_json": json.dumps({"root": new_id, "via": [], "depth": 0}),
        "refs_json": "[]", "idempotency_key": None,
        "body": "RESTART_PENDING_BODY", "preview": "RESTART_PENDING_NOTICE",
        "body_len": len("RESTART_PENDING_BODY"), "target_session_id": None,
        "target_host": None, "target_admission_id": None,
        "status": "done", "outcome": "completed", "error": "", "reply_message_id": None,
        "notify": 1, "consumed_at": None, "consumed_by": None,
        "remote_push_state": None, "remote_push_attempts": 0, "remote_push_next_at": None,
        "remote_push_error": None, "created_at": now, "updated_at": now,
    })
    cols = [
        "id", "thread_id", "seq", "sender_host", "sender_agent", "sender_session", "to_json",
        "kind", "reply_to", "trace_json", "refs_json", "idempotency_key", "body", "preview",
        "body_len", "target_session_id", "target_host", "target_admission_id", "status",
        "outcome", "error", "reply_message_id", "notify", "consumed_at", "consumed_by",
        "remote_push_state", "remote_push_attempts", "remote_push_next_at", "remote_push_error",
        "created_at", "updated_at",
    ]
    conn.execute(
        f"INSERT INTO h2_messages ({', '.join(cols)}) VALUES ({', '.join('?' for _ in cols)})",
        [old[c] for c in cols],
    )
    conn.execute(
        "INSERT INTO h2_notifications (message_id, target_host, target_agent, target_session,"
        " state, attempts, next_attempt_at, created_at) VALUES (?, 'host-a', 'default', ?,"
        " 'pending', 0, 0, ?)",
        (new_id, sender_session, now),
    )
    conn.commit()
    conn.close()
    return new_id


async def run(base: Path):
    home, user = base / "state", base / "user"
    home.mkdir()
    user.mkdir()
    shutil.copytree(PLUGIN_SRC, home / "plugins" / "h2", ignore=shutil.ignore_patterns(
        "tests", "docs", ".git", "__pycache__", "*.md", "LICENSE", "AGENTS.md", ".gitignore", "*.bak", "*.db", "*.sock"))
    model = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    model.requests, model.finals, model.notifies = [], [], []
    model.hold_blocked, model.hold_release = threading.Event(), threading.Event()
    threading.Thread(target=model.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{model.server_port}/v1"
    port = _free_port()
    cfg = {
        "gateway": {"multiplex_profiles": False},
        "model": {"provider": "custom", "default": "local-fixture", "base_url": url},
        "streaming": {"enabled": False},
        "terminal": {"cwd": str(home)},
        "display": {"busy_input_mode": "queue"},
        "approvals": {"mode": "off"},
        "auxiliary": {"title_generation": {"enabled": False}},
        "plugins": {
            "enabled": ["h2"],
            "entries": {"h2": {"settings": {
                "host_name": "host-a", "listen_host": "127.0.0.1", "listen_port": port,
                "public_url": f"http://127.0.0.1:{port}",
            }}},
        },
    }
    (home / "config.yaml").write_text(json.dumps(cfg), encoding="utf-8")
    env = hermes_child_env(("PATH", "LANG", "TZ", "TIRITH_ENABLED"))
    env.update(HOME=str(user), HERMES_HOME=str(home), PYTHONPATH=str(REPO),
               OPENAI_API_KEY="loopback-only", OPENAI_BASE_URL=url, PYTHONUNBUFFERED="1")
    out = {}
    try:
        with daemon(REPO, home, env, barrier=False) as (_proc, desc):
            await async_wait_until(lambda: (home / "h2" / "gateway.sock").exists(), timeout=30, what="h2 socket")
            async with websocket(home, desc) as ws:
                async def create(session_key, request_id):
                    res = await rpc(ws, "session.create", request_id=request_id, source="gui",
                                    cwd=str(home))
                    assert "result" in res, res
                    return res["result"]["session_id"]

                async def prompt(sid, input_id, text):
                    resumed = await rpc(ws, "session.resume", session_id=sid)
                    assert "result" in resumed, resumed
                    sub = await rpc(ws, "prompt.submit", session_id=sid, input_id=input_id, text=text)
                    assert "result" in sub, sub

                # 1) async send, no await -> worker wakes sender with a completion notice once.
                a_sid = await create("A", "m3-a")
                b_sid = await create("B", "m3-b")
                await prompt(a_sid, "m3-async", f"RUN_M3_ASYNC_LOCAL:{b_sid}")
                await async_wait_until(lambda: "M3_ASYNC_SENT" in model.finals, timeout=30, what="async sent")
                row = next(r for r in _db_rows(home, "SELECT * FROM h2_messages WHERE sender_session = ? AND kind = 'request' ORDER BY created_at DESC", (a_sid,)))
                handle = row["id"]
                await async_wait_until(lambda: any(handle in n for n in model.notifies), timeout=30, what="local completion wake")
                await async_wait_until(
                    lambda: any(n.get("state") == "delivered" for n in _db_rows(home, "SELECT * FROM h2_notifications WHERE message_id = ?", (handle,))),
                    timeout=10, what="notification delivered",
                )
                assert sum(1 for n in model.notifies if handle in n) == 1, model.notifies
                assert "M3_TARGET_REPLY" in next(n for n in model.notifies if handle in n)
                out["async_wake"] = {"handle": handle, "delivered": True}

                # 2) in-turn h2_await consumes -> no background completion wake.
                a2 = await create("A2", "m3-a2")
                b2 = await create("B2", "m3-b2")
                await prompt(a2, "m3-await", f"RUN_M3_AWAIT_LOCAL:{b2}")
                await async_wait_until(lambda: "M3_AWAIT_DONE:M3_TARGET_REPLY" in model.finals,
                                       timeout=30, what="await flow")
                await asyncio.sleep(3.0)
                handle2 = next(r["id"] for r in _db_rows(home, "SELECT id FROM h2_messages WHERE sender_session = ? ORDER BY created_at DESC", (a2,)))
                assert not any(handle2 in n for n in model.notifies), model.notifies
                assert not _db_rows(home, "SELECT * FROM h2_notifications WHERE message_id = ?", (handle2,)), "await should suppress notification"
                out["await_consumed"] = True

                # 3) await timeout, target finishes later -> wake still arrives.
                a3 = await create("A3", "m3-a3")
                b3 = await create("B3", "m3-b3")
                await prompt(b3, "m3-hold", "USER_MESSAGE HOLD_TARGET")
                assert await asyncio.to_thread(model.hold_blocked.wait, 20), "hold never blocked"
                await prompt(a3, "m3-timeout", f"RUN_M3_TIMEOUT_LOCAL:{b3}")
                await async_wait_until(lambda: "M3_TIMEOUT_DONE" in model.finals, timeout=30, what="timeout flow")
                handle3 = next(r["id"] for r in _db_rows(home, "SELECT id FROM h2_messages WHERE sender_session = ? ORDER BY created_at DESC", (a3,)))
                assert not any(handle3 in n for n in model.notifies), "must not notify before completion"
                model.hold_release.set()
                await async_wait_until(lambda: any(handle3 in n for n in model.notifies), timeout=30, what="timeout wake")
                out["timeout_wake"] = True

                # 4) CLI sender ("cli") never gets a background wake; result is still stored.
                rc, cli_out, cli_err = await _run_cli(
                    env, "send", b_sid, "TARGET_REPLY cli sender", "--json"
                )
                assert rc == 0, cli_out + cli_err
                cli_res = json.loads(cli_out.strip().splitlines()[-1])
                cli_handle = cli_res["handle"]
                await async_wait_until(
                    lambda: next((r["status"] for r in _db_rows(home, "SELECT status FROM h2_messages WHERE id = ?", (cli_handle,))), "") == "done",
                    timeout=20, what="cli handle settled",
                )
                await asyncio.sleep(3.0)
                assert not _db_rows(home, "SELECT * FROM h2_notifications WHERE message_id = ?", (cli_handle,))
                assert not any(cli_handle in n for n in model.notifies)
                out["cli_no_wake"] = True

            # 5) A pending notification survives a gateway restart and wakes the sender once.
            _proc.kill()
            await asyncio.to_thread(_proc.wait, 10)
            await asyncio.sleep(0.5)
            restart_handle = _insert_pending_notification(home, source_id=handle, sender_session=a_sid)
            with daemon(REPO, home, env, barrier=False) as (_proc2, _desc2):
                await async_wait_until(lambda: any(restart_handle in n for n in model.notifies),
                                       timeout=45, what="restart notification wake")
                await async_wait_until(
                    lambda: any(n["state"] == "delivered" for n in
                                _db_rows(home, "SELECT * FROM h2_notifications WHERE message_id = ?", (restart_handle,))),
                    timeout=15, what="restart notification delivered",
                )
                await asyncio.sleep(2.5)
                assert sum(1 for n in model.notifies if restart_handle in n) == 1, model.notifies
                out["restart_durability"] = {"handle": restart_handle, "delivered": True}
                return out
    finally:
        model.hold_release.set()
        model.shutdown()
        model.server_close()


def main():
    base = Path(sys.argv[1])
    receipt = asyncio.run(run(base))
    print(json.dumps(receipt, indent=2))


if __name__ == "__main__":
    main()

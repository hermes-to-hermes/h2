"""M4 probe: fan-out, thin thread shared log, loop guards (temp HERMES_HOME)."""
import asyncio
import json
import os
import shutil
import socket
import sqlite3
import sys
import threading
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
        last = _text(next((m.get("content", "") for m in reversed(messages) if m["role"] == "user"), ""))
        message = self._reply(messages, last)
        if not message.get("tool_calls"):
            self.server.finals.append(_text(message.get("content")))
        payload = json.dumps({
            "id": "local",
            "choices": [{"index": 0, "message": message,
                         "finish_reason": "tool_calls" if message.get("tool_calls") else "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
        }).encode()
        kind = "application/json"
        if body.get("stream"):
            delta = dict(message)
            if delta.get("tool_calls"):
                delta["tool_calls"] = [{**delta["tool_calls"][0], "index": 0}]
            payload = ("data: " + json.dumps({
                "id": "local",
                "choices": [{"index": 0, "delta": delta,
                             "finish_reason": "tool_calls" if message.get("tool_calls") else "stop"}],
            }) + "\n\ndata: [DONE]\n\n").encode()
            kind = "text/event-stream"
        self.send_response(200)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _reply(self, messages, last):
        if "H2 completion notice" in last:
            return {"role": "assistant", "content": "M4_NOTIFY_ACK"}
        if last.startswith("M4_FANOUT:"):
            sids = [s.strip() for s in last.split(":", 1)[1].split(",") if s.strip()]
            step = len(_tool(messages))
            if step == 0:
                return _call("h2_send", {"to": sids, "body": "M4_TASK", "notify": False})
            if step == 1:
                return _call("h2_await", {"handle": _last_result(messages).get("handle"), "timeout": 60})
            if step == 2:
                res = _last_result(messages)
                return {"role": "assistant",
                        "content": f"M4_FANOUT_DONE:{res.get('status')}:{len(res.get('deliveries') or [])}"}
        if last.startswith("M4_THREAD_READ:"):
            thread_id = last.split(":", 1)[1].strip()
            step = len(_tool(messages))
            if step == 0:
                return _call("h2_thread", {"thread_id": thread_id, "limit": 50})
            if step == 1:
                res = _last_result(messages)
                return {"role": "assistant",
                        "content": f"M4_THREAD_COUNT:{res.get('count')}:{len(res.get('participants') or [])}"}
        if "M4_TASK" in last:
            return {"role": "assistant", "content": "M4_TARGET_REPLY"}
        if "M4_LOOP_MSG" in last:
            return {"role": "assistant", "content": "M4_LOOP_REPLY"}
        return {"role": "assistant", "content": "M4_DEFAULT_OK"}


def _db_rows(home: Path, sql: str, args=()):
    with sqlite3.connect(f"file:{home / 'h2' / 'h2.db'}?mode=ro", uri=True) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(sql, args)]


async def _run_cli(env: dict, *args, timeout: float = 30.0):
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "hermes_cli.main", "h2", *args,
        cwd=str(REPO), env={k: v for k, v in env.items() if k != "_HERMES_GATEWAY"},
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    return proc.returncode, out.decode(), err.decode()


async def run(base: Path):
    home, user = base / "state", base / "user"
    home.mkdir()
    user.mkdir()
    shutil.copytree(PLUGIN_SRC, home / "plugins" / "h2", ignore=shutil.ignore_patterns(
        "tests", "docs", ".git", "__pycache__", "*.md", "LICENSE", "AGENTS.md", ".gitignore", "*.bak", "*.db", "*.sock"))
    model = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    model.finals = []
    threading.Thread(target=model.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{model.server_port}/v1"
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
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
                "max_trace_depth": 2, "max_thread_turns": 4, "max_recipients": 4,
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
                async def create(request_id):
                    res = await rpc(ws, "session.create", request_id=request_id, source="gui", cwd=str(home))
                    assert "result" in res, res
                    return res["result"]["session_id"]

                async def prompt(sid, input_id, text):
                    await rpc(ws, "session.resume", session_id=sid)
                    sub = await rpc(ws, "prompt.submit", session_id=sid, input_id=input_id, text=text)
                    assert "result" in sub, sub

                a, b, c = await create("A"), await create("B"), await create("C")
                await prompt(a, "m4-fanout", f"M4_FANOUT:{b},{c}")
                await async_wait_until(lambda: "M4_FANOUT_DONE:done:2" in model.finals, timeout=45,
                                       what="fanout await done")
                groups = _db_rows(home, "SELECT * FROM h2_messages WHERE is_group = 1")
                assert len(groups) == 1, groups
                thread_id = groups[0]["thread_id"]
                children = _db_rows(home, "SELECT * FROM h2_messages WHERE group_id = ? AND is_group = 0", (groups[0]["id"],))
                assert len(children) == 2, children
                assert all(r["status"] == "done" for r in children), children
                log = _db_rows(home, "SELECT * FROM h2_thread_log WHERE thread_id = ? ORDER BY seq", (thread_id,))
                assert len(log) == 3, log  # group + 2 replies
                assert log[0]["message_id"] == groups[0]["id"]

                # Thread history readable from participant B and C.
                sent_before = model.finals.count("M4_THREAD_COUNT:3:3")
                await prompt(b, "m4-thread-b", f"M4_THREAD_READ:{thread_id}")
                await async_wait_until(lambda: model.finals.count("M4_THREAD_COUNT:3:3") > sent_before,
                                       timeout=30, what="B thread read")
                await prompt(c, "m4-thread-c", f"M4_THREAD_READ:{thread_id}")
                await async_wait_until(lambda: model.finals.count("M4_THREAD_COUNT:3:3") >= 2,
                                       timeout=30, what="C thread read")
                out["fanout_thread"] = {"thread": thread_id, "messages": 3}

                # Thread turn cap (4): one more follow-up fits, next is refused.
                rc, s1, e1 = await _run_cli(env, "send", b, "M4_THREAD_FOLLOWUP_1", "--thread", thread_id, "--json", "--no-notify")
                assert rc == 0, s1 + e1
                await async_wait_until(
                    lambda: next((r["status"] for r in _db_rows(home, "SELECT status FROM h2_messages WHERE id = ?", (json.loads(s1)["handle"],))), "") == "done",
                    timeout=30, what="followup done")
                rc, s2, e2 = await _run_cli(env, "send", b, "M4_THREAD_FOLLOWUP_2", "--thread", thread_id, "--json", "--no-notify")
                assert rc != 0 and "loop_guard_thread_turns" in (s2 + e2), s2 + e2
                out["thread_turn_cap"] = True

                # Trace depth cap (2): construct a reply chain until the next reply is refused.
                rc, m0_out, m0_err = await _run_cli(env, "send", b, "M4_LOOP_MSG start", "--wait", "--json", "--no-notify")
                assert rc == 0, m0_out + m0_err
                reply_id = json.loads(m0_out.strip().splitlines()[-1]).get("reply_message_id")
                assert reply_id
                rc, m1_out, m1_err = await _run_cli(env, "send", b, "M4_LOOP_MSG one", "--reply-to", reply_id,
                                                    "--wait", "--json", "--no-notify")
                assert rc == 0, m1_out + m1_err
                reply2 = json.loads(m1_out.strip().splitlines()[-1]).get("reply_message_id")
                assert reply2
                rc, m2_out, m2_err = await _run_cli(env, "send", b, "M4_LOOP_MSG two", "--reply-to", reply2,
                                                    "--json", "--no-notify")
                assert rc != 0 and "loop_guard_trace_depth" in (m2_out + m2_err), m2_out + m2_err
                out["trace_depth_cap"] = True
                return out
    finally:
        model.shutdown()
        model.server_close()


def main():
    base = Path(sys.argv[1])
    print(json.dumps(asyncio.run(run(base)), indent=2))


if __name__ == "__main__":
    main()

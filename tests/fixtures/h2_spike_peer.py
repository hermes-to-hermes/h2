"""M0 probe for the H2 plugin: real gateway daemon + temp HERMES_HOME + plugin copy."""
import asyncio
import json
import os
import shutil
import socket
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


class Model(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        messages = body.get("messages", [])
        if messages:
            self.server.requests.append(body)
        last = next((m.get("content", "") for m in reversed(messages) if m["role"] == "user"), "")
        last = str(last)
        if "HOLD_TARGET" in last:
            self.server.blocked.set()
            self.server.release.wait(120)
            reply = "HOLD_DONE"
        elif "H2_MESSAGE" in last:
            reply = "H2_REPLY_OK"
        elif "USER_MESSAGE" in last:
            reply = "USER_REPLY_OK"
        else:
            reply = "DEFAULT_OK"
        message = {"role": "assistant", "content": reply}
        payload = json.dumps({
            "id": "local",
            "choices": [{"index": 0, "message": message, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
        }).encode()
        kind = "application/json"
        if body.get("stream"):
            payload = ("data: " + json.dumps({
                "id": "local",
                "choices": [{"index": 0, "delta": {"role": "assistant", "content": reply},
                             "finish_reason": "stop"}],
            }) + "\n\ndata: [DONE]\n\n").encode()
            kind = "text/event-stream"
        self.send_response(200)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def ipc(home: Path, op: str, params: dict, *, timeout: float = 30.0) -> dict:
    path = home / "h2" / "gateway.sock"
    request = json.dumps({"op": op, "params": params}).encode() + b"\n"
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
        peer.settimeout(timeout)
        peer.connect(str(path))
        peer.sendall(request)
        with peer.makefile("rb") as stream:
            return json.loads(stream.readline())


def rows(home: Path):
    import sqlite3

    with sqlite3.connect(f"file:{home / 'state.db'}?mode=ro", uri=True) as db:
        db.row_factory = sqlite3.Row
        return [dict(r) for r in db.execute("SELECT * FROM session_admissions ORDER BY seq")]


async def run(base: Path):
    home, user = base / "state", base / "user"
    home.mkdir()
    user.mkdir()
    shutil.copytree(PLUGIN_SRC, home / "plugins" / "h2", ignore=shutil.ignore_patterns(
        "tests", "docs", ".git", "__pycache__", "*.md", "LICENSE", "AGENTS.md", ".gitignore", "*.bak", "*.db", "*.sock"))
    model = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    model.requests = []
    model.blocked, model.release = threading.Event(), threading.Event()
    threading.Thread(target=model.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{model.server_port}/v1"
    cfg = {
        "gateway": {"multiplex_profiles": False},
        "model": {"provider": "custom", "default": "local-fixture", "base_url": url},
        "streaming": {"enabled": False},
        "terminal": {"cwd": str(home)},
        "display": {"busy_input_mode": "queue"},
        "approvals": {"mode": "off"},
        "auxiliary": {"title_generation": {"enabled": False}},
        "platform_toolsets": {"cli": []},
        "plugins": {"enabled": ["h2"]},
    }
    (home / "config.yaml").write_text(json.dumps(cfg), encoding="utf-8")
    env = hermes_child_env(("PATH", "LANG", "TZ", "TIRITH_ENABLED"))
    env.update(HOME=str(user), USERPROFILE=str(user), HERMES_HOME=str(home), PYTHONPATH=str(REPO),
               OPENAI_API_KEY="loopback-only", OPENAI_BASE_URL=url, PYTHONUNBUFFERED="1")
    out = {}
    try:
        with daemon(REPO, home, env, barrier=False) as (_proc, desc):
            sock = home / "h2" / "gateway.sock"
            await async_wait_until(sock.exists, timeout=30, what="h2 gateway socket")

            async with websocket(home, desc) as ws:
                created = await rpc(ws, "session.create", request_id="h2-cold", source="gui",
                                    cwd=str(home), toolsets=[])
                assert "result" in created, created
                cold_sid = created["result"]["session_id"]
                created = await rpc(ws, "session.create", request_id="h2-busy", source="gui",
                                    cwd=str(home), toolsets=[])
                assert "result" in created, created
                busy_sid = created["result"]["session_id"]

            # Cold session: viewer gone; plugin must still run a normal turn and return the reply.
            cold = ipc(home, "send", {"session_id": cold_sid, "message": "H2_MESSAGE cold check"})
            assert cold["ok"] is True, cold
            receipt = cold["result"]
            assert receipt["status"] == "queued", receipt
            final = ipc(home, "wait", {"admission_id": receipt["admission_id"],
                                       "session_id": cold_sid, "timeout": 60}, timeout=75)
            assert final["ok"] is True and final["result"]["status"] == "done", final
            assert final["result"]["reply"] == "H2_REPLY_OK", final
            out["cold"] = {"receipt": receipt, "final": final["result"]}

            cold_reqs = [r for r in model.requests if "H2_MESSAGE cold check" in str(r.get("messages"))]
            assert cold_reqs, "target session never ran a turn for the cold H2 message"
            last_user = next(m.get("content", "") for m in reversed(cold_reqs[-1]["messages"])
                             if m["role"] == "user")
            assert "Message from" in last_user and "via H2" in last_user and receipt["message_id"] in last_user, last_user
            out["model_header"] = last_user[:200]

            # End-to-end CLI: the plugin command finds the plugin IPC listener in this process.
            import subprocess

            cli_env = {
                k: v
                for k, v in env.items()
                if k not in ("_HERMES_GATEWAY",)
            }
            cli = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "hermes_cli.main",
                    "h2",
                    "send",
                    cold_sid,
                    "H2_MESSAGE via cli",
                    "--wait",
                    "--timeout",
                    "60",
                    "--json",
                ],
                cwd=REPO,
                env=cli_env,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
            assert cli.returncode == 0, cli.stdout + cli.stderr
            cli_result = json.loads(cli.stdout.strip().splitlines()[-1])
            assert cli_result.get("status") == "done", cli_result
            assert cli_result.get("reply") == "H2_REPLY_OK", cli_result
            out["cli"] = {"returncode": cli.returncode, "result": cli_result}

            # Live idle session with an attached viewer (Desktop/mobile-style): same path, one turn.
            async with websocket(home, desc) as ws:
                created = await rpc(ws, "session.create", request_id="h2-live", source="gui",
                                    cwd=str(home), toolsets=[])
                assert "result" in created, created
                live_sid = created["result"]["session_id"]
                live = ipc(home, "send", {"session_id": live_sid, "message": "H2_MESSAGE live check"})
                assert live["ok"] is True, live
                lf = ipc(home, "wait", {"admission_id": live["result"]["admission_id"],
                                        "session_id": live_sid, "timeout": 60}, timeout=75)
                assert lf["ok"] is True and lf["result"]["status"] == "done", lf
                assert lf["result"]["reply"] == "H2_REPLY_OK", lf
                out["live"] = {"receipt": live["result"], "final": lf["result"]}

            # Busy session: default queue behind a running turn.
            async with websocket(home, desc) as ws:
                resumed = await rpc(ws, "session.resume", session_id=busy_sid)
                assert "result" in resumed, resumed
                submitted = await rpc(ws, "prompt.submit", session_id=busy_sid,
                                      input_id="hold-user", text="USER_MESSAGE HOLD_TARGET")
                assert "result" in submitted, submitted
                import asyncio as _aio

                assert await _aio.to_thread(model.blocked.wait, 20), "model never saw HOLD_TARGET"
                busy = ipc(home, "send", {"session_id": busy_sid, "message": "H2_MESSAGE while busy"})
                assert busy["ok"] is True and busy["result"]["status"] == "queued", busy
                busy_row = next(r for r in rows(home)
                                if r["request_id"] == json.dumps(["h2", busy["result"]["sender_id"],
                                                                  busy["result"]["message_id"]],
                                                                 separators=(",", ":")))
                assert busy_row["status"] == "queued", busy_row
                model.release.set()
                bf = ipc(home, "wait", {"admission_id": busy["result"]["admission_id"],
                                        "session_id": busy_sid, "timeout": 60}, timeout=75)
                assert bf["ok"] is True and bf["result"]["status"] == "done", bf
                assert bf["result"]["reply"] == "H2_REPLY_OK", bf
                out["busy"] = {"receipt": busy["result"], "final": bf["result"],
                               "queued_status": busy_row["status"]}
            out["rows"] = [{"status": r["status"], "outcome": r["outcome"],
                            "request_id": r["request_id"][:60]} for r in rows(home)]
            return out
    finally:
        model.release.set()
        model.shutdown()
        model.server_close()


def main():
    import asyncio

    base = Path(sys.argv[1])
    receipt = asyncio.run(run(base))
    print(json.dumps(receipt, indent=2))


if __name__ == "__main__":
    main()

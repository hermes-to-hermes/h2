"""M2 probe: two temp-HOME gateways, host-wide signed pairing, cross-host messaging."""
import asyncio
import base64
import datetime
import hashlib
import ipaddress
import json
import os
import secrets
import shutil
import socket
import sqlite3
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.x509.oid import NameOID

REPO = Path(os.environ.get("H2_HERMES_REPO") or (Path(os.environ.get("HERMES_HOME", str(Path.home() / ".hermes"))) / "hermes-agent"))
PLUGIN_SRC = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "tests/gateway/fixtures"))

from local_recovery_probe import daemon, rpc, websocket  # noqa: E402
from tests.fixtures.child_env import hermes_child_env  # noqa: E402
from tests.waiting import async_wait_until  # noqa: E402


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Model(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        messages = body.get("messages", [])
        if messages:
            self.server.requests.append(body)
        last = str(next((m.get("content", "") for m in reversed(messages) if m["role"] == "user"), ""))
        finish = "stop"
        if "HOLD_TARGET" in last:
            self.server.hold_blocked.set()
            self.server.hold_release.wait(60)
            message = {"role": "assistant", "content": "HOLD_DONE"}
        elif "H2 completion notice" in last:
            self.server.notifies.append(last)
            message = {"role": "assistant", "content": "M3_NOTIFY_ACK"}
        elif last.startswith("RUN_M3_REMOTE_ASYNC:"):
            tools = [m for m in messages if m.get("role") == "tool"]
            if not tools:
                target = last.split(":", 1)[1].strip()
                message = {"role": "assistant", "content": None, "tool_calls": [{
                    "id": "call-h2-send", "type": "function",
                    "function": {"name": "h2_send",
                                 "arguments": json.dumps({"to": target, "body": "CROSS_H2_MESSAGE m3 async"})},
                }]}
                finish = "tool_calls"
            else:
                message = {"role": "assistant", "content": "M3_REMOTE_SENT"}
        elif "CROSS_H2_MESSAGE" in last:
            message = {"role": "assistant", "content": "CROSS_H2_REPLY"}
        elif "CROSS_H2_OFFLINE" in last:
            message = {"role": "assistant", "content": "OFFLINE_REPLY"}
        elif "REMOTE_OPEN_MSG" in last:
            message = {"role": "assistant", "content": "REMOTE_OPEN_REPLY"}
        else:
            message = {"role": "assistant", "content": "DEFAULT_OK"}
        if finish == "stop":
            self.server.finals.append(str(message.get("content") or ""))
        payload = json.dumps({
            "id": "local",
            "choices": [{"index": 0, "message": message, "finish_reason": finish}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
        }).encode()
        kind = "application/json"
        if body.get("stream"):
            delta = dict(message)
            if delta.get("tool_calls"):
                delta["tool_calls"] = [{**delta["tool_calls"][0], "index": 0}]
            payload = ("data: " + json.dumps({
                "id": "local",
                "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
            }) + "\n\ndata: [DONE]\n\n").encode()
            kind = "text/event-stream"
        self.send_response(200)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def _side_paths(base: Path, name: str):
    home = base / f"home-{name}"
    user = base / f"user-{name}"
    home.mkdir(parents=True)
    user.mkdir(parents=True)
    shutil.copytree(PLUGIN_SRC, home / "plugins" / "h2", ignore=shutil.ignore_patterns(
        "tests", "docs", ".git", "__pycache__", "*.md", "LICENSE", "AGENTS.md", ".gitignore", "*.bak", "*.db", "*.sock"))
    return home, user


def _make_self_signed(base: Path) -> tuple[Path, Path]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "127.0.0.1")])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName([
                x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
                x509.DNSName("localhost"),
            ]),
            critical=False,
        )
        .sign(key, hashes.SHA256())
    )
    cert_path, key_path = base / "server-cert.pem", base / "server-key.pem"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    ))
    return cert_path, key_path


def _config(home: Path, name: str, port: int, model_url: str, *,
            tls_cert: Path | None = None, tls_key: Path | None = None,
            tls_ca_file: Path | None = None) -> None:
    scheme = "https" if tls_cert else "http"
    settings = {
        "host_name": name,
        "listen_host": "127.0.0.1",
        "listen_port": port,
        "public_url": f"{scheme}://127.0.0.1:{port}",
        "pair_wait_seconds": 30,
        "pair_ttl_seconds": 300,
    }
    if tls_cert and tls_key:
        settings["tls_cert"] = str(tls_cert)
        settings["tls_key"] = str(tls_key)
    if tls_ca_file:
        settings["tls_ca_file"] = str(tls_ca_file)
    cfg = {
        "gateway": {"multiplex_profiles": False},
        "model": {"provider": "custom", "default": "local-fixture", "base_url": model_url},
        "streaming": {"enabled": False},
        "terminal": {"cwd": str(home)},
        "display": {"busy_input_mode": "queue"},
        "approvals": {"mode": "off"},
        "auxiliary": {"title_generation": {"enabled": False}},
        "plugins": {
            "enabled": ["h2"],
            "entries": {"h2": {"settings": settings}},
        },
    }
    (home / "config.yaml").write_text(json.dumps(cfg), encoding="utf-8")


def _env(home: Path, user: Path, model_url: str) -> dict:
    env = hermes_child_env(("PATH", "LANG", "TZ", "TIRITH_ENABLED"))
    env.update(
        HOME=str(user), USERPROFILE=str(user), HERMES_HOME=str(home), PYTHONPATH=str(REPO),
        OPENAI_API_KEY="loopback-only", OPENAI_BASE_URL=model_url, PYTHONUNBUFFERED="1",
    )
    return env


def _cli_env(env: dict) -> dict:
    clean = {k: v for k, v in env.items() if k != "_HERMES_GATEWAY"}
    return clean


async def _run_cli(env: dict, *args, input_text: str | None = None, timeout: float = 60.0) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "hermes_cli.main", "h2", *args,
        cwd=str(REPO), env=_cli_env(env),
        stdin=asyncio.subprocess.PIPE if input_text is not None else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    if input_text is not None:
        proc.stdin.write(input_text.encode())
        await proc.stdin.drain()
        proc.stdin.close()
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        proc.kill()
        raise AssertionError(f"CLI timed out: hermes h2 {' '.join(args)}")
    return proc.returncode, out.decode(), err.decode()


def _signed_headers(home: Path, *, method: str, path: str, body: bytes, host: str) -> dict:
    data = json.loads((home / "h2" / "identity.json").read_text(encoding="utf-8"))
    key = Ed25519PrivateKey.from_private_bytes(base64.b64decode(data["private_key"]))
    ts = str(int(time.time()))
    nonce = secrets.token_hex(8)
    signing = f"{method.upper()}\n{path}\n{ts}\n{nonce}\n{hashlib.sha256(body).hexdigest()}".encode()
    return {
        "X-H2-Host": host,
        "X-H2-Timestamp": ts,
        "X-H2-Nonce": nonce,
        "X-H2-Signature": base64.b64encode(key.sign(signing)).decode(),
        "Content-Type": "application/json",
    }


def _post_raw(url: str, path: str, body: bytes, headers: dict, *, cert_path=None) -> tuple[int, dict]:
    context = ssl.create_default_context(cafile=str(cert_path)) if cert_path else None
    req = urllib.request.Request(url.rstrip("/") + path, data=body, method="POST", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=5, context=context) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        try:
            payload = json.loads(exc.read().decode())
        except ValueError:
            payload = {}
        return exc.code, payload


async def _identity_ready(url: str, cert_path: Path | None = None) -> bool:
    context = ssl.create_default_context(cafile=str(cert_path)) if cert_path else None

    def check():
        try:
            with urllib.request.urlopen(url.rstrip("/") + "/h2/v1/identity", timeout=1.0,
                                        context=context) as resp:
                return resp.status == 200
        except Exception:
            return False

    return await asyncio.to_thread(check)


def _h2_row(home: Path, message_id: str):
    db = home / "h2" / "h2.db"
    with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM h2_messages WHERE id = ?", (message_id,)).fetchone()
        return dict(row) if row is not None else None


def _db_rows(home: Path, sql: str, args=()):
    with sqlite3.connect(f"file:{home / 'h2' / 'h2.db'}?mode=ro", uri=True) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(sql, args)]


def _audit_events(home: Path) -> list[dict]:
    path = home / "h2" / "audit.jsonl"
    if not path.exists():
        return []
    events = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            events.append(json.loads(line))
        except ValueError:
            pass
    return events


def _set_peer_url(home: Path, host: str, url: str) -> None:
    with sqlite3.connect(str(home / "h2" / "h2.db"), timeout=10) as conn:
        conn.execute("UPDATE h2_peers SET url = ? WHERE host = ?", (url, host))
        conn.commit()


def _pending_rows(home: Path):
    db = home / "h2" / "h2.db"
    if not db.exists():
        return []
    with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute("SELECT * FROM h2_pair_requests")]


async def run(base: Path):
    use_tls = os.environ.get("H2_M2_TLS") == "1"
    port_a, port_b = _free_port(), _free_port()
    home_a, user_a = _side_paths(base, "a")
    home_b, user_b = _side_paths(base, "b")
    cert_path = key_path = None
    if use_tls:
        cert_path, key_path = _make_self_signed(base)
    model = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    model.requests, model.notifies, model.finals = [], [], []
    model.hold_blocked, model.hold_release = threading.Event(), threading.Event()
    threading.Thread(target=model.serve_forever, daemon=True).start()
    model_url = f"http://127.0.0.1:{model.server_port}/v1"
    _config(home_a, "host-a", port_a, model_url, tls_ca_file=cert_path if use_tls else None)
    _config(home_b, "host-b", port_b, model_url,
            tls_cert=cert_path if use_tls else None, tls_key=key_path if use_tls else None)
    env_a = _env(home_a, user_a, model_url)
    env_b = _env(home_b, user_b, model_url)
    url_a = f"http://127.0.0.1:{port_a}"
    url_b = f"{'https' if use_tls else 'http'}://127.0.0.1:{port_b}"
    out = {"tls": use_tls}
    try:
        with daemon(REPO, home_a, env_a, barrier=False) as (_proc_a, desc_a), \
             daemon(REPO, home_b, env_b, barrier=False) as (_proc_b, desc_b):
            await async_wait_until(lambda: _identity_ready(url_a, cert_path), timeout=45, what="host-a http")
            await async_wait_until(lambda: _identity_ready(url_b, cert_path), timeout=45, what="host-b http")
            await async_wait_until(lambda: (home_a / "h2" / "gateway.sock").exists(), timeout=30)
            await async_wait_until(lambda: (home_b / "h2" / "gateway.sock").exists(), timeout=30)

            rc, out_a, err = await _run_cli(env_a, "identity", "--json")
            assert rc == 0, out_a + err
            ident_a = json.loads(out_a)["identity"]
            rc, out_b, err = await _run_cli(env_b, "identity", "--json")
            assert rc == 0, out_b + err
            ident_b = json.loads(out_b)["identity"]
            assert ident_a["host"] == "host-a" and ident_b["host"] == "host-b"
            assert ident_a["fingerprint"].startswith("SHA256:")
            out["identities"] = {"host-a": ident_a["fingerprint"], "host-b": ident_b["fingerprint"]}

            # Unsigned request to the peer endpoint is rejected before any turn.
            def unsigned_post():
                req = urllib.request.Request(
                    url_b + "/h2/v1/messages", data=b"{}", method="POST",
                    headers={"Content-Type": "application/json"},
                )
                context = ssl.create_default_context(cafile=str(cert_path)) if use_tls else None
                try:
                    with urllib.request.urlopen(req, timeout=5, context=context) as resp:
                        return resp.status
                except urllib.error.HTTPError as exc:
                    return exc.code

            assert await asyncio.to_thread(unsigned_post) in (401, 403)
            out["unsigned_rejected"] = True

            async def start_pair():
                proc = await asyncio.create_subprocess_exec(
                    sys.executable, "-m", "hermes_cli.main", "h2", "pair", "host-b",
                    "--url", url_b, "--timeout", "30", "--json",
                    cwd=str(REPO), env=_cli_env(env_a),
                    stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                proc.stdin.write(b"y\n")
                await proc.stdin.drain()
                proc.stdin.close()
                return proc

            # Deny path: host-b denies the first request; no peer record appears.
            deny_proc = await start_pair()
            await async_wait_until(
                lambda: any(r["direction"] == "inbound" and r["host"] == "host-a" and r["state"] == "pending"
                            for r in _pending_rows(home_b)),
                timeout=15,
                what="pending pair request for deny",
            )
            rc, deny_out, deny_err = await _run_cli(env_b, "deny", "host-a", "--json")
            assert rc == 0 and json.loads(deny_out).get("state") == "denied", deny_out + deny_err
            deny_stdout, deny_stderr = await asyncio.wait_for(deny_proc.communicate(), timeout=30)
            assert deny_proc.returncode != 0, deny_stdout.decode() + deny_stderr.decode()
            assert json.loads(deny_stdout.decode().strip().splitlines()[-1]).get("state") == "denied"
            rc, peers_b, err = await _run_cli(env_b, "peers", "--json")
            assert rc == 0 and json.loads(peers_b).get("peers") == [], peers_b
            out["denied_pair"] = True

            # Pair host-a -> host-b with mutual CLI approvals.
            pair_proc = await start_pair()
            await async_wait_until(
                lambda: any(r["direction"] == "inbound" and r["host"] == "host-a" and r["state"] == "pending"
                            for r in _pending_rows(home_b)),
                timeout=15,
                what="pending pair request on host-b",
            )
            rc, pend_out, pend_err = await _run_cli(env_b, "pending", "--json")
            assert rc == 0, pend_out + pend_err
            pending = json.loads(pend_out)
            assert any(r["host"] == "host-a" for r in pending.get("inbound") or []), pending
            rc, acc_out, acc_err = await _run_cli(env_b, "accept", "host-a", "--json", input_text="y\n")
            assert rc == 0, acc_out + acc_err
            pair_out, pair_err = await asyncio.wait_for(pair_proc.communicate(), timeout=30)
            assert pair_proc.returncode == 0, pair_out.decode() + pair_err.decode()
            pair_result = json.loads(pair_out.decode().strip().splitlines()[-1])
            assert pair_result.get("state") == "approved", pair_result
            assert pair_result["peer"]["host"] == "host-b"
            assert pair_result["peer"]["fingerprint"] == ident_b["fingerprint"]
            rc, peers_a, err = await _run_cli(env_a, "peers", "--json")
            assert rc == 0 and json.loads(peers_a)["peers"][0]["host"] == "host-b"
            rc, peers_b, err = await _run_cli(env_b, "peers", "--json")
            assert rc == 0 and json.loads(peers_b)["peers"][0]["host"] == "host-a"
            out["paired"] = True

            # Tampered signature (body changed after signing) and unknown host are rejected.
            probe_body = json.dumps({
                "protocol": "h2-message-v1", "message_id": "h2-tamper-probe",
                "sender_host": "host-a", "sender_agent": "default", "sender_session": "cli",
                "target_session": "local-nope", "body": "x",
            }).encode()
            good_headers = _signed_headers(home_a, method="POST", path="/h2/v1/messages",
                                           body=probe_body, host="host-a")
            status, payload = await asyncio.to_thread(
                _post_raw, url_b, "/h2/v1/messages", probe_body + b" ", good_headers, cert_path=cert_path
            )
            assert status == 401 and payload.get("error") == "bad_signature", (status, payload)
            rogue_headers = _signed_headers(home_a, method="POST", path="/h2/v1/messages",
                                            body=probe_body, host="rogue")
            status, payload = await asyncio.to_thread(
                _post_raw, url_b, "/h2/v1/messages", probe_body, rogue_headers, cert_path=cert_path
            )
            assert status == 403 and payload.get("error") == "unknown_host", (status, payload)
            out["bad_signature_rejected"] = True
            out["unknown_host_rejected"] = True

            # Create a cold session on host-b, then send from host-a via the CLI.
            async with websocket(home_b, desc_b) as ws_b:
                created = await rpc(ws_b, "session.create", request_id="m2-b-session", source="gui",
                                    cwd=str(home_b))
                assert "result" in created, created
                sid_b = created["result"]["session_id"]
            out["session_b"] = sid_b
            rc, send_out, send_err = await _run_cli(
                env_a, "send", f"host-b/{sid_b}", "CROSS_H2_MESSAGE hello over h2",
                "--wait", "--timeout", "60", "--json", timeout=90,
            )
            assert rc == 0, send_out + send_err
            send_result = json.loads(send_out.strip().splitlines()[-1])
            assert send_result.get("status") == "done", send_result
            assert send_result.get("reply") == "CROSS_H2_REPLY", send_result
            out["cross_send"] = {"status": send_result.get("status"),
                                 "reply": send_result.get("reply"),
                                 "thread": send_result.get("thread")}

            # M4 cross-host fan-out: CLI multi-target group, local + remote deliveries;
            # thread home is host-a and host-b can fetch the shared log signed.
            async with websocket(home_a, desc_a) as ws_a:
                created = await rpc(ws_a, "session.create", request_id="m4-local-target", source="gui",
                                    cwd=str(home_a))
                assert "result" in created, created
                local_target = created["result"]["session_id"]
            rc, m4_out, m4_err = await _run_cli(
                env_a, "send", "--to", local_target, "--to", f"host-b/{sid_b}",
                "CROSS_H2_MESSAGE m4 cross fanout", "--wait", "--timeout", "60", "--json",
                timeout=90,
            )
            assert rc == 0, m4_out + m4_err
            m4_res = json.loads(m4_out.strip().splitlines()[-1])
            assert m4_res.get("status") == "done", m4_res
            assert len(m4_res.get("deliveries") or []) == 2, m4_res
            assert all((d.get("reply") or {}).get("preview") == "CROSS_H2_REPLY"
                       for d in m4_res["deliveries"]), m4_res
            m4_thread = m4_res["thread"]
            rc, mt_out, mt_err = await _run_cli(env_b, "thread", m4_thread, "--json")
            assert rc == 0, mt_out + mt_err
            mt = json.loads(mt_out)
            assert mt.get("count") == 3, mt
            assert mt.get("partial") is False and mt.get("home") == "host-a", mt
            assert any(m.get("id") == m4_res["handle"] for m in mt.get("messages") or []), mt
            assert any(p.get("session") == sid_b for p in mt.get("participants") or []), mt
            out["cross_host_m4"] = {"thread": m4_thread, "thread_messages": mt.get("count"),
                                    "thread_home": mt.get("home")}
            roster_ok = any(
                "H2-paired peers:" in str((r.get("messages") or [{}])[0].get("content", ""))
                and "host-b" in str((r.get("messages") or [{}])[0].get("content", ""))
                for r in model.requests
            )
            assert roster_ok, "H2 peer roster missing from new session system prompt"
            out["prompt_roster"] = True
            # Local transcript on host-a has request + remote reply.
            rc, thread_out, thread_err = await _run_cli(env_a, "thread", send_result["thread"], "--json")
            assert rc == 0, thread_out + thread_err
            thread = json.loads(thread_out)
            assert len(thread.get("messages") or []) == 2, thread
            assert thread["messages"][1].get("kind") == "reply", thread

            # Remote list/open over the paired link.
            rc, list_out, list_err = await _run_cli(env_a, "list", "--host", "host-b", "--json")
            assert rc == 0, list_out + list_err
            assert any(s.get("session_id") == sid_b for s in json.loads(list_out).get("sessions") or [])
            rc, open_out, open_err = await _run_cli(env_a, "open", "--host", "host-b",
                                                    "--title", "Remote Made", "--json")
            assert rc == 0, open_out + open_err
            remote_sid = json.loads(open_out).get("session_id")
            assert remote_sid
            out["remote_open"] = remote_sid
            rc, list_out, list_err = await _run_cli(env_a, "list", "--host", "host-b",
                                                    "--query", "Remote Made", "--json")
            assert rc == 0 and any(s.get("session_id") == remote_sid
                                   for s in json.loads(list_out).get("sessions") or [])

            # Remote host can also message the opened session; reply comes back.
            rc, send2_out, send2_err = await _run_cli(
                env_a, "send", f"host-b/{remote_sid}", "REMOTE_OPEN_MSG hi",
                "--wait", "--timeout", "60", "--json", timeout=90,
            )
            assert rc == 0, send2_out + send2_err
            assert json.loads(send2_out.strip().splitlines()[-1]).get("reply") == "REMOTE_OPEN_REPLY"

            # kind=reply rows are polled to completion and settle (no auto reply created).
            rc, rk_out, rk_err = await _run_cli(
                env_a, "send", f"host-b/{sid_b}", "REPLY_KIND_TEST", "--kind", "reply", "--json"
            )
            assert rc == 0, rk_out + rk_err
            rk_result = json.loads(rk_out.strip().splitlines()[-1])
            rk_handle = rk_result.get("handle")
            assert rk_handle, rk_result
            rc, rk_aw, rk_aw_err = await _run_cli(
                env_a, "await", rk_handle, "--timeout", "60", "--json", timeout=90
            )
            assert rc == 0, rk_aw + rk_aw_err
            rk_final = json.loads(rk_aw.strip().splitlines()[-1])
            assert rk_final.get("status") == "done", rk_final
            assert not rk_final.get("reply_message_id"), rk_final
            out["reply_kind_settled"] = True

            # Remote cancel: queue an H2 message behind a held turn on host-b, cancel it from host-a.
            async with websocket(home_b, desc_b) as ws_b:
                created = await rpc(ws_b, "session.create", request_id="m2-hold-session", source="gui",
                                    cwd=str(home_b))
                assert "result" in created, created
                hold_sid = created["result"]["session_id"]
                resumed = await rpc(ws_b, "session.resume", session_id=hold_sid)
                assert "result" in resumed, resumed
                submitted = await rpc(ws_b, "prompt.submit", session_id=hold_sid,
                                      input_id="m2-hold-run", text="USER_MESSAGE HOLD_TARGET")
                assert "result" in submitted, submitted
                assert await asyncio.to_thread(model.hold_blocked.wait, 20), "hold turn never blocked"
                rc, q_out, q_err = await _run_cli(
                    env_a, "send", f"host-b/{hold_sid}", "CANCEL_REMOTE_QUEUED", "--json"
                )
                assert rc == 0, q_out + q_err
                q_result = json.loads(q_out.strip().splitlines()[-1])
                assert q_result.get("status") == "queued", q_result
                rc, c_out, c_err = await _run_cli(
                    env_a, "cancel", q_result["handle"], "--json"
                )
                assert rc == 0, c_out + c_err
                c_result = json.loads(c_out.strip().splitlines()[-1])
                assert c_result.get("status") == "cancelled", c_result
                out["remote_cancel"] = c_result.get("status")
                model.hold_release.set()
                await asyncio.sleep(0.5)

            # M3: remote async completion push wakes the sender session.
            async with websocket(home_a, desc_a) as ws_a:
                created = await rpc(ws_a, "session.create", request_id="m3-remote-a", source="gui",
                                    cwd=str(home_a))
                assert "result" in created, created
                m3_sender = created["result"]["session_id"]
                resumed = await rpc(ws_a, "session.resume", session_id=m3_sender)
                assert "result" in resumed, resumed
                submitted = await rpc(ws_a, "prompt.submit", session_id=m3_sender,
                                      input_id="m3-remote-run",
                                      text=f"RUN_M3_REMOTE_ASYNC:host-b/{sid_b}")
                assert "result" in submitted, submitted
            await async_wait_until(lambda: "M3_REMOTE_SENT" in model.finals, timeout=30,
                                   what="remote async sent")
            m3_row = _h2_row(home_a, next(
                r["id"] for r in _db_rows(home_a, "SELECT id FROM h2_messages WHERE sender_session = ? ORDER BY created_at DESC", (m3_sender,))
            ))
            m3_handle = m3_row["id"]
            await async_wait_until(lambda: any(m3_handle in n for n in model.notifies), timeout=45,
                                   what="remote completion wake")
            await async_wait_until(
                lambda: any(n["state"] == "delivered" for n in
                            _db_rows(home_a, "SELECT * FROM h2_notifications WHERE message_id = ?", (m3_handle,))),
                timeout=15, what="remote notification delivered",
            )
            assert "CROSS_H2_REPLY" in next(n for n in model.notifies if m3_handle in n), model.notifies
            await async_wait_until(
                lambda: any(e.get("event") == "notify_pushed" and e.get("message_id") == m3_handle
                            for e in _audit_events(home_b)),
                timeout=20, what="target pushed completion",
            )
            b_row = next(r for r in _db_rows(home_b, "SELECT * FROM h2_messages WHERE id = ?", (m3_handle,)))
            assert b_row.get("remote_push_state") == "done", b_row
            out["remote_async_wake"] = {"handle": m3_handle, "pushed": True}

            # M3 push failure fallback: break host-b's copy of host-a's URL; host-a polling still settles/wakes.
            original_url_a = next(r["url"] for r in _db_rows(home_b, "SELECT url FROM h2_peers WHERE host = 'host-a'"))
            _set_peer_url(home_b, "host-a", "http://127.0.0.1:1")
            sent_before = model.finals.count("M3_REMOTE_SENT")
            async with websocket(home_a, desc_a) as ws_a:
                created = await rpc(ws_a, "session.create", request_id="m3-fallback-a", source="gui",
                                    cwd=str(home_a))
                assert "result" in created, created
                fb_sender = created["result"]["session_id"]
                resumed = await rpc(ws_a, "session.resume", session_id=fb_sender)
                assert "result" in resumed, resumed
                submitted = await rpc(ws_a, "prompt.submit", session_id=fb_sender,
                                      input_id="m3-fallback-run",
                                      text=f"RUN_M3_REMOTE_ASYNC:host-b/{sid_b}")
                assert "result" in submitted, submitted
            await async_wait_until(lambda: model.finals.count("M3_REMOTE_SENT") > sent_before,
                                   timeout=30, what="fallback async sent")
            fb_handle = next(r["id"] for r in _db_rows(
                home_a, "SELECT id FROM h2_messages WHERE sender_session = ? ORDER BY created_at DESC", (fb_sender,)))
            await async_wait_until(lambda: any(fb_handle in n for n in model.notifies), timeout=45,
                                   what="fallback poll wake")
            await async_wait_until(
                lambda: any(n["state"] == "delivered" for n in
                            _db_rows(home_a, "SELECT * FROM h2_notifications WHERE message_id = ?", (fb_handle,))),
                timeout=15, what="fallback notification delivered",
            )
            await async_wait_until(
                lambda: int(next(r for r in _db_rows(home_b, "SELECT * FROM h2_messages WHERE id = ?", (fb_handle,))).get("remote_push_attempts") or 0) >= 1,
                timeout=15, what="push attempt failed",
            )
            fb_b_row = next(r for r in _db_rows(home_b, "SELECT * FROM h2_messages WHERE id = ?", (fb_handle,)))
            assert fb_b_row.get("remote_push_state") != "done", fb_b_row
            _set_peer_url(home_b, "host-a", original_url_a)
            out["push_failure_fallback"] = True

            # Offline outbox: stop host-b, queue a message on host-a, restart host-b, then await.
            _proc_b.kill()
            await asyncio.to_thread(_proc_b.wait, 10)
            await asyncio.sleep(0.5)
            rc, off_out, off_err = await _run_cli(
                env_a, "send", f"host-b/{sid_b}", "CROSS_H2_OFFLINE retry me", "--json"
            )
            assert rc == 0, off_out + off_err
            off_result = json.loads(off_out.strip().splitlines()[-1])
            assert off_result.get("status") == "queued", off_result
            off_handle = off_result.get("handle")
            off_row = _h2_row(home_a, off_handle)
            assert off_row and int(off_row.get("attempts") or 0) >= 1, off_row
            assert off_row.get("next_attempt_at") and float(off_row["next_attempt_at"]) > 0, off_row
            out["outbox_backoff"] = {"attempts": off_row.get("attempts"),
                                     "next_attempt_at": off_row.get("next_attempt_at")}
            with daemon(REPO, home_b, env_b, barrier=False) as (_proc_b2, _desc_b2):
                await async_wait_until(lambda: _identity_ready(url_b, cert_path), timeout=45,
                                       what="host-b restart")
                rc, aw_out, aw_err = await _run_cli(
                    env_a, "await", off_handle, "--timeout", "60", "--json", timeout=90
                )
                assert rc == 0, aw_out + aw_err
                aw_result = json.loads(aw_out.strip().splitlines()[-1])
                assert aw_result.get("status") == "done", aw_result
                assert aw_result.get("reply") == "OFFLINE_REPLY", aw_result
                settled_row = _h2_row(home_a, off_handle)
                assert int(settled_row.get("attempts") or 0) == 0, settled_row
                out["offline_retry"] = {"handle": off_handle, "reply": aw_result.get("reply")}

                # Unpair revokes both sides.
                rc, unpair_out, unpair_err = await _run_cli(env_a, "unpair", "host-b", "--json",
                                                            input_text="y\n")
                assert rc == 0, unpair_out + unpair_err
                assert json.loads(unpair_out).get("removed") is True
                rc, peers_b, err = await _run_cli(env_b, "peers", "--json")
                assert rc == 0 and json.loads(peers_b).get("peers") == [], peers_b
                rc, fail_out, fail_err = await _run_cli(env_a, "send", f"host-b/{sid_b}", "after unpair")
                assert rc != 0 and ("not paired" in (fail_out + fail_err)), fail_out + fail_err
                out["unpaired"] = True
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

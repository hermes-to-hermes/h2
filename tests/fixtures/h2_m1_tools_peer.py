"""M1 probe: scripted model drives the H2 toolset end-to-end in a temp HERMES_HOME."""
import asyncio
import json
import os
import shutil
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


def _tool_calls(messages):
    return [m for m in messages if m.get("role") == "tool"]


def _tool_result(messages, index=-1):
    tools = _tool_calls(messages)
    if not tools:
        return {}
    try:
        data = json.loads(_text(tools[index].get("content")))
    except (TypeError, ValueError):
        return {"raw": _text(tools[index].get("content"))}
    return data if isinstance(data, dict) else {"value": data}


def _find_tool_value(messages, key):
    for m in reversed(_tool_calls(messages)):
        try:
            data = json.loads(_text(m.get("content")))
        except ValueError:
            continue
        if isinstance(data, dict) and key in data:
            return data[key]
    return None


def _tool_call(name, args):
    return {
        "role": "assistant",
        "content": None,
        "tool_calls": [
            {
                "id": f"call-{name}",
                "type": "function",
                "function": {"name": name, "arguments": json.dumps(args)},
            }
        ],
    }


class Model(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        messages = body.get("messages", [])
        if messages:
            self.server.requests.append(body)
        tool_names = [t.get("function", {}).get("name") for t in body.get("tools", [])]
        last = next((m for m in reversed(messages) if m["role"] == "user"), {})
        last_text = _text(last.get("content"))
        reply = self._reply(messages, last_text, tool_names)
        finish = "tool_calls" if reply.get("tool_calls") else "stop"
        if not reply.get("tool_calls"):
            self.server.finals.append(_text(reply.get("content")))
        payload = json.dumps({
            "id": "local",
            "choices": [{"index": 0, "message": reply, "finish_reason": finish}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
        }).encode()
        kind = "application/json"
        if body.get("stream"):
            delta = dict(reply)
            if delta.get("tool_calls"):
                delta["tool_calls"] = [{**delta["tool_calls"][0], "index": 0}]
            payload = ("data: " + json.dumps({
                "id": "local", "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
            }) + "\n\ndata: [DONE]\n\n").encode()
            kind = "text/event-stream"
        self.send_response(200)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _reply(self, messages, last_text, tool_names):
        if "HOLD_TARGET_INTERRUPT" in last_text:
            self.server.interrupt_blocked.set()
            self.server.interrupt_release.wait(5)
            return {"role": "assistant", "content": "HOLD_DONE"}
        if "HOLD_TARGET" in last_text:
            self.server.blocked.set()
            self.server.release.wait(120)
            return {"role": "assistant", "content": "HOLD_DONE"}
        if "TOOL_H2_MESSAGE" in last_text:
            return {"role": "assistant", "content": "TOOL_H2_REPLY"}
        if "MANY_ONE" in last_text or "MANY_TWO" in last_text:
            return {"role": "assistant", "content": "MANY_OK"}
        if "USER_INTERJECT" in last_text:
            return {"role": "assistant", "content": "INTERJECT_REPLY"}
        if "RUN_H2_TOOLS" in last_text:
            return self._tools_flow(messages, "H2 Tool Target", "TOOL_H2_MESSAGE")
        if "RUN_H2_IDEM_TEST" in last_text:
            return self._idem_flow(messages)
        if "RUN_H2_MANY_TEST" in last_text:
            return self._many_flow(messages)
        if "RUN_H2_CANCEL_TEST" in last_text:
            target = last_text.split("RUN_H2_CANCEL_TEST", 1)[1].lstrip(":_ ").strip()
            return self._cancel_flow(messages, target)
        if "RUN_H2_INTERRUPT_TEST" in last_text:
            target = last_text.split("RUN_H2_INTERRUPT_TEST", 1)[1].lstrip(":_ ").strip()
            return self._interrupt_flow(messages, target)
        if "RUN_H2_STEER_TEST" in last_text:
            target = last_text.split("RUN_H2_STEER_TEST", 1)[1].lstrip(":_ ").strip()
            return self._steer_flow(messages, target)
        return {"role": "assistant", "content": "DEFAULT_OK"}

    def _tools_flow(self, messages, title, body_text):
        tools = _tool_calls(messages)
        step = len(tools)
        if step == 0:
            return _tool_call("h2_open", {"title": title})
        if step == 1:
            result = _tool_result(messages)
            sid = result.get("session_id")
            if not sid:
                return {"role": "assistant", "content": "M1_SCRIPT_ERROR step1 " + json.dumps(result)}
            return _tool_call("h2_send", {"to": sid, "body": body_text, "idempotency_key": "m1-k1"})
        if step == 2:
            result = _tool_result(messages)
            handle = result.get("handle") or result.get("message_id")
            if not handle:
                return {"role": "assistant", "content": "M1_SCRIPT_ERROR step2 " + json.dumps(result)}
            return _tool_call("h2_await", {"handle": handle, "timeout": 60})
        if step == 3:
            result = _tool_result(messages)
            reply = result.get("reply") or {}
            reply_id = reply.get("message_id")
            if not reply_id:
                return {"role": "assistant", "content": "M1_SCRIPT_ERROR step3 " + json.dumps(result)}
            self.server.reply_id = reply_id
            return _tool_call("h2_read", {"message_id": reply_id, "limit": 5, "offset": 0})
        if step == 4:
            self.server.read_first = _text(_tool_result(messages).get("text"))
            return _tool_call("h2_read", {"message_id": self.server.reply_id, "limit": 100, "offset": 5})
        if step == 5:
            self.server.read_second = _text(_tool_result(messages).get("text"))
            return _tool_call("h2_list", {"query": title, "limit": 5})
        if step == 6:
            return _tool_call("h2_thread", {"thread_id": _find_tool_value(messages, "thread") or ""})
        if step == 7:
            combined = _text(getattr(self.server, "read_first", "")) + _text(getattr(self.server, "read_second", ""))
            return {"role": "assistant",
                    "content": f"M1_TOOL_TEST_DONE:{combined}" if combined == "TOOL_H2_REPLY"
                    else f"M1_READ_MISSING:{combined!r}"}
        return {"role": "assistant", "content": f"M1_TOOL_TEST_EXTRA_STEP_{step}"}

    def _idem_flow(self, messages):
        tools = _tool_calls(messages)
        step = len(tools)
        if step == 0:
            return _tool_call("h2_open", {"title": "H2 Idem Target"})
        if step == 1:
            sid = _tool_result(messages).get("session_id")
            self.server.idem_sid = sid
            return _tool_call("h2_send", {"to": sid, "body": "TOOL_H2_MESSAGE idem",
                                          "idempotency_key": "m1-idem-key"})
        if step == 2:
            first = _tool_result(messages)
            self.server.idem_handle = first.get("handle")
            return _tool_call("h2_send", {"to": self.server.idem_sid,
                                          "body": "TOOL_H2_MESSAGE idem",
                                          "idempotency_key": "m1-idem-key"})
        if step == 3:
            second = _tool_result(messages)
            same = bool(self.server.idem_handle) and second.get("handle") == self.server.idem_handle
            deduped = bool(second.get("deduped"))
            return {"role": "assistant",
                    "content": f"M1_IDEM_DONE:{same}:{deduped}:{self.server.idem_handle}"}
        return {"role": "assistant", "content": f"M1_IDEM_EXTRA_STEP_{step}"}

    def _many_flow(self, messages):
        tools = _tool_calls(messages)
        step = len(tools)
        if step == 0:
            return _tool_call("h2_open", {"title": "H2 Many Target"})
        if step == 1:
            sid = _tool_result(messages).get("session_id")
            self.server.many_sid = sid
            return _tool_call("h2_send", {"to": sid, "body": "MANY_ONE"})
        if step == 2:
            h1 = _tool_result(messages).get("handle")
            self.server.many_handles = [h1]
            return _tool_call("h2_send", {"to": self.server.many_sid, "body": "MANY_TWO"})
        if step == 3:
            h2 = _tool_result(messages).get("handle")
            handles = list(self.server.many_handles) + [h2]
            return _tool_call("h2_await_many", {"handles": handles, "mode": "all", "timeout": 60})
        if step == 4:
            result = _tool_result(messages)
            statuses = [r.get("status") for r in result.get("results") or []]
            return {"role": "assistant", "content": "M1_MANY_DONE:" + ",".join(str(s) for s in statuses)}
        return {"role": "assistant", "content": f"M1_MANY_EXTRA_STEP_{step}"}

    def _cancel_flow(self, messages, target):
        tools = _tool_calls(messages)
        step = len(tools)
        if step == 0:
            return _tool_call("h2_send", {"to": target, "body": "CANCEL_ME_QUEUED"})
        if step == 1:
            result = _tool_result(messages)
            handle = result.get("handle")
            if not handle:
                return {"role": "assistant", "content": "M1_CANCEL_SCRIPT_ERROR step1 " + json.dumps(result)}
            return _tool_call("h2_cancel", {"handle": handle})
        if step == 2:
            result = _tool_result(messages)
            return {"role": "assistant", "content": "M1_CANCEL_DONE:" + str(result.get("status"))}
        return {"role": "assistant", "content": f"M1_CANCEL_EXTRA_STEP_{step}"}

    def _interrupt_flow(self, messages, target):
        tools = _tool_calls(messages)
        step = len(tools)
        if step == 0:
            return _tool_call("h2_send", {"to": target, "body": "HOLD_TARGET_INTERRUPT"})
        if step == 1:
            result = _tool_result(messages)
            handle = result.get("handle")
            if not handle:
                return {"role": "assistant", "content": "M1_INTERRUPT_SCRIPT_ERROR step1 " + json.dumps(result)}
            self.server.interrupt_handle = handle
            return _tool_call("h2_status", {"handle": handle})
        if step < 20:
            status = _tool_result(messages).get("status")
            if status == "running":
                return _tool_call("h2_cancel", {"handle": self.server.interrupt_handle, "interrupt": True})
            if status in ("done", "failed", "cancelled", "unknown"):
                return {"role": "assistant", "content": f"M1_INTERRUPT_DONE:{status}"}
            return _tool_call("h2_status", {"handle": self.server.interrupt_handle})
        return {"role": "assistant", "content": "M1_INTERRUPT_STATUS_TIMEOUT:" + str(_tool_result(messages).get("status"))}

    def _steer_flow(self, messages, target):
        tools = _tool_calls(messages)
        step = len(tools)
        if step == 0:
            return _tool_call("h2_send", {"to": target, "body": "STEER_ME", "delivery": "steer"})
        if step == 1:
            result = _tool_result(messages)
            return {"role": "assistant",
                    "content": f"M1_STEER_DONE:{bool(result.get('steered'))}:{result.get('status')}"}
        return {"role": "assistant", "content": f"M1_STEER_EXTRA_STEP_{step}"}


def _rows(home: Path):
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
    model.requests, model.finals = [], []
    model.blocked, model.release = threading.Event(), threading.Event()
    model.interrupt_blocked, model.interrupt_release = threading.Event(), threading.Event()
    model.read_result = None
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
        "plugins": {"enabled": ["h2"]},
    }
    (home / "config.yaml").write_text(json.dumps(cfg), encoding="utf-8")
    env = hermes_child_env(("PATH", "LANG", "TZ", "TIRITH_ENABLED"))
    env.update(HOME=str(user), USERPROFILE=str(user), HERMES_HOME=str(home), PYTHONPATH=str(REPO),
               OPENAI_API_KEY="loopback-only", OPENAI_BASE_URL=url, PYTHONUNBUFFERED="1")
    out = {}
    try:
        with daemon(REPO, home, env, barrier=False) as (_proc, desc):
            await async_wait_until((home / "h2" / "gateway.sock").exists, timeout=30, what="h2 socket")
            async with websocket(home, desc) as ws:
                created = await rpc(ws, "session.create", request_id="m1-agent", source="gui",
                                    cwd=str(home))
                assert "result" in created, created
                agent_sid = created["result"]["session_id"]
                created = await rpc(ws, "session.create", request_id="m1-busy", source="gui",
                                    cwd=str(home))
                assert "result" in created, created
                busy_sid = created["result"]["session_id"]

                submitted = await rpc(ws, "prompt.submit", session_id=agent_sid,
                                      input_id="m1-tool-run", text="RUN_H2_TOOLS")
                assert "result" in submitted, submitted
                await async_wait_until(
                    lambda: any(str(t).startswith("M1_TOOL_TEST_DONE") for t in model.finals),
                    timeout=120,
                    what="M1 tool flow final response",
                )
                final = next(t for t in model.finals if str(t).startswith("M1_TOOL_TEST_DONE"))
                assert "TOOL_H2_REPLY" in final, model.finals
                out["tool_final"] = final
                first_req = next(r for r in model.requests if "RUN_H2_TOOLS" in str(r))
                tool_names = [t.get("function", {}).get("name") for t in first_req.get("tools", [])]
                all_tool_sets = sorted({t.get("function", {}).get("name") for r in model.requests
                                        for t in r.get("tools", [])})
                out["tools_visible"] = [n for n in tool_names if n and n.startswith("h2_")]
                out["all_tool_names"] = all_tool_sets
                if "h2_send" not in tool_names:
                    out["deferred_h2_tools"] = [n for n in all_tool_sets if n and n.startswith("h2_")]
                ts_desc = next(
                    (t.get("function", {}).get("description", "") for t in first_req.get("tools", [])
                     if t.get("function", {}).get("name") == "tool_search"),
                    "",
                )
                out["tool_search_lists_h2"] = "h2_send" in ts_desc or "h2" in ts_desc
                out["tool_search_desc_tail"] = ts_desc[-300:]

                # Target session created by h2_open is a normal visible session.
                listed = await rpc(ws, "session.list", limit=50)
                assert "result" in listed, listed
                sessions = listed["result"].get("sessions") or listed["result"]
                assert any("H2 Tool Target" in str(s) for s in sessions), str(sessions)[:500]
                target_sid = next(
                    s["session_id"] for s in sessions if isinstance(s, dict) and s.get("title") == "H2 Tool Target"
                )
                out["opened_session"] = target_sid
                resumed = await rpc(ws, "session.resume", session_id=target_sid)
                assert "result" in resumed, resumed
                interject = await rpc(ws, "prompt.submit", session_id=target_sid,
                                      input_id="m1-interject", text="USER_INTERJECT")
                assert "result" in interject, interject
                await async_wait_until(
                    lambda: any("USER_INTERJECT" in str(r) for r in model.requests),
                    timeout=30,
                    what="human interjection in h2_open session",
                )
                out["human_interjection"] = True

                # Queued cancel: hold a user turn in busy_sid, send H2 to it, then h2_cancel.
                await rpc(ws, "session.resume", session_id=busy_sid)
                hold = await rpc(ws, "prompt.submit", session_id=busy_sid,
                                 input_id="m1-busy-hold", text="USER_MESSAGE HOLD_TARGET")
                assert "result" in hold, hold
                assert await asyncio.to_thread(model.blocked.wait, 20), "busy turn never held"
                prod = await rpc(ws, "session.create", request_id="m1-canceller", source="gui",
                                 cwd=str(home))
                assert "result" in prod, prod
                canceller_sid = prod["result"]["session_id"]
                await rpc(ws, "session.resume", session_id=canceller_sid)
                cancel_prompt = await rpc(
                    ws, "prompt.submit", session_id=canceller_sid,
                    input_id="m1-cancel-run", text=f"RUN_H2_CANCEL_TEST:{busy_sid}",
                )
                assert "result" in cancel_prompt, cancel_prompt
                await async_wait_until(
                    lambda: any(str(t).startswith("M1_CANCEL_DONE") for t in model.finals),
                    timeout=60,
                    what="M1 cancel flow final response",
                )
                cancel_final = next(t for t in model.finals if str(t).startswith("M1_CANCEL_DONE"))
                assert cancel_final == "M1_CANCEL_DONE:cancelled", cancel_final
                model.release.set()
                await async_wait_until(
                    lambda: all(r["status"] == "terminal" for r in _rows(home)),
                    timeout=30,
                    what="all admissions terminal after cancel",
                )
                out["cancel_final"] = cancel_final
                out["cancelled_rows"] = [
                    {"status": r["status"], "outcome": r["outcome"], "request_id": r["request_id"][:50]}
                    for r in _rows(home)
                ]

                async def run_agent(request_id: str, prompt: str) -> str:
                    created = await rpc(ws, "session.create", request_id=request_id, source="gui",
                                        cwd=str(home))
                    assert "result" in created, created
                    sid = created["result"]["session_id"]
                    resumed = await rpc(ws, "session.resume", session_id=sid)
                    assert "result" in resumed, resumed
                    submitted = await rpc(ws, "prompt.submit", session_id=sid,
                                          input_id=request_id + "-run", text=prompt)
                    assert "result" in submitted, submitted
                    return sid

                async def wait_final(prefix: str, timeout: int = 90) -> str:
                    await async_wait_until(
                        lambda: any(str(t).startswith(prefix) for t in model.finals),
                        timeout=timeout,
                        what=f"final {prefix}",
                    )
                    return next(str(t) for t in model.finals if str(t).startswith(prefix))

                # Idempotent retry: same key returns the original handle and runs one target turn.
                await run_agent("m1-idem", "RUN_H2_IDEM_TEST")
                idem_final = await wait_final("M1_IDEM_DONE")
                assert idem_final.startswith("M1_IDEM_DONE:True:True:"), idem_final
                out["idem_final"] = idem_final

                # await_many(all) over two queued messages to one target session.
                await run_agent("m1-many", "RUN_H2_MANY_TEST")
                many_final = await wait_final("M1_MANY_DONE")
                assert many_final == "M1_MANY_DONE:done,done", many_final
                out["many_final"] = many_final

                # Interrupt a running H2 turn (target model holds ~5s, then the interrupt lands).
                created = await rpc(ws, "session.create", request_id="m1-int-target", source="gui",
                                    cwd=str(home))
                assert "result" in created, created
                int_target = created["result"]["session_id"]
                await run_agent("m1-int-canceller", f"RUN_H2_INTERRUPT_TEST:{int_target}")
                int_final = await wait_final("M1_INTERRUPT_DONE", timeout=60)
                assert int_final in ("M1_INTERRUPT_DONE:cancelled", "M1_INTERRUPT_DONE:failed"), int_final
                assert int_final == "M1_INTERRUPT_DONE:cancelled", int_final
                model.interrupt_release.set()
                await async_wait_until(
                    lambda: all(r["status"] == "terminal" for r in _rows(home)),
                    timeout=30,
                    what="all admissions terminal after interrupt",
                )
                out["interrupt_final"] = int_final

                # Steer into a running turn.
                model.blocked.clear()
                model.release.clear()
                created = await rpc(ws, "session.create", request_id="m1-steer-target", source="gui",
                                    cwd=str(home))
                assert "result" in created, created
                steer_target = created["result"]["session_id"]
                await rpc(ws, "session.resume", session_id=steer_target)
                hold = await rpc(ws, "prompt.submit", session_id=steer_target,
                                 input_id="m1-steer-hold", text="USER_MESSAGE HOLD_TARGET")
                assert "result" in hold, hold
                assert await asyncio.to_thread(model.blocked.wait, 20), "steer target never held"
                await run_agent("m1-steer-agent", f"RUN_H2_STEER_TEST:{steer_target}")
                steer_final = await wait_final("M1_STEER_DONE", timeout=60)
                assert steer_final.startswith("M1_STEER_DONE:True:"), steer_final
                out["steer_final"] = steer_final
                model.release.set()
                await async_wait_until(
                    lambda: all(r["status"] == "terminal" for r in _rows(home)),
                    timeout=30,
                    what="all admissions terminal after steer",
                )
                return out
    finally:
        model.release.set()
        model.shutdown()
        model.server_close()


def main():
    base = Path(sys.argv[1])
    receipt = asyncio.run(run(base))
    print(json.dumps(receipt, indent=2))


if __name__ == "__main__":
    main()

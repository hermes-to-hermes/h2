"""H2 (Hermes to Hermes) plugin entry.

M0 spike: a CLI surface (``hermes h2``) plus a gateway-side local IPC listener
that injects attributed messages into existing local sessions through the
session authority's durable FIFO.

The plugin uses private Hermes internals for session admission because the
public plugin surface does not yet expose session-addressed delivery with a
receipt. Those imports are isolated in ``gateway_bridge.py``; the rest of the
plugin uses ordinary Python and the public plugin API.
"""
from __future__ import annotations

import logging
import threading
import time

logger = logging.getLogger("h2")


def _render_h2_peers(*_args, **_kwargs) -> str:
    """System-prompt roster of H2-paired hosts (frozen into each new session prompt)."""
    try:
        from . import pairing, service

        peers = pairing.list_peers(service.get_store())
        if not peers:
            return ""
        lines = ["H2-paired peers:"]
        for peer in peers[:20]:
            agents = ", ".join(peer.get("agents") or []) or "(none advertised)"
            lines.append(f"- {peer['host']} (agents: {agents})")
        lines += [
            "",
            "Prefer H2 for peers that are H2-paired. Use the H2 toolset for session messaging, "
            "discovery, threads, and pairing.",
        ]
        return "\n".join(lines)
    except Exception:  # noqa: BLE001 - a roster failure must never break prompt building
        return ""


def _start_listener_when_gateway_ready(ctx) -> None:
    """Bind the IPC listener only in a process that grows a live GatewayRunner.

    Plugins load during gateway import, before the runner exists; a CLI process
    loading the plugin never gets a runner, so its daemon thread simply exits.
    """
    deadline = time.monotonic() + 120.0
    while time.monotonic() < deadline:
        try:
            from .gateway_bridge import get_runner

            if get_runner() is not None:
                closers = []
                from .server import GatewayServer

                server = GatewayServer(ctx)
                if server.start():
                    closers.append(server.close)
                from .http_server import H2HTTPServer

                http = H2HTTPServer(ctx)
                if http.start():
                    closers.append(http.close)
                from .remote import OutboxWorker

                outbox = OutboxWorker()
                outbox.start()
                closers.append(outbox.close)
                with_close = getattr(ctx, "on_unload", None)
                if callable(with_close) and closers:
                    def _close_all():
                        for close in closers:
                            try:
                                close()
                            except Exception:  # noqa: BLE001
                                pass

                    with_close(_close_all)
                return
        except Exception:  # noqa: BLE001 - never break plugin load over a listener
            logger.debug("H2 listener startup probe failed", exc_info=True)
            return
        time.sleep(0.25)


def register(ctx) -> None:
    from . import config, schemas, service
    from .cli import dispatch, setup_cli

    config.set_context(ctx)
    ctx.register_system_prompt_section(
        "h2-peers", _render_h2_peers, position="after_memory", max_chars=2000
    )

    ctx_tools = {"h2_pair", "h2_pair_accept", "h2_unpair"}
    list_tools = {"h2_list"}

    def _handler(name: str):
        fn = getattr(service, f"handle_{name.removeprefix('h2_')}", None)
        if fn is None:
            raise RuntimeError(f"missing H2 handler for {name}")
        if name in list_tools:
            return service.make_list_handler(ctx)
        if name in ctx_tools:
            return service.make_ctx_tool(fn, ctx)
        return service._tool(fn)

    for name, schema in schemas.ALL.items():
        ctx.register_tool(
            name=name,
            toolset="h2",
            schema=schema,
            handler=_handler(name),
            description=schemas.DESCRIPTIONS[name],
            emoji="⚛️",
        )

    ctx.register_cli_command(
        name="h2",
        help="Hermes to Hermes session messaging (M2)",
        setup_fn=setup_cli,
        handler_fn=dispatch,
        description=(
            "Send attributed H2 messages into local or paired sessions, await replies, "
            "read bounded bodies and manage host pairing."
        ),
    )
    threading.Thread(
        target=_start_listener_when_gateway_ready,
        args=(ctx,),
        name="h2-listener-starter",
        daemon=True,
    ).start()

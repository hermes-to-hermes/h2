"""Local Unix-socket IPC server for the H2 plugin (gateway side).

The CLI runs in a separate process and cannot reach the gateway's live session
authority directly. On plugin load inside the gateway, this listener binds a
private socket under the active Hermes home; ``hermes h2`` connects to it.
"""
from __future__ import annotations

import json
import logging
import os
import socket
import threading
from pathlib import Path

logger = logging.getLogger("h2")

_SOCKET_NAME = "gateway.sock"
_MAX_REQUEST_BYTES = 1024 * 1024


def socket_path() -> Path:
    from hermes_constants import get_hermes_home

    return Path(get_hermes_home()) / "h2" / _SOCKET_NAME


class GatewayServer:
    def __init__(self, ctx=None) -> None:
        self.ctx = ctx
        self.path = socket_path()
        self._sock: socket.socket | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> bool:
        if os.name == "nt":
            logger.warning("H2 M0 IPC listener is POSIX-only; skipping on Windows")
            return False
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            os.chmod(self.path.parent, 0o700)
            if self.path.exists():
                # A live sibling already owns the socket; never clobber it.
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                    probe.settimeout(0.5)
                    try:
                        probe.connect(str(self.path))
                    except OSError:
                        self.path.unlink(missing_ok=True)
                    else:
                        logger.debug("H2 listener already active at %s; not starting another", self.path)
                        return False
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.bind(str(self.path))
            os.chmod(self.path, 0o600)
            sock.listen(16)
            sock.settimeout(0.5)
            self._sock = sock
        except OSError:
            logger.warning("H2 listener could not bind %s", self.path, exc_info=True)
            return False
        self._thread = threading.Thread(target=self._serve, name="h2-ipc", daemon=True)
        self._thread.start()
        logger.info("H2 listener started at %s", self.path)
        return True

    def _serve(self) -> None:
        sock = self._sock
        if sock is None:
            return
        while not self._stop.is_set():
            try:
                conn, _ = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _handle(self, conn: socket.socket) -> None:
        with conn:
            try:
                conn.settimeout(30.0)
                data = bytearray()
                while b"\n" not in data and len(data) < _MAX_REQUEST_BYTES:
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    data.extend(chunk)
                if not data:
                    return
                request = json.loads(bytes(data).split(b"\n", 1)[0])
                if not isinstance(request, dict):
                    response = {"ok": False, "error": "invalid_request"}
                else:
                    from .gateway_bridge import handle_request

                    response = handle_request(request, ctx=self.ctx)
            except Exception as exc:  # noqa: BLE001 - IPC boundary
                response = {"ok": False, "error": type(exc).__name__, "detail": str(exc)[:300]}
            try:
                conn.settimeout(None)
                conn.sendall(json.dumps(response, default=str).encode("utf-8") + b"\n")
            except OSError:
                pass

    def close(self) -> None:
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
        try:
            self.path.unlink(missing_ok=True)
        except OSError:
            pass

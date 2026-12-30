"""H2 plugin settings and host naming (reads plugins.entries.h2.settings)."""
from __future__ import annotations

import os
import socket
import tempfile
from pathlib import Path

_CTX = None
_CACHE: dict | None = None

_DEFAULTS = {
    "host_name": "",
    "listen_host": "127.0.0.1",
    "listen_port": 9950,
    "public_url": "",
    "tls_cert": "",
    "tls_key": "",
    "tls_ca_file": "",
    "tls_verify": True,
    "pair_ttl_seconds": 600,
    "pair_wait_seconds": 120,
    "poll_interval": 0.5,
    "max_trace_depth": 8,
    "max_thread_turns": 50,
    "max_recipients": 16,
}


def set_context(ctx) -> None:
    global _CTX, _CACHE
    _CTX = ctx
    _CACHE = None


def clear_cache() -> None:
    global _CACHE
    _CACHE = None


def _load_raw() -> dict:
    if _CTX is not None:
        try:
            values = {}
            for key in _DEFAULTS:
                value = _CTX.get_config(key, _DEFAULTS[key])
                values[key] = _DEFAULTS[key] if value is None else value
            return values
        except Exception:  # noqa: BLE001
            pass
    try:
        from hermes_cli.config import load_config

        cfg = load_config() or {}
        settings = (((cfg.get("plugins") or {}).get("entries") or {}).get("h2") or {}).get("settings") or {}
        return {key: settings.get(key, default) for key, default in _DEFAULTS.items()}
    except Exception:  # noqa: BLE001
        return dict(_DEFAULTS)


def settings() -> dict:
    global _CACHE
    if _CACHE is None:
        raw = _load_raw()
        host = str(raw.get("host_name") or "").strip()
        if not host:
            host = socket.gethostname().split(".")[0] or "hermes"
        port = int(raw.get("listen_port") or 9950)
        listen_host = str(raw.get("listen_host") or "127.0.0.1")
        tls_cert = str(raw.get("tls_cert") or "").strip()
        tls_key = str(raw.get("tls_key") or "").strip()
        scheme = "https" if (tls_cert and tls_key) else "http"
        url_host = host if listen_host in ("0.0.0.0", "::", "") else listen_host
        public_url = str(raw.get("public_url") or "").strip() or f"{scheme}://{url_host}:{port}"
        _CACHE = {
            "host_name": host,
            "listen_host": listen_host,
            "listen_port": port,
            "public_url": public_url.rstrip("/"),
            "tls_cert": tls_cert,
            "tls_key": tls_key,
            "tls_ca_file": str(raw.get("tls_ca_file") or "").strip(),
            "tls_verify": bool(raw.get("tls_verify", True)),
            "pair_ttl_seconds": float(raw.get("pair_ttl_seconds") or 600),
            "pair_wait_seconds": float(raw.get("pair_wait_seconds") or 120),
            "poll_interval": float(raw.get("poll_interval") or 0.5),
            "max_trace_depth": int(raw.get("max_trace_depth") or 8),
            "max_thread_turns": int(raw.get("max_thread_turns") or 50),
            "max_recipients": int(raw.get("max_recipients") or 16),
        }
    return dict(_CACHE)


def host_name() -> str:
    return settings()["host_name"]

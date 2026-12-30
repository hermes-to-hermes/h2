"""Quiet H2 audit trail: $HERMES_HOME/h2/audit.jsonl (no message bodies)."""
from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path

_LOCK = threading.Lock()


def audit_path() -> Path:
    from hermes_constants import get_hermes_home

    return Path(get_hermes_home()) / "h2" / "audit.jsonl"


def record(event: str, **fields) -> None:
    entry = {"ts": time.time(), "event": str(event), **{k: v for k, v in fields.items() if v is not None}}
    path = audit_path()
    try:
        with _LOCK:
            path.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.chmod(path.parent, 0o700)
            except OSError:
                pass
            with path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
            try:
                os.chmod(path, 0o600)
            except OSError:
                pass
    except OSError:
        pass

"""Signed HTTP client for cross-host H2 requests (stdlib + optional TLS)."""
from __future__ import annotations

import json
import ssl
import urllib.error
import urllib.request
from typing import Any

from . import crypto
from .config import settings


def _ssl_context() -> ssl.SSLContext | None:
    cfg = settings()
    if cfg.get("tls_verify", True) is False:
        return ssl._create_unverified_context()
    cafile = cfg.get("tls_ca_file") or None
    return ssl.create_default_context(cafile=cafile)


def _decode(raw: bytes) -> Any:
    if not raw:
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except ValueError:
        return raw.decode("utf-8", "replace")


def fetch_identity(base_url: str, *, timeout: float = 10.0) -> dict:
    """GET /h2/v1/identity and verify its self-signature. Returns the identity doc."""
    url = base_url.rstrip("/") + "/h2/v1/identity"
    request = urllib.request.Request(url, method="GET", headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout, context=_ssl_context()) as resp:
            body = resp.read()
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"identity request failed: HTTP {exc.code}") from None
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(f"could not reach {url}: {exc}") from None
    envelope = _decode(body)
    doc = crypto.verify_identity_doc(envelope)
    if doc is None:
        raise RuntimeError("peer returned an invalid identity document")
    if not str(doc.get("url") or "").strip():
        raise RuntimeError("peer identity document has no url")
    return doc


def signed_request(
    base_url: str,
    method: str,
    path: str,
    payload: dict | None = None,
    *,
    timeout: float = 15.0,
) -> tuple[int, Any]:
    """Send a signed request to a peer. Returns ``(status, decoded_json_or_text)``."""
    cfg = settings()
    identity = crypto.load_identity()
    path = path if path.startswith("/") else "/" + path
    body = b"" if payload is None else crypto.canonical_bytes(payload)
    headers = crypto.sign_request_headers(
        identity, method=method, path=path, body=body, host_name=cfg["host_name"]
    )
    headers["Accept"] = "application/json"
    if payload is not None:
        headers["Content-Type"] = "application/json"
    url = base_url.rstrip("/") + path
    req = urllib.request.Request(url, data=body if method.upper() in ("POST", "PUT", "PATCH") else None,
                                 method=method.upper(), headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=_ssl_context()) as resp:
            return resp.status, _decode(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, _decode(exc.read())
    except Exception as exc:  # noqa: BLE001
        raise ConnectionError(str(exc)) from None

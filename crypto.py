"""Host identity and request signing for H2 (Ed25519)."""
from __future__ import annotations

import base64
import hashlib
import json
import os
import time
from pathlib import Path

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

IDENTITY_FILE = "identity.json"
FINGERPRINT_PREFIX = "SHA256:"
MAX_CLOCK_SKEW = 120.0


def _base_dir() -> Path:
    from hermes_constants import get_hermes_home

    return Path(get_hermes_home()) / "h2"


def identity_path() -> Path:
    return _base_dir() / IDENTITY_FILE


def canonical_bytes(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def b64e(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def b64d(text: str) -> bytes:
    return base64.b64decode(text.encode("ascii"))


def fingerprint_public(public_key: Ed25519PublicKey | bytes) -> str:
    raw = public_key if isinstance(public_key, bytes) else public_key.public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw
    )
    return FINGERPRINT_PREFIX + hashlib.sha256(raw).hexdigest()


class Identity:
    def __init__(self, private_key: Ed25519PrivateKey, public_key: Ed25519PublicKey, host_name: str = ""):
        self.private_key = private_key
        self.public_key = public_key
        self.host_name = host_name
        self.public_b64 = b64e(public_key.public_bytes(
            serialization.Encoding.Raw, serialization.PublicFormat.Raw
        ))
        self.fingerprint = fingerprint_public(public_key)

    def sign(self, data: bytes) -> str:
        return b64e(self.private_key.sign(data))

    def sign_json(self, value) -> str:
        return self.sign(canonical_bytes(value))


def load_identity() -> Identity:
    """Load or create this Hermes home's Ed25519 identity (0600)."""
    path = identity_path()
    if path.exists():
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            raw_priv = b64d(data["private_key"])
            key = Ed25519PrivateKey.from_private_bytes(raw_priv)
            return Identity(key, key.public_key())
        except Exception:  # noqa: BLE001 - corrupt file: regenerate below
            pass
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path.parent, 0o700)
    except OSError:
        pass
    key = Ed25519PrivateKey.generate()
    raw_priv = key.private_bytes(
        serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption()
    )
    payload = {
        "version": 1,
        "private_key": b64e(raw_priv),
        "public_key": b64e(key.public_key().public_bytes(
            serialization.Encoding.Raw, serialization.PublicFormat.Raw
        )),
        "fingerprint": fingerprint_public(key.public_key()),
        "created_at": time.time(),
    }
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload), encoding="utf-8")
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)
    return Identity(key, key.public_key())


def verify_signature(public_key_b64: str, data: bytes, signature_b64: str) -> bool:
    try:
        pub = Ed25519PublicKey.from_public_bytes(b64d(public_key_b64))
        pub.verify(b64d(signature_b64), data)
        return True
    except (InvalidSignature, ValueError, TypeError):
        return False


def signed_identity_doc(identity: Identity, *, host_name: str, public_url: str, agents: list[str]) -> dict:
    """Self-signed identity document shown during pairing and GET /identity."""
    doc = {
        "protocol": "h2",
        "version": 1,
        "host": host_name,
        "url": public_url,
        "public_key": identity.public_b64,
        "fingerprint": identity.fingerprint,
        "agents": sorted(str(a) for a in agents),
        "issued_at": time.time(),
    }
    return {"document": doc, "signature": identity.sign_json(doc)}


def verify_identity_doc(envelope: dict) -> dict | None:
    """Return the document when its self-signature and fingerprint are valid."""
    if not isinstance(envelope, dict):
        return None
    doc = envelope.get("document")
    sig = envelope.get("signature")
    if not isinstance(doc, dict) or not isinstance(sig, str):
        return None
    pub = doc.get("public_key")
    fp = doc.get("fingerprint")
    if not isinstance(pub, str) or not isinstance(fp, str) or not isinstance(doc.get("host"), str):
        return None
    try:
        raw = b64d(pub)
        expected = FINGERPRINT_PREFIX + hashlib.sha256(raw).hexdigest()
    except (ValueError, TypeError):
        return None
    if expected != fp:
        return None
    if not verify_signature(pub, canonical_bytes(doc), sig):
        return None
    return doc


def sign_request_headers(
    identity: Identity,
    *,
    method: str,
    path: str,
    body: bytes,
    host_name: str,
    timestamp: float | None = None,
    nonce: str | None = None,
) -> dict[str, str]:
    import secrets

    ts = str(int(timestamp if timestamp is not None else time.time()))
    nonce = nonce or secrets.token_hex(16)
    body_hash = hashlib.sha256(body or b"").hexdigest()
    signing_input = f"{method.upper()}\n{path}\n{ts}\n{nonce}\n{body_hash}".encode("utf-8")
    return {
        "X-H2-Host": host_name,
        "X-H2-Timestamp": ts,
        "X-H2-Nonce": nonce,
        "X-H2-Signature": identity.sign(signing_input),
    }


def verify_request_headers(
    *,
    headers: dict[str, str],
    method: str,
    path: str,
    body: bytes,
    peer_public_key: str,
    replay_cache: dict[str, float] | None = None,
    now: float | None = None,
) -> tuple[bool, str]:
    host = headers.get("X-H2-Host") or headers.get("x-h2-host")
    ts_raw = headers.get("X-H2-Timestamp") or headers.get("x-h2-timestamp")
    nonce = headers.get("X-H2-Nonce") or headers.get("x-h2-nonce")
    sig = headers.get("X-H2-Signature") or headers.get("x-h2-signature")
    if not (host and ts_raw and nonce and sig):
        return False, "missing_signature_headers"
    try:
        ts = float(ts_raw)
    except ValueError:
        return False, "bad_timestamp"
    current = time.time() if now is None else now
    if abs(current - ts) > MAX_CLOCK_SKEW:
        return False, "stale_timestamp"
    body_hash = hashlib.sha256(body or b"").hexdigest()
    signing_input = f"{method.upper()}\n{path}\n{str(int(ts))}\n{nonce}\n{body_hash}".encode("utf-8")
    if not verify_signature(peer_public_key, signing_input, sig):
        return False, "bad_signature"
    if replay_cache is not None:
        with_replay_lock = None
        # replay_cache is guarded by the caller under its own lock; simple dict here.
        expiry = replay_cache.get(nonce)
        if expiry is not None and expiry > current:
            return False, "replayed_nonce"
        replay_cache[nonce] = current + MAX_CLOCK_SKEW
    return True, ""

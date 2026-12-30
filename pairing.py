"""H2 host-wide pairing: identity display, signed request/acceptance, peer registry."""
from __future__ import annotations

import json
import time
import uuid
from pathlib import Path

from . import audit, crypto, http_client
from .config import settings
from .store import Store

PROTOCOL = "h2-pair-v1"


def local_agents() -> list[str]:
    try:
        from . import gateway_bridge as bridge

        agents = bridge.local_agents()
        if agents:
            return agents
    except Exception:  # noqa: BLE001
        pass
    return ["default"]


def identity_doc() -> dict:
    cfg = settings()
    return crypto.signed_identity_doc(
        crypto.load_identity(),
        host_name=cfg["host_name"],
        public_url=cfg["public_url"],
        agents=local_agents(),
    )


def peer_public(peer: dict) -> dict:
    return {
        "host": peer["host"],
        "url": peer["url"],
        "fingerprint": peer["fingerprint"],
        "public_key": peer["public_key"],
        "agents": json.loads(peer.get("agents_json") or "[]"),
        "status": peer["status"],
        "paired_at": peer.get("paired_at"),
        "last_seen": peer.get("last_seen"),
    }


def pending_public(row: dict) -> dict:
    return {
        "request_id": row["request_id"],
        "direction": row["direction"],
        "host": row["host"],
        "url": row.get("url"),
        "fingerprint": row.get("fingerprint"),
        "agents": json.loads(row.get("agents_json") or "[]"),
        "state": row.get("state"),
        "created_at": row.get("created_at"),
        "expires_at": row.get("expires_at"),
    }


def fetch_target(url: str) -> dict:
    """Fetch and verify a peer's self-signed identity (for user approval)."""
    return http_client.fetch_identity(url)


def send_request(store: Store, target_url: str, target_doc: dict) -> dict:
    """Create and send a signed pairing request; stores an outbound pending record."""
    cfg = settings()
    identity = crypto.load_identity()
    request_id = f"pair-{uuid.uuid4().hex}"
    nonce = uuid.uuid4().hex
    ours = identity_doc()
    payload = {
        "protocol": PROTOCOL,
        "request_id": request_id,
        "nonce": nonce,
        "issued_at": time.time(),
        "initiator": ours,
    }
    status, data = http_client.signed_request(
        target_url, "POST", "/h2/v1/pair/request", payload, timeout=15.0
    )
    if status not in (200, 202) or not isinstance(data, dict) or not data.get("ok"):
        detail = data.get("error") if isinstance(data, dict) else str(data)
        raise RuntimeError(f"pairing request rejected (HTTP {status}): {detail}")
    row = store.pair_request_create(
        request_id=request_id,
        direction="outbound",
        host=target_doc["host"],
        url=str(target_doc.get("url") or target_url).rstrip("/"),
        public_key=target_doc["public_key"],
        fingerprint=target_doc["fingerprint"],
        agents=list(target_doc.get("agents") or []),
        nonce=nonce,
        state="pending",
        ttl=float(cfg.get("pair_ttl_seconds") or 600),
    )
    audit.record(
        "pair_requested", host=target_doc["host"], fingerprint=target_doc["fingerprint"],
        request_id=request_id,
    )
    return pending_public(row)


def _verify_acceptance(envelope: dict, outbound_row: dict, our_host: str, our_fp: str) -> dict:
    if not isinstance(envelope, dict):
        raise RuntimeError("pairing response has no signed acceptance")
    doc = envelope.get("document")
    sig = envelope.get("signature")
    if not isinstance(doc, dict) or not isinstance(sig, str):
        raise RuntimeError("malformed pairing acceptance")
    responder = doc.get("responder")
    if not isinstance(responder, dict):
        raise RuntimeError("pairing acceptance has no responder")
    pub = responder.get("public_key")
    fp = responder.get("fingerprint")
    if not isinstance(pub, str) or not isinstance(fp, str):
        raise RuntimeError("pairing acceptance responder is incomplete")
    if crypto.fingerprint_public(crypto.b64d(pub)) != fp:
        raise RuntimeError("pairing acceptance fingerprint does not match its key")
    if not crypto.verify_signature(pub, crypto.canonical_bytes(doc), sig):
        raise RuntimeError("pairing acceptance signature is invalid")
    if doc.get("request_id") != outbound_row["request_id"]:
        raise RuntimeError("pairing acceptance is for another request")
    if doc.get("initiator_host") != our_host or doc.get("initiator_fingerprint") != our_fp:
        raise RuntimeError("pairing acceptance names another initiator")
    if responder.get("host") != outbound_row["host"]:
        raise RuntimeError("pairing acceptance is from another host")
    if fp != outbound_row["fingerprint"]:
        raise RuntimeError("pairing acceptance fingerprint differs from the approved host")
    if not responder.get("url"):
        raise RuntimeError("pairing acceptance has no responder url")
    return responder


def poll_once(store: Store, request_id: str) -> dict:
    """Poll a peer for one outbound pairing request and apply an acceptance."""
    row = store.pair_request_get(request_id)
    if row is None or row["direction"] != "outbound":
        raise ValueError("unknown outbound pairing request")
    if row["state"] != "pending":
        return pending_public(row)
    if time.time() > float(row.get("expires_at") or 0):
        store.pair_request_update(request_id, state="expired")
        return pending_public(store.pair_request_get(request_id))
    path = f"/h2/v1/pair/status?request_id={request_id}"
    status, data = http_client.signed_request(str(row["url"]), "GET", path, None, timeout=15.0)
    if status != 200 or not isinstance(data, dict) or not data.get("ok"):
        raise RuntimeError(f"pair status failed (HTTP {status})")
    state = data.get("state")
    if state == "approved":
        cfg = settings()
        identity = crypto.load_identity()
        responder = _verify_acceptance(
            data.get("acceptance"), row, cfg["host_name"], identity.fingerprint
        )
        store.peer_upsert(
            host=responder["host"],
            url=str(responder["url"]).rstrip("/"),
            public_key=responder["public_key"],
            fingerprint=responder["fingerprint"],
            agents=list(responder.get("agents") or []),
            direction="outbound",
        )
        store.pair_request_update(request_id, state="approved", acceptance=data.get("acceptance"))
        audit.record(
            "pair_approved", host=responder["host"], fingerprint=responder["fingerprint"],
            direction="outbound", request_id=request_id,
        )
    elif state in ("denied", "expired"):
        store.pair_request_update(request_id, state=state, error=data.get("error"))
        audit.record(f"pair_{state}", host=row["host"], direction="outbound", request_id=request_id)
    return pending_public(store.pair_request_get(request_id))


def wait_for_pair(store: Store, request_id: str, *, timeout: float | None = None) -> dict:
    cfg = settings()
    deadline = time.monotonic() + (float(cfg.get("pair_wait_seconds") or 120) if timeout is None else timeout)
    poll = max(0.1, float(cfg.get("poll_interval") or 0.5))
    last = pending_public(store.pair_request_get(request_id))
    while time.monotonic() < deadline:
        try:
            last = poll_once(store, request_id)
        except Exception as exc:  # noqa: BLE001 - transient network error keeps polling
            last = {**last, "error": str(exc)[:200]}
        if last["state"] != "pending":
            return last
        time.sleep(poll)
    return last


def find_inbound(store: Store, target: str) -> dict | None:
    row = store.pair_request_get(target)
    if row is not None and row["direction"] == "inbound":
        return row
    return store.pair_find_inbound(target)


def accept(store: Store, target: str) -> dict:
    """Approve an inbound pending request and store the signed acceptance + peer record."""
    row = find_inbound(store, target)
    if row is None:
        raise ValueError(f"no inbound pairing request for {target!r}")
    if row["state"] != "pending":
        raise ValueError(f"pairing request is already {row['state']}")
    cfg = settings()
    identity = crypto.load_identity()
    ours = identity_doc()
    acceptance_doc = {
        "protocol": PROTOCOL,
        "request_id": row["request_id"],
        "initiator_host": row["host"],
        "initiator_fingerprint": row["fingerprint"],
        "nonce": row.get("nonce"),
        "issued_at": time.time(),
        "responder": ours["document"],
    }
    envelope = {"document": acceptance_doc, "signature": identity.sign_json(acceptance_doc)}
    store.pair_request_update(row["request_id"], state="approved", acceptance=envelope)
    store.peer_upsert(
        host=row["host"],
        url=str(row.get("url") or "").rstrip("/"),
        public_key=row["public_key"],
        fingerprint=row["fingerprint"],
        agents=json.loads(row.get("agents_json") or "[]"),
        direction="inbound",
    )
    audit.record(
        "pair_approved", host=row["host"], fingerprint=row["fingerprint"],
        direction="inbound", request_id=row["request_id"],
    )
    return {"host": row["host"], "fingerprint": row["fingerprint"], "state": "approved",
            "request_id": row["request_id"], "our_fingerprint": identity.fingerprint,
            "our_host": cfg["host_name"]}


def deny(store: Store, target: str, *, reason: str = "denied by owner") -> dict:
    row = find_inbound(store, target)
    if row is None:
        raise ValueError(f"no inbound pairing request for {target!r}")
    store.pair_request_update(row["request_id"], state="denied", error=reason)
    audit.record("pair_denied", host=row["host"], fingerprint=row["fingerprint"],
                 direction="inbound", request_id=row["request_id"])
    return {"host": row["host"], "state": "denied", "request_id": row["request_id"]}


def unpair(store: Store, host: str) -> dict:
    peer = store.peer_get_any(host)
    removed = store.peer_remove(host)
    if peer is not None:
        try:
            http_client.signed_request(str(peer["url"]), "POST", "/h2/v1/pair/unpair",
                                       {"host": settings()["host_name"]}, timeout=5.0)
        except Exception:  # noqa: BLE001 - best effort
            pass
        audit.record("pair_unpaired", host=host, fingerprint=peer.get("fingerprint"))
    return {"host": host, "removed": removed}


def list_peers(store: Store) -> list[dict]:
    peers = []
    for row in store.peer_list():
        if row.get("status") != "active":
            continue
        peers.append(peer_public(row))
    return peers


def pending(store: Store, *, refresh_outbound: bool = True) -> dict:
    if refresh_outbound:
        for row in store.pair_requests(direction="outbound", state="pending"):
            try:
                poll_once(store, row["request_id"])
            except Exception:  # noqa: BLE001 - leave pending on transient failure
                pass
    inbound = [pending_public(r) for r in store.pair_requests(direction="inbound", state="pending")]
    outbound = [pending_public(r) for r in store.pair_requests(direction="outbound", state="pending")]
    return {"inbound": inbound, "outbound": outbound}

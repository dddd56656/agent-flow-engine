"""Feishu real bot & OpenClaw bridge adapter blueprint (pure Python stdlib).

Bridges incoming Feishu Event v2 callbacks or OpenClaw long-link events into
`agent-flow-engine`'s signed, idempotent `POST /webhooks/feishu` endpoint.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import time
import urllib.request
from typing import Any


def sign_agentflow_webhook(body: bytes, timestamp: str, secret: str, nonce: str) -> str:
    """Match `agentflow.digital_employee.compute_webhook_signature(..., mode='hmac_sha256')`."""
    material = f"{timestamp}.{nonce}.".encode("utf-8") + body
    return hmac.new(secret.encode("utf-8"), material, hashlib.sha256).hexdigest()


def verify_feishu_v2_signature(
    timestamp: str,
    nonce: str,
    encrypt_key: str,
    raw_body: bytes,
    received_sig: str,
) -> bool:
    """Verify Feishu Event v2 callback signature (`SHA256(ts + nonce + encrypt_key + body)`)."""
    expected = hashlib.sha256(
        f"{timestamp}{nonce}{encrypt_key}".encode("utf-8") + raw_body
    ).hexdigest()
    return hmac.compare_digest(expected, received_sig.strip().lower())


def normalize_openclaw_event(raw_event: dict[str, Any]) -> dict[str, Any]:
    """Convert an OpenClaw / Med-Claw stream frame into canonical agent-flow webhook JSON."""
    event_id = str(
        raw_event.get("event_id")
        or raw_event.get("id")
        or f"claw-{int(time.time() * 1000)}"
    )
    event_type = str(raw_event.get("event_type") or raw_event.get("type") or "alert.incident")
    payload = raw_event.get("payload") if isinstance(raw_event.get("payload"), dict) else raw_event
    return {
        "header": {
            "event_id": event_id,
            "event_type": event_type,
            "source": "openclaw_bridge",
        },
        "event": payload,
    }


def forward_to_agentflow(
    endpoint_url: str,
    event_payload: dict[str, Any],
    webhook_secret: str,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Sign and forward a normalized event payload to agent-flow-engine."""
    body = json.dumps(event_payload, ensure_ascii=False).encode("utf-8")
    ts = str(int(time.time()))
    nonce = hashlib.sha256(body + ts.encode("utf-8")).hexdigest()[:12]
    sig = sign_agentflow_webhook(body, ts, webhook_secret, nonce)
    headers = {
        "Content-Type": "application/json",
        "X-Timestamp": ts,
        "X-Nonce": nonce,
        "X-Signature": sig,
        "X-Idempotency-Key": str(event_payload.get("header", {}).get("event_id", "")),
    }
    if dry_run:
        return {"dry_run": True, "url": endpoint_url, "headers": headers, "body": event_payload}

    req = urllib.request.Request(endpoint_url, data=body, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=10.0) as resp:
        return {"status": resp.status, "response": json.loads(resp.read().decode("utf-8"))}


def main() -> int:
    parser = argparse.ArgumentParser(description="Feishu / OpenClaw adapter helper")
    parser.add_argument("--check", action="store_true", help="Print signed dry-run sample payload")
    parser.add_argument(
        "--endpoint",
        default=os.getenv("AGENTFLOW_ENGINE_URL", "http://127.0.0.1:8765/webhooks/feishu"),
    )
    parser.add_argument(
        "--secret",
        default=os.getenv("AGENTFLOW_WEBHOOK_SECRET", "dev-feishu-secret-change-me"),
    )
    args = parser.parse_args()

    sample = normalize_openclaw_event(
        {
            "event_id": "claw-sample-0001",
            "event_type": "alert.incident",
            "payload": {
                "service": "gateway-edge-01",
                "error_rate": 0.38,
                "log": "5xx timeout detected on long-link collector",
            },
        }
    )
    result = forward_to_agentflow(args.endpoint, sample, args.secret, dry_run=True)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if args.check or result["dry_run"] else 1


if __name__ == "__main__":
    raise SystemExit(main())

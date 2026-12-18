"""24h digital-employee daemon: cron-subset/interval scheduler, HMAC-SHA256 webhook verification, and idempotent dispatch."""

from __future__ import annotations

import hashlib
import hmac
import json
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from .dag_engine import DAGEngine, RunResult, WorkflowDefinition
from .store import SQLiteStore


def _parse_cron_field(token: str, min_val: int, max_val: int, *, is_weekday: bool = False) -> frozenset[int]:
    """Parse a single 5-field cron token supporting *, */N, ranges, and comma lists."""
    values: set[int] = set()
    for part in token.strip().split(","):
        part = part.strip()
        if not part:
            raise ValueError(f"Empty cron token in '{token}'")
        step = 1
        if "/" in part:
            base, step_str = part.split("/", 1)
            step = int(step_str)
            if step <= 0:
                raise ValueError(f"Cron step must be positive: '{part}'")
        else:
            base = part

        if base == "*":
            start, end = min_val, max_val
        elif "-" in base:
            s_str, e_str = base.split("-", 1)
            start, end = int(s_str), int(e_str)
        else:
            val = int(base)
            start = end = val

        for num in range(start, end + 1, step):
            if is_weekday and num == 7:
                num = 0
            if not (min_val <= num <= max_val):
                raise ValueError(f"Cron value {num} out of bounds [{min_val}, {max_val}]")
            values.add(num)
    if not values:
        raise ValueError(f"Cron field '{token}' resolved to empty set")
    return frozenset(values)


@dataclass(frozen=True)
class CronSchedule:
    """Lightweight 5-field cron subset matcher (minute hour day month weekday; 0/7 = Sunday)."""

    expr: str
    minutes: frozenset[int]
    hours: frozenset[int]
    days: frozenset[int]
    months: frozenset[int]
    weekdays: frozenset[int]

    @classmethod
    def parse(cls, expr: str) -> CronSchedule:
        parts = expr.strip().split()
        if len(parts) != 5:
            raise ValueError(
                f"Expected 5-field cron expression (min hour day month weekday), got: '{expr}'"
            )
        return cls(
            expr=expr.strip(),
            minutes=_parse_cron_field(parts[0], 0, 59),
            hours=_parse_cron_field(parts[1], 0, 23),
            days=_parse_cron_field(parts[2], 1, 31),
            months=_parse_cron_field(parts[3], 1, 12),
            weekdays=_parse_cron_field(parts[4], 0, 6, is_weekday=True),
        )

    def matches(self, dt: datetime) -> bool:
        # Python weekday(): Monday=0..Sunday=6 -> Cron weekday: Sunday=0, Monday=1..Saturday=6
        cron_weekday = (dt.weekday() + 1) % 7
        return (
            dt.minute in self.minutes
            and dt.hour in self.hours
            and dt.day in self.days
            and dt.month in self.months
            and cron_weekday in self.weekdays
        )


def compute_webhook_signature(
    body: bytes,
    timestamp: str,
    secret: str,
    nonce: str = "",
    *,
    mode: str = "hmac_sha256",
) -> str:
    """Compute canonical webhook signature.

    Modes:
    - `hmac_sha256` (default): `HMAC-SHA256(secret, "{timestamp}.{nonce}.{body}")` hex digest.
    - `feishu_v2_sha256`: `SHA256("{timestamp}{nonce}{secret}{body}")` hex digest (Feishu Event v2 format).
    """
    if mode == "feishu_v2_sha256":
        material = f"{timestamp}{nonce}{secret}".encode("utf-8") + body
        return hashlib.sha256(material).hexdigest()
    material = f"{timestamp}.{nonce}.".encode("utf-8") + body
    return hmac.new(secret.encode("utf-8"), material, hashlib.sha256).hexdigest()


def verify_hmac_signature(
    body: bytes,
    timestamp: str,
    secret: str,
    signature: str,
    nonce: str = "",
    *,
    mode: str = "hmac_sha256",
    max_skew_sec: int = 300,
    now_ts: float | None = None,
) -> tuple[bool, str]:
    """Verify webhook signature with constant-time compare and timestamp replay protection."""
    if not secret:
        return False, "missing_webhook_secret"
    if not signature:
        return False, "missing_signature"
    if not timestamp:
        return False, "missing_timestamp"
    try:
        req_ts = float(timestamp)
    except ValueError:
        return False, "invalid_timestamp"

    current = time.time() if now_ts is None else now_ts
    if max_skew_sec > 0 and abs(current - req_ts) > max_skew_sec:
        return False, "timestamp_out_of_window"

    normalized_sig = signature.strip()
    if normalized_sig.lower().startswith("sha256="):
        normalized_sig = normalized_sig[7:]

    expected = compute_webhook_signature(body, timestamp, secret, nonce, mode=mode)
    if not hmac.compare_digest(expected, normalized_sig.lower()):
        # Also accept Feishu v2 SHA256 when called in default auto-tolerant check?
        # Keep strict per-mode to avoid weakening verification semantics.
        return False, "signature_mismatch"
    return True, "ok"


@dataclass
class ScheduledJob:
    job_id: str
    workflow_id: str
    interval_sec: float | None = None
    cron_expr: str | None = None
    inputs: dict[str, Any] = field(default_factory=dict)
    enabled: bool = True
    next_run_at: datetime | None = None
    last_run_at: datetime | None = None
    last_cron_minute: tuple[int, int, int, int, int] | None = None
    run_count: int = 0
    _cron: CronSchedule | None = field(default=None, init=False, repr=False)

    def __post_init__(self) -> None:
        if self.interval_sec is None and not self.cron_expr:
            raise ValueError(f"Job '{self.job_id}' must specify interval_sec or cron_expr")
        if self.interval_sec is not None and self.interval_sec <= 0:
            raise ValueError(f"Job '{self.job_id}' interval_sec must be > 0")
        if self.cron_expr:
            self._cron = CronSchedule.parse(self.cron_expr)


@dataclass
class WebhookResult:
    http_status: int
    accepted: bool
    duplicate: bool
    reason: str
    dedup_key: str | None = None
    run_id: str | None = None
    workflow_id: str | None = None
    response_body: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "http_status": self.http_status,
            "accepted": self.accepted,
            "duplicate": self.duplicate,
            "reason": self.reason,
            "dedup_key": self.dedup_key,
            "run_id": self.run_id,
            "workflow_id": self.workflow_id,
            "response_body": self.response_body,
        }


def _header_get(headers: dict[str, str], *names: str) -> str:
    lowered = {k.lower(): v for k, v in headers.items()}
    for name in names:
        val = lowered.get(name.lower())
        if val is not None:
            return str(val).strip()
    return ""


class DigitalEmployee:
    """Always-on trigger engine combining scheduler, HMAC webhook dispatcher, and idempotency."""

    def __init__(
        self,
        engine: DAGEngine,
        store: SQLiteStore,
        *,
        webhook_secret: str = "dev-feishu-secret-change-me",
        signature_mode: str = "hmac_sha256",
        max_skew_sec: int = 300,
    ) -> None:
        self.engine = engine
        self.store = store
        self.webhook_secret = webhook_secret
        self.signature_mode = signature_mode
        self.max_skew_sec = max_skew_sec
        self.jobs: dict[str, ScheduledJob] = {}
        self.event_routes: dict[str, str] = {}
        self._workflows_cache: dict[str, WorkflowDefinition] = {}
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    def register_workflow(self, workflow: WorkflowDefinition) -> None:
        self.store.save_workflow(workflow.to_dict())
        with self._lock:
            self._workflows_cache[workflow.id] = workflow

    def _resolve_workflow(self, workflow_id: str) -> WorkflowDefinition | None:
        with self._lock:
            if workflow_id in self._workflows_cache:
                return self._workflows_cache[workflow_id]
        row = self.store.get_workflow(workflow_id)
        if not row:
            return None
        wf = WorkflowDefinition.from_dict(row["definition"])
        with self._lock:
            self._workflows_cache[workflow_id] = wf
        return wf

    def register_job(self, job: ScheduledJob) -> None:
        with self._lock:
            self.jobs[job.job_id] = job

    def register_event_route(self, event_type: str, workflow_id: str) -> None:
        with self._lock:
            self.event_routes[event_type] = workflow_id

    def tick(self, now: datetime | None = None) -> list[RunResult]:
        """Evaluate all enabled jobs against `now` (UTC) and trigger any due workflows."""
        current = now or datetime.now(timezone.utc)
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        results: list[RunResult] = []
        due_jobs: list[ScheduledJob] = []

        with self._lock:
            for job in self.jobs.values():
                if not job.enabled:
                    continue
                if job.interval_sec is not None:
                    if job.next_run_at is None or current >= job.next_run_at:
                        due_jobs.append(job)
                elif job._cron is not None:
                    minute_key = (
                        current.year,
                        current.month,
                        current.day,
                        current.hour,
                        current.minute,
                    )
                    if job._cron.matches(current) and job.last_cron_minute != minute_key:
                        job.last_cron_minute = minute_key
                        due_jobs.append(job)

        for job in due_jobs:
            wf = self._resolve_workflow(job.workflow_id)
            if wf is None:
                continue
            res = self.engine.run(
                wf,
                inputs={**job.inputs, "_trigger_job": job.job_id, "_scheduled_at": current.isoformat()},
                trigger_type=f"schedule:{job.job_id}",
                store=self.store,
            )
            results.append(res)
            with self._lock:
                job.last_run_at = current
                job.run_count += 1
                if job.interval_sec is not None:
                    job.next_run_at = current + timedelta(seconds=job.interval_sec)

        return results

    def start_background(self, poll_sec: float = 0.5) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()

        def _loop() -> None:
            while not self._stop_event.is_set():
                try:
                    self.tick()
                except Exception:  # noqa: BLE001
                    pass
                self._stop_event.wait(poll_sec)

        self._thread = threading.Thread(target=_loop, name="agentflow-employee", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 2.0) -> None:
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=timeout)

    def handle_webhook(
        self,
        raw_body: bytes,
        headers: dict[str, str],
        *,
        source: str = "feishu",
        now_ts: float | None = None,
    ) -> WebhookResult:
        """Verify HMAC signature, deduplicate via SQLite idempotency key, and dispatch DAG."""
        timestamp = _header_get(headers, "X-Timestamp", "X-Lark-Request-Timestamp")
        nonce = _header_get(headers, "X-Nonce", "X-Lark-Request-Nonce")
        signature = _header_get(headers, "X-Signature", "X-Lark-Signature")
        sig_mode = _header_get(headers, "X-Signature-Mode") or self.signature_mode

        try:
            payload = json.loads(raw_body.decode("utf-8") or "{}")
            if not isinstance(payload, dict):
                return WebhookResult(400, False, False, "invalid_json_object")
        except (UnicodeDecodeError, json.JSONDecodeError):
            return WebhookResult(400, False, False, "invalid_json")

        valid, reason = verify_hmac_signature(
            raw_body,
            timestamp,
            self.webhook_secret,
            signature,
            nonce,
            mode=sig_mode,
            max_skew_sec=self.max_skew_sec,
            now_ts=now_ts,
        )
        if not valid:
            audit_key = f"rejected:{hashlib.sha256(raw_body + timestamp.encode()).hexdigest()[:20]}"
            self.store.claim_webhook_event(
                audit_key,
                source,
                str(payload.get("type", "rejected")),
                False,
                {"reason": reason},
            )
            return WebhookResult(
                401,
                False,
                False,
                reason,
                response_body={"error": "signature_verification_failed", "reason": reason},
            )

        # Support Feishu URL verification handshake after valid signature check
        if payload.get("type") == "url_verification" and "challenge" in payload:
            return WebhookResult(
                200,
                True,
                False,
                "url_verification",
                response_body={"challenge": payload["challenge"]},
            )

        header_obj = payload.get("header") if isinstance(payload.get("header"), dict) else {}
        event_type = str(
            header_obj.get("event_type")
            or payload.get("event_type")
            or payload.get("type")
            or "default"
        )
        dedup_key = (
            _header_get(headers, "X-Idempotency-Key")
            or str(header_obj.get("event_id") or payload.get("event_id") or "").strip()
            or f"sha256:{hashlib.sha256(raw_body).hexdigest()}"
        )

        is_new, existing = self.store.claim_webhook_event(
            dedup_key, source, event_type, True, payload
        )
        if not is_new:
            prev_run = existing.get("run_id") if existing else None
            return WebhookResult(
                200,
                True,
                True,
                "duplicate_ignored",
                dedup_key=dedup_key,
                run_id=prev_run,
                response_body={
                    "status": "duplicate_ignored",
                    "dedup_key": dedup_key,
                    "run_id": prev_run,
                },
            )

        with self._lock:
            workflow_id = str(
                payload.get("workflow_id")
                or self.event_routes.get(event_type)
                or self.event_routes.get("default")
                or ""
            )
        if not workflow_id:
            return WebhookResult(
                202,
                True,
                False,
                "no_route_registered",
                dedup_key=dedup_key,
                response_body={"status": "accepted_unrouted", "event_type": event_type},
            )

        wf = self._resolve_workflow(workflow_id)
        if wf is None:
            return WebhookResult(
                404,
                False,
                False,
                f"workflow_not_found:{workflow_id}",
                dedup_key=dedup_key,
                workflow_id=workflow_id,
                response_body={"error": "workflow_not_found", "workflow_id": workflow_id},
            )

        event_inputs = payload.get("event") if isinstance(payload.get("event"), dict) else payload
        run_res = self.engine.run(
            wf,
            inputs=event_inputs,
            trigger_type=f"webhook:{source}:{event_type}",
            idempotency_key=dedup_key,
            store=self.store,
        )
        self.store.update_webhook_run(dedup_key, run_res.run_id)
        return WebhookResult(
            200,
            True,
            False,
            "dispatched",
            dedup_key=dedup_key,
            run_id=run_res.run_id,
            workflow_id=workflow_id,
            response_body={
                "status": run_res.status,
                "dedup_key": dedup_key,
                "run_id": run_res.run_id,
                "workflow_id": workflow_id,
            },
        )

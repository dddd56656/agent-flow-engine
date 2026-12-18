"""SQLite persistence layer for workflows, runs, step traces, dead letters, and webhooks."""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format with second/ms precision."""
    return datetime.now(timezone.utc).isoformat()


def _json_dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)


def _json_loads(text: str | None, default: Any = None) -> Any:
    if not text:
        return default
    return json.loads(text)


class SQLiteStore:
    """Thread-safe SQLite store requiring zero external dependencies."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            if self.db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._init_schema()

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS workflows (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                version TEXT NOT NULL DEFAULT '1.0.0',
                description TEXT NOT NULL DEFAULT '',
                definition_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS runs (
                run_id TEXT PRIMARY KEY,
                workflow_id TEXT NOT NULL,
                trigger_type TEXT NOT NULL DEFAULT 'manual',
                idempotency_key TEXT,
                status TEXT NOT NULL,
                inputs_json TEXT NOT NULL DEFAULT '{}',
                outputs_json TEXT NOT NULL DEFAULT '{}',
                error TEXT,
                started_at TEXT NOT NULL,
                finished_at TEXT,
                duration_ms REAL NOT NULL DEFAULT 0.0
            );
            CREATE INDEX IF NOT EXISTS idx_runs_workflow_started
                ON runs(workflow_id, started_at DESC);

            CREATE TABLE IF NOT EXISTS step_traces (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                node_type TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                input_json TEXT NOT NULL DEFAULT '{}',
                output_json TEXT NOT NULL DEFAULT '{}',
                error TEXT,
                started_at TEXT NOT NULL,
                finished_at TEXT NOT NULL,
                duration_ms REAL NOT NULL DEFAULT 0.0,
                FOREIGN KEY(run_id) REFERENCES runs(run_id) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS idx_step_traces_run
                ON step_traces(run_id, id ASC);

            CREATE TABLE IF NOT EXISTS dead_letters (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id TEXT NOT NULL,
                workflow_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                reason TEXT NOT NULL,
                payload_json TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL,
                resolved INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_dead_letters_resolved
                ON dead_letters(resolved, created_at DESC);

            CREATE TABLE IF NOT EXISTS webhook_events (
                dedup_key TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                event_type TEXT NOT NULL DEFAULT '',
                signature_valid INTEGER NOT NULL DEFAULT 0,
                payload_json TEXT NOT NULL DEFAULT '{}',
                run_id TEXT,
                received_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS collector_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                state TEXT NOT NULL,
                reconnects INTEGER NOT NULL DEFAULT 0,
                frames_received INTEGER NOT NULL DEFAULT 0,
                frames_dropped INTEGER NOT NULL DEFAULT 0,
                heartbeats_sent INTEGER NOT NULL DEFAULT 0,
                heartbeats_missed INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                updated_at TEXT NOT NULL
            );
            """
        )
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def save_workflow(self, definition: dict[str, Any]) -> dict[str, Any]:
        workflow_id = str(definition["id"])
        name = str(definition.get("name", workflow_id))
        version = str(definition.get("version", "1.0.0"))
        description = str(definition.get("description", ""))
        now = utc_now_iso()
        with self._lock:
            existing = self._conn.execute(
                "SELECT created_at FROM workflows WHERE id = ?", (workflow_id,)
            ).fetchone()
            created_at = existing["created_at"] if existing else now
            self._conn.execute(
                """
                INSERT INTO workflows (id, name, version, description, definition_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    name = excluded.name,
                    version = excluded.version,
                    description = excluded.description,
                    definition_json = excluded.definition_json,
                    updated_at = excluded.updated_at
                """,
                (workflow_id, name, version, description, _json_dumps(definition), created_at, now),
            )
            self._conn.commit()
        return self.get_workflow(workflow_id) or {}

    def get_workflow(self, workflow_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM workflows WHERE id = ?", (workflow_id,)
            ).fetchone()
        if not row:
            return None
        return {
            "id": row["id"],
            "name": row["name"],
            "version": row["version"],
            "description": row["description"],
            "definition": _json_loads(row["definition_json"], {}),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def list_workflows(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM workflows ORDER BY updated_at DESC, id ASC"
            ).fetchall()
        return [
            {
                "id": row["id"],
                "name": row["name"],
                "version": row["version"],
                "description": row["description"],
                "definition": _json_loads(row["definition_json"], {}),
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
            }
            for row in rows
        ]

    def delete_workflow(self, workflow_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute("DELETE FROM workflows WHERE id = ?", (workflow_id,))
            self._conn.commit()
            return cur.rowcount > 0

    def create_run(
        self,
        run_id: str,
        workflow_id: str,
        trigger_type: str,
        inputs: dict[str, Any],
        started_at: str,
        idempotency_key: str | None = None,
    ) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO runs (
                    run_id, workflow_id, trigger_type, idempotency_key,
                    status, inputs_json, outputs_json, error, started_at, finished_at, duration_ms
                ) VALUES (?, ?, ?, ?, 'running', ?, '{}', NULL, ?, NULL, 0.0)
                """,
                (run_id, workflow_id, trigger_type, idempotency_key, _json_dumps(inputs), started_at),
            )
            self._conn.commit()

    def finish_run(
        self,
        run_id: str,
        status: str,
        outputs: dict[str, Any],
        error: str | None,
        finished_at: str,
        duration_ms: float,
    ) -> None:
        with self._lock:
            self._conn.execute(
                """
                UPDATE runs
                SET status = ?, outputs_json = ?, error = ?, finished_at = ?, duration_ms = ?
                WHERE run_id = ?
                """,
                (status, _json_dumps(outputs), error, finished_at, round(duration_ms, 3), run_id),
            )
            self._conn.commit()

    def record_step_trace(
        self,
        run_id: str,
        node_id: str,
        node_type: str,
        status: str,
        attempts: int,
        inputs: dict[str, Any],
        output: dict[str, Any],
        error: str | None,
        started_at: str,
        finished_at: str,
        duration_ms: float,
    ) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO step_traces (
                    run_id, node_id, node_type, status, attempts,
                    input_json, output_json, error, started_at, finished_at, duration_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    node_id,
                    node_type,
                    status,
                    attempts,
                    _json_dumps(inputs),
                    _json_dumps(output),
                    error,
                    started_at,
                    finished_at,
                    round(duration_ms, 3),
                ),
            )
            self._conn.commit()

    def list_step_traces(self, run_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM step_traces WHERE run_id = ? ORDER BY id ASC", (run_id,)
            ).fetchall()
        return [
            {
                "id": row["id"],
                "run_id": row["run_id"],
                "node_id": row["node_id"],
                "node_type": row["node_type"],
                "status": row["status"],
                "attempts": row["attempts"],
                "inputs": _json_loads(row["input_json"], {}),
                "output": _json_loads(row["output_json"], {}),
                "error": row["error"],
                "started_at": row["started_at"],
                "finished_at": row["finished_at"],
                "duration_ms": row["duration_ms"],
            }
            for row in rows
        ]

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        if not row:
            return None
        return {
            "run_id": row["run_id"],
            "workflow_id": row["workflow_id"],
            "trigger_type": row["trigger_type"],
            "idempotency_key": row["idempotency_key"],
            "status": row["status"],
            "inputs": _json_loads(row["inputs_json"], {}),
            "outputs": _json_loads(row["outputs_json"], {}),
            "error": row["error"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
            "duration_ms": row["duration_ms"],
            "steps": self.list_step_traces(run_id),
            "dead_letters": self.list_dead_letters(run_id=run_id),
        }

    def list_runs(self, workflow_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        safe_limit = max(1, min(int(limit), 500))
        with self._lock:
            if workflow_id:
                rows = self._conn.execute(
                    "SELECT * FROM runs WHERE workflow_id = ? ORDER BY started_at DESC, rowid DESC LIMIT ?",
                    (workflow_id, safe_limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM runs ORDER BY started_at DESC, rowid DESC LIMIT ?",
                    (safe_limit,),
                ).fetchall()
        return [
            {
                "run_id": row["run_id"],
                "workflow_id": row["workflow_id"],
                "trigger_type": row["trigger_type"],
                "idempotency_key": row["idempotency_key"],
                "status": row["status"],
                "inputs": _json_loads(row["inputs_json"], {}),
                "outputs": _json_loads(row["outputs_json"], {}),
                "error": row["error"],
                "started_at": row["started_at"],
                "finished_at": row["finished_at"],
                "duration_ms": row["duration_ms"],
            }
            for row in rows
        ]

    def record_dead_letter(
        self,
        run_id: str,
        workflow_id: str,
        node_id: str,
        reason: str,
        payload: dict[str, Any],
    ) -> int:
        now = utc_now_iso()
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO dead_letters (run_id, workflow_id, node_id, reason, payload_json, created_at, resolved)
                VALUES (?, ?, ?, ?, ?, ?, 0)
                """,
                (run_id, workflow_id, node_id, reason, _json_dumps(payload), now),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def list_dead_letters(
        self,
        *,
        run_id: str | None = None,
        unresolved_only: bool = False,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if run_id:
            clauses.append("run_id = ?")
            params.append(run_id)
        if unresolved_only:
            clauses.append("resolved = 0")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(int(limit), 500)))
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM dead_letters {where} ORDER BY id DESC LIMIT ?", params
            ).fetchall()
        return [
            {
                "id": row["id"],
                "run_id": row["run_id"],
                "workflow_id": row["workflow_id"],
                "node_id": row["node_id"],
                "reason": row["reason"],
                "payload": _json_loads(row["payload_json"], {}),
                "created_at": row["created_at"],
                "resolved": bool(row["resolved"]),
            }
            for row in rows
        ]

    def resolve_dead_letter(self, dead_letter_id: int) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE dead_letters SET resolved = 1 WHERE id = ?", (dead_letter_id,)
            )
            self._conn.commit()
            return cur.rowcount > 0

    def claim_webhook_event(
        self,
        dedup_key: str,
        source: str,
        event_type: str,
        signature_valid: bool,
        payload: dict[str, Any],
    ) -> tuple[bool, dict[str, Any] | None]:
        """Atomically claim a webhook idempotency key. Returns (is_new, existing_row)."""
        now = utc_now_iso()
        with self._lock:
            cur = self._conn.execute(
                """
                INSERT OR IGNORE INTO webhook_events
                    (dedup_key, source, event_type, signature_valid, payload_json, run_id, received_at)
                VALUES (?, ?, ?, ?, ?, NULL, ?)
                """,
                (dedup_key, source, event_type, 1 if signature_valid else 0, _json_dumps(payload), now),
            )
            self._conn.commit()
            if cur.rowcount == 1:
                return True, None
            row = self._conn.execute(
                "SELECT * FROM webhook_events WHERE dedup_key = ?", (dedup_key,)
            ).fetchone()
        if not row:
            return False, None
        return False, {
            "dedup_key": row["dedup_key"],
            "source": row["source"],
            "event_type": row["event_type"],
            "signature_valid": bool(row["signature_valid"]),
            "run_id": row["run_id"],
            "received_at": row["received_at"],
        }

    def update_webhook_run(self, dedup_key: str, run_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE webhook_events SET run_id = ? WHERE dedup_key = ?", (run_id, dedup_key)
            )
            self._conn.commit()

    def list_webhook_events(self, limit: int = 50) -> list[dict[str, Any]]:
        safe_limit = max(1, min(int(limit), 500))
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM webhook_events ORDER BY received_at DESC, rowid DESC LIMIT ?",
                (safe_limit,),
            ).fetchall()
        return [
            {
                "dedup_key": row["dedup_key"],
                "source": row["source"],
                "event_type": row["event_type"],
                "signature_valid": bool(row["signature_valid"]),
                "run_id": row["run_id"],
                "received_at": row["received_at"],
            }
            for row in rows
        ]

    def record_collector_snapshot(self, metrics: dict[str, Any]) -> None:
        now = utc_now_iso()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO collector_snapshots
                    (state, reconnects, frames_received, frames_dropped, heartbeats_sent, heartbeats_missed, last_error, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    str(metrics.get("state", "idle")),
                    int(metrics.get("reconnect_count", 0)),
                    int(metrics.get("frames_received", 0)),
                    int(metrics.get("frames_dropped", 0)),
                    int(metrics.get("heartbeats_sent", 0)),
                    int(metrics.get("heartbeats_missed", 0)),
                    metrics.get("last_error"),
                    now,
                ),
            )
            self._conn.commit()

    def get_latest_collector_snapshot(self) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM collector_snapshots ORDER BY id DESC LIMIT 1"
            ).fetchone()
        if not row:
            return None
        return dict(row)

    def get_stats(self) -> dict[str, Any]:
        with self._lock:
            wf_count = self._conn.execute("SELECT COUNT(*) FROM workflows").fetchone()[0]
            run_total = self._conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
            run_ok = self._conn.execute(
                "SELECT COUNT(*) FROM runs WHERE status = 'succeeded'"
            ).fetchone()[0]
            run_failed = self._conn.execute(
                "SELECT COUNT(*) FROM runs WHERE status IN ('failed', 'partial_failed')"
            ).fetchone()[0]
            dl_open = self._conn.execute(
                "SELECT COUNT(*) FROM dead_letters WHERE resolved = 0"
            ).fetchone()[0]
            wh_count = self._conn.execute("SELECT COUNT(*) FROM webhook_events").fetchone()[0]
        return {
            "workflows": int(wf_count),
            "runs_total": int(run_total),
            "runs_succeeded": int(run_ok),
            "runs_failed": int(run_failed),
            "success_rate": round(run_ok / run_total, 4) if run_total else 0.0,
            "dead_letters_open": int(dl_open),
            "webhook_events": int(wh_count),
        }

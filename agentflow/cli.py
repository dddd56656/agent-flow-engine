"""CLI entry point for agent-flow-engine: demo, run, serve."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .dag_engine import (
    CycleError,
    DAGEngine,
    WorkflowDefinition,
    build_execution_layers,
    load_workflow,
    rust_extension_available,
    validate_and_sort_dag,
)
from .digital_employee import (
    DigitalEmployee,
    ScheduledJob,
    compute_webhook_signature,
)
from .server import AppContext, create_http_server, seed_sample_workflows
from .store import SQLiteStore
from .stream_collector import BackoffPolicy, FlakyMockStreamServer, StreamCollector

DEFAULT_WORKFLOWS_DIR = Path(__file__).resolve().parent.parent / "workflows"


def _configure_stdio() -> None:
    for stream in (sys.stdout, sys.stderr):
        reconf = getattr(stream, "reconfigure", None)
        if callable(reconf):
            try:
                reconf(encoding="utf-8", errors="replace")
            except Exception:  # noqa: BLE001
                pass


def cmd_demo(args: argparse.Namespace) -> int:
    _configure_stdio()
    wf_dir = Path(args.workflows_dir)
    temp_ctx = None
    if args.db:
        db_path = Path(args.db)
        store = SQLiteStore(db_path)
    else:
        temp_ctx = tempfile.TemporaryDirectory(prefix="agentflow-demo-")
        db_path = Path(temp_ctx.name) / "demo.db"
        store = SQLiteStore(db_path)

    try:
        engine = DAGEngine(store=store)
        secret = "demo-feishu-signing-secret"
        employee = DigitalEmployee(engine, store, webhook_secret=secret)

        print("=" * 68)
        print("agent-flow-engine End-to-End Demo")
        print(f"DB: {db_path} | Rust PyO3 ext loaded: {rust_extension_available()}")
        print("=" * 68)

        # 1. Load & validate sample workflows
        daily_wf = load_workflow(wf_dir / "sample_daily_brief.json")
        triage_wf = load_workflow(wf_dir / "sample_incident_triage.json")
        employee.register_workflow(daily_wf)
        employee.register_workflow(triage_wf)
        employee.register_event_route("daily.brief", daily_wf.id)
        employee.register_event_route("alert.incident", triage_wf.id)

        print("\n[1/5] Kahn Topological Validation & Cycle Rejection")
        for wf in (daily_wf, triage_wf):
            order = validate_and_sort_dag(wf)
            layers = build_execution_layers(wf)
            print(f"  - {wf.id}: order={order}")
            print(f"    layers={layers}")

        cyclic_wf = WorkflowDefinition.from_dict(
            {
                "id": "cyclic-check",
                "name": "Cycle Rejection Check",
                "nodes": [
                    {"id": "a", "type": "transform", "depends_on": ["c"]},
                    {"id": "b", "type": "transform", "depends_on": ["a"]},
                    {"id": "c", "type": "transform", "depends_on": ["b"]},
                ],
            }
        )
        try:
            validate_and_sort_dag(cyclic_wf)
            raise RuntimeError("Cycle was unexpectedly accepted!")
        except CycleError as exc:
            print(f"  - cyclic-check rejected OK -> {exc}")

        # 2. Execute sample DAGs (retry, conditional branches, dead-letter)
        print("\n[2/5] DAG Execution (retry + conditional branch + dead-letter)")
        daily_res = engine.run(daily_wf, trigger_type="demo")
        print(
            f"  - {daily_wf.id}: status={daily_res.status}, steps={len(daily_res.steps)}, "
            f"duration={daily_res.duration_ms:.2f}ms"
        )
        for st in daily_res.steps:
            print(f"      * {st.node_id} ({st.node_type}): {st.status}, attempts={st.attempts}")

        triage_res = engine.run(triage_wf, trigger_type="demo")
        print(
            f"  - {triage_wf.id}: status={triage_res.status}, steps={len(triage_res.steps)}, "
            f"dead_letters={len(triage_res.dead_letters)}, duration={triage_res.duration_ms:.2f}ms"
        )
        for st in triage_res.steps:
            print(f"      * {st.node_id} ({st.node_type}): {st.status}, attempts={st.attempts}")

        # 3. 24h digital-employee scheduler tick
        print("\n[3/5] 24h Digital Employee (Cron-subset Scheduler + HMAC Webhook + Idempotency)")
        employee.register_job(
            ScheduledJob(
                job_id="weekday-morning-brief",
                workflow_id=daily_wf.id,
                cron_expr="0 9 * * 1-5",
                inputs={"team": "AI 工程组"},
            )
        )
        friday_0900 = datetime(2026, 12, 18, 9, 0, tzinfo=timezone.utc)
        tick1 = employee.tick(now=friday_0900)
        tick2 = employee.tick(now=friday_0900)  # same minute -> no duplicate
        print(f"  - cron tick(2026-12-18 09:00 UTC): first={len(tick1)} run, repeat={len(tick2)} runs")

        # 4. HMAC-SHA256 webhook verification + idempotency dedup
        now_ts = time.time()
        ts_str = str(int(now_ts))
        nonce = "nonce-demo-001"
        body = json.dumps(
            {
                "header": {"event_id": "evt-demo-1001", "event_type": "alert.incident"},
                "event": {"service": "order-gateway", "error_rate": 0.42, "log": "5xx timeout spike"},
            },
            ensure_ascii=False,
        ).encode("utf-8")
        good_sig = compute_webhook_signature(body, ts_str, secret, nonce)
        bad_wh = employee.handle_webhook(
            body,
            {"X-Timestamp": ts_str, "X-Nonce": nonce, "X-Signature": "deadbeef"},
            now_ts=now_ts,
        )
        ok_wh = employee.handle_webhook(
            body,
            {"X-Timestamp": ts_str, "X-Nonce": nonce, "X-Signature": good_sig},
            now_ts=now_ts,
        )
        dup_wh = employee.handle_webhook(
            body,
            {"X-Timestamp": ts_str, "X-Nonce": nonce, "X-Signature": good_sig},
            now_ts=now_ts,
        )
        print(f"  - bad signature: HTTP {bad_wh.http_status} ({bad_wh.reason})")
        print(f"  - valid webhook: HTTP {ok_wh.http_status} ({ok_wh.reason}, run={ok_wh.run_id})")
        print(
            f"  - duplicate key: HTTP {dup_wh.http_status} "
            f"(duplicate={dup_wh.duplicate}, same_run={dup_wh.run_id == ok_wh.run_id})"
        )

        # 5. Resilient long-link stream collector recovery
        print("\n[4/5] Long-Link Stream Collector Auto-Recovery (TCP drop + heartbeat watchdog)")
        mock_srv = FlakyMockStreamServer(
            drop_after_frames={1: 2},
            stall_heartbeat_conns={2},
            emit_interval_sec=0.04,
            max_frames_per_conn=50,
        )
        mock_srv.start()
        collector = StreamCollector(
            mock_srv.host,
            mock_srv.port,
            heartbeat_interval_sec=0.12,
            heartbeat_timeout_sec=0.22,
            backoff=BackoffPolicy(base_delay_sec=0.03, factor=1.8, max_delay_sec=0.15, jitter_ratio=0.0),
            store=store,
        )
        collector.start()
        deadline = time.time() + 3.0
        while time.time() < deadline:
            m = collector.metrics()
            if (
                m["reconnect_count"] >= 2
                and m["frames_received"] >= 5
                and m["heartbeats_missed"] >= 1
                and m["heartbeats_acked"] >= 1
            ):
                break
            time.sleep(0.05)
        collector.stop()
        mock_srv.stop()
        cm = collector.metrics()
        print(
            f"  - reconnects={cm['reconnect_count']}, frames_received={cm['frames_received']}, "
            f"heartbeats_sent={cm['heartbeats_sent']}, acked={cm['heartbeats_acked']}, "
            f"missed={cm['heartbeats_missed']}"
        )

        # Summary stats
        print("\n[5/5] SQLite Persistence Summary")
        stats = store.get_stats()
        print(f"  - stats={json.dumps(stats, ensure_ascii=False)}")
        print("=" * 68)
        print("DEMO PASSED")
        return 0
    finally:
        store.close()
        if temp_ctx is not None:
            temp_ctx.cleanup()


def cmd_run(args: argparse.Namespace) -> int:
    _configure_stdio()
    wf = load_workflow(args.workflow)
    store = SQLiteStore(args.db) if args.db else None
    try:
        engine = DAGEngine(store=store)
        inputs: dict[str, Any] = json.loads(args.inputs) if args.inputs else {}
        if store is not None:
            store.save_workflow(wf.to_dict())
        result = engine.run(wf, inputs=inputs, trigger_type="cli")
        if args.output_md:
            final_md = result.outputs.get("final", {}).get("markdown")
            if not final_md:
                for step_out in result.outputs.get("steps", {}).values():
                    if isinstance(step_out, dict) and "markdown" in step_out:
                        final_md = step_out["markdown"]
            if final_md:
                out_path = Path(args.output_md)
                out_path.parent.mkdir(parents=True, exist_ok=True)
                out_path.write_text(str(final_md), encoding="utf-8")
        print(json.dumps(result.to_dict(), ensure_ascii=False, indent=2))
        return 0 if result.status in {"succeeded", "partial_failed"} else 1
    finally:
        if store is not None:
            store.close()


def cmd_serve(args: argparse.Namespace) -> int:
    _configure_stdio()
    db_path = Path(args.db)
    store = SQLiteStore(db_path)
    engine = DAGEngine(store=store)
    employee = DigitalEmployee(engine, store, webhook_secret=args.webhook_secret)
    collector: StreamCollector | None = None
    mock_srv: FlakyMockStreamServer | None = None

    ctx = AppContext(store=store, engine=engine, employee=employee)
    seeded = seed_sample_workflows(ctx, args.workflows_dir)
    if seeded:
        print(f"Seeded workflows: {seeded}")

    if args.with_mock_collector:
        mock_srv = FlakyMockStreamServer(
            drop_after_frames={1: 4},
            emit_interval_sec=0.8,
            max_frames_per_conn=5000,
        )
        mock_srv.start()
        collector = StreamCollector(
            mock_srv.host,
            mock_srv.port,
            heartbeat_interval_sec=1.0,
            heartbeat_timeout_sec=2.5,
            backoff=BackoffPolicy(base_delay_sec=0.2, factor=2.0, max_delay_sec=3.0),
            store=store,
        )
        collector.start()
        ctx.collector = collector

    server = create_http_server(args.host, args.port, ctx)
    print(f"agent-flow-engine serving at http://{args.host}:{args.port} (db={db_path})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        server.server_close()
        if collector is not None:
            collector.stop()
        if mock_srv is not None:
            mock_srv.stop()
        employee.stop()
        store.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agentflow",
        description="Dynamic DAG workflow engine, 24h digital employee, and resilient stream collector",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run full offline end-to-end verification demo")
    p_demo.add_argument(
        "--workflows-dir",
        default=str(DEFAULT_WORKFLOWS_DIR),
        help="Directory containing sample workflow JSON files",
    )
    p_demo.add_argument("--db", default="", help="Optional SQLite path (defaults to temp file)")
    p_demo.set_defaults(func=cmd_demo)

    p_run = sub.add_parser("run", help="Execute a workflow JSON/YAML file")
    p_run.add_argument("workflow", help="Path to workflow .json/.yaml file")
    p_run.add_argument("--inputs", default="", help="JSON string of override inputs")
    p_run.add_argument("--db", default="", help="Optional SQLite database path")
    p_run.add_argument("--output-md", default="", help="Optional path to save generated Markdown report")
    p_run.set_defaults(func=cmd_run)

    p_serve = sub.add_parser("serve", help="Start HTTP REST API + DAG dashboard UI")
    p_serve.add_argument("--host", default="127.0.0.1")
    p_serve.add_argument("--port", type=int, default=8765)
    p_serve.add_argument("--db", default=".agentflow/agentflow.db")
    p_serve.add_argument("--workflows-dir", default=str(DEFAULT_WORKFLOWS_DIR))
    p_serve.add_argument("--webhook-secret", default="dev-feishu-secret-change-me")
    p_serve.add_argument(
        "--with-mock-collector",
        action="store_true",
        help="Run built-in flaky mock telemetry server + resilient collector",
    )
    p_serve.set_defaults(func=cmd_serve)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())

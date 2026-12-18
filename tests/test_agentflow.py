"""Comprehensive unittest & pytest-compatible test suite for agent-flow-engine."""

from __future__ import annotations

import json
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from agentflow.cli import main as cli_main
from agentflow.dag_engine import (
    CycleError,
    DAGEngine,
    NodeExecutionError,
    NodeRegistry,
    WorkflowDefinition,
    WorkflowError,
    build_execution_layers,
    load_workflow,
    render_template,
    validate_and_sort_dag,
)
from agentflow.digital_employee import (
    CronSchedule,
    DigitalEmployee,
    ScheduledJob,
    compute_webhook_signature,
    verify_hmac_signature,
)
from agentflow.server import AppContext, create_http_server, seed_sample_workflows
from agentflow.store import SQLiteStore
from agentflow.stream_collector import (
    BackoffPolicy,
    FlakyMockStreamServer,
    FrameBuffer,
    StreamCollector,
)

WORKFLOWS_DIR = ROOT_DIR / "workflows"


class TestDAGEngine(unittest.TestCase):
    def test_kahn_topological_sort_and_layers(self) -> None:
        wf = WorkflowDefinition.from_dict(
            {
                "id": "diamond",
                "name": "Diamond DAG",
                "nodes": [
                    {"id": "d", "type": "transform", "depends_on": ["b", "c"]},
                    {"id": "b", "type": "transform", "depends_on": ["a"]},
                    {"id": "c", "type": "transform", "depends_on": ["a"]},
                    {"id": "a", "type": "transform"},
                ],
            }
        )
        self.assertEqual(validate_and_sort_dag(wf), ["a", "b", "c", "d"])
        self.assertEqual(build_execution_layers(wf), [["a"], ["b", "c"], ["d"]])

    def test_cycle_and_invalid_graph_rejection(self) -> None:
        self_loop = WorkflowDefinition.from_dict(
            {
                "id": "self-loop",
                "name": "Self Loop",
                "nodes": [{"id": "x", "type": "transform", "depends_on": ["x"]}],
            }
        )
        with self.assertRaises(CycleError):
            validate_and_sort_dag(self_loop)

        cycle_3 = WorkflowDefinition.from_dict(
            {
                "id": "cycle-3",
                "name": "Cycle 3",
                "nodes": [
                    {"id": "a", "type": "transform", "depends_on": ["c"]},
                    {"id": "b", "type": "transform", "depends_on": ["a"]},
                    {"id": "c", "type": "transform", "depends_on": ["b"]},
                ],
            }
        )
        with self.assertRaises(CycleError):
            validate_and_sort_dag(cycle_3)

        missing_dep = WorkflowDefinition.from_dict(
            {
                "id": "missing-dep",
                "name": "Missing",
                "nodes": [{"id": "a", "type": "transform", "depends_on": ["ghost"]}],
            }
        )
        with self.assertRaises(WorkflowError):
            validate_and_sort_dag(missing_dep)

        dup_id = WorkflowDefinition.from_dict(
            {
                "id": "dup",
                "name": "Dup",
                "nodes": [
                    {"id": "a", "type": "transform"},
                    {"id": "a", "type": "transform"},
                ],
            }
        )
        with self.assertRaises(WorkflowError):
            validate_and_sort_dag(dup_id)

    def test_template_rendering_preserves_native_types(self) -> None:
        ctx = {
            "input": {"team": "AI 组", "items": [1, 2, 3]},
            "steps": {"s1": {"score": 95}},
        }
        self.assertEqual(render_template("{{input.items}}", ctx), [1, 2, 3])
        self.assertEqual(render_template("{{steps.s1.score}}", ctx), 95)
        self.assertEqual(
            render_template("Team={{input.team}}, score={{steps.s1.score}}, miss={{nope}}", ctx),
            "Team=AI 组, score=95, miss={{nope}}",
        )

    def test_conditional_branching_both_paths(self) -> None:
        wf = load_workflow(WORKFLOWS_DIR / "sample_daily_brief.json")
        engine = DAGEngine()

        # High-signal items exist -> render_report & notify_feishu run, skip_quiet_day skipped
        res_hi = engine.run(wf, inputs={"min_score": 70})
        status_hi = {s.node_id: s.status for s in res_hi.steps}
        self.assertEqual(res_hi.status, "succeeded")
        self.assertEqual(status_hi["fetch_updates"], "succeeded")
        self.assertEqual(status_hi["render_report"], "succeeded")
        self.assertEqual(status_hi["notify_feishu"], "succeeded")
        self.assertEqual(status_hi["skip_quiet_day"], "skipped")

        # Threshold excludes everything -> quiet branch runs, render_report & notify_feishu skipped
        res_lo = engine.run(wf, inputs={"min_score": 99})
        status_lo = {s.node_id: s.status for s in res_lo.steps}
        self.assertEqual(res_lo.status, "succeeded")
        self.assertEqual(status_lo["render_report"], "skipped")
        self.assertEqual(status_lo["notify_feishu"], "skipped")
        self.assertEqual(status_lo["skip_quiet_day"], "succeeded")

    def test_retry_recovery_and_timeout_handling(self) -> None:
        engine = DAGEngine()
        retry_wf = WorkflowDefinition.from_dict(
            {
                "id": "retry-test",
                "name": "Retry Recovery",
                "nodes": [
                    {
                        "id": "flaky",
                        "type": "http_mock",
                        "retries": 2,
                        "backoff_sec": 0.01,
                        "config": {"fail_times": 2, "response": {"ok": True}},
                    }
                ],
            }
        )
        res = engine.run(retry_wf)
        self.assertEqual(res.status, "succeeded")
        self.assertEqual(res.steps[0].attempts, 3)

        timeout_wf = WorkflowDefinition.from_dict(
            {
                "id": "timeout-test",
                "name": "Timeout Check",
                "nodes": [
                    {
                        "id": "slow",
                        "type": "http_mock",
                        "timeout_sec": 0.05,
                        "on_failure": "fail",
                        "config": {"latency_ms": 250},
                    },
                    {
                        "id": "after",
                        "type": "transform",
                        "depends_on": ["slow"],
                    },
                ],
            }
        )
        store = SQLiteStore(":memory:")
        try:
            t_res = engine.run(timeout_wf, store=store)
            self.assertEqual(t_res.status, "failed")
            self.assertIn("NodeTimeoutError", t_res.error or "")
            self.assertEqual(t_res.steps[1].status, "skipped")
            self.assertEqual(len(store.list_dead_letters(unresolved_only=True)), 1)
        finally:
            store.close()

    def test_custom_node_registry_and_dead_letter_isolation(self) -> None:
        registry = NodeRegistry()

        @registry.register("always_boom")
        def _boom(node, cfg, ctx):
            raise NodeExecutionError("synthetic failure")

        @registry.register("ok_node")
        def _ok(node, cfg, ctx):
            return {"msg": "alive"}

        wf = WorkflowDefinition.from_dict(
            {
                "id": "dlq-isolation",
                "name": "DLQ Isolation",
                "nodes": [
                    {"id": "first", "type": "ok_node"},
                    {
                        "id": "side_effect",
                        "type": "always_boom",
                        "depends_on": ["first"],
                        "on_failure": "dead_letter",
                    },
                ],
            }
        )
        store = SQLiteStore(":memory:")
        try:
            res = DAGEngine(registry=registry, store=store).run(wf)
            self.assertEqual(res.status, "partial_failed")
            dls = store.list_dead_letters(unresolved_only=True)
            self.assertEqual(len(dls), 1)
            self.assertTrue(store.resolve_dead_letter(dls[0]["id"]))
            self.assertEqual(len(store.list_dead_letters(unresolved_only=True)), 0)
        finally:
            store.close()


class TestStoreAndEmployee(unittest.TestCase):
    def test_sqlite_persistence_across_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "test.db"
            wf = load_workflow(WORKFLOWS_DIR / "sample_incident_triage.json")
            store = SQLiteStore(db_path)
            store.save_workflow(wf.to_dict())
            res = DAGEngine(store=store).run(wf)
            store.close()

            reopened = SQLiteStore(db_path)
            try:
                loaded_wf = reopened.get_workflow(wf.id)
                loaded_run = reopened.get_run(res.run_id)
                self.assertIsNotNone(loaded_wf)
                self.assertIsNotNone(loaded_run)
                self.assertEqual(loaded_run["status"], "partial_failed")
                self.assertEqual(len(loaded_run["steps"]), len(wf.nodes))
                self.assertEqual(len(loaded_run["dead_letters"]), 1)
                self.assertEqual(reopened.get_stats()["runs_total"], 1)
            finally:
                reopened.close()

    def test_cron_subset_and_scheduler_tick(self) -> None:
        sched = CronSchedule.parse("*/15 9-17 * * 1-5")
        fri_0930 = datetime(2026, 12, 18, 9, 30, tzinfo=timezone.utc)
        fri_0932 = datetime(2026, 12, 18, 9, 32, tzinfo=timezone.utc)
        sun_0930 = datetime(2026, 12, 20, 9, 30, tzinfo=timezone.utc)
        self.assertTrue(sched.matches(fri_0930))
        self.assertFalse(sched.matches(fri_0932))
        self.assertFalse(sched.matches(sun_0930))
        self.assertTrue(CronSchedule.parse("0 8 * * 7").matches(datetime(2026, 12, 20, 8, 0, tzinfo=timezone.utc)))

        store = SQLiteStore(":memory:")
        try:
            wf = load_workflow(WORKFLOWS_DIR / "sample_daily_brief.json")
            emp = DigitalEmployee(DAGEngine(), store)
            emp.register_workflow(wf)
            emp.register_job(ScheduledJob("j1", wf.id, cron_expr="30 9 * * 5"))
            emp.register_job(ScheduledJob("j2", wf.id, interval_sec=60))
            self.assertEqual(len(emp.tick(now=fri_0930)), 2)
            # Same timestamp -> neither cron minute nor interval is due again
            self.assertEqual(len(emp.tick(now=fri_0930)), 0)
        finally:
            store.close()

    def test_hmac_verification_and_webhook_idempotency(self) -> None:
        secret = "unit-test-secret"
        now_ts = 1766000000.0
        ts = str(int(now_ts))
        nonce = "n-123"
        body = json.dumps(
            {
                "header": {"event_id": "evt-unique-42", "event_type": "alert.incident"},
                "event": {"service": "billing", "error_rate": 0.5, "log": "OOM panic"},
            }
        ).encode("utf-8")

        sig = compute_webhook_signature(body, ts, secret, nonce)
        ok, _ = verify_hmac_signature(body, ts, secret, sig, nonce, now_ts=now_ts)
        self.assertTrue(ok)
        ok_stale, reason_stale = verify_hmac_signature(
            body, str(int(now_ts) - 999), secret, sig, nonce, now_ts=now_ts
        )
        self.assertFalse(ok_stale)
        self.assertEqual(reason_stale, "timestamp_out_of_window")

        # Feishu v2 SHA256 mode
        v2_sig = compute_webhook_signature(body, ts, secret, nonce, mode="feishu_v2_sha256")
        ok_v2, _ = verify_hmac_signature(
            body, ts, secret, v2_sig, nonce, mode="feishu_v2_sha256", now_ts=now_ts
        )
        self.assertTrue(ok_v2)

        store = SQLiteStore(":memory:")
        try:
            wf = load_workflow(WORKFLOWS_DIR / "sample_incident_triage.json")
            emp = DigitalEmployee(DAGEngine(), store, webhook_secret=secret)
            emp.register_workflow(wf)
            emp.register_event_route("alert.incident", wf.id)

            bad = emp.handle_webhook(
                body,
                {"X-Timestamp": ts, "X-Nonce": nonce, "X-Signature": "bad"},
                now_ts=now_ts,
            )
            self.assertEqual(bad.http_status, 401)
            self.assertFalse(bad.accepted)

            first = emp.handle_webhook(
                body,
                {"X-Timestamp": ts, "X-Nonce": nonce, "X-Signature": sig},
                now_ts=now_ts,
            )
            self.assertEqual(first.http_status, 200)
            self.assertFalse(first.duplicate)
            self.assertIsNotNone(first.run_id)

            dup = emp.handle_webhook(
                body,
                {"X-Timestamp": ts, "X-Nonce": nonce, "X-Signature": sig},
                now_ts=now_ts,
            )
            self.assertEqual(dup.http_status, 200)
            self.assertTrue(dup.duplicate)
            self.assertEqual(dup.run_id, first.run_id)
            self.assertEqual(store.get_stats()["runs_total"], 1)

            # Feishu url_verification handshake
            challenge_body = json.dumps(
                {"type": "url_verification", "challenge": "chal-xyz"}
            ).encode("utf-8")
            c_sig = compute_webhook_signature(challenge_body, ts, secret, nonce)
            chal_res = emp.handle_webhook(
                challenge_body,
                {"X-Timestamp": ts, "X-Nonce": nonce, "X-Signature": c_sig},
                now_ts=now_ts,
            )
            self.assertEqual(chal_res.http_status, 200)
            self.assertEqual(chal_res.response_body["challenge"], "chal-xyz")
        finally:
            store.close()


class TestStreamCollector(unittest.TestCase):
    def test_frame_buffer_ring_drop_tracking(self) -> None:
        buf = FrameBuffer(maxlen=2)
        buf.push({"seq": 1})
        buf.push({"seq": 2})
        buf.push({"seq": 3})
        self.assertEqual(len(buf), 2)
        self.assertEqual(buf.dropped_count, 1)
        self.assertEqual([f["seq"] for f in buf.pop_batch()], [2, 3])

    def test_reconnect_and_heartbeat_watchdog_recovery(self) -> None:
        store = SQLiteStore(":memory:")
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
            heartbeat_interval_sec=0.10,
            heartbeat_timeout_sec=0.22,
            backoff=BackoffPolicy(base_delay_sec=0.03, factor=1.5, max_delay_sec=0.12, jitter_ratio=0.0),
            store=store,
        )
        try:
            collector.start()
            deadline = time.time() + 4.0
            while time.time() < deadline:
                m = collector.metrics()
                if (
                    m["reconnect_count"] >= 2
                    and m["heartbeats_missed"] >= 1
                    and m["heartbeats_acked"] >= 1
                    and m["frames_received"] >= 5
                ):
                    break
                time.sleep(0.05)
            m = collector.metrics()
            self.assertGreaterEqual(m["reconnect_count"], 2)
            self.assertGreaterEqual(m["heartbeats_missed"], 1)
            self.assertGreaterEqual(m["frames_received"], 5)
            self.assertGreaterEqual(m["heartbeats_acked"], 1)
            self.assertIsNotNone(store.get_latest_collector_snapshot())
        finally:
            collector.stop()
            mock_srv.stop()
            store.close()


class TestHTTPServerAndCLI(unittest.TestCase):
    def _req(
        self,
        url: str,
        *,
        method: str = "GET",
        body: bytes | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, dict | str]:
        req = urllib.request.Request(url, data=body, headers=headers or {}, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                raw = resp.read().decode("utf-8")
                ctype = resp.headers.get("Content-Type", "")
                return resp.status, json.loads(raw) if "json" in ctype else raw
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8")
            return exc.code, json.loads(raw)

    def test_live_http_server_smoke(self) -> None:
        secret = "http-smoke-secret"
        store = SQLiteStore(":memory:")
        engine = DAGEngine(store=store)
        employee = DigitalEmployee(engine, store, webhook_secret=secret)
        ctx = AppContext(store=store, engine=engine, employee=employee)
        seed_sample_workflows(ctx, WORKFLOWS_DIR)

        server = create_http_server("127.0.0.1", 0, ctx)
        port = server.server_address[1]
        base = f"http://127.0.0.1:{port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            code, html = self._req(f"{base}/")
            self.assertEqual(code, 200)
            self.assertIn("agent-flow-engine", html)

            code, health = self._req(f"{base}/health")
            self.assertEqual(code, 200)
            self.assertEqual(health["status"], "ok")

            code, wf_list = self._req(f"{base}/workflows")
            self.assertEqual(code, 200)
            self.assertGreaterEqual(len(wf_list["workflows"]), 2)

            # Reject cyclic workflow upload
            cyc_body = json.dumps(
                {
                    "id": "bad-cyc",
                    "name": "Bad Cycle",
                    "nodes": [
                        {"id": "a", "type": "transform", "depends_on": ["b"]},
                        {"id": "b", "type": "transform", "depends_on": ["a"]},
                    ],
                }
            ).encode("utf-8")
            code, err = self._req(
                f"{base}/workflows",
                method="POST",
                body=cyc_body,
                headers={"Content-Type": "application/json"},
            )
            self.assertEqual(code, 400)
            self.assertEqual(err["error"], "cycle_detected")

            # Trigger run via HTTP
            code, run_data = self._req(
                f"{base}/workflows/daily-engineering-brief/run",
                method="POST",
                body=json.dumps({"inputs": {"team": "SmokeTeam"}}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
            )
            self.assertEqual(code, 200)
            self.assertEqual(run_data["status"], "succeeded")

            code, fetched = self._req(f"{base}/runs/{run_data['run_id']}")
            self.assertEqual(code, 200)
            self.assertEqual(fetched["run_id"], run_data["run_id"])

            # Webhook HMAC verification + idempotency over HTTP
            ts = str(int(time.time()))
            nonce = "http-n1"
            wh_body = json.dumps(
                {
                    "header": {"event_id": "http-evt-1", "event_type": "daily.brief"},
                    "event": {"team": "FeishuTeam"},
                }
            ).encode("utf-8")
            good_sig = compute_webhook_signature(wh_body, ts, secret, nonce)
            code, _ = self._req(
                f"{base}/webhooks/feishu",
                method="POST",
                body=wh_body,
                headers={
                    "Content-Type": "application/json",
                    "X-Timestamp": ts,
                    "X-Nonce": nonce,
                    "X-Signature": "wrong",
                },
            )
            self.assertEqual(code, 401)

            code, ok1 = self._req(
                f"{base}/webhooks/feishu",
                method="POST",
                body=wh_body,
                headers={
                    "Content-Type": "application/json",
                    "X-Timestamp": ts,
                    "X-Nonce": nonce,
                    "X-Signature": good_sig,
                },
            )
            self.assertEqual(code, 200)
            code, ok2 = self._req(
                f"{base}/webhooks/feishu",
                method="POST",
                body=wh_body,
                headers={
                    "Content-Type": "application/json",
                    "X-Timestamp": ts,
                    "X-Nonce": nonce,
                    "X-Signature": good_sig,
                },
            )
            self.assertEqual(code, 200)
            self.assertEqual(ok2["status"], "duplicate_ignored")
            self.assertEqual(ok2["run_id"], ok1["run_id"])

            code, col = self._req(f"{base}/collector/status")
            self.assertEqual(code, 200)
            self.assertIn("state", col)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2.0)
            store.close()

    def test_deploy_adapter_contract_and_cli_demo(self) -> None:
        from deploy.feishu_openclaw_adapter import (
            normalize_openclaw_event,
            sign_agentflow_webhook,
            verify_feishu_v2_signature,
        )

        event = normalize_openclaw_event({"event_id": "c-1", "payload": {"msg": "hi"}})
        body = json.dumps(event, ensure_ascii=False).encode("utf-8")
        sig = sign_agentflow_webhook(body, "1700000000", "sec", "nc")
        self.assertEqual(
            sig, compute_webhook_signature(body, "1700000000", "sec", "nc")
        )
        v2 = compute_webhook_signature(body, "1700000000", "sec", "nc", mode="feishu_v2_sha256")
        self.assertTrue(verify_feishu_v2_signature("1700000000", "nc", "sec", body, v2))

        self.assertEqual(cli_main(["demo"]), 0)


if __name__ == "__main__":
    unittest.main()

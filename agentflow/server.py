"""Zero-dependency HTTP JSON REST API + static dashboard server (with optional FastAPI adapter)."""

from __future__ import annotations

import json
import mimetypes
import re
import time
import urllib.parse
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from .dag_engine import (
    CycleError,
    DAGEngine,
    WorkflowDefinition,
    WorkflowError,
    build_execution_layers,
    load_workflow,
    rust_extension_available,
    validate_and_sort_dag,
)
from .digital_employee import DigitalEmployee
from .store import SQLiteStore
from .stream_collector import StreamCollector

STATIC_DIR = Path(__file__).parent / "static"
MAX_REQUEST_BYTES = 2 * 1024 * 1024  # 2 MiB


@dataclass
class AppContext:
    store: SQLiteStore
    engine: DAGEngine
    employee: DigitalEmployee
    collector: StreamCollector | None = None
    started_at: float = field(default_factory=time.time)

    def health_payload(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "service": "agent-flow-engine",
            "uptime_sec": round(time.time() - self.started_at, 2),
            "rust_ext_loaded": rust_extension_available(),
            "registered_nodes": self.engine.registry.list_types(),
            "stats": self.store.get_stats(),
        }

    def collector_payload(self) -> dict[str, Any]:
        if self.collector is not None:
            return self.collector.metrics()
        latest = self.store.get_latest_collector_snapshot()
        if latest:
            return {**latest, "live": False}
        return {
            "state": "idle",
            "live": False,
            "reconnect_count": 0,
            "frames_received": 0,
            "frames_dropped": 0,
            "heartbeats_sent": 0,
            "heartbeats_missed": 0,
            "recent_frames": [],
            "state_history": [],
        }

    def workflow_with_topology(self, record: dict[str, Any]) -> dict[str, Any]:
        wf = WorkflowDefinition.from_dict(record["definition"])
        order = validate_and_sort_dag(wf)
        layers = build_execution_layers(wf)
        return {
            **record,
            "topo_order": order,
            "layers": layers,
        }


def seed_sample_workflows(ctx: AppContext, workflows_dir: str | Path) -> list[str]:
    """Load all *.json workflows from `workflows_dir` into the store if missing."""
    loaded: list[str] = []
    wf_dir = Path(workflows_dir)
    if not wf_dir.is_dir():
        return loaded
    for path in sorted(wf_dir.glob("*.json")):
        wf = load_workflow(path)
        if ctx.store.get_workflow(wf.id) is None:
            ctx.employee.register_workflow(wf)
            loaded.append(wf.id)
        else:
            # Ensure in-memory employee cache stays warm
            ctx.employee._workflows_cache[wf.id] = wf
    if ctx.store.get_workflow("daily-engineering-brief") is not None:
        ctx.employee.register_event_route("daily.brief", "daily-engineering-brief")
        ctx.employee.register_event_route("default", "daily-engineering-brief")
    if ctx.store.get_workflow("incident-triage-guard") is not None:
        ctx.employee.register_event_route("alert.incident", "incident-triage-guard")
    return loaded


def _make_handler(ctx: AppContext) -> type[BaseHTTPRequestHandler]:
    class AgentFlowHandler(BaseHTTPRequestHandler):
        server_version = "AgentFlowHTTP/0.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            # Keep test/server output clean; override externally if verbose logging desired.
            return

        def _send_json(self, status: int, data: Any) -> None:
            body = json.dumps(data, ensure_ascii=False, indent=2, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_bytes(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_body(self) -> bytes | None:
            length_hdr = self.headers.get("Content-Length")
            if not length_hdr:
                return b""
            try:
                length = int(length_hdr)
            except ValueError:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid_content_length"})
                return None
            if length < 0 or length > MAX_REQUEST_BYTES:
                self._send_json(
                    HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                    {"error": f"payload_too_large_max_{MAX_REQUEST_BYTES}"},
                )
                return None
            return self.rfile.read(length)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)

            if path in {"/", "/index.html"}:
                index_file = STATIC_DIR / "index.html"
                if not index_file.is_file():
                    self._send_json(404, {"error": "dashboard_not_found"})
                    return
                self._send_bytes(
                    200, index_file.read_bytes(), "text/html; charset=utf-8"
                )
                return

            if path.startswith("/static/"):
                rel = path[len("/static/") :]
                candidate = (STATIC_DIR / rel).resolve()
                if not str(candidate).startswith(str(STATIC_DIR.resolve())) or not candidate.is_file():
                    self._send_json(404, {"error": "asset_not_found"})
                    return
                ctype, _ = mimetypes.guess_type(str(candidate))
                self._send_bytes(200, candidate.read_bytes(), ctype or "application/octet-stream")
                return

            if path == "/health":
                self._send_json(200, ctx.health_payload())
                return

            if path == "/stats":
                self._send_json(200, ctx.store.get_stats())
                return

            if path == "/workflows":
                records = ctx.store.list_workflows()
                enriched = []
                for rec in records:
                    try:
                        enriched.append(ctx.workflow_with_topology(rec))
                    except WorkflowError:
                        enriched.append(rec)
                self._send_json(200, {"workflows": enriched})
                return

            wf_match = re.fullmatch(r"/workflows/([A-Za-z0-9_.\-]+)", path)
            if wf_match:
                rec = ctx.store.get_workflow(wf_match.group(1))
                if not rec:
                    self._send_json(404, {"error": "workflow_not_found"})
                    return
                self._send_json(200, ctx.workflow_with_topology(rec))
                return

            if path == "/runs":
                wf_id = qs.get("workflow_id", [None])[0]
                limit_raw = qs.get("limit", ["50"])[0]
                try:
                    limit = int(limit_raw)
                except ValueError:
                    limit = 50
                runs = ctx.store.list_runs(workflow_id=wf_id, limit=limit)
                self._send_json(200, {"runs": runs})
                return

            run_match = re.fullmatch(r"/runs/([A-Za-z0-9_.\-]+)", path)
            if run_match:
                run = ctx.store.get_run(run_match.group(1))
                if not run:
                    self._send_json(404, {"error": "run_not_found"})
                    return
                self._send_json(200, run)
                return

            if path == "/dead-letters":
                unresolved = qs.get("unresolved_only", ["false"])[0].lower() == "true"
                items = ctx.store.list_dead_letters(unresolved_only=unresolved)
                self._send_json(200, {"dead_letters": items})
                return

            if path == "/webhooks/events":
                self._send_json(200, {"events": ctx.store.list_webhook_events()})
                return

            if path == "/collector/status":
                self._send_json(200, ctx.collector_payload())
                return

            self._send_json(404, {"error": "not_found", "path": path})

        def do_POST(self) -> None:  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            raw_body = self._read_body()
            if raw_body is None:
                return

            if path == "/webhooks/feishu":
                hdrs = {k: v for k, v in self.headers.items()}
                result = ctx.employee.handle_webhook(raw_body, hdrs, source="feishu")
                self._send_json(result.http_status, result.response_body or result.to_dict())
                return

            try:
                payload = json.loads(raw_body.decode("utf-8") or "{}")
            except (UnicodeDecodeError, json.JSONDecodeError):
                self._send_json(400, {"error": "invalid_json"})
                return

            if path == "/workflows":
                try:
                    wf = WorkflowDefinition.from_dict(payload)
                    order = validate_and_sort_dag(wf)
                    layers = build_execution_layers(wf)
                except CycleError as exc:
                    self._send_json(400, {"error": "cycle_detected", "detail": str(exc)})
                    return
                except WorkflowError as exc:
                    self._send_json(400, {"error": "invalid_workflow", "detail": str(exc)})
                    return
                ctx.employee.register_workflow(wf)
                self._send_json(
                    201,
                    {
                        "workflow": wf.to_dict(),
                        "topo_order": order,
                        "layers": layers,
                    },
                )
                return

            run_match = re.fullmatch(r"/workflows/([A-Za-z0-9_.\-]+)/run", path)
            if run_match:
                wf_id = run_match.group(1)
                rec = ctx.store.get_workflow(wf_id)
                if not rec:
                    self._send_json(404, {"error": "workflow_not_found", "workflow_id": wf_id})
                    return
                wf = WorkflowDefinition.from_dict(rec["definition"])
                inputs = payload.get("inputs") if isinstance(payload, dict) else {}
                idem = payload.get("idempotency_key") if isinstance(payload, dict) else None
                try:
                    result = ctx.engine.run(
                        wf,
                        inputs=inputs if isinstance(inputs, dict) else {},
                        trigger_type="http_api",
                        idempotency_key=str(idem) if idem else None,
                        store=ctx.store,
                    )
                except WorkflowError as exc:
                    self._send_json(400, {"error": "workflow_execution_error", "detail": str(exc)})
                    return
                self._send_json(200, result.to_dict())
                return

            dl_match = re.fullmatch(r"/dead-letters/(\d+)/resolve", path)
            if dl_match:
                ok = ctx.store.resolve_dead_letter(int(dl_match.group(1)))
                if not ok:
                    self._send_json(404, {"error": "dead_letter_not_found"})
                    return
                self._send_json(200, {"resolved": True, "id": int(dl_match.group(1))})
                return

            self._send_json(404, {"error": "not_found", "path": path})

    return AgentFlowHandler


def create_http_server(
    host: str,
    port: int,
    ctx: AppContext,
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to (host, port) without starting it."""
    handler_cls = _make_handler(ctx)
    return ThreadingHTTPServer((host, port), handler_cls)


def create_fastapi_app(ctx: AppContext) -> Any:
    """Optional FastAPI adapter (requires `pip install fastapi uvicorn`)."""
    try:
        from fastapi import FastAPI, HTTPException, Request  # type: ignore[import-not-found]
        from fastapi.responses import HTMLResponse, JSONResponse  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "FastAPI is optional and not installed. Run `pip install fastapi uvicorn` "
            "or use the built-in stdlib server via `python -m agentflow.cli serve`."
        ) from exc

    app = FastAPI(title="agent-flow-engine", version="0.1.0")

    @app.get("/", response_class=HTMLResponse)
    def index() -> str:
        return (STATIC_DIR / "index.html").read_text(encoding="utf-8")

    @app.get("/health")
    def health() -> dict[str, Any]:
        return ctx.health_payload()

    @app.get("/workflows")
    def list_workflows() -> dict[str, Any]:
        return {"workflows": [ctx.workflow_with_topology(r) for r in ctx.store.list_workflows()]}

    @app.post("/workflows/{workflow_id}/run")
    async def run_workflow(workflow_id: str, request: Request) -> dict[str, Any]:
        rec = ctx.store.get_workflow(workflow_id)
        if not rec:
            raise HTTPException(status_code=404, detail="workflow_not_found")
        payload = await request.json() if await request.body() else {}
        wf = WorkflowDefinition.from_dict(rec["definition"])
        res = ctx.engine.run(wf, inputs=payload.get("inputs"), trigger_type="fastapi", store=ctx.store)
        return res.to_dict()

    @app.get("/runs")
    def list_runs(workflow_id: str | None = None, limit: int = 50) -> dict[str, Any]:
        return {"runs": ctx.store.list_runs(workflow_id=workflow_id, limit=limit)}

    @app.get("/collector/status")
    def collector_status() -> dict[str, Any]:
        return ctx.collector_payload()

    @app.post("/webhooks/feishu")
    async def feishu_webhook(request: Request) -> JSONResponse:
        raw = await request.body()
        res = ctx.employee.handle_webhook(raw, dict(request.headers), source="feishu")
        return JSONResponse(status_code=res.http_status, content=res.response_body or res.to_dict())

    return app

"""Dynamic DAG workflow engine with Kahn topological sort, conditional branching, retry/backoff, and {{key}} templating."""

from __future__ import annotations

import concurrent.futures
import copy
import heapq
import json
import os
import re
import time
import urllib.request
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable

from .store import SQLiteStore, utc_now_iso

try:  # Optional PyO3 Rust accelerator
    import agent_flow_rs as _rust_ext  # type: ignore[import-not-found]
except ImportError:
    _rust_ext = None

_TEMPLATE_RE = re.compile(r"\{\{\s*([a-zA-Z0-9_.\-]+)\s*\}\}")
_EXACT_TEMPLATE_RE = re.compile(r"^\{\{\s*([a-zA-Z0-9_.\-]+)\s*\}\}$")
_COND_EXPR_RE = re.compile(
    r"^\s*(?P<not>not\s+)?(?P<left>[a-zA-Z0-9_.\-]+)"
    r"(?:\s+(?P<op>==|!=|>=|<=|>|<|in|contains)\s+(?P<right>.+?))?\s*$"
)
_ZERO_WIDTH_RE = re.compile(r"[\u200b\u200c\u200d\ufeff]")
_WHITESPACE_RE = re.compile(r"[ \t]+")


def rust_extension_available() -> bool:
    """Return True if the optional compiled PyO3 Rust extension is importable."""
    return _rust_ext is not None


class WorkflowError(Exception):
    """Base error for workflow validation or loading failures."""


class CycleError(WorkflowError):
    """Raised when a workflow graph contains a directed cycle."""


class NodeExecutionError(Exception):
    """Raised when a node fails execution."""


class NodeTimeoutError(NodeExecutionError):
    """Raised when a node exceeds its configured timeout_sec."""


@dataclass
class WorkflowNode:
    id: str
    type: str
    name: str = ""
    config: dict[str, Any] = field(default_factory=dict)
    depends_on: list[str] = field(default_factory=list)
    condition: str | None = None
    retries: int = 0
    backoff_sec: float = 0.05
    timeout_sec: float | None = 10.0
    on_failure: str = "fail"  # "fail" | "dead_letter" | "skip"
    skip_if_deps_skipped: bool = True

    def __post_init__(self) -> None:
        if not self.name:
            self.name = self.id
        if self.on_failure not in {"fail", "dead_letter", "skip"}:
            raise WorkflowError(
                f"Node '{self.id}' has invalid on_failure='{self.on_failure}'"
            )
        if self.retries < 0:
            raise WorkflowError(f"Node '{self.id}' retries must be >= 0")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class WorkflowDefinition:
    id: str
    name: str
    nodes: list[WorkflowNode]
    version: str = "1.0.0"
    description: str = ""
    inputs: dict[str, Any] = field(default_factory=dict)
    schedule: dict[str, Any] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> WorkflowDefinition:
        if not isinstance(data, dict):
            raise WorkflowError("Workflow definition must be a mapping")
        wf_id = str(data.get("id", "")).strip()
        if not wf_id:
            raise WorkflowError("Workflow 'id' is required")
        raw_nodes = data.get("nodes")
        if not isinstance(raw_nodes, list) or not raw_nodes:
            raise WorkflowError("Workflow 'nodes' must be a non-empty list")
        nodes: list[WorkflowNode] = []
        for idx, raw in enumerate(raw_nodes):
            if not isinstance(raw, dict):
                raise WorkflowError(f"Node at index {idx} must be a mapping")
            node_id = str(raw.get("id", "")).strip()
            node_type = str(raw.get("type", "")).strip()
            if not node_id or not node_type:
                raise WorkflowError(f"Node at index {idx} requires 'id' and 'type'")
            nodes.append(
                WorkflowNode(
                    id=node_id,
                    type=node_type,
                    name=str(raw.get("name", node_id)),
                    config=dict(raw.get("config") or {}),
                    depends_on=[str(dep) for dep in (raw.get("depends_on") or [])],
                    condition=raw.get("condition"),
                    retries=int(raw.get("retries", 0)),
                    backoff_sec=float(raw.get("backoff_sec", 0.05)),
                    timeout_sec=(
                        float(raw["timeout_sec"])
                        if raw.get("timeout_sec") is not None
                        else 10.0
                    ),
                    on_failure=str(raw.get("on_failure", "fail")),
                    skip_if_deps_skipped=bool(raw.get("skip_if_deps_skipped", True)),
                )
            )
        return cls(
            id=wf_id,
            name=str(data.get("name", wf_id)),
            version=str(data.get("version", "1.0.0")),
            description=str(data.get("description", "")),
            inputs=dict(data.get("inputs") or {}),
            schedule=dict(data.get("schedule") or {}),
            metadata=dict(data.get("metadata") or {}),
            nodes=nodes,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "version": self.version,
            "description": self.description,
            "inputs": copy.deepcopy(self.inputs),
            "schedule": copy.deepcopy(self.schedule),
            "metadata": copy.deepcopy(self.metadata),
            "nodes": [n.to_dict() for n in self.nodes],
        }


@dataclass
class StepTrace:
    node_id: str
    node_type: str
    status: str  # "succeeded" | "skipped" | "failed" | "dead_lettered"
    attempts: int
    inputs: dict[str, Any]
    output: dict[str, Any]
    error: str | None
    started_at: str
    finished_at: str
    duration_ms: float

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class RunResult:
    run_id: str
    workflow_id: str
    trigger_type: str
    status: str  # "succeeded" | "partial_failed" | "failed"
    topo_order: list[str]
    layers: list[list[str]]
    steps: list[StepTrace]
    outputs: dict[str, Any]
    dead_letters: list[dict[str, Any]]
    error: str | None
    started_at: str
    finished_at: str
    duration_ms: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "workflow_id": self.workflow_id,
            "trigger_type": self.trigger_type,
            "status": self.status,
            "topo_order": list(self.topo_order),
            "layers": [list(layer) for layer in self.layers],
            "steps": [step.to_dict() for step in self.steps],
            "outputs": self.outputs,
            "dead_letters": list(self.dead_letters),
            "error": self.error,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_ms": self.duration_ms,
        }


def load_workflow(path: str | Path) -> WorkflowDefinition:
    """Load a workflow definition from JSON or YAML (YAML requires optional PyYAML)."""
    file_path = Path(path)
    raw_text = file_path.read_text(encoding="utf-8")
    suffix = file_path.suffix.lower()
    if suffix == ".json":
        data = json.loads(raw_text)
    elif suffix in {".yaml", ".yml"}:
        try:
            import yaml  # type: ignore[import-untyped]
        except ImportError as exc:
            raise WorkflowError(
                "PyYAML is required to load .yaml/.yml workflows (pip install pyyaml) or use .json"
            ) from exc
        data = yaml.safe_load(raw_text)
    else:
        raise WorkflowError(f"Unsupported workflow file suffix: {suffix}")
    return WorkflowDefinition.from_dict(data)


def validate_and_sort_dag(workflow: WorkflowDefinition) -> list[str]:
    """Validate workflow references and return deterministic Kahn topological order."""
    nodes_by_id: dict[str, WorkflowNode] = {}
    for node in workflow.nodes:
        if node.id in nodes_by_id:
            raise WorkflowError(f"Duplicate node id: '{node.id}'")
        nodes_by_id[node.id] = node

    if _rust_ext is not None:
        # Delegate cycle/order verification to compiled PyO3 extension when installed.
        rust_input = [(n.id, list(n.depends_on)) for n in workflow.nodes]
        try:
            return list(_rust_ext.validate_dag(rust_input))
        except ValueError as exc:
            msg = str(exc)
            if "cycle" in msg.lower():
                raise CycleError(msg) from exc
            raise WorkflowError(msg) from exc

    in_degree: dict[str, int] = {nid: 0 for nid in nodes_by_id}
    adjacency: dict[str, list[str]] = {nid: [] for nid in nodes_by_id}

    for node in workflow.nodes:
        seen_deps: set[str] = set()
        for dep in node.depends_on:
            if dep == node.id:
                raise CycleError(f"Self-loop detected on node '{node.id}'")
            if dep not in nodes_by_id:
                raise WorkflowError(
                    f"Node '{node.id}' depends on unknown node '{dep}'"
                )
            if dep in seen_deps:
                continue
            seen_deps.add(dep)
            adjacency[dep].append(node.id)
            in_degree[node.id] += 1

    heap: list[str] = sorted(nid for nid, deg in in_degree.items() if deg == 0)
    order: list[str] = []
    while heap:
        current = heapq.heappop(heap)
        order.append(current)
        for nxt in adjacency[current]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                heapq.heappush(heap, nxt)

    if len(order) != len(nodes_by_id):
        cycled = sorted(nid for nid, deg in in_degree.items() if deg > 0)
        raise CycleError(
            f"Cycle detected in workflow '{workflow.id}' involving nodes: {', '.join(cycled)}"
        )
    return order


def build_execution_layers(workflow: WorkflowDefinition) -> list[list[str]]:
    """Group validated DAG nodes into topological execution layers for display or parallel dispatch."""
    order = validate_and_sort_dag(workflow)
    nodes_by_id = {n.id: n for n in workflow.nodes}
    depth: dict[str, int] = {}
    for nid in order:
        deps = nodes_by_id[nid].depends_on
        depth[nid] = 0 if not deps else max(depth[d] for d in deps) + 1
    max_depth = max(depth.values()) if depth else -1
    layers: list[list[str]] = [[] for _ in range(max_depth + 1)]
    for nid in order:
        layers[depth[nid]].append(nid)
    return layers


def _lookup_path(context: dict[str, Any], path: str) -> tuple[bool, Any]:
    """Resolve dotted key paths (e.g. steps.fetch.items.0) cleanly."""
    if path in context:
        return True, context[path]
    current: Any = context
    for part in path.split("."):
        if isinstance(current, dict) and part in current:
            current = current[part]
        elif isinstance(current, list) and part.isdigit():
            idx = int(part)
            if 0 <= idx < len(current):
                current = current[idx]
            else:
                return False, None
        else:
            return False, None
    return True, current


def render_template(value: Any, context: dict[str, Any]) -> Any:
    """Recursively substitute Jinja-free `{{key}}` placeholders using workflow context."""
    if isinstance(value, str):
        exact = _EXACT_TEMPLATE_RE.match(value.strip())
        if exact and value.strip() == value:
            found, resolved = _lookup_path(context, exact.group(1))
            return copy.deepcopy(resolved) if found else value

        def _replace(match: re.Match[str]) -> str:
            found, resolved = _lookup_path(context, match.group(1))
            if not found:
                return match.group(0)
            if isinstance(resolved, (dict, list)):
                return json.dumps(resolved, ensure_ascii=False)
            return str(resolved)

        return _TEMPLATE_RE.sub(_replace, value)
    if isinstance(value, list):
        return [render_template(item, context) for item in value]
    if isinstance(value, dict):
        return {k: render_template(v, context) for k, v in value.items()}
    return value


def _parse_literal(raw: str, context: dict[str, Any]) -> Any:
    token = raw.strip()
    if (token.startswith('"') and token.endswith('"')) or (
        token.startswith("'") and token.endswith("'")
    ):
        return token[1:-1]
    lower = token.lower()
    if lower == "true":
        return True
    if lower == "false":
        return False
    if lower in {"none", "null"}:
        return None
    try:
        if "." in token:
            return float(token)
        return int(token)
    except ValueError:
        pass
    if token.startswith("[") and token.endswith("]"):
        try:
            return json.loads(token)
        except json.JSONDecodeError:
            pass
    found, val = _lookup_path(context, token)
    return val if found else token


def _compare_values(left: Any, op: str, right: Any) -> bool:
    if op == "==":
        return left == right
    if op == "!=":
        return left != right
    if op == ">":
        return float(left) > float(right)
    if op == ">=":
        return float(left) >= float(right)
    if op == "<":
        return float(left) < float(right)
    if op == "<=":
        return float(left) <= float(right)
    if op == "in":
        return left in right if right is not None else False
    if op == "contains":
        return right in left if left is not None else False
    raise WorkflowError(f"Unsupported condition operator: '{op}'")


def evaluate_condition(expr: str, context: dict[str, Any]) -> bool:
    """Safely evaluate simple boolean expressions without using Python eval()."""
    if not expr or not expr.strip():
        return True
    or_parts = re.split(r"\s+or\s+", expr.strip())
    for or_part in or_parts:
        and_parts = re.split(r"\s+and\s+", or_part.strip())
        all_true = True
        for clause in and_parts:
            match = _COND_EXPR_RE.match(clause)
            if not match:
                raise WorkflowError(f"Invalid condition expression: '{clause}'")
            negate = bool(match.group("not"))
            found, left_val = _lookup_path(context, match.group("left"))
            if not found:
                left_val = None
            op = match.group("op")
            if op is None:
                result = bool(left_val)
            else:
                right_val = _parse_literal(match.group("right"), context)
                try:
                    result = _compare_values(left_val, op, right_val)
                except (TypeError, ValueError):
                    result = False
            if negate:
                result = not result
            if not result:
                all_true = False
                break
        if all_true:
            return True
    return False


def _normalize_text_py(text: str) -> str:
    if _rust_ext is not None:
        return str(_rust_ext.normalize_text(text))
    cleaned = text.replace("\r\n", "\n").replace("\r", "\n")
    cleaned = _ZERO_WIDTH_RE.sub("", cleaned)
    lines = [_WHITESPACE_RE.sub(" ", line).strip() for line in cleaned.split("\n")]
    return "\n".join(line for line in lines if line)


NodeHandler = Callable[[WorkflowNode, dict[str, Any], dict[str, Any]], dict[str, Any]]


class NodeRegistry:
    """Dynamic registry mapping node type strings to executable handlers."""

    def __init__(self) -> None:
        self._handlers: dict[str, NodeHandler] = {}

    def register(self, node_type: str, handler: NodeHandler | None = None) -> Callable:
        if handler is not None:
            self._handlers[node_type] = handler
            return handler

        def _decorator(fn: NodeHandler) -> NodeHandler:
            self._handlers[node_type] = fn
            return fn

        return _decorator

    def get(self, node_type: str) -> NodeHandler:
        if node_type not in self._handlers:
            raise WorkflowError(
                f"Unknown node type '{node_type}'. Registered: {sorted(self._handlers)}"
            )
        return self._handlers[node_type]

    def list_types(self) -> list[str]:
        return sorted(self._handlers)


def build_default_registry() -> NodeRegistry:
    """Create the default registry with 6 built-in zero-dependency node types."""
    registry = NodeRegistry()

    @registry.register("http_mock")
    def _http_mock(
        node: WorkflowNode, cfg: dict[str, Any], ctx: dict[str, Any]
    ) -> dict[str, Any]:
        latency_ms = float(cfg.get("latency_ms", 0))
        if latency_ms > 0:
            time.sleep(latency_ms / 1000.0)

        tracker: dict[str, int] = ctx.setdefault("_attempt_tracker", {})
        attempt_no = tracker.get(node.id, 0) + 1
        tracker[node.id] = attempt_no

        fail_times = int(cfg.get("fail_times", 0))
        if attempt_no <= fail_times:
            raise NodeExecutionError(
                f"Simulated transient HTTP {cfg.get('fail_status', 503)} on attempt {attempt_no}/{fail_times}"
            )

        status_code = int(cfg.get("status_code", 200))
        if status_code >= 400:
            raise NodeExecutionError(
                f"HTTP mock returned error status {status_code} for {cfg.get('url', 'mock://local')}"
            )

        return {
            "url": str(cfg.get("url", "mock://api/v1/feed")),
            "method": str(cfg.get("method", "GET")).upper(),
            "status_code": status_code,
            "attempt": attempt_no,
            "data": copy.deepcopy(cfg.get("response", {"items": []})),
        }

    @registry.register("transform")
    def _transform(
        node: WorkflowNode, cfg: dict[str, Any], ctx: dict[str, Any]
    ) -> dict[str, Any]:
        op = str(cfg.get("operation", "merge"))
        items = cfg.get("items")
        if op == "normalize_text":
            raw_text = str(cfg.get("text", ""))
            normalized = _normalize_text_py(raw_text)
            return {
                "normalized": normalized,
                "char_count": len(normalized),
                "line_count": len(normalized.splitlines()) if normalized else 0,
                "accelerated_by": "rust_pyo3" if _rust_ext is not None else "python_stdlib",
            }
        if op == "filter_items":
            source = items if isinstance(items, list) else []
            key = str(cfg.get("key", ""))
            value = cfg.get("equals")
            min_score = cfg.get("min_score")
            filtered = []
            for entry in source:
                if not isinstance(entry, dict):
                    continue
                if key and value is not None and entry.get(key) != value:
                    continue
                if min_score is not None and float(entry.get("score", 0)) < float(min_score):
                    continue
                filtered.append(entry)
            return {"items": filtered, "count": len(filtered)}
        if op == "format_lines":
            source = items if isinstance(items, list) else []
            fmt = str(cfg.get("template", "- {title}"))
            lines = []
            for entry in source:
                if isinstance(entry, dict):
                    lines.append(fmt.format_map({k: v for k, v in entry.items()}))
                else:
                    lines.append(f"- {entry}")
            return {"lines": lines, "text": "\n".join(lines), "count": len(lines)}
        if op == "severity_score":
            text = _normalize_text_py(str(cfg.get("text", ""))).lower()
            error_rate = float(cfg.get("error_rate", 0.0))
            keywords = ["timeout", "oom", "panic", "outage", "5xx", "down", "超时", "宕机", "异常"]
            hits = [kw for kw in keywords if kw in text]
            score = min(100, int(error_rate * 100) + len(hits) * 18)
            level = "critical" if score >= 70 else ("warning" if score >= 35 else "info")
            return {"score": score, "level": level, "matched_keywords": hits}
        if op == "count_words":
            text = _normalize_text_py(str(cfg.get("text", "")))
            words = re.findall(r"[A-Za-z0-9_]+|[\u4e00-\u9fff]", text)
            return {"count": len(words), "normalized": text}
        # Default: merge static fields into output dict
        return copy.deepcopy(cfg.get("fields", {k: v for k, v in cfg.items() if k != "operation"}))

    @registry.register("condition")
    def _condition(
        node: WorkflowNode, cfg: dict[str, Any], ctx: dict[str, Any]
    ) -> dict[str, Any]:
        if "expression" in cfg:
            matched = evaluate_condition(str(cfg["expression"]), ctx)
            return {"matched": matched, "branch": "true" if matched else "false"}
        left = cfg.get("left")
        op = str(cfg.get("op", "=="))
        right = cfg.get("right")
        try:
            matched = _compare_values(left, op, right)
        except (TypeError, ValueError):
            matched = False
        return {
            "matched": matched,
            "branch": "true" if matched else "false",
            "left": left,
            "op": op,
            "right": right,
        }

    @registry.register("llm_mock")
    def _llm_mock(
        node: WorkflowNode, cfg: dict[str, Any], ctx: dict[str, Any]
    ) -> dict[str, Any]:
        mode = str(cfg.get("mode", "mock"))
        prompt = _normalize_text_py(str(cfg.get("prompt", "")))
        source_text = _normalize_text_py(str(cfg.get("text", prompt)))
        if mode == "openai" and os.getenv("AGENTFLOW_LLM_API_KEY"):
            base_url = os.getenv("AGENTFLOW_LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
            model = str(cfg.get("model", os.getenv("AGENTFLOW_LLM_MODEL", "gpt-4o-mini")))
            body = json.dumps(
                {
                    "model": model,
                    "messages": [
                        {"role": "system", "content": str(cfg.get("system", "你是简洁可靠的工程助手。"))},
                        {"role": "user", "content": f"{prompt}\n\n{source_text}".strip()},
                    ],
                    "temperature": float(cfg.get("temperature", 0.2)),
                }
            ).encode("utf-8")
            req = urllib.request.Request(
                f"{base_url}/chat/completions",
                data=body,
                headers={
                    "Authorization": f"Bearer {os.environ['AGENTFLOW_LLM_API_KEY']}",
                    "Content-Type": "application/json",
                },
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=float(node.timeout_sec or 15.0)) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            content = data["choices"][0]["message"]["content"]
            return {"mode": "openai", "model": model, "summary": content, "bullets": content.splitlines()[:5]}

        # Deterministic offline summary fallback (clearly labeled)
        max_bullets = max(1, int(cfg.get("max_bullets", 4)))
        raw_lines = [line.lstrip("-* ").strip() for line in source_text.splitlines() if line.strip()]
        bullets = raw_lines[:max_bullets] if raw_lines else [prompt or "无额外输入内容"]
        headline = str(cfg.get("headline", "自动化分析摘要（offline mock）"))
        summary = f"{headline}：共归纳 {len(bullets)} 条要点。"
        if bullets:
            summary += " 首要关注：" + bullets[0]
        return {
            "mode": "mock_deterministic",
            "model": str(cfg.get("model", "rule-summarizer-v1")),
            "summary": summary,
            "bullets": bullets,
        }

    @registry.register("markdown_report")
    def _markdown_report(
        node: WorkflowNode, cfg: dict[str, Any], ctx: dict[str, Any]
    ) -> dict[str, Any]:
        title = str(cfg.get("title", "工作流执行报告"))
        subtitle = str(cfg.get("subtitle", ""))
        summary = str(cfg.get("summary", ""))
        bullets = cfg.get("bullets") or []
        sections = cfg.get("sections") or []
        lines = [f"# {title}"]
        if subtitle:
            lines.append(f"\n> {subtitle}")
        if summary:
            lines.append(f"\n## 摘要\n\n{summary}")
        if bullets:
            lines.append("\n## 核心要点\n")
            for bullet in bullets:
                lines.append(f"- {bullet}")
        for section in sections:
            if isinstance(section, dict):
                lines.append(f"\n## {section.get('heading', '明细')}\n")
                lines.append(str(section.get("body", "")))
        lines.append(f"\n---\n_Generated by agent-flow-engine at {utc_now_iso()}_\n")
        markdown = "\n".join(lines)
        return {"title": title, "markdown": markdown, "line_count": len(lines)}

    @registry.register("notify_mock")
    def _notify_mock(
        node: WorkflowNode, cfg: dict[str, Any], ctx: dict[str, Any]
    ) -> dict[str, Any]:
        channel = str(cfg.get("channel", "feishu_bot"))
        title = str(cfg.get("title", "Agent-Flow 通知"))
        body = str(cfg.get("body", ""))
        severity = str(cfg.get("severity", "info"))
        header_color = {"critical": "red", "warning": "orange"}.get(severity, "blue")
        feishu_card = {
            "msg_type": "interactive",
            "card": {
                "header": {
                    "title": {"tag": "plain_text", "content": title},
                    "template": header_color,
                },
                "elements": [{"tag": "markdown", "content": body}],
            },
        }
        return {
            "delivered": True,
            "dry_run": True,
            "channel": channel,
            "severity": severity,
            "receipt_id": f"mock-{uuid.uuid4().hex[:10]}",
            "preview_payload": feishu_card,
        }

    return registry


class DAGEngine:
    """Executes validated DAG workflows with retries, timeouts, conditions, and SQLite tracing."""

    def __init__(
        self,
        registry: NodeRegistry | None = None,
        store: SQLiteStore | None = None,
    ) -> None:
        self.registry = registry or build_default_registry()
        self.store = store

    def _invoke_with_timeout(
        self,
        handler: NodeHandler,
        node: WorkflowNode,
        rendered_config: dict[str, Any],
        ctx: dict[str, Any],
    ) -> dict[str, Any]:
        timeout = node.timeout_sec
        if timeout is None or timeout <= 0:
            return handler(node, rendered_config, ctx)
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        future = executor.submit(handler, node, rendered_config, ctx)
        try:
            return future.result(timeout=timeout)
        except concurrent.futures.TimeoutError as exc:
            future.cancel()
            raise NodeTimeoutError(
                f"Node '{node.id}' timed out after {timeout:.3f}s"
            ) from exc
        finally:
            executor.shutdown(wait=False, cancel_futures=True)

    def run(
        self,
        workflow: WorkflowDefinition,
        *,
        inputs: dict[str, Any] | None = None,
        trigger_type: str = "manual",
        run_id: str | None = None,
        idempotency_key: str | None = None,
        store: SQLiteStore | None = None,
    ) -> RunResult:
        active_store = store if store is not None else self.store
        order = validate_and_sort_dag(workflow)
        layers = build_execution_layers(workflow)
        nodes_by_id = {n.id: n for n in workflow.nodes}

        merged_inputs = copy.deepcopy(workflow.inputs)
        if inputs:
            merged_inputs.update(copy.deepcopy(inputs))

        rid = run_id or f"run-{uuid.uuid4().hex[:12]}"
        started_iso = utc_now_iso()
        t_start = time.perf_counter()

        if active_store is not None:
            active_store.create_run(
                rid, workflow.id, trigger_type, merged_inputs, started_iso, idempotency_key
            )

        context: dict[str, Any] = {
            "run_id": rid,
            "workflow_id": workflow.id,
            "input": merged_inputs,
            "steps": {},
            "prev": {},
            "_attempt_tracker": {},
        }
        step_status: dict[str, str] = {}
        traces: list[StepTrace] = []
        dead_letters: list[dict[str, Any]] = []
        had_failure = False
        fatal_error: str | None = None

        for node_id in order:
            node = nodes_by_id[node_id]
            step_started_iso = utc_now_iso()
            step_t0 = time.perf_counter()

            # Abort downstream nodes after a fatal failure
            if fatal_error is not None:
                trace = StepTrace(
                    node_id=node.id,
                    node_type=node.type,
                    status="skipped",
                    attempts=0,
                    inputs={},
                    output={"reason": "aborted_due_to_upstream_failure"},
                    error=None,
                    started_at=step_started_iso,
                    finished_at=utc_now_iso(),
                    duration_ms=0.0,
                )
                step_status[node.id] = "skipped"
                traces.append(trace)
                if active_store is not None:
                    active_store.record_step_trace(rid, **trace.to_dict())
                continue

            # Skip if upstream branch failed or was skipped
            dep_statuses = [step_status.get(dep, "unknown") for dep in node.depends_on]
            if node.depends_on and any(s == "failed" for s in dep_statuses):
                reason = "upstream_failed"
                trace = StepTrace(
                    node_id=node.id,
                    node_type=node.type,
                    status="skipped",
                    attempts=0,
                    inputs={},
                    output={"reason": reason},
                    error=None,
                    started_at=step_started_iso,
                    finished_at=utc_now_iso(),
                    duration_ms=0.0,
                )
                step_status[node.id] = "skipped"
                traces.append(trace)
                if active_store is not None:
                    active_store.record_step_trace(rid, **trace.to_dict())
                continue

            if (
                node.skip_if_deps_skipped
                and node.depends_on
                and all(s == "skipped" for s in dep_statuses)
            ):
                trace = StepTrace(
                    node_id=node.id,
                    node_type=node.type,
                    status="skipped",
                    attempts=0,
                    inputs={},
                    output={"reason": "all_dependencies_skipped"},
                    error=None,
                    started_at=step_started_iso,
                    finished_at=utc_now_iso(),
                    duration_ms=0.0,
                )
                step_status[node.id] = "skipped"
                traces.append(trace)
                if active_store is not None:
                    active_store.record_step_trace(rid, **trace.to_dict())
                continue

            # Evaluate conditional gate
            if node.condition:
                cond_ok = evaluate_condition(node.condition, context)
                if not cond_ok:
                    trace = StepTrace(
                        node_id=node.id,
                        node_type=node.type,
                        status="skipped",
                        attempts=0,
                        inputs={"condition": node.condition},
                        output={"reason": "condition_false", "condition": node.condition},
                        error=None,
                        started_at=step_started_iso,
                        finished_at=utc_now_iso(),
                        duration_ms=(time.perf_counter() - step_t0) * 1000.0,
                    )
                    step_status[node.id] = "skipped"
                    traces.append(trace)
                    if active_store is not None:
                        active_store.record_step_trace(rid, **trace.to_dict())
                    continue

            if node.depends_on:
                last_dep = node.depends_on[-1]
                context["prev"] = context["steps"].get(last_dep, {})

            rendered_cfg = render_template(node.config, context)
            handler = self.registry.get(node.type)

            attempts = 0
            last_err: str | None = None
            output: dict[str, Any] = {}
            succeeded = False

            for attempt in range(1, node.retries + 2):
                attempts = attempt
                try:
                    output = self._invoke_with_timeout(handler, node, rendered_cfg, context)
                    if not isinstance(output, dict):
                        output = {"value": output}
                    succeeded = True
                    break
                except Exception as exc:  # noqa: BLE001
                    last_err = f"{type(exc).__name__}: {exc}"
                    if attempt <= node.retries and node.backoff_sec > 0:
                        delay = min(node.backoff_sec * (2 ** (attempt - 1)), 2.0)
                        time.sleep(delay)

            step_duration = (time.perf_counter() - step_t0) * 1000.0
            step_finished_iso = utc_now_iso()

            if succeeded:
                context["steps"][node.id] = output
                context["prev"] = output
                step_status[node.id] = "succeeded"
                trace = StepTrace(
                    node_id=node.id,
                    node_type=node.type,
                    status="succeeded",
                    attempts=attempts,
                    inputs=rendered_cfg,
                    output=output,
                    error=None,
                    started_at=step_started_iso,
                    finished_at=step_finished_iso,
                    duration_ms=round(step_duration, 3),
                )
            else:
                had_failure = True
                if node.on_failure == "dead_letter":
                    dl_entry = {
                        "run_id": rid,
                        "workflow_id": workflow.id,
                        "node_id": node.id,
                        "reason": last_err or "unknown_error",
                        "payload": rendered_cfg,
                    }
                    if active_store is not None:
                        dl_id = active_store.record_dead_letter(**dl_entry)
                        dl_entry["id"] = dl_id
                    dead_letters.append(dl_entry)
                    step_status[node.id] = "dead_lettered"
                    trace = StepTrace(
                        node_id=node.id,
                        node_type=node.type,
                        status="dead_lettered",
                        attempts=attempts,
                        inputs=rendered_cfg,
                        output={"dead_letter": True},
                        error=last_err,
                        started_at=step_started_iso,
                        finished_at=step_finished_iso,
                        duration_ms=round(step_duration, 3),
                    )
                elif node.on_failure == "skip":
                    step_status[node.id] = "skipped"
                    trace = StepTrace(
                        node_id=node.id,
                        node_type=node.type,
                        status="skipped",
                        attempts=attempts,
                        inputs=rendered_cfg,
                        output={"reason": "on_failure_skip"},
                        error=last_err,
                        started_at=step_started_iso,
                        finished_at=step_finished_iso,
                        duration_ms=round(step_duration, 3),
                    )
                else:
                    dl_entry = {
                        "run_id": rid,
                        "workflow_id": workflow.id,
                        "node_id": node.id,
                        "reason": last_err or "unknown_error",
                        "payload": rendered_cfg,
                    }
                    if active_store is not None:
                        dl_id = active_store.record_dead_letter(**dl_entry)
                        dl_entry["id"] = dl_id
                    dead_letters.append(dl_entry)
                    fatal_error = f"Node '{node.id}' failed after {attempts} attempt(s): {last_err}"
                    step_status[node.id] = "failed"
                    trace = StepTrace(
                        node_id=node.id,
                        node_type=node.type,
                        status="failed",
                        attempts=attempts,
                        inputs=rendered_cfg,
                        output={},
                        error=last_err,
                        started_at=step_started_iso,
                        finished_at=step_finished_iso,
                        duration_ms=round(step_duration, 3),
                    )

            traces.append(trace)
            if active_store is not None:
                active_store.record_step_trace(rid, **trace.to_dict())

        total_duration = (time.perf_counter() - t_start) * 1000.0
        finished_iso = utc_now_iso()
        if fatal_error is not None:
            final_status = "failed"
        elif had_failure:
            final_status = "partial_failed"
        else:
            final_status = "succeeded"

        outputs = {"steps": copy.deepcopy(context["steps"]), "final": copy.deepcopy(context["prev"])}
        if active_store is not None:
            active_store.finish_run(rid, final_status, outputs, fatal_error, finished_iso, total_duration)

        return RunResult(
            run_id=rid,
            workflow_id=workflow.id,
            trigger_type=trigger_type,
            status=final_status,
            topo_order=order,
            layers=layers,
            steps=traces,
            outputs=outputs,
            dead_letters=dead_letters,
            error=fatal_error,
            started_at=started_iso,
            finished_at=finished_iso,
            duration_ms=round(total_duration, 3),
        )

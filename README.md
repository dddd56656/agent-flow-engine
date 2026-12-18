# agent-flow-engine

> 动态 DAG 节点工作流调度引擎 · 24 小时数字员工守护进程 · 长连接弹性采集器 · 可选 Rust/PyO3 加速扩展

纯 Python 标准库实现（**零强制第三方依赖**），开箱即可在 Python 3.10+ 环境运行完整演示、单元测试、REST API 与零 CDN 可视化 DAG 控制台。可选挂载 PyYAML、FastAPI/Uvicorn 与 Rust/PyO3 (`agent_flow_rs`) 加速模块。

对应实践主题：`Agent-Builder`（可视化工作流引擎）、`24小时数字员工`（定时任务 + 签名回调 + 幂等执行）、`Med-Claw`（长连接断点重连 + 心跳看门狗采集器）。

---

## 核心特性

| 模块 | 文件 | 关键能力 |
| --- | --- | --- |
| **DAG 调度引擎** | [agentflow/dag_engine.py](agentflow/dag_engine.py) | 动态节点注册表（`http_mock` / `transform` / `condition` / `llm_mock` / `markdown_report` / `notify_mock`）、JSON/YAML 工作流加载、**Kahn 拓扑排序与环检测**、执行分层、安全条件表达式（无 `eval()`）、条件分支跳过、单节点超时 / 指数退避重试 / 死信隔离、免 Jinja `{{key}}` 模板变量替换（保留原生类型） |
| **SQLite 持久化** | [agentflow/store.py](agentflow/store.py) | 线程安全 WAL 模式，持久化工作流定义、运行记录、节点步级轨迹、死信队列、Webhook 幂等事件与采集器快照 |
| **24h 数字员工** | [agentflow/digital_employee.py](agentflow/digital_employee.py) | 5 字段 Cron 子集（`*`, `*/N`, 区间, 逗号列表, `0/7=周日`）+ 间隔调度、HMAC-SHA256 与飞书 Event v2 SHA256 验签、时间戳防重放窗口、`url_verification` 握手、SQLite 原子 `INSERT OR IGNORE` 幂等去重 |
| **长连接采集器** | [agentflow/stream_collector.py](agentflow/stream_collector.py) | 纯标准库 TCP 长度前缀 JSON 帧协议、显式状态机（`IDLE -> CONNECTING -> CONNECTED -> RECONNECTING -> BACKING_OFF -> STOPPED`）、指数退避重连、心跳看门狗（`ping`/`pong` 超时自愈）、有界环形帧缓冲与丢帧计数、内置故障注入 Mock 服务端（TCP 强断 + 心跳失联） |
| **HTTP API & 控制台** | [agentflow/server.py](agentflow/server.py)、[agentflow/static/index.html](agentflow/static/index.html) | `ThreadingHTTPServer` REST API（`/health`、`/workflows`、`/runs`、`/dead-letters`、`/webhooks/feishu`、`/collector/status`、`/stats`）+ 零 CDN 现代暗色 SVG DAG 拓扑与轨迹追踪 UI + 可选 `create_fastapi_app()` 适配器 |
| **Rust/PyO3 扩展** | [rust_ext/](rust_ext/) | 文本清洗归一化、FNV-1a 64-bit 行级去重 diff 统计与 Kahn DAG 校验的 Rust 实现；通过可选 feature `python` 对接 PyO3 0.22，未编译时主引擎自动回退纯 Python |
| **部署与飞书桥接** | [deploy/](deploy/) | `Dockerfile`、`docker-compose.yml`、飞书/OpenClaw 事件桥接适配器 [deploy/feishu_openclaw_adapter.py](deploy/feishu_openclaw_adapter.py) 与 [deploy/docs/DEPLOY_STEPS.md](deploy/docs/DEPLOY_STEPS.md) |

---

## 目录结构

```text
agent-flow-engine/
├── agentflow/
│   ├── dag_engine.py          # 动态 DAG 引擎与内置 6 类节点
│   ├── store.py               # SQLite 持久化层
│   ├── digital_employee.py    # 定时调度 / 验签 / 幂等 Webhook
│   ├── stream_collector.py    # 长连接采集器 + 故障注入 Mock Server
│   ├── server.py              # REST API + 可选 FastAPI 适配器
│   ├── cli.py                 # demo / run / serve 入口
│   └── static/index.html      # 零 CDN 可视化 DAG 与轨迹控制台
├── workflows/
│   ├── sample_daily_brief.json
│   └── sample_incident_triage.json
├── rust_ext/                  # 可选 PyO3 Rust 加速 crate
├── deploy/                    # Dockerfile / Compose / 飞书&OpenClaw 桥接文档
├── tests/test_agentflow.py    # unittest + pytest 兼容测试套件
└── .github/workflows/ci.yml   # Python 3.10–3.12 + Rust cargo test CI
```

---

## 快速上手（零 pip 依赖）

```bash
# 1. 运行端到端全链路演示（拓扑校验 / 环拒绝 / 重试 / 条件分支 / 死信 / 验签幂等 / 长连接自愈）
python -m agentflow.cli demo

# 2. 单独执行指定工作流（支持 --inputs 覆盖参数与 --output-md 导出研报）
python -m agentflow.cli run workflows/sample_daily_brief.json --inputs '{"team":"平台组","min_score":70}'

# 3. 启动本地 REST API 与可视化 DAG 控制台（含内置故障注入采集器）
python -m agentflow.cli serve --host 127.0.0.1 --port 8765 --with-mock-collector
# 浏览器打开 http://127.0.0.1:8765
```

可选依赖安装：

```bash
pip install -e ".[yaml]"      # 加载 .yaml/.yml 工作流
pip install -e ".[fastapi]"   # 使用 create_fastapi_app() 挂载 ASGI/OpenAPI
```

---

## API 概览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/health` | 健康检查、运行时长、Rust 扩展加载状态与统计 |
| `GET` | `/workflows` / `/workflows/{id}` | 获取已注册工作流及 Kahn 拓扑序 / 分层信息 |
| `POST` | `/workflows` | 校验 DAG（环检测失败返回 `400 cycle_detected`）并入库 |
| `POST` | `/workflows/{id}/run` | 触发执行并返回步级轨迹 |
| `GET` | `/runs` / `/runs/{run_id}` | 查询运行历史与单次执行明细 |
| `GET` / `POST` | `/dead-letters` / `/dead-letters/{id}/resolve` | 查看或核销死信事件 |
| `POST` | `/webhooks/feishu` | 飞书/第三方签名回调入口（支持 `url_verification` 与幂等去重） |
| `GET` | `/collector/status` | 长连接状态机、重连次数、心跳统计与近期缓冲帧 |

---

## 实测验证结果（诚实记录）

本机验证环境：Windows · `Python 3.11.5` · `cargo 1.93.0` / `rustc 1.93.0`（`stable-x86_64-pc-windows-msvc`）

- **单元测试**（`python -m unittest discover -s tests -v`）：**13/13 PASS**（耗时 `3.048s`，覆盖 Kahn 拓扑与环拒绝、条件双分支、重试与超时、死信隔离、SQLite 跨重启持久化、Cron 子集与间隔调度、HMAC/飞书 v2 验签与幂等去重、环形缓冲丢帧计数、TCP 断线+心跳超时自动重连、本地实时 HTTP 服务冒烟、部署适配器契约与 CLI demo）。
- **端到端 Demo**（`python -m agentflow.cli demo`）：**DEMO PASSED**
  - `daily-engineering-brief`：`succeeded`（8 步，54.31ms，`fetch_updates` 重试 2 次自愈，`skip_quiet_day` 条件跳过）。
  - `incident-triage-guard`：`partial_failed`（7 步，31.10ms，`sync_legacy_cmdb` 2 次失败入死信队列不阻塞主告警）。
  - 环检测：`cyclic-check` 准确拒绝并指出环节点 `a, b, c`。
  - 数字员工：Cron 同分钟防重（`first=1, repeat=0`），错签 `HTTP 401`，正签 `HTTP 200`，重复事件 `duplicate=True, same_run=True`。
  - 长连接采集器：`reconnects=2, frames_received=13, heartbeats_sent=2, acked=1, missed=1`。
- **适配器干跑**（`python deploy/feishu_openclaw_adapter.py --check`）：PASS，正常输出带 HMAC 签名与幂等键的标准化 JSON。
- **Rust / PyO3 检查（诚实边界）**：
  - `cd rust_ext && cargo check --offline --all-targets`：**PASS**（`0.65s`，0 错误 / 0 警告，含 `#[cfg(test)]` 单元测试目标）。
  - `cargo test --offline` 链接阶段在本机未完成：本机未安装 Visual Studio C++ Build Tools（`where.exe link.exe` 指向 Git 自带 `C:\Program Files\Git\usr\bin\link.exe`），且未安装 `maturin`。在 Linux（已纳入 CI）或具备 MSVC Build Tools 的 Windows 环境执行 `cargo test` / `maturin develop --release` 即可完成构建。

---

## 部署与扩展

- 生产 Docker / Compose、真实飞书应用回调与 OpenClaw 网关接入详见 [deploy/docs/DEPLOY_STEPS.md](deploy/docs/DEPLOY_STEPS.md)。
- 可选 Rust/PyO3 编译说明详见 [rust_ext/README.md](rust_ext/README.md)。

## 开源协议

MIT License © 2026 苏炜炜

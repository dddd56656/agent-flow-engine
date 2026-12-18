# 生产部署与飞书 / OpenClaw 联调步骤

本文说明如何将 `agent-flow-engine` 从本地零依赖模式平滑部署至容器化生产环境，并接入真实飞书自建应用与 OpenClaw / Med-Claw 长连接网关。

## 1. 本地单机模式（零外部依赖）

```bash
python -m agentflow.cli demo
python -m agentflow.cli serve --host 127.0.0.1 --port 8765 --with-mock-collector
```

访问 `http://127.0.0.1:8765` 查看可视化 DAG 拓扑、触发运行、查看死信队列与采集器心跳指标。

## 2. Docker Compose 部署

```bash
export AGENTFLOW_WEBHOOK_SECRET="请替换为至少32位随机密钥"
export AGENTFLOW_LLM_API_KEY="可选：OpenAI 兼容接口密钥"
docker compose -f deploy/docker-compose.yml up -d --build
curl http://127.0.0.1:8765/health
```

> 说明：未配置 `AGENTFLOW_LLM_API_KEY` 时，`llm_mock` 节点默认走离线确定性摘要器，不会对外发起请求。

## 3. 接入真实飞书企业自建应用

1. 在飞书开放平台创建企业自建应用，开启「机器人」能力。
2. 在「事件与回调」配置请求地址为 `https://<your-domain>/webhooks/feishu`。
3. 记录 `Verification Token` 与 `Encrypt Key`：
   - 若直接把飞书事件打到本服务：将 `X-Signature-Mode: feishu_v2_sha256` 并配置 `webhook_secret = Encrypt Key`（本引擎已原生支持 `SHA256(timestamp + nonce + encrypt_key + body)` 校验与 `url_verification` challenge 响应）。
   - 若经 Nginx / OpenClaw Bridge 转发：使用 `deploy/feishu_openclaw_adapter.py` 完成入站验签、格式标准化、加签与 `X-Idempotency-Key` 透传。
4. 在飞书群内订阅 `im.message.receive_v1` 或自定义告警事件，并在 `DigitalEmployee.register_event_route(...)` 中绑定目标工作流 ID。

## 4. OpenClaw / Med-Claw 长连接网关桥接说明

- 本仓 `agentflow/stream_collector.py` 已实现纯标准库版长度前缀 JSON 帧协议状态机（`CONNECTING -> CONNECTED -> RECONNECTING -> BACKING_OFF`）、指数退避重连、心跳看门狗与有界环形帧缓冲。
- 生产接入真实 OpenClaw WebSocket 或设备 TCP 网关时，只需在网关进程旁部署适配器：
  1. 从长连接回调中取出原始帧；
  2. 调用 `normalize_openclaw_event(frame)` 统一为 `header.event_id + event_type + event`；
  3. 调用 `forward_to_agentflow(...)` 签名投递至 `/webhooks/feishu`，利用 SQLite `webhook_events` 原子 `INSERT OR IGNORE` 实现跨重连幂等去重。

## 5. 可选加速扩展与 FastAPI 切换

- **Rust/PyO3**：详见 `rust_ext/README.md`；编译安装后自动加速文本清洗和 Kahn 拓扑校验。
- **FastAPI/Uvicorn**：如需 OpenAPI 文档或异步 ASGI 中间件，可执行 `pip install fastapi uvicorn`，调用 `agentflow.server.create_fastapi_app(ctx)` 即可复用同一套引擎与 SQLite 存储。

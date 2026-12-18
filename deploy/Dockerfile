FROM python:3.11-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY pyproject.toml README.md LICENSE ./
COPY agentflow ./agentflow
COPY workflows ./workflows
COPY deploy/feishu_openclaw_adapter.py ./deploy/feishu_openclaw_adapter.py

RUN mkdir -p /data

EXPOSE 8765

CMD ["python", "-m", "agentflow.cli", "serve", "--host", "0.0.0.0", "--port", "8765", "--db", "/data/agentflow.db", "--with-mock-collector"]

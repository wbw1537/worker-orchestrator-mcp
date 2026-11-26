FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY pyproject.toml README.md ./
COPY codex_orchestrator_mcp ./codex_orchestrator_mcp
RUN pip install --no-cache-dir . && \
    groupadd -g 10004 codexmcp && \
    useradd -u 10004 -g 10004 -m -s /usr/sbin/nologin codexmcp && \
    mkdir -p /var/lib/codex-orchestrator-mcp && \
    chown 10004:10004 /var/lib/codex-orchestrator-mcp

USER 10004:10004
EXPOSE 4182
ENTRYPOINT ["codex-orchestrator-mcp"]
CMD ["--transport", "http", "--host", "0.0.0.0", "--port", "4182"]

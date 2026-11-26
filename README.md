# Codex Orchestrator MCP

Standalone [Model Context Protocol (MCP)](https://modelcontextprotocol.io) server for orchestrating native OpenAI **Codex App Server** workers (`codex app-server`), supporting both **stdio** (for local AI clients) and **Streamable HTTP** (for remote services).

## Features

- **Dual MCP Transports**:
  - `stdio`: Direct local integration for Antigravity / IDEs (all logs go strictly to `stderr`).
  - `streamable-http` (`/mcp`, zero trailing-slash redirects): Mandatory constant-time Bearer token authentication, `GET /healthz`, `Cache-Control: no-store`.
- **Durable Orchestration**:
  - SQLite WAL store for tasks, native events, interactions, and outbox.
  - Per-workspace serialization locks, idempotent `request_key` deduplication, policy verification (`cwd`, `sandbox`, `approvalPolicy`, `approvalsReviewer`), and automatic reconnect + history reconciliation.
  - Supports both `"user"` and `"auto_review"` (`guardian_subagent`) native reviewers.
- **Async Trigger Webhooks**:
  - Optional fire-and-forget webhook delivery on `ticket.completed`, `ticket.failed`, `ticket.interrupted`, and `ticket.interaction_required` with Bearer auth and bounded retries. Webhook failure never blocks task execution.

## Exposed MCP Tools

| Tool | Purpose |
|---|---|
| `codex_environments` | List authorized environments, connection state, workspace aliases, and policy |
| `codex_submit` | Dispatch a `new` or `resume` task with optional `request_key` and `wait_seconds` (0–30) |
| `codex_task` | Read status, `finalText`, `nativeEvidence` (plan/diff/usage/commands), events, and pending interactions |
| `codex_sessions` | List owned threads and recent tasks |
| `codex_cancel` | Cancel a queued or active turn |
| `codex_steer` | Send steering instructions to an active turn |
| `codex_respond` | Approve, deny, or answer a pending interaction (enabled only when `allow_interaction_responses: true`) |

## Quickstart

```sh
uv sync --extra test
.venv/bin/pytest -v
.venv/bin/ruff check .
```

### 1. Local stdio (local MCP client)

Create a private config file (e.g. `~/.config/codex-orchestrator-mcp/local.json`, mode `0600`) pointing at your Codex App Server. Replace the example host, username, and workspace paths with values for your environment:

```json
{
  "database": "/home/your-user/.local/state/codex-orchestrator-mcp/tasks.sqlite3",
  "allow_interaction_responses": true,
  "environments": [
    {
      "name": "codex-host",
      "host_label": "codex-host",
      "transport": "websocket",
      "url": "ws://192.0.2.10:14550",
      "private_ws_opt_in": true,
      "token_file": "/home/your-user/.config/codex-orchestrator-mcp/server.token",
      "workspaces": {
        "sandbox": "/home/your-user/dev/project",
        "service-repository": "/home/your-user/dev/service-repository"
      },
      "sandbox": "workspace-write",
      "approval": "on-request",
      "approvals_reviewer": "auto_review"
    }
  ]
}
```

Then register it in your MCP client config (stdio):

```json
{
  "mcpServers": {
    "codex-orchestrator": {
      "command": "/home/your-user/.local/bin/codex-orchestrator-mcp",
      "args": [
        "--transport", "stdio",
        "--config", "/home/your-user/.config/codex-orchestrator-mcp/local.json"
      ]
    }
  }
}
```

### 2. Streamable HTTP (remote service / Docker)

See `config.example.json` and `Dockerfile`. Run with a dedicated Bearer token (`>= 24` printable ASCII chars, mode `0600` or `0440`):

```sh
codex-orchestrator-mcp \
  --transport http \
  --host 0.0.0.0 \
  --port 4182 \
  --config /etc/codex-orchestrator-mcp/config.json
```

Health check: `GET /healthz`. MCP endpoint: `POST /mcp` with `Authorization: Bearer <token>`.

## Security Notes

- Secret token files must not be world-accessible or group-writable (`0600` or `0440`).
- Never commit `config.local.json`, `*.token`, or `*.sqlite3`.
- Keep one active process per SQLite database file.

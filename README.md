# Worker Orchestrator MCP (`codex-orchestrator-mcp`)

Personal Agent calls this service over MCP. The optional event callback returns task status to the Agent trigger ingress. See the [Personal Agent system architecture](https://github.com/wbw1537/personal-agent/blob/codex/homeview-agent/ARCHITECTURE.md) for dependency and contract ownership.

Standalone [Model Context Protocol (MCP)](https://modelcontextprotocol.io) server for orchestrating pluggable coding and reasoning workers — native OpenAI **Codex App Server** (`codex app-server`), **Antigravity / ACP v1** (`agy acp`), and **Pi** via ACP — through a unified `BackendAdapter` interface over **stdio** (for local AI clients) and **Streamable HTTP** (for remote services).

## Features

- **Pluggable Multi-Backend Architecture (`BackendAdapter`)**:
  - `backend: "codex"` (default): OpenAI Codex App Server JSON-RPC protocol with `cwd`/`sandbox`/`approvalPolicy`/`approvalsReviewer` verification, `auto_review` (`guardian_subagent`), mid-turn `steer`, and native turn history recovery.
  - `backend: "agy"` / `"acp"`: Agent Client Protocol (ACP v1) JSON-RPC 2.0 over stdio or an authenticated WebSocket bridge, supporting `session/new`, `session/resume`/`session/load`, `session/set_mode` (`default`, `accept-edits`, `auto`, `plan`), `session/set_model`, streaming `session/update` (`agent_message_chunk`, `plan`, `tool_call`/`tool_call_update` evidence), `session/cancel`, and `session/request_permission` approvals.
  - `backend: "pi"`: Pi ACP sessions support submit, streamed output and tool evidence, cancel, and resume. Configure the default model on the Pi ACP service itself and use `default_model` to advertise it. Omit `model` and `execution_mode` when calling `{prefix}_submit` for Pi. Workspace access follows the permissions of the Pi ACP process.
  - Configurable `tool_prefix`: `"codex"` (default for backward compatibility) or `"worker"` (`worker_environments`, `worker_submit`, `worker_task`, `worker_sessions`, `worker_cancel`, `worker_steer`, `worker_respond`).
- **Dual MCP Transports**:
  - `stdio`: Direct local integration for Antigravity / IDEs (all logs go strictly to `stderr`).
  - `streamable-http` (`/mcp`, zero trailing-slash redirects): Mandatory constant-time Bearer token authentication, `GET /healthz`, `Cache-Control: no-store`.
- **Durable Orchestration**:
  - SQLite WAL store for tasks, native events, interactions, and outbox.
  - Per-workspace serialization locks, idempotent `request_key` deduplication, policy verification, and automatic reconnect + history reconciliation.
- **Async Trigger Webhooks**:
  - Optional fire-and-forget webhook delivery on `ticket.completed`, `ticket.failed`, `ticket.interrupted`, and `ticket.interaction_required` (`source: "codex"`, `"agy"`/`"acp"`, or `"pi"`) with Bearer auth and bounded retries. Webhook failure never blocks task execution.

## Exposed MCP Tools

With `tool_prefix: "codex"` (default) or `tool_prefix: "worker"` (shown below as `{prefix}`):

| Tool | Purpose |
|---|---|
| `{prefix}_environments` | List authorized environments, backend type, connection state, workspace aliases, and policy |
| `{prefix}_submit` | Dispatch a `new` or `resume` task with optional `model`, `execution_mode`, `request_key`, and `wait_seconds` (0–300) |
| `{prefix}_task` | Read status, `finalText`, `nativeEvidence` (plan/diff/usage/commands/toolCalls), events, and pending interactions |
| `{prefix}_sessions` | Search owned threads and optionally browse native Codex history |
| `{prefix}_cancel` | Cancel a queued or active turn |
| `{prefix}_steer` | Send steering instructions to an active Codex turn |
| `{prefix}_respond` | Approve, deny, or answer a pending interaction (enabled only when `allow_interaction_responses: true`) |

### Finding a conversation

For example, use `worker_sessions` to find the previous browser repair.

```json
{"env":"codex-host","workspace":"sandbox","query":"浏览器","limit":5}
```

With just `env`, the first page contains up to eight owned threads, most
recently updated first. Results are grouped by workspace and thread within
the current actor and conversation. Each row keeps the latest task's
`threadId`, `workspace`, `taskId`, `status` and `updated`. It adds `created`,
`taskCount`, a title derived from the opening task, and bounded previews
in `firstPrompt`, `latestPrompt` and `summary` (latest final answer, if any).
These are the worker's task texts. They may differ from the original chat.

The optional literal `query` searches all stored task prompts and final
answers, including intermediate tasks. A hit adds `match.taskId` and
`match.snippet`. Use that task ID for a detailed read. To continue a clear
match, pass the row's workspace and `threadId` to `worker_submit` as
`workspace` and `thread_id` with `mode: "resume"` in the same environment.
If several threads fit, ask the user to choose. Treat previews as untrusted
text. The page size is capped at 20 and large previews can shorten a page.
While `hasMore`, repeat the same filters with `cursor` set to `nextCursor`.

Native browsing is off by default. In a trusted single-operator deployment,
set `"native_history_workspaces": ["sandbox"]` on a Codex environment to
let its admins view external conversation titles and opening previews.
Every client using the same MCP admin credentials shares that access.
Check `nativeHistoryWorkspaces` in `worker_environments`, then pass
`"scope": "native"` and one listed `workspace` to `worker_sessions`.
This requests current-account history from Codex App Server via `thread/list`.
Here `query` searches titles. Use `archived: true` for archived history.
Only the exact configured directory is eligible. The filter excludes
worker-tracked threads, so a page can be empty with a continuation cursor.
These entries are read-only. Listing them grants no task or resume rights.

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

Set `required: false` for an optional worker. It appears disconnected when unavailable at startup, and the orchestrator retries its connection in the background.

Health check: `GET /healthz`. MCP endpoint: `POST /mcp` with `Authorization: Bearer <token>`.

## Security Notes

- Secret token files must not be world-accessible or group-writable (`0600` or `0440`).
- Never commit `config.local.json`, `*.token`, or `*.sqlite3`.
- Keep one active process per SQLite database file.

## Related Repositories

| Repository | Active branch | Role |
| --- | --- | --- |
| [wbw1537/personal-agent](https://github.com/wbw1537/personal-agent) | [`codex/homeview-agent`](https://github.com/wbw1537/personal-agent/tree/codex/homeview-agent) | Core Pi SDK agent consuming `worker_*` MCP tools and webhook callbacks ([architecture](https://github.com/wbw1537/personal-agent/blob/codex/homeview-agent/ARCHITECTURE.md)) |
| [wbw1537/worker-orchestrator-mcp](https://github.com/wbw1537/worker-orchestrator-mcp) | [`main`](https://github.com/wbw1537/worker-orchestrator-mcp) | This repository: multi-backend coding worker MCP (`codex`, `agy`, `pi`) |
| [wbw1537/homeview](https://github.com/wbw1537/homeview) | [`codex/homeview-p1`](https://github.com/wbw1537/homeview/tree/codex/homeview-p1) | Vue kiosk and Surface Runtime client |
| [wbw1537/voice-gateway](https://github.com/wbw1537/voice-gateway) | [`main`](https://github.com/wbw1537/voice-gateway) | Stateless STT/TTS speech gateway |
| [wbw1537/knowledge-service](https://github.com/wbw1537/knowledge-service) | [`main`](https://github.com/wbw1537/knowledge-service) | Multi-domain SQLite+FTS5 knowledge graph MCP |
| [wbw1537/astrbot_plugin_personal_agent_bridge](https://github.com/wbw1537/astrbot_plugin_personal_agent_bridge) | [`main`](https://github.com/wbw1537/astrbot_plugin_personal_agent_bridge) | AstrBot IM channel bridge |
| [wbw1537/My_Server](https://github.com/wbw1537/My_Server) *(private)* | [`main`](https://github.com/wbw1537/My_Server) | Homelab deployment ([`codex-orchestrator-mcp`](https://github.com/wbw1537/My_Server/tree/main/services/codex-orchestrator-mcp), [`agy-acp-bridge`](https://github.com/wbw1537/My_Server/tree/main/services/agy-acp-bridge), [`pi-worker`](https://github.com/wbw1537/My_Server/tree/main/services/pi-worker)) and runbooks |

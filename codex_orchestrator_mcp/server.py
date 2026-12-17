"""MCP server (stdio & Streamable HTTP) wrapping Codex Orchestrator."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import logging
from collections.abc import Callable
from typing import Any

import mcp.types as types
from mcp.server.lowlevel import Server
from mcp.server.stdio import stdio_server
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from starlette.responses import JSONResponse
from starlette.types import Receive, Scope, Send

from . import __version__
from .backends import VALID_ACP_MODES, get_backend_adapter
from .config import EnvironmentConfig, ServerConfig
from .service import MAX_WAIT_SECONDS, Actor, Environment, Orchestrator
from .sessions import DEFAULT_SESSION_LIMIT, MAX_QUERY, MAX_SESSION_LIMIT
from .store import Store
from .transport import JsonRpcClient, connect_stdio, connect_websocket
from .webhook import WebhookDispatcher

logger = logging.getLogger(__name__)

SERVER_INSTRUCTIONS = (
    "Orchestrate remote coding/reasoning workers (Codex App Server, Antigravity ACP/AGY, and Pi) "
    "cleanly with clear Mandates (objective, allowed paths, and verification commands).\n"
    "Backend selection policy:\n"
    "- Inspect available environments first with *_environments; each entry declares its backend "
    "('codex', 'agy'/'acp', or 'pi'), workspaces, and execution policy.\n"
    "- Prefer 'codex' environments for precise repository edits, test execution, and tasks that "
    "benefit from auto_review + mid-turn steer.\n"
    "- Prefer 'agy'/'acp' environments for deep planning, multi-file analysis, Gemini/Claude "
    "model routing (via model/execution_mode overrides), or Antigravity-native workflows.\n"
    "- Use 'pi' for DeepSeek coding tasks within a listed Pi workspace. Pi takes no model or "
    "execution_mode overrides and supports cancellation and later resume.\n"
    "Approval review policy:\n"
    "- When a Codex environment runs with approvals_reviewer='auto_review', routine in-sandbox "
    "operations are evaluated automatically; any pending interaction surfaced by *_task was "
    "escalated for the calling Coordinator agent to review.\n"
    "- Independently inspect each pending interaction's exact command, file scope, or permission "
    "request against the approved Mandate and safety boundaries: approve via *_respond only when "
    "bounded, safe, and strictly within scope; deny if unsafe or out of scope; escalate to the "
    "human operator before responding if it expands privileges/sandbox or crosses high-impact "
    "boundaries.\n"
    "Waiting policy:\n"
    "- Avoid tight or frequent polling loops. In HTTP mode with webhook callbacks enabled, "
    "submit long-running tasks with wait_seconds=0 so the call returns taskId immediately and "
    "completion arrives via webhook. Never set wait_seconds close to or above your MCP tool "
    "timeout (keep blocking waits <= 45s when used). If a *_submit call times out on the "
    "client side, inspect *_sessions before resubmitting to avoid duplicate tasks. When a "
    "completion webhook reports finalTextTruncated=true, call *_task(env, task_id) to read "
    "the full stored result. Otherwise use event-driven wait_seconds or the read-only CLI "
    "waiter (`codex-orchestrator-mcp --config <cfg> --wait-task <task_id>`)."
)


async def _connect_environment(env_cfg: EnvironmentConfig) -> JsonRpcClient:
    if env_cfg.transport == "stdio":
        assert env_cfg.command is not None
        client = await connect_stdio(env_cfg.command, cwd=env_cfg.cwd)
    else:
        assert env_cfg.url is not None
        client = await connect_websocket(
            env_cfg.url,
            token_file=env_cfg.token_file,
            private_opt_in=env_cfg.private_ws_opt_in,
        )
    try:
        adapter = get_backend_adapter(env_cfg.backend)
        await adapter.initialize_client(client, env_cfg)
    except BaseException:
        await client.close()
        raise
    return client


class OrchestratorRuntime:
    """Manages SQLite store, Codex App Server connections, recovery, reconnects, and webhooks."""

    def __init__(
        self,
        config: ServerConfig,
        *,
        connector: Callable[[EnvironmentConfig], Any] | None = None,
    ):
        self.config = config
        self._connector = connector or _connect_environment
        self.store: Store | None = None
        self.webhook: WebhookDispatcher | None = None
        self.orchestrator: Orchestrator | None = None
        self._env_configs: dict[str, EnvironmentConfig] = {}
        self._watchers: set[asyncio.Task[Any]] = set()
        self._stopping = False

    async def start(self) -> Orchestrator:
        self._stopping = False
        self.store = Store(self.config.database)
        if self.config.webhook:
            self.webhook = WebhookDispatcher(self.config.webhook)
        environments: dict[str, Environment] = {}
        connected_clients: list[JsonRpcClient] = []
        try:
            for env_cfg in self.config.environments:
                try:
                    client = await self._connect(env_cfg)
                except Exception:
                    if env_cfg.required:
                        raise
                    logger.warning(
                        "Optional worker %s unavailable; scheduling reconnect", env_cfg.name
                    )
                    client = JsonRpcClient.disconnected()
                connected_clients.append(client)
                self._env_configs[env_cfg.name] = env_cfg
                environments[env_cfg.name] = Environment(
                    name=env_cfg.name,
                    client=client,
                    workspaces=dict(env_cfg.workspaces),
                    backend=env_cfg.backend,
                    admins=set(env_cfg.admins),
                    native_history_workspaces=env_cfg.native_history_workspaces,
                    allowlist=set(env_cfg.allowlist),
                    sandbox=env_cfg.sandbox,
                    approval=env_cfg.approval,
                    approvals_reviewer=env_cfg.approvals_reviewer,
                    default_mode=env_cfg.default_mode,
                    default_model=env_cfg.default_model,
                    host_label=env_cfg.host_label,
                    transport_kind=env_cfg.transport,
                )
            on_event = self.webhook.enqueue if self.webhook else None
            self.orchestrator = Orchestrator(self.store, environments, on_event=on_event)
            await self.orchestrator.recover()
            for name in environments:
                watcher = asyncio.create_task(self._watch_environment(name))
                self._watchers.add(watcher)
                watcher.add_done_callback(self._watchers.discard)
            return self.orchestrator
        except BaseException:
            for client in connected_clients:
                await client.close()
            if self.webhook:
                await self.webhook.close()
            if self.store:
                self.store.close()
            raise

    async def _connect(self, cfg: EnvironmentConfig) -> JsonRpcClient:
        if cfg.required:
            return await self._connector(cfg)
        return await asyncio.wait_for(self._connector(cfg), timeout=10)

    async def _watch_environment(self, name: str) -> None:
        backoff = 1.0
        while not self._stopping and self.orchestrator:
            env = self.orchestrator.environments.get(name)
            if env is None:
                return
            await env.client.wait_closed()
            if self._stopping:
                return
            logger.warning("Codex environment %s disconnected; scheduling reconnect", name)
            self.orchestrator.mark_disconnected(name)
            env_cfg = self._env_configs[name]
            while not self._stopping:
                await asyncio.sleep(backoff)
                try:
                    client = await self._connect(env_cfg)
                    await self.orchestrator.replace_client(name, client)
                    await self.orchestrator.recover(name)
                    logger.info("Reconnected Codex environment %s", name)
                    backoff = 1.0
                    break
                except Exception as exc:
                    logger.warning("Reconnect failed for %s: %s", name, exc)
                    backoff = min(backoff * 2.0, 30.0)

    async def stop(self) -> None:
        self._stopping = True
        for watcher in list(self._watchers):
            watcher.cancel()
        if self._watchers:
            await asyncio.gather(*list(self._watchers), return_exceptions=True)
        if self.orchestrator:
            await self.orchestrator.close()
        if self.webhook:
            await self.webhook.close()
        if self.store:
            self.store.close()


def _tool_definitions(
    *, allow_interaction_responses: bool, tool_prefix: str = "codex"
) -> list[types.Tool]:
    p = tool_prefix
    env_prop = {
        "type": "string",
        "minLength": 1,
        "description": "Configured worker environment name.",
    }
    task_prop = {
        "type": "string",
        "minLength": 1,
        "description": f"Owned task UUID returned by {p}_submit.",
    }
    tools = [
        types.Tool(
            name=f"{p}_environments",
            description=(
                "List authorized worker environments (Codex, Antigravity ACP/AGY, and Pi), "
                "connection status, backend type, workspace aliases, and execution policy."
            ),
            inputSchema={
                "type": "object",
                "properties": {},
                "additionalProperties": False,
            },
        ),
        types.Tool(
            name=f"{p}_submit",
            description=(
                "Dispatch a task to a configured worker environment and workspace alias. "
                "Include a clear objective, allowed scope, and verification criteria (Mandate). "
                "Use mode='resume' with an owned thread_id to continue an existing session/thread. "
                "For Codex and ACP/AGY environments, optionally pass model; for ACP/AGY, "
                "optionally pass execution_mode. "
                "Optionally set wait_seconds (0-300) to wait for completion or a pending "
                "interaction, or 0 to return immediately with the task ID."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "env": env_prop,
                    "workspace": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Configured workspace alias on the worker host.",
                    },
                    "text": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 32000,
                        "description": "Task objective, scope constraints, and verification steps.",
                    },
                    "mode": {
                        "type": "string",
                        "enum": ["new", "resume"],
                        "default": "new",
                    },
                    "thread_id": {
                        "type": "string",
                        "description": (
                            "Owned native thread/session ID (required when mode='resume')."
                        ),
                    },
                    "model": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 128,
                        "description": (
                            "Optional backend model ID override (supported on Codex and ACP/AGY)."
                        ),
                    },
                    "execution_mode": {
                        "type": "string",
                        "enum": sorted(VALID_ACP_MODES),
                        "description": (
                            "Optional ACP/AGY execution mode override "
                            "('default', 'accept-edits', 'auto', 'plan')."
                        ),
                    },
                    "request_key": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 128,
                        "description": "Optional idempotency key to prevent duplicate submission.",
                    },
                    "wait_seconds": {
                        "type": "number",
                        "minimum": 0,
                        "maximum": MAX_WAIT_SECONDS,
                        "default": 0,
                        "description": (
                            "Optional seconds to wait for completion or interaction (0-300)."
                        ),
                    },
                },
                "required": ["env", "workspace", "text"],
                "additionalProperties": False,
            },
        ),
        types.Tool(
            name=f"{p}_task",
            description=(
                "Read an owned worker task's status, final output, native evidence "
                "(plan, diff, tokenUsage, commandExecutions, toolCalls), paginated events, and "
                "pending interactions. Optionally wait up to 300 seconds (event-driven, returns "
                "early on completion or pending interaction)."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "env": env_prop,
                    "task_id": task_prop,
                    "wait_seconds": {
                        "type": "number",
                        "minimum": 0,
                        "maximum": MAX_WAIT_SECONDS,
                        "default": 0,
                    },
                    "cursor": {"type": "integer", "minimum": 0, "default": 0},
                    "limit": {
                        "type": "integer",
                        "minimum": 0,
                        "maximum": 50,
                        "default": 20,
                        "description": (
                            "Max events to return (0 omits events for compact final-result reads)."
                        ),
                    },
                    "interaction_offset": {"type": "integer", "minimum": 0, "default": 0},
                },
                "required": ["env", "task_id"],
                "additionalProperties": False,
            },
        ),
        types.Tool(
            name=f"{p}_sessions",
            description=(
                "Find owned threads by prompt or final answer across all tasks. Returns one "
                "row per thread with firstPrompt, latestPrompt, summary (latest reply excerpt) "
                "and latest taskId. Use threadId for resume only after identifying the thread. "
                "Optional native scope lists read-only Codex history by title in a workspace "
                "listed in nativeHistoryWorkspaces. Follow nextCursor even on empty pages."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "env": env_prop,
                    "workspace": {"type": "string", "minLength": 1},
                    "query": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": MAX_QUERY,
                        "description": "Literal substring, e.g. browser or 浏览器.",
                    },
                    "scope": {"type": "string", "enum": ["owned", "native"], "default": "owned"},
                    "archived": {
                        "type": "boolean",
                        "default": False,
                        "description": "Native only. Select archived threads.",
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_SESSION_LIMIT,
                        "default": DEFAULT_SESSION_LIMIT,
                    },
                    "cursor": {"type": "string", "minLength": 1, "maxLength": 2048},
                },
                "required": ["env"],
                "additionalProperties": False,
            },
        ),
        types.Tool(
            name=f"{p}_cancel",
            description="Request cancellation of a queued or active owned worker task.",
            inputSchema={
                "type": "object",
                "properties": {"env": env_prop, "task_id": task_prop},
                "required": ["env", "task_id"],
                "additionalProperties": False,
            },
        ),
        types.Tool(
            name=f"{p}_steer",
            description=(
                "Send steering input to the currently active turn of an owned task "
                "(supported on Codex backends)."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "env": env_prop,
                    "task_id": task_prop,
                    "text": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 16000,
                        "description": "Additional instructions for the active turn.",
                    },
                },
                "required": ["env", "task_id", "text"],
                "additionalProperties": False,
            },
        ),
    ]
    if allow_interaction_responses:
        tools.append(
            types.Tool(
                name=f"{p}_respond",
                description=(
                    "Respond to a pending worker approval, user question, or MCP form interaction "
                    "for an owned task. Review escalated interactions against the Mandate and "
                    "safety boundaries before approving, denying, or escalating to the human."
                ),
                inputSchema={
                    "type": "object",
                    "properties": {
                        "env": env_prop,
                        "task_id": task_prop,
                        "interaction_id": {
                            "type": "string",
                            "minLength": 1,
                            "description": f"Pending interaction UUID from {p}_task.",
                        },
                        "action": {
                            "type": "string",
                            "enum": ["approve", "deny", "answer"],
                        },
                        "decision": {
                            "type": "string",
                            "enum": ["accept", "acceptForSession", "decline", "cancel"],
                            "description": (
                                "Explicit approval decision for command/file/permission approvals."
                            ),
                        },
                        "answers": {
                            "type": "object",
                            "description": "Map of questionId -> answer(s) for requestUserInput.",
                        },
                        "content": {
                            "type": "object",
                            "description": "Form fields for MCP elicitation accept.",
                        },
                    },
                    "required": ["env", "task_id", "interaction_id", "action"],
                    "additionalProperties": False,
                },
            )
        )
    return tools


def build_mcp_server(
    get_orchestrator: Callable[[], Orchestrator],
    actor: Actor,
    *,
    allow_interaction_responses: bool = False,
    tool_prefix: str = "codex",
) -> Server:
    server_name = "worker-orchestrator-mcp" if tool_prefix == "worker" else "codex-orchestrator-mcp"
    server = Server(
        server_name,
        version=__version__,
        instructions=SERVER_INSTRUCTIONS,
    )
    tools = _tool_definitions(
        allow_interaction_responses=allow_interaction_responses,
        tool_prefix=tool_prefix,
    )
    p = tool_prefix

    @server.list_tools()
    async def list_tools() -> list[types.Tool]:
        return tools

    @server.call_tool(validate_input=True)
    async def call_tool(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        orch = get_orchestrator()
        if name == f"{p}_environments":
            return {"environments": orch.list_environments(actor)}

        if name == f"{p}_submit":
            mode = str(arguments.get("mode", "new"))
            thread_id = arguments.get("thread_id") or None
            request_key = arguments.get("request_key") or None
            model = arguments.get("model") or None
            execution_mode = arguments.get("execution_mode") or None
            wait_seconds = float(arguments.get("wait_seconds", 0))
            task = await orch.submit(
                arguments["env"],
                arguments["workspace"],
                arguments["text"],
                actor,
                mode=mode,
                thread_id=thread_id,
                request_key=request_key,
                model=model,
                execution_mode=execution_mode,
            )
            if wait_seconds > 0:
                return await orch.wait_task(
                    arguments["env"],
                    task["id"],
                    actor,
                    wait_seconds=wait_seconds,
                )
            return orch.task_view(arguments["env"], task["id"], actor)

        if name == f"{p}_task":
            return await orch.wait_task(
                arguments["env"],
                arguments["task_id"],
                actor,
                wait_seconds=float(arguments.get("wait_seconds", 0)),
                cursor=int(arguments.get("cursor", 0)),
                limit=int(arguments.get("limit", 20)),
                interaction_offset=int(arguments.get("interaction_offset", 0)),
            )

        if name == f"{p}_sessions":
            return await orch.sessions(
                arguments["env"],
                actor,
                workspace=arguments.get("workspace"),
                query=arguments.get("query", ""),
                scope=arguments.get("scope", "owned"),
                archived=arguments.get("archived", False),
                limit=arguments.get("limit", DEFAULT_SESSION_LIMIT),
                cursor=arguments.get("cursor"),
            )

        if name == f"{p}_cancel":
            await orch.act(arguments["env"], arguments["task_id"], actor, "cancel")
            return orch.task_view(arguments["env"], arguments["task_id"], actor)

        if name == f"{p}_steer":
            task = orch.task_view(arguments["env"], arguments["task_id"], actor)
            if not task.get("turn_id"):
                raise ValueError("task has no active turn to steer")
            await orch.act(
                arguments["env"],
                arguments["task_id"],
                actor,
                "steer",
                {
                    "expectedTurnId": task["turn_id"],
                    "input": [{"type": "text", "text": arguments["text"]}],
                },
            )
            return orch.task_view(arguments["env"], arguments["task_id"], actor)

        if name == f"{p}_respond":
            if not allow_interaction_responses:
                raise PermissionError("interaction responses are disabled by server configuration")
            payload: dict[str, Any] = {"interactionId": arguments["interaction_id"]}
            if "decision" in arguments:
                payload["decision"] = arguments["decision"]
            if "answers" in arguments:
                payload["answers"] = arguments["answers"]
            if "content" in arguments:
                payload["content"] = arguments["content"]
            await orch.act(
                arguments["env"],
                arguments["task_id"],
                actor,
                arguments["action"],
                payload,
            )
            return orch.task_view(arguments["env"], arguments["task_id"], actor)

        raise ValueError(f"unknown tool: {name}")

    return server


def _digest(value: str) -> bytes:
    return hashlib.sha256(value.encode("utf-8")).digest()


class _BearerAuthApp:
    """ASGI wrapper enforcing constant-time Bearer token authentication on /mcp."""

    def __init__(self, inner: Any, token: str | None):
        self._inner = inner
        self._expected_digest = _digest(f"Bearer {token}") if token else None

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._inner(scope, receive, send)
            return
        if self._expected_digest is not None:
            headers = {k.lower(): v for k, v in scope.get("headers", [])}
            auth = headers.get(b"authorization", b"").decode("latin-1")
            if not hmac.compare_digest(_digest(auth), self._expected_digest):
                response = JSONResponse(
                    {"error": "Unauthorized"},
                    status_code=401,
                    headers={"Cache-Control": "no-store"},
                )
                await response(scope, receive, send)
                return

        async def send_no_store(message: Any) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                if not any(k.lower() == b"cache-control" for k, _ in headers):
                    headers.append((b"cache-control", b"no-store"))
                message["headers"] = headers
            await send(message)

        await self._inner(scope, receive, send_no_store)


def create_http_app(
    runtime: OrchestratorRuntime,
    *,
    bearer_token: str | None,
    stateless: bool = False,
    json_response: bool = False,
) -> Any:
    def _get_orch() -> Orchestrator:
        if runtime.orchestrator is None:
            raise RuntimeError("orchestrator runtime is not started")
        return runtime.orchestrator

    mcp_server = build_mcp_server(
        _get_orch,
        runtime.config.default_actor,
        allow_interaction_responses=runtime.config.allow_interaction_responses,
        tool_prefix=runtime.config.tool_prefix,
    )
    session_manager = StreamableHTTPSessionManager(
        app=mcp_server,
        json_response=json_response,
        stateless=stateless,
    )

    async def _handle_mcp(scope: Scope, receive: Receive, send: Send) -> None:
        await session_manager.handle_request(scope, receive, send)

    protected_mcp = _BearerAuthApp(_handle_mcp, bearer_token)

    async def app(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            async with contextlib.AsyncExitStack() as stack:
                started = False
                while True:
                    message = await receive()
                    msg_type = message["type"]
                    if msg_type == "lifespan.startup":
                        try:
                            await runtime.start()
                            await stack.enter_async_context(session_manager.run())
                            started = True
                            await send({"type": "lifespan.startup.complete"})
                        except BaseException as exc:
                            await send({"type": "lifespan.startup.failed", "message": str(exc)})
                            return
                    elif msg_type == "lifespan.shutdown":
                        try:
                            await stack.aclose()
                        finally:
                            if started:
                                await runtime.stop()
                        await send({"type": "lifespan.shutdown.complete"})
                        return
            return

        if scope["type"] != "http":
            return

        path = scope.get("path", "")
        method = scope.get("method", "")
        if path == "/healthz" and method == "GET":
            if runtime.orchestrator is None:
                resp = JSONResponse(
                    {"status": "starting"},
                    status_code=503,
                    headers={"Cache-Control": "no-store"},
                )
            else:
                envs = {
                    name: {
                        "connected": not env.client.is_closed,
                        "backend": env.backend,
                    }
                    for name, env in runtime.orchestrator.environments.items()
                }
                resp = JSONResponse(
                    {"status": "ready", "version": __version__, "environments": envs},
                    headers={"Cache-Control": "no-store"},
                )
            await resp(scope, receive, send)
            return

        if path in {"/mcp", "/mcp/"}:
            await protected_mcp(scope, receive, send)
            return

        resp = JSONResponse(
            {"error": "Not found"},
            status_code=404,
            headers={"Cache-Control": "no-store"},
        )
        await resp(scope, receive, send)

    return app


async def run_stdio_server(runtime: OrchestratorRuntime) -> None:
    await runtime.start()
    try:
        assert runtime.orchestrator is not None
        orch = runtime.orchestrator
        mcp_server = build_mcp_server(
            lambda: orch,
            runtime.config.default_actor,
            allow_interaction_responses=runtime.config.allow_interaction_responses,
            tool_prefix=runtime.config.tool_prefix,
        )
        async with stdio_server() as (read_stream, write_stream):
            await mcp_server.run(
                read_stream,
                write_stream,
                mcp_server.create_initialization_options(),
            )
    finally:
        await runtime.stop()

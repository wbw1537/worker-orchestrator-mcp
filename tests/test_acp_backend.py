"""Tests for ACP/AGY BackendAdapter, config validation, and worker_* multi-backend MCP server."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

from codex_orchestrator_mcp.backends import get_backend_adapter
from codex_orchestrator_mcp.config import EnvironmentConfig, ServerConfig, load_config
from codex_orchestrator_mcp.server import OrchestratorRuntime, _tool_definitions, build_mcp_server
from codex_orchestrator_mcp.service import Actor, Environment, Orchestrator
from codex_orchestrator_mcp.store import Store
from codex_orchestrator_mcp.transport import JsonRpcClient


class FakeAcpServer:
    """In-memory bidirectional JSON-RPC 2.0 fake mirroring Antigravity ACP v1."""

    def __init__(
        self,
        *,
        require_permission: bool = False,
        hold_prompt: bool = False,
        fail_session_resume: bool = False,
    ):
        self.require_permission = require_permission
        self.hold_prompt = hold_prompt
        self.fail_session_resume = fail_session_resume
        self.release_prompt = asyncio.Event()
        self.received_methods: list[tuple[str, dict[str, Any]]] = []
        self.permission_outcomes: list[Any] = []
        self.cancelled_sessions: list[str] = []
        self.modes: dict[str, str] = {}
        self.models: dict[str, str] = {}
        self._session_seq = 0
        self._c2s: asyncio.Queue[bytes] = asyncio.Queue()
        self._s2c: asyncio.Queue[bytes] = asyncio.Queue()
        self._server_req_id = 5000
        self._pending_server_reqs: dict[int, asyncio.Future[Any]] = {}
        self._tasks: set[asyncio.Task[Any]] = set()
        self._loop_task = asyncio.create_task(self._serve())

    def make_client(self) -> JsonRpcClient:
        s2c = self._s2c
        c2s = self._c2s

        class _Reader:
            async def readline(self) -> bytes:
                return await s2c.get()

        class _Writer:
            def write(self, data: bytes) -> None:
                c2s.put_nowait(data)

            async def drain(self) -> None:
                pass

            def close(self) -> None:
                c2s.put_nowait(b"")

        return JsonRpcClient(_Reader(), _Writer())

    async def _send(self, msg: dict[str, Any]) -> None:
        self._s2c.put_nowait(json.dumps({"jsonrpc": "2.0", **msg}).encode() + b"\n")

    async def _server_request(self, method: str, params: dict[str, Any]) -> Any:
        self._server_req_id += 1
        req_id = self._server_req_id
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._pending_server_reqs[req_id] = fut
        await self._send({"id": req_id, "method": method, "params": params})
        return await fut

    async def _serve(self) -> None:
        while True:
            raw = await self._c2s.get()
            if not raw:
                self._s2c.put_nowait(b"")
                return
            msg = json.loads(raw)
            assert msg.get("jsonrpc") == "2.0"
            if "id" in msg and "method" not in msg:
                fut = self._pending_server_reqs.pop(msg["id"], None)
                if fut and not fut.done():
                    if "error" in msg:
                        fut.set_exception(RuntimeError(str(msg["error"])))
                    else:
                        fut.set_result(msg.get("result"))
                continue
            method = msg.get("method")
            params = msg.get("params") or {}
            self.received_methods.append((method, params))
            req_id = msg.get("id")

            if method == "initialize":
                await self._send(
                    {
                        "id": req_id,
                        "result": {
                            "protocolVersion": 1,
                            "agentInfo": {"name": "Fake ACP", "version": "1.0.0"},
                        },
                    }
                )
            elif method == "session/new":
                self._session_seq += 1
                sid = f"acp-sess-{self._session_seq}"
                await self._send({"id": req_id, "result": {"sessionId": sid}})
            elif method == "session/resume":
                if self.fail_session_resume:
                    await self._send(
                        {
                            "id": req_id,
                            "error": {"code": -32601, "message": "resume unsupported"},
                        }
                    )
                else:
                    await self._send({"id": req_id, "result": {"sessionId": params["sessionId"]}})
            elif method == "session/load":
                await self._send({"id": req_id, "result": {"sessionId": params["sessionId"]}})
            elif method == "session/set_mode":
                self.modes[params["sessionId"]] = params["modeId"]
                await self._send({"id": req_id, "result": {}})
            elif method == "session/set_model":
                self.models[params["sessionId"]] = params["modelId"]
                await self._send({"id": req_id, "result": {}})
            elif method == "session/cancel":
                self.cancelled_sessions.append(params["sessionId"])
                self.release_prompt.set()
            elif method == "session/prompt":
                task = asyncio.create_task(self._handle_prompt(req_id, params))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
            else:
                if req_id is not None:
                    await self._send(
                        {"id": req_id, "error": {"code": -32601, "message": f"unknown {method}"}}
                    )

    async def _handle_prompt(self, req_id: Any, params: dict[str, Any]) -> None:
        sid = params["sessionId"]
        prompt_text = params["prompt"][0]["text"]
        await self._send(
            {
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "plan",
                        "entries": [
                            {"content": "Inspect workspace", "status": "completed"},
                            {"content": "Report result", "status": "in_progress"},
                        ],
                    },
                },
            }
        )
        await self._send(
            {
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "tc-1",
                        "title": "Read file",
                        "kind": "read",
                        "status": "in_progress",
                        "rawInput": {"path": "README.md"},
                    },
                },
            }
        )
        await self._send(
            {
                "method": "session/update",
                "params": {
                    "sessionId": sid,
                    "update": {
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "tc-1",
                        "status": "completed",
                        "rawOutput": {"ok": True},
                    },
                },
            }
        )
        if self.require_permission:
            outcome = await self._server_request(
                "session/request_permission",
                {
                    "sessionId": sid,
                    "toolCall": {"toolCallId": "tc-2", "title": "Run pytest", "kind": "execute"},
                    "options": [
                        {"optionId": "opt-allow-once", "name": "Allow once", "kind": "allow_once"},
                        {
                            "optionId": "opt-allow-always",
                            "name": "Always allow",
                            "kind": "allow_always",
                        },
                        {
                            "optionId": "opt-reject-once",
                            "name": "Reject once",
                            "kind": "reject_once",
                        },
                    ],
                },
            )
            self.permission_outcomes.append(outcome)
        if self.hold_prompt:
            await self.release_prompt.wait()
            if sid in self.cancelled_sessions:
                await self._send({"id": req_id, "result": {"stopReason": "cancelled"}})
                return
        for chunk in ("AGY ", f"processed: {prompt_text}"):
            await self._send(
                {
                    "method": "session/update",
                    "params": {
                        "sessionId": sid,
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": {"type": "text", "text": chunk},
                        },
                    },
                }
            )
        await self._send({"id": req_id, "result": {"stopReason": "end_turn"}})

    async def close(self) -> None:
        self._c2s.put_nowait(b"")
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(self._loop_task, *self._tasks, return_exceptions=True)


def test_config_loads_agy_backend_and_worker_prefix(tmp_path: Path) -> None:
    cfg_path = tmp_path / "config.json"
    cfg_path.write_text(
        json.dumps(
            {
                "database": str(tmp_path / "tasks.sqlite3"),
                "tool_prefix": "worker",
                "environments": [
                    {
                        "name": "dev-codex",
                        "backend": "codex",
                        "transport": "websocket",
                        "url": "ws://127.0.0.1:14550",
                        "workspaces": {"app": "/tmp/app"},
                    },
                    {
                        "name": "dev-agy",
                        "backend": "agy",
                        "transport": "websocket",
                        "url": "ws://127.0.0.1:14551",
                        "default_mode": "auto",
                        "default_model": "gemini-3.8-flash-low",
                        "workspaces": {"app": "/tmp/app"},
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    cfg = load_config(cfg_path)
    assert cfg.tool_prefix == "worker"
    assert cfg.environments[0].backend == "codex"
    assert cfg.environments[1].backend == "agy"
    assert cfg.environments[1].default_mode == "auto"
    assert cfg.environments[1].default_model == "gemini-3.8-flash-low"


def test_config_rejects_invalid_backend_mode_and_prefix(tmp_path: Path) -> None:
    base = {
        "database": str(tmp_path / "tasks.sqlite3"),
        "environments": [
            {
                "name": "e1",
                "backend": "unknown",
                "transport": "websocket",
                "url": "ws://127.0.0.1:14551",
                "workspaces": {"app": "/tmp/app"},
            }
        ],
    }
    p = tmp_path / "bad.json"
    p.write_text(json.dumps(base), encoding="utf-8")
    with pytest.raises(ValueError, match="unsupported backend"):
        load_config(p)

    base["environments"][0]["backend"] = "agy"
    base["environments"][0]["default_mode"] = "yolo"
    p.write_text(json.dumps(base), encoding="utf-8")
    with pytest.raises(ValueError, match="unsupported default_mode"):
        load_config(p)

    base["environments"][0]["default_mode"] = "auto"
    base["tool_prefix"] = "invalid"
    p.write_text(json.dumps(base), encoding="utf-8")
    with pytest.raises(ValueError, match="unsupported tool_prefix"):
        load_config(p)


async def test_acp_lifecycle_streaming_evidence_resume_and_webhook() -> None:
    fake = FakeAcpServer()
    client = fake.make_client()
    env_cfg = EnvironmentConfig(
        name="dev-agy",
        backend="agy",
        transport="websocket",
        url="ws://127.0.0.1:14551",
        workspaces={"repo": "/tmp/repo"},
        default_mode="auto",
        default_model="gemini-3.8-flash-low",
    )
    await get_backend_adapter("agy").initialize_client(client, env_cfg)

    events: list[dict[str, Any]] = []
    actor = Actor("mcp", "default", "op", "c1", role="admin")
    store = Store(":memory:")
    env = Environment(
        name="dev-agy",
        backend="agy",
        client=client,
        workspaces={"repo": "/tmp/repo"},
        admins={actor.key},
        default_mode="auto",
        default_model="gemini-3.8-flash-low",
    )
    orch = Orchestrator(store, {"dev-agy": env}, on_event=events.append)
    try:
        envs = orch.list_environments(actor)
        assert envs[0]["backend"] == "agy"
        assert envs[0]["execution"]["protocol"] == "acp-v1"
        assert envs[0]["execution"]["defaultMode"] == "auto"

        task = await orch.submit(
            "dev-agy",
            "repo",
            "hello world",
            actor,
            model="gemini-4-carbon-medium",
            execution_mode="plan",
        )
        view = await orch.wait_task("dev-agy", task["id"], actor, wait_seconds=5)
        assert view["status"] == "completed"
        assert view["result"]["finalText"] == "AGY processed: hello world"
        assert view["result"]["turn"]["stopReason"] == "end_turn"
        sid = view["thread_id"]
        assert fake.modes[sid] == "plan"
        assert fake.models[sid] == "gemini-4-carbon-medium"

        # Structured plan + toolCalls evidence present without flooding SQLite with text chunks.
        evidence = view["nativeEvidence"]
        assert len(evidence["plan"]["entries"]) == 2
        assert evidence["toolCalls"][0]["id"] == "tc-1"
        assert evidence["toolCalls"][0]["status"] == "completed"
        stored_methods = [
            json.loads(r["payload"])["params"]["update"]["sessionUpdate"]
            for r in store.db.execute("SELECT payload FROM events WHERE task_id=?", (task["id"],))
        ]
        assert "agent_message_chunk" not in stored_methods

        # Webhook emitted with source="agy".
        assert any(
            e["source"] == "agy"
            and e["kind"] == "ticket.completed"
            and e["payload"]["backend"] == "agy"
            for e in events
        )

        # Resume with session/load fallback when session/resume errors.
        fake.fail_session_resume = True
        resumed = await orch.submit(
            "dev-agy",
            "repo",
            "follow up",
            actor,
            mode="resume",
            thread_id=sid,
        )
        resumed_view = await orch.wait_task("dev-agy", resumed["id"], actor, wait_seconds=5)
        assert resumed_view["status"] == "completed"
        assert resumed_view["thread_id"] == sid
        assert resumed_view["result"]["finalText"] == "AGY processed: follow up"
        methods = [m for m, _ in fake.received_methods]
        assert "session/resume" in methods
        assert "session/load" in methods
    finally:
        await orch.close()
        await fake.close()
        store.close()


async def test_acp_permission_cancel_steer_and_recovery() -> None:
    fake = FakeAcpServer(require_permission=True)
    client = fake.make_client()
    events: list[dict[str, Any]] = []
    actor = Actor("mcp", "default", "op", "c1", role="admin")
    store = Store(":memory:")
    env = Environment(
        name="dev-agy",
        backend="agy",
        client=client,
        workspaces={"repo": "/tmp/repo"},
        admins={actor.key},
    )
    orch = Orchestrator(store, {"dev-agy": env}, on_event=events.append)
    try:
        task = await orch.submit("dev-agy", "repo", "need approval", actor)
        view = await orch.wait_task("dev-agy", task["id"], actor, wait_seconds=5)
        assert len(view["interactions"]) == 1
        interaction = view["interactions"][0]
        assert interaction["method"] == "session/request_permission"
        assert interaction["availableDecisions"] == [
            "accept",
            "acceptForSession",
            "decline",
            "cancel",
        ]
        assert any(
            e["source"] == "agy" and e["kind"] == "ticket.interaction_required" for e in events
        )

        # Steer is explicitly unsupported on ACP.
        with pytest.raises(ValueError, match="does not support mid-turn steer"):
            await orch.act(
                "dev-agy",
                task["id"],
                actor,
                "steer",
                {"expectedTurnId": view["turn_id"], "input": [{"type": "text", "text": "hi"}]},
            )

        await orch.act(
            "dev-agy",
            task["id"],
            actor,
            "approve",
            {"interactionId": interaction["id"], "decision": "accept"},
        )
        done = await orch.wait_task("dev-agy", task["id"], actor, wait_seconds=5)
        assert done["status"] == "completed"
        assert fake.permission_outcomes == [
            {"outcome": {"outcome": "selected", "optionId": "opt-allow-once"}}
        ]

        # Test cancel on held prompt.
        fake.require_permission = False
        fake.hold_prompt = True
        held = await orch.submit("dev-agy", "repo", "long task", actor)
        for _ in range(40):
            cur = store.task(held["id"])
            if cur and cur["thread_id"]:
                break
            await asyncio.sleep(0.02)
        await orch.act("dev-agy", held["id"], actor, "cancel")
        cancelled = await orch.wait_task("dev-agy", held["id"], actor, wait_seconds=5)
        assert cancelled["status"] == "interrupted"

        # Test recover() marks active ACP task interrupted and releases workspace lock.
        orphan = store.create_task(
            env="dev-agy",
            actor=actor.key,
            platform=actor.platform,
            umo=actor.umo,
            cid=actor.conversation_id,
            workspace="repo",
            text="interrupted by restart",
            request_key=None,
        )
        store.update(
            orphan["id"],
            thread_id="acp-sess-old",
            turn_id="turn-old",
            status="reconnecting",
        )
        await orch.recover("dev-agy")
        recovered = store.task(orphan["id"])
        assert recovered is not None
        assert recovered["status"] == "interrupted"
    finally:
        await orch.close()
        await fake.close()
        store.close()


def test_worker_tool_prefix_exposes_worker_tools() -> None:
    tools = _tool_definitions(allow_interaction_responses=True, tool_prefix="worker")
    names = [t.name for t in tools]
    assert names == [
        "worker_environments",
        "worker_submit",
        "worker_task",
        "worker_sessions",
        "worker_cancel",
        "worker_steer",
        "worker_respond",
    ]
    submit_props = tools[1].inputSchema["properties"]
    assert "model" in submit_props
    assert "execution_mode" in submit_props

    server = build_mcp_server(
        lambda: None,  # type: ignore[arg-type,return-value]
        Actor("mcp", "default", "op", "c1", role="admin"),
        allow_interaction_responses=True,
        tool_prefix="worker",
    )
    assert server.name == "worker-orchestrator-mcp"


async def test_pi_reconnect_tasks_and_resume_without_mode_rpcs() -> None:
    fake = FakeAcpServer()
    actor = Actor("mcp", "default", "owner", "conversation", role="admin")
    pi = EnvironmentConfig(
        name="pi-worker",
        backend="pi",
        transport="websocket",
        workspaces={"sandbox": "/workspace"},
        default_model="deepseek/deepseek-flash",
        admins=(actor.key,),
        required=False,
    )
    existing = EnvironmentConfig("existing", "websocket", {"sandbox": "/workspace"})
    available = False
    existing_client = FakeAcpServer()

    async def connect(cfg: EnvironmentConfig) -> JsonRpcClient:
        if cfg is existing:
            return existing_client.make_client()
        if not available:
            raise OSError("Pi offline")
        return fake.make_client()

    runtime = OrchestratorRuntime(ServerConfig(":memory:", (existing, pi)), connector=connect)
    try:
        orch = await runtime.start()
        assert not orch.environments["existing"].client.is_closed
        assert orch.environments[pi.name].client.is_closed
        with pytest.raises(ValueError, match="disconnected"):
            await orch.submit(pi.name, "sandbox", "offline", actor)
        available = True
        async with asyncio.timeout(4):
            while orch.environments[pi.name].client.is_closed:
                await asyncio.sleep(0.05)
        status = orch.list_environments(actor)[1]["execution"]
        assert status["availableModes"] == []
        assert status["defaultModel"] == "deepseek/deepseek-flash"
        assert status["modelOverride"] is False
        with pytest.raises(ValueError, match="mode overrides"):
            await orch.submit(pi.name, "sandbox", "wrong mode", actor, execution_mode="plan")

        events = []
        orch._on_event = events.append
        task = await orch.submit(pi.name, "sandbox", "first", actor)
        result = await orch.wait_task(pi.name, task["id"], actor, wait_seconds=5)
        assert result["status"] == "completed"
        resumed = await orch.submit(
            pi.name, "sandbox", "second", actor, mode="resume", thread_id=result["thread_id"]
        )
        final = await orch.wait_task(pi.name, resumed["id"], actor, wait_seconds=5)
        assert final["status"] == "completed"
        assert final["thread_id"] == result["thread_id"]
        methods = [method for method, _ in fake.received_methods]
        assert methods.count("session/close") == 2
        assert not {"session/set_mode", "session/set_model"}.intersection(methods)
        assert [e["source"] for e in events if e["kind"] == "ticket.completed"] == ["pi", "pi"]
    finally:
        await runtime.stop()
        await fake.close()
        await existing_client.close()


async def test_acp_skips_persisting_agent_thought_chunks(tmp_path: Path) -> None:
    fake = FakeAcpServer()
    client = fake.make_client()
    adapter = get_backend_adapter("pi")
    await adapter.initialize_client(client, EnvironmentConfig("pi", "websocket", {"sandbox": "/w"}))
    actor = Actor("mcp", "default", "owner", "c1", role="admin")
    store = Store(str(tmp_path / "tasks.sqlite3"))
    env = Environment(
        name="pi",
        client=client,
        workspaces={"sandbox": "/w"},
        backend="pi",
        admins={actor.key},
    )
    orch = Orchestrator(store, {"pi": env})
    try:
        task = await orch.submit("pi", "sandbox", "think lots", actor)
        result = await orch.wait_task("pi", task["id"], actor, wait_seconds=5)
        assert result["status"] == "completed"
        before_count = store.db.execute(
            "SELECT count(*) FROM events WHERE task_id=?", (task["id"],)
        ).fetchone()[0]
        orch._listeners[("pi", result["thread_id"])] = task["id"]
        for tok in ("The", " user", " asked", " a", " question"):
            await adapter.handle_notification(
                orch,
                env,
                "session/update",
                {
                    "sessionId": result["thread_id"],
                    "update": {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": {"type": "text", "text": tok},
                    },
                },
            )
        await adapter.handle_notification(
            orch,
            env,
            "session/update",
            {
                "sessionId": result["thread_id"],
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "call-pending-stream",
                    "status": "pending",
                    "rawInput": {"content": "x" * 2048},
                },
            },
        )
        after_count = store.db.execute(
            "SELECT count(*) FROM events WHERE task_id=?", (task["id"],)
        ).fetchone()[0]
        assert after_count == before_count
    finally:
        await orch.close()
        store.close()
        await fake.close()

"""Core orchestrator lifecycle tests with an in-memory fake Codex App Server."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from codex_orchestrator_mcp.service import Actor, Environment, Orchestrator
from codex_orchestrator_mcp.store import Store
from codex_orchestrator_mcp.transport import JsonRpcClient


class FakeCodexAppServer:
    """In-memory bidirectional JSON-RPC fake mirroring Codex App Server."""

    def __init__(
        self,
        *,
        cwd: str,
        approvals_reviewer: str = "user",
        require_approval: bool = False,
        hold_turn: bool = False,
    ):
        self.cwd = cwd
        self.approvals_reviewer = approvals_reviewer
        self.require_approval = require_approval
        self.hold_turn = hold_turn
        self.release_turn = asyncio.Event()
        self.steered_inputs: list[Any] = []
        self.approval_decisions: list[Any] = []
        self.thread_start_params: list[dict[str, Any]] = []
        self.turn_start_params: list[dict[str, Any]] = []
        self.threads: dict[str, list[dict[str, Any]]] = {}
        self.unsubscribed: list[str] = []
        self.thread_methods: list[str] = []
        self._thread_seq = 0
        self._turn_seq = 0
        self._c2s: asyncio.Queue[bytes] = asyncio.Queue()
        self._s2c: asyncio.Queue[bytes] = asyncio.Queue()
        self._server_req_id = 1000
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
        self._s2c.put_nowait(json.dumps(msg).encode() + b"\n")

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
            req_id = msg.get("id")
            if req_id is None:
                continue
            try:
                result = await self._handle(method, params)
                await self._send({"id": req_id, "result": result})
            except Exception as exc:
                await self._send({"id": req_id, "error": {"code": -32000, "message": str(exc)}})

    async def _handle(self, method: str, params: dict[str, Any]) -> Any:
        if method == "initialize":
            return {"serverInfo": {"name": "fake-codex", "version": "0.169.1"}}
        if method.startswith("thread/"):
            self.thread_methods.append(method)
        if method == "thread/start":
            self.thread_start_params.append(dict(params))
            self._thread_seq += 1
            tid = f"thread-{self._thread_seq}"
            self.threads[tid] = []
            return {
                "thread": {"id": tid, "status": {"type": "idle"}},
                "cwd": self.cwd,
                "approvalPolicy": params.get("approvalPolicy", "on-request"),
                "approvalsReviewer": self.approvals_reviewer,
                "sandbox": {"type": "workspaceWrite", "writableRoots": [], "networkAccess": False},
            }
        if method == "thread/resume":
            tid = params["threadId"]
            return {
                "thread": {"id": tid, "status": {"type": "idle"}},
                "cwd": self.cwd,
                "approvalPolicy": params.get("approvalPolicy", "on-request"),
                "approvalsReviewer": self.approvals_reviewer,
                "sandbox": {"type": "workspaceWrite", "writableRoots": [], "networkAccess": False},
            }
        if method == "thread/unsubscribe":
            self.unsubscribed.append(params["threadId"])
            return {"status": "unsubscribed"}
        if method == "thread/turns/list":
            return {"data": self.threads[params["threadId"]]}
        if method == "thread/items/list":
            return {"data": []}
        if method == "turn/start":
            self.turn_start_params.append(dict(params))
            self._turn_seq += 1
            tid = params["threadId"]
            turn_id = f"turn-{self._turn_seq}"
            text = params["input"][0]["text"]
            self.threads.setdefault(tid, []).append({"id": turn_id, "status": "running"})
            task = asyncio.create_task(self._run_turn(tid, turn_id, text))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
            return {"turn": {"id": turn_id, "status": "running"}}
        if method == "turn/steer":
            self.steered_inputs.append(params["input"])
            return {"ok": True}
        if method == "turn/interrupt":
            tid, turn_id = params["threadId"], params["turnId"]
            await self._send(
                {
                    "method": "turn/completed",
                    "params": {
                        "threadId": tid,
                        "turn": {"id": turn_id, "status": "interrupted", "items": []},
                    },
                }
            )
            self.release_turn.set()
            return {"ok": True}
        raise ValueError(f"unexpected method: {method}")

    async def _run_turn(self, tid: str, turn_id: str, text: str) -> None:
        await asyncio.sleep(0.01)
        if self.require_approval:
            decision = await self._server_request(
                "item/commandExecution/requestApproval",
                {
                    "threadId": tid,
                    "turnId": turn_id,
                    "command": "pytest -q",
                    "availableDecisions": ["accept", "decline", "cancel"],
                },
            )
            self.approval_decisions.append(decision)
            if decision.get("decision") != "accept":
                await self._send(
                    {
                        "method": "turn/completed",
                        "params": {
                            "threadId": tid,
                            "turn": {
                                "id": turn_id,
                                "status": "interrupted",
                                "items": [],
                            },
                        },
                    }
                )
                return
        if self.hold_turn:
            await self.release_turn.wait()
            return
        await self._send(
            {
                "method": "item/completed",
                "params": {
                    "threadId": tid,
                    "turnId": turn_id,
                    "item": {
                        "id": "cmd-1",
                        "type": "commandExecution",
                        "status": "completed",
                        "command": "echo ok",
                        "exitCode": 0,
                        "durationMs": 12,
                        "aggregatedOutput": "ok\n",
                    },
                },
            }
        )
        await self._send(
            {
                "method": "turn/completed",
                "params": {
                    "threadId": tid,
                    "turn": {
                        "id": turn_id,
                        "status": "completed",
                        "items": [
                            {
                                "type": "agentMessage",
                                "phase": "final_answer",
                                "text": f"done: {text}",
                            }
                        ],
                    },
                },
            }
        )

    async def close(self) -> None:
        self.release_turn.set()
        for t in list(self._tasks):
            t.cancel()
        self._c2s.put_nowait(b"")
        await asyncio.gather(self._loop_task, *self._tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_submit_resume_auto_review_and_events(tmp_path) -> None:
    workspace = str(tmp_path)
    fake = FakeCodexAppServer(cwd=workspace, approvals_reviewer="guardian_subagent")
    client = fake.make_client()
    await client.initialize(experimental_api=True)
    actor = Actor("mcp", "default", "owner", "default", role="admin")
    emitted: list[dict[str, Any]] = []
    store = Store(str(tmp_path / "tasks.sqlite3"))
    env = Environment(
        name="codex-host",
        client=client,
        workspaces={"sandbox": workspace},
        admins={actor.key},
        approvals_reviewer="auto_review",
    )
    orch = Orchestrator(store, {"codex-host": env}, on_event=emitted.append)

    try:
        t1 = await orch.submit("codex-host", "sandbox", "step 1", actor, request_key="req-1")
        # Idempotent duplicate returns same task.
        t1_dup = await orch.submit("codex-host", "sandbox", "step 1", actor, request_key="req-1")
        assert t1_dup["id"] == t1["id"]

        view1 = await orch.wait_task("codex-host", t1["id"], actor, wait_seconds=5)
        assert view1["status"] == "completed"
        assert view1["result"]["finalText"] == "done: step 1"
        assert view1["nativeEvidence"]["commandExecutions"][0]["observed"]["exitCode"] == 0

        # Resume on same thread.
        t2 = await orch.submit(
            "codex-host",
            "sandbox",
            "step 2",
            actor,
            mode="resume",
            thread_id=view1["thread_id"],
        )
        view2 = await orch.wait_task("codex-host", t2["id"], actor, wait_seconds=5)
        assert view2["status"] == "completed"
        assert view2["thread_id"] == view1["thread_id"]
        assert view2["result"]["finalText"] == "done: step 2"
        page = await orch.sessions("codex-host", actor, query="step 1")
        [thread] = page["sessions"]
        assert thread["taskId"] == t2["id"]
        assert thread["taskCount"] == 2
        assert thread["title"] == thread["firstPrompt"] == "step 1"
        assert thread["latestPrompt"] == "step 2"
        assert thread["summary"] == "done: step 2"
        assert thread["match"]["taskId"] == t1["id"]
        assert [e["kind"] for e in emitted] == ["ticket.completed", "ticket.completed"]
        await asyncio.gather(*orch._tasks)
        assert fake.unsubscribed == [view1["thread_id"], view2["thread_id"]]
        assert fake.thread_methods == [
            "thread/start", "thread/unsubscribe", "thread/resume", "thread/unsubscribe"
        ]
        assert not orch._listeners
    finally:
        await orch.close()
        store.close()
        await fake.close()


@pytest.mark.asyncio
async def test_approval_interaction_and_events(tmp_path) -> None:
    workspace = str(tmp_path)
    fake = FakeCodexAppServer(cwd=workspace, approvals_reviewer="user", require_approval=True)
    client = fake.make_client()
    await client.initialize()
    actor = Actor("mcp", "default", "owner", "default", role="admin")
    emitted: list[dict[str, Any]] = []
    store = Store(str(tmp_path / "tasks.sqlite3"))
    env = Environment(
        name="codex-host",
        client=client,
        workspaces={"sandbox": workspace},
        admins={actor.key},
        approvals_reviewer="user",
    )
    orch = Orchestrator(store, {"codex-host": env}, on_event=emitted.append)

    try:
        task = await orch.submit("codex-host", "sandbox", "run tests", actor)
        waiting = await orch.wait_task("codex-host", task["id"], actor, wait_seconds=5)
        assert len(waiting["interactions"]) == 1
        interaction_id = waiting["interactions"][0]["id"]
        assert emitted[0]["kind"] == "ticket.interaction_required"

        await orch.act(
            "codex-host",
            task["id"],
            actor,
            "approve",
            {"interactionId": interaction_id, "decision": "accept"},
        )
        done = await orch.wait_task("codex-host", task["id"], actor, wait_seconds=5)
        assert done["status"] == "completed"
        assert fake.approval_decisions == [{"decision": "accept"}]
        assert [e["kind"] for e in emitted] == ["ticket.interaction_required", "ticket.completed"]
    finally:
        await orch.close()
        store.close()
        await fake.close()


@pytest.mark.asyncio
async def test_steer_and_cancel_active_turn(tmp_path) -> None:
    workspace = str(tmp_path)
    fake = FakeCodexAppServer(cwd=workspace, hold_turn=True)
    client = fake.make_client()
    await client.initialize()
    actor = Actor("mcp", "default", "owner", "default", role="admin")
    store = Store(str(tmp_path / "tasks.sqlite3"))
    env = Environment(
        name="codex-host",
        client=client,
        workspaces={"sandbox": workspace},
        admins={actor.key},
    )
    orch = Orchestrator(store, {"codex-host": env})

    try:
        task = await orch.submit("codex-host", "sandbox", "long work", actor)
        for _ in range(50):
            view = orch.task_view("codex-host", task["id"], actor)
            if view["turn_id"]:
                break
            await asyncio.sleep(0.01)
        assert view["turn_id"]
        assert not fake.unsubscribed

        await orch.act(
            "codex-host",
            task["id"],
            actor,
            "steer",
            {
                "expectedTurnId": view["turn_id"],
                "input": [{"type": "text", "text": "focus on tests"}],
            },
        )
        assert fake.steered_inputs == [[{"type": "text", "text": "focus on tests"}]]

        await orch.act("codex-host", task["id"], actor, "cancel")
        done = await orch.wait_task("codex-host", task["id"], actor, wait_seconds=5)
        assert done["status"] == "interrupted"
        await asyncio.gather(*orch._tasks)
        assert fake.unsubscribed == [view["thread_id"]]
    finally:
        await orch.close()
        store.close()
        await fake.close()


@pytest.mark.asyncio
async def test_webhook_payload_bounds_long_final_text_and_interaction(tmp_path) -> None:
    workspace = str(tmp_path)
    fake = FakeCodexAppServer(cwd=workspace, hold_turn=True)
    client = fake.make_client()
    await client.initialize()
    actor = Actor("mcp", "default", "owner", "default", role="admin")
    store = Store(str(tmp_path / "tasks.sqlite3"))
    emitted: list[dict[str, Any]] = []
    env = Environment(
        name="codex-host",
        client=client,
        workspaces={"sandbox": workspace},
        admins={actor.key},
    )
    orch = Orchestrator(store, {"codex-host": env}, on_event=emitted.append)

    try:
        task = await orch.submit("codex-host", "sandbox", "generate long report", actor)
        long_text = ("中文测试报告行：结果详情与证据汇总。\n" * 500) + ("x" * 2000)
        orch._finish(task["id"], {"id": "turn-long", "status": "completed", "finalText": long_text})
        assert len(emitted) == 1
        payload = emitted[0]["payload"]
        assert payload["finalTextTruncated"] is True
        assert payload["finalTextBytes"] == len(long_text.encode("utf-8"))
        assert len(payload["finalText"].encode("utf-8")) <= 1200
        assert len(json.dumps(payload, ensure_ascii=False).encode("utf-8")) <= 4096
        assert len(json.dumps(payload, ensure_ascii=True).encode("utf-8")) <= 4096

        stored = orch.task_view("codex-host", task["id"], actor)
        assert stored["result"]["finalTextTruncated"] is True
        assert len(stored["result"]["finalText"].encode("utf-8")) <= 8000
        assert len(stored["result"]["finalText"].encode("utf-8")) > 4000

        # Also verify oversized interaction webhook payloads stay bounded.
        orch._emit_event(
            {
                "source": "codex",
                "kind": "ticket.interaction_required",
                "principal": actor.key,
                "dedupeKey": "codex:t:interaction:1",
                "timestamp": 1.0,
                "payload": {
                    "env": "codex-host",
                    "taskId": task["id"],
                    "params": {"command": "echo " + ("A" * 12000)},
                },
            }
        )
        assert len(json.dumps(emitted[1]["payload"], ensure_ascii=True).encode("utf-8")) <= 4096
    finally:
        await orch.close()
        store.close()
        await fake.close()


@pytest.mark.asyncio
async def test_codex_forwards_model_override_and_compact_task_view_limit_zero(tmp_path) -> None:
    workspace = str(tmp_path)
    fake = FakeCodexAppServer(cwd=workspace)
    client = fake.make_client()
    await client.initialize()
    actor = Actor("mcp", "default", "owner", "default", role="admin")
    store = Store(str(tmp_path / "tasks.sqlite3"))
    env = Environment(
        name="codex-host",
        client=client,
        workspaces={"sandbox": workspace},
        admins={actor.key},
        default_model="gpt-6.2-sol",
    )
    orch = Orchestrator(store, {"codex-host": env})

    try:
        envs = orch.list_environments(actor)
        assert envs[0]["execution"]["modelOverride"] is True
        assert envs[0]["execution"]["defaultModel"] == "gpt-6.2-sol"

        t1 = await orch.submit(
            "codex-host", "sandbox", "override model", actor, model="gpt-6-luna"
        )
        v1 = await orch.wait_task("codex-host", t1["id"], actor, wait_seconds=5, limit=0)
        assert v1["status"] == "completed"
        assert fake.thread_start_params[0].get("model") == "gpt-6-luna"
        assert fake.turn_start_params[0].get("model") == "gpt-6-luna"
        assert v1["events"]["items"] == []
        assert v1["events"]["hasMore"] is True
        assert v1["result"]["finalText"]

        t2 = await orch.submit(
            "codex-host",
            "sandbox",
            "resume with default",
            actor,
            mode="resume",
            thread_id=v1["thread_id"],
        )
        v2 = await orch.wait_task("codex-host", t2["id"], actor, wait_seconds=5)
        assert v2["status"] == "completed"
        assert fake.turn_start_params[1].get("model") == "gpt-6.2-sol"
    finally:
        await orch.close()
        store.close()
        await fake.close()


@pytest.mark.parametrize("status", ["failed", "running"])
async def test_recovered_codex_unsubscribes_only_on_terminal_turn(tmp_path, status) -> None:
    fake = FakeCodexAppServer(cwd=str(tmp_path))
    actor = Actor("mcp", "default", "owner", "default", role="admin")
    store = Store(":memory:")
    env = Environment("host", fake.make_client(), {"ws": str(tmp_path)}, admins={actor.key})
    orch = Orchestrator(store, {"host": env})
    task = store.create_task(
        env="host",
        actor=actor.key,
        platform=actor.platform,
        umo=actor.umo,
        cid=actor.conversation_id,
        workspace="ws",
        text="recover",
        request_key=None,
    )
    store.update(task["id"], thread_id="t", turn_id="u", status="reconnecting")
    fake.threads["t"] = [{"id": "u", "status": status}]
    try:
        await orch.recover()
        if status == "running":
            assert not fake.unsubscribed
            await fake._send(
                {
                    "method": "turn/completed",
                    "params": {"threadId": "t", "turn": {"id": "u", "status": "failed"}},
                }
            )
        await asyncio.wait_for(asyncio.gather(*orch._tasks), timeout=1)
        assert store.task(task["id"])["status"] == "failed"
        assert fake.unsubscribed == ["t"]
        assert not orch._listeners
    finally:
        await orch.close()
        store.close()
        await fake.close()


@pytest.mark.parametrize("scenario", ["completed", "unknown", "policy_mismatch"])
async def test_codex_cleanup_preserves_task_outcome(tmp_path, scenario) -> None:
    fake = FakeCodexAppServer(cwd="wrong" if scenario == "policy_mismatch" else str(tmp_path))
    actor = Actor("mcp", "default", "owner", "default", role="admin")
    store = Store(":memory:")
    env = Environment("host", fake.make_client(), {"ws": str(tmp_path)}, admins={actor.key})
    orch = Orchestrator(store, {"host": env})
    handle = fake._handle

    async def respond(method, params):
        if method == "turn/start":
            if scenario == "unknown":
                raise RuntimeError("lost response")
            return {"turn": {"id": "u", "status": "completed"}}
        if method == "thread/unsubscribe":
            fake.unsubscribed.append(params["threadId"])
            raise RuntimeError("unsupported")
        return await handle(method, params)

    fake._handle = respond
    try:
        task = await orch.submit("host", "ws", "work", actor)
        await asyncio.wait_for(asyncio.gather(*orch._tasks), timeout=1)
        current = store.task(task["id"])
        if scenario == "unknown":
            assert current["status"] == "submission_unknown"
            assert not fake.unsubscribed
        elif scenario == "policy_mismatch":
            assert current["status"] == "failed"
            assert fake.unsubscribed == ["thread-1"]
        else:
            assert current["status"] == "completed"
            assert fake.unsubscribed == [current["thread_id"]]
            assert not orch._listeners
    finally:
        await orch.close()
        store.close()
        await fake.close()

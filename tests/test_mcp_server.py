"""End-to-end MCP tests over Streamable HTTP (with Bearer auth & webhook callback)."""

from __future__ import annotations

import asyncio
import json
import socket
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn
from aiohttp import web
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.client.streamable_http import streamable_http_client

from codex_orchestrator_mcp.config import EnvironmentConfig, ServerConfig
from codex_orchestrator_mcp.server import OrchestratorRuntime, create_http_app
from codex_orchestrator_mcp.service import Actor
from codex_orchestrator_mcp.webhook import WebhookConfig
from tests.test_service import FakeCodexAppServer


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def _start_webhook_sink() -> tuple[str, list[dict[str, Any]], list[str], web.AppRunner]:
    events: list[dict[str, Any]] = []
    auth_headers: list[str] = []

    async def handle(request: web.Request) -> web.Response:
        auth_headers.append(request.headers.get("Authorization", ""))
        events.append(await request.json())
        return web.json_response({"ok": True})

    app = web.Application()
    app.router.add_post("/triggers", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    port = _free_port()
    site = web.TCPSite(runner, "127.0.0.1", port)
    await site.start()
    return f"http://127.0.0.1:{port}/triggers", events, auth_headers, runner


@pytest.mark.asyncio
async def test_streamable_http_auth_tools_approval_and_webhook(tmp_path) -> None:
    workspace = str(tmp_path)
    fake = FakeCodexAppServer(cwd=workspace, approvals_reviewer="user", require_approval=True)
    webhook_url, received_events, webhook_auth, webhook_runner = await _start_webhook_sink()

    bearer = "codex-mcp-test-bearer-token-0123456789"
    webhook_token = "webhook-secret-token-0123456789abcdef"
    actor = Actor("mcp", "default", "owner", "default", role="admin")
    cfg = ServerConfig(
        database=str(tmp_path / "mcp.sqlite3"),
        default_actor=actor,
        allow_interaction_responses=True,
        environments=(
            EnvironmentConfig(
                name="codex-host",
                transport="websocket",
                url="ws://127.0.0.1:14550",
                workspaces={"sandbox": workspace},
                admins=(actor.key,),
                approvals_reviewer="user",
                host_label="codex-host",
            ),
        ),
        webhook=WebhookConfig(url=webhook_url, token=webhook_token),
    )

    async def fake_connector(_env_cfg: EnvironmentConfig):
        client = fake.make_client()
        await client.initialize()
        return client

    runtime = OrchestratorRuntime(cfg, connector=fake_connector)
    app = create_http_app(runtime, bearer_token=bearer)
    port = _free_port()
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning", access_log=False)
    )
    serve_task = asyncio.create_task(server.serve())

    base_url = f"http://127.0.0.1:{port}"
    try:
        # Wait for HTTP listener + lifespan startup.
        async with httpx.AsyncClient() as http:
            for _ in range(50):
                try:
                    resp = await http.get(f"{base_url}/healthz")
                    if resp.status_code == 200:
                        break
                except httpx.ConnectError:
                    await asyncio.sleep(0.05)
            health = await http.get(f"{base_url}/healthz")
            assert health.status_code == 200
            assert health.json()["environments"]["codex-host"]["connected"] is True

            # Unauthenticated /mcp must return 401 directly (never 307 redirect).
            unauth = await http.post(f"{base_url}/mcp", json={}, follow_redirects=False)
            assert unauth.status_code == 401
            wrong = await http.post(
                f"{base_url}/mcp",
                headers={"Authorization": "Bearer wrong-token"},
                json={},
                follow_redirects=False,
            )
            assert wrong.status_code == 401

        # Full MCP SDK client session over Streamable HTTP.
        async with (
            httpx.AsyncClient(headers={"Authorization": f"Bearer {bearer}"}) as mcp_http,
            streamable_http_client(f"{base_url}/mcp", http_client=mcp_http) as (
                read_stream,
                write_stream,
                _,
            ),
            ClientSession(read_stream, write_stream) as session,
        ):
            await session.initialize()
            tools_res = await session.list_tools()
            tool_names = {tool.name for tool in tools_res.tools}
            assert tool_names == {
                "codex_environments",
                "codex_submit",
                "codex_task",
                "codex_sessions",
                "codex_cancel",
                "codex_steer",
                "codex_respond",
            }

            envs_res = await session.call_tool("codex_environments", {})
            assert not envs_res.isError
            envs_data = json.loads(envs_res.content[0].text)
            assert envs_data["environments"][0]["name"] == "codex-host"
            assert envs_data["environments"][0]["workspaces"] == ["sandbox"]

            submit_res = await session.call_tool(
                "codex_submit",
                {
                    "env": "codex-host",
                    "workspace": "sandbox",
                    "text": "implement feature X",
                    "wait_seconds": 5,
                },
            )
            assert not submit_res.isError
            submitted = json.loads(submit_res.content[0].text)
            assert len(submitted["interactions"]) == 1
            task_id = submitted["id"]
            interaction_id = submitted["interactions"][0]["id"]

            respond_res = await session.call_tool(
                "codex_respond",
                {
                    "env": "codex-host",
                    "task_id": task_id,
                    "interaction_id": interaction_id,
                    "action": "approve",
                    "decision": "accept",
                },
            )
            assert not respond_res.isError

            done_res = await session.call_tool(
                "codex_task",
                {"env": "codex-host", "task_id": task_id, "wait_seconds": 5},
            )
            assert not done_res.isError
            done = json.loads(done_res.content[0].text)
            assert done["status"] == "completed"
            assert done["result"]["finalText"] == "done: implement feature X"

            sessions_res = await session.call_tool("codex_sessions", {"env": "codex-host"})
            sessions = json.loads(sessions_res.content[0].text)["sessions"]
            assert len(sessions) == 1
            assert sessions[0]["taskId"] == task_id
            assert sessions[0]["summary"] == "done: implement feature X"
            search = await session.call_tool(
                "codex_sessions",
                {"env": "codex-host", "workspace": "sandbox", "query": "FEATURE", "limit": 1},
            )
            page = json.loads(search.content[0].text)
            assert page["sessions"][0]["match"]["taskId"] == task_id
            assert page["nextCursor"] is None
            invalid = await session.call_tool("codex_sessions", {"env": "codex-host", "limit": 0})
            assert invalid.isError

        # Ensure background webhooks were delivered with auth header.
        assert runtime.webhook is not None
        await runtime.webhook.flush()
        assert [e["kind"] for e in received_events] == [
            "ticket.interaction_required",
            "ticket.completed",
        ]
        assert all(h == f"Bearer {webhook_token}" for h in webhook_auth)
    finally:
        server.should_exit = True
        await serve_task
        await webhook_runner.cleanup()
        await fake.close()


@pytest.mark.asyncio
async def test_webhook_failure_does_not_block_task_completion(tmp_path) -> None:
    workspace = str(tmp_path)
    fake = FakeCodexAppServer(cwd=workspace)
    dead_port = _free_port()
    actor = Actor("mcp", "default", "owner", "default", role="admin")
    cfg = ServerConfig(
        database=str(tmp_path / "mcp.sqlite3"),
        default_actor=actor,
        allow_interaction_responses=False,
        environments=(
            EnvironmentConfig(
                name="codex-host",
                transport="websocket",
                url="ws://127.0.0.1:14550",
                workspaces={"sandbox": workspace},
                admins=(actor.key,),
            ),
        ),
        webhook=WebhookConfig(
            url=f"http://127.0.0.1:{dead_port}/triggers",
            timeout_seconds=0.5,
            max_retries=0,
        ),
    )

    async def fake_connector(_env_cfg: EnvironmentConfig):
        client = fake.make_client()
        await client.initialize()
        return client

    runtime = OrchestratorRuntime(cfg, connector=fake_connector)
    await runtime.start()
    try:
        assert runtime.orchestrator is not None
        task = await runtime.orchestrator.submit("codex-host", "sandbox", "quick check", actor)
        done = await runtime.orchestrator.wait_task("codex-host", task["id"], actor, wait_seconds=5)
        assert done["status"] == "completed"
        assert done["result"]["finalText"] == "done: quick check"
    finally:
        await runtime.stop()
        await fake.close()


@pytest.mark.asyncio
async def test_stdio_transport_subprocess_end_to_end(tmp_path: Path) -> None:
    fake_codex = tmp_path / "fake_codex.py"
    workspace = str(tmp_path)
    fake_codex.write_text(
        f"""import json, sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    if "id" not in msg:
        continue
    m = msg["method"]
    p = msg.get("params") or {{}}
    if m == "initialize":
        res = {{"serverInfo": {{"name": "fake-stdio-codex", "version": "0.169.1"}}}}
    elif m == "thread/start":
        res = {{
            "thread": {{"id": "t-stdio-1", "status": {{"type": "idle"}}}},
            "cwd": {workspace!r},
            "approvalPolicy": p.get("approvalPolicy", "on-request"),
            "approvalsReviewer": p.get("approvalsReviewer", "user"),
            "sandbox": {{"type": "workspaceWrite", "writableRoots": [], "networkAccess": False}},
        }}
    elif m == "turn/start":
        res = {{"turn": {{"id": "turn-stdio-1", "status": "running"}}}}
        sys.stdout.write(json.dumps({{"id": msg["id"], "result": res}}) + "\\n")
        sys.stdout.flush()
        done = {{
            "method": "turn/completed",
            "params": {{
                "threadId": "t-stdio-1",
                "turn": {{
                    "id": "turn-stdio-1",
                    "status": "completed",
                    "items": [{{
                        "type": "agentMessage",
                        "phase": "final_answer",
                        "text": "stdio ok: " + p["input"][0]["text"],
                    }}],
                }},
            }},
        }}
        sys.stdout.write(json.dumps(done) + "\\n")
        sys.stdout.flush()
        continue
    else:
        res = {{}}
    sys.stdout.write(json.dumps({{"id": msg["id"], "result": res}}) + "\\n")
    sys.stdout.flush()
""",
        encoding="utf-8",
    )

    cfg_path = tmp_path / "stdio-config.json"
    cfg_path.write_text(
        json.dumps(
            {
                "database": str(tmp_path / "stdio.sqlite3"),
                "allow_interaction_responses": False,
                "environments": [
                    {
                        "name": "local-codex",
                        "transport": "stdio",
                        "command": [sys.executable, str(fake_codex)],
                        "workspaces": {"dev": workspace},
                        "sandbox": "workspace-write",
                        "approval": "on-request",
                        "approvals_reviewer": "auto_review",
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    params = StdioServerParameters(
        command=sys.executable,
        args=[
            "-m",
            "codex_orchestrator_mcp.cli",
            "--transport",
            "stdio",
            "--config",
            str(cfg_path),
        ],
    )
    async with stdio_client(params) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            init = await session.initialize()
            assert init.instructions is not None
            assert "auto_review" in init.instructions
            assert "pending interaction" in init.instructions.lower()
            tools = await session.list_tools()
            names = {t.name for t in tools.tools}
            assert "codex_respond" not in names
            assert "codex_submit" in names
            task_tool = next(t for t in tools.tools if t.name == "codex_task")
            assert task_tool.inputSchema["properties"]["wait_seconds"]["maximum"] == 300

            res = await session.call_tool(
                "codex_submit",
                {
                    "env": "local-codex",
                    "workspace": "dev",
                    "text": "hello from stdio",
                    "wait_seconds": 5,
                },
            )
            assert not res.isError
            data = json.loads(res.content[0].text)
            assert data["status"] == "completed"
            assert data["result"]["finalText"] == "stdio ok: hello from stdio"


def test_wait_task_cli_returns_on_terminal_and_pending_interaction(tmp_path: Path) -> None:
    from codex_orchestrator_mcp.cli import wait_for_task_cli
    from codex_orchestrator_mcp.store import Store

    db = tmp_path / "tasks.sqlite3"
    store = Store(str(db))
    try:
        t1 = store.create_task(
            env="codex-host",
            actor="mcp:default:op",
            platform="mcp",
            umo="default",
            cid="default",
            workspace="homeview-agent",
            text="done task",
            request_key=None,
        )
        store.update(t1["id"], status="completed")
        out1 = wait_for_task_cli(str(db), t1["id"], timeout_seconds=5, poll_interval=0.05)
        assert out1["status"] == "completed"
        assert out1["reason"] == "terminal"

        t2 = store.create_task(
            env="codex-host",
            actor="mcp:default:op",
            platform="mcp",
            umo="default",
            cid="default",
            workspace="homeview-agent",
            text="approval task",
            request_key=None,
        )
        store.update(t2["id"], status="running")
        store.db.execute(
            "INSERT INTO interactions(id, task_id, generation, method, params, state) "
            "VALUES(?, ?, 1, 'item/commandExecution/requestApproval', '{}', 'pending')",
            ("inter-1", t2["id"]),
        )
        out2 = wait_for_task_cli(str(db), t2["id"], timeout_seconds=5, poll_interval=0.05)
        assert out2["reason"] == "pending_interaction"
        assert out2["pending_interactions"] == [
            {"id": "inter-1", "method": "item/commandExecution/requestApproval"}
        ]
    finally:
        store.close()

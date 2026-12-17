"""Session discovery through the same access boundary as submit and task reads."""

import json
from dataclasses import replace
from unittest.mock import AsyncMock

import pytest

from codex_orchestrator_mcp.service import Actor, Environment, Orchestrator
from codex_orchestrator_mcp.store import Store
from codex_orchestrator_mcp.transport import JsonRpcClient

OWNER = Actor("mcp", "default", "owner", "chat")
OTHER = replace(OWNER, user_id="other")


@pytest.fixture
async def orch():
    store = Store(":memory:")
    env = Environment(
        name="dev",
        client=JsonRpcClient.disconnected(),
        workspaces={"repo": "/repo", "docs": "/docs"},
        admins={OWNER.key},
        allowlist={OTHER.key},
    )
    orchestrator = Orchestrator(store, {"dev": env})
    try:
        yield orchestrator
    finally:
        await orchestrator.close()
        store.close()


def record(orch, thread, prompt, reply=None, *, actor=OWNER, workspace="repo", env="dev"):
    task = orch.store.create_task(
        env=env,
        actor=actor.key,
        cid=actor.conversation_id,
        platform=actor.platform,
        umo=actor.umo,
        workspace=workspace,
        text=prompt,
        request_key=None,
    )
    orch.store.update(
        task["id"],
        thread_id=thread,
        status="completed" if reply else "running",
        result={"finalText": reply, "nativeEvidence": "private-tool-log"} if reply else None,
    )
    return task["id"]


async def test_owned_history_filters_before_grouping_and_searches_intermediate_reply(orch):
    record(orch, "one", "Plan\n  repairs", "ok")
    hit = record(orch, "one", "go ahead", "中" * 600 + "浏览器 100%_Ready")
    latest = record(orch, "one", "verify " * 1000)
    record(orch, "one", "private", actor=OTHER)
    record(orch, "one", "private", actor=replace(OWNER, conversation_id="other"))
    record(orch, "one", "private", env="other")
    record(orch, "one", "docs task", workspace="docs")
    record(orch, None, "no thread")
    page = await orch.sessions("dev", OWNER, workspace="repo", query="浏览器 100%_ready")
    [item] = page["sessions"]
    assert item["firstPrompt"] == "Plan repairs"
    assert item["taskId"] == latest and item["taskCount"] == 3
    assert item["status"] == "running" and item["summary"] is None
    assert item["match"]["taskId"] == hit
    assert "浏览器" in item["match"]["snippet"]
    assert len(item["latestPrompt"]) == 180
    assert "private" not in json.dumps(page)
    for query in ("private", "no thread", "100%_other"):
        assert not (await orch.sessions("dev", OWNER, query=query))["sessions"]
    assert not (await orch.sessions("dev", OWNER, query="%", workspace="docs"))["sessions"]
    assert len((await orch.sessions("dev", OWNER))["sessions"]) == 2


async def test_session_pagination_and_validation(orch):
    for i in range(4):
        record(orch, str(i), "a" * 32000, "好" * 1000)
    orch.store.db.execute("UPDATE tasks SET updated=1,created=1")
    first = await orch.sessions("dev", OWNER, limit=2)
    assert first["hasMore"]
    assert [s["threadId"] for s in first["sessions"]] == ["3", "2"]
    assert len(first["sessions"][0]["summary"]) == 240
    second = await orch.sessions("dev", OWNER, limit=2, cursor=first["nextCursor"])
    assert [s["threadId"] for s in second["sessions"]] == ["1", "0"]
    assert not second["hasMore"] and second["nextCursor"] is None
    for bad in ({"limit": 0}, {"cursor": "-1"}, {"workspace": "unknown"}, {"archived": True}):
        with pytest.raises(ValueError):
            await orch.sessions("dev", OWNER, **bad)
    with pytest.raises(PermissionError):
        await orch.sessions("dev", replace(OWNER, user_id="stranger"))


async def test_large_session_previews_page_without_skipping_threads(orch):
    for i in range(9):
        record(orch, str(i), "Mandate:\n目标：修复浏览器\n" + "中" * 500, "好" * 500)
    cursor = None
    threads = []
    while True:
        page = await orch.sessions("dev", OWNER, query="浏览器", limit=20, cursor=cursor)
        assert len(json.dumps(page)) < 16_384
        assert page["sessions"][0]["title"] == "修复浏览器"
        threads.extend(item["threadId"] for item in page["sessions"])
        cursor = page["nextCursor"]
        if not cursor:
            break
        assert len(threads) < 9
    assert threads == [str(i) for i in reversed(range(9))]


async def test_native_history_is_opt_in_read_only_and_filters_worker_threads(orch):
    env = orch.environments["dev"]
    request = env.client.request = AsyncMock(
        return_value={
            "data": [
                {
                    "id": "external",
                    "cwd": "/repo",
                    "name": "Browser fix",
                    "preview": "first",
                    "turns": ["hidden"],
                    "path": "hidden",
                    "updatedAt": 10,
                },
                {"id": "hidden", "cwd": "/repo/subdir", "preview": "hidden"},
                {"id": "tracked", "cwd": "/repo", "preview": "hidden"},
            ],
            "nextCursor": "opaque",
        }
    )
    record(orch, "tracked", "private", actor=OTHER)
    assert not (await orch.sessions("dev", OWNER))["sessions"]
    with pytest.raises(PermissionError):
        await orch.sessions("dev", OWNER, scope="native", workspace="repo")
    env.native_history_workspaces = ("repo",)
    assert orch.list_environments(OWNER)[0]["nativeHistoryWorkspaces"] == ["repo"]
    assert orch.list_environments(OTHER)[0]["nativeHistoryWorkspaces"] == []
    for actor, workspace in ((OTHER, "repo"), (OWNER, "docs"), (OWNER, None)):
        with pytest.raises(PermissionError):
            await orch.sessions("dev", actor, scope="native", workspace=workspace)
    request.assert_not_called()
    page = await orch.sessions(
        "dev",
        OWNER,
        scope="native",
        workspace="repo",
        query="Browser",
        cursor="previous",
        archived=True,
    )
    [item] = page["sessions"]
    assert item["readOnly"] and item["title"] == "Browser fix"
    assert "hidden" not in json.dumps(page)
    assert page["hasMore"] and page["nextCursor"] == "opaque"
    method, params = request.call_args.args
    assert method == "thread/list" and params["cwd"] == "/repo"
    assert params["searchTerm"] == "Browser" and params["cursor"] == "previous"
    assert params["archived"] and params["currentAccountOnly"]
    with pytest.raises(PermissionError, match="not owned"):
        await orch.submit("dev", "repo", "resume", OWNER, mode="resume", thread_id="external")
    request.assert_awaited_once()

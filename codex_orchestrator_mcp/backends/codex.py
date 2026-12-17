"""Codex App Server BackendAdapter preserving exact existing protocol semantics."""

from __future__ import annotations

import asyncio
import json
import logging
from typing import TYPE_CHECKING, Any

from ..sessions import preview
from .base import BackendAdapter

if TYPE_CHECKING:
    from ..config import EnvironmentConfig
    from ..service import Environment, Orchestrator
    from ..transport import JsonRpcClient

logger = logging.getLogger(__name__)


class CodexBackendAdapter(BackendAdapter):
    name = "codex"
    webhook_source = "codex"

    async def initialize_client(
        self, client: JsonRpcClient, env_cfg: EnvironmentConfig
    ) -> Any:
        return await client.initialize(
            experimental_api=(env_cfg.approvals_reviewer == "auto_review")
        )

    def describe_execution(self, env: Environment) -> dict[str, Any]:
        info: dict[str, Any] = {
            "backend": self.name,
            "transport": env.transport_kind,
            "connected": not env.client.is_closed,
            "sandbox": env.sandbox,
            "approval": env.approval,
            "approvalsReviewer": env.approvals_reviewer,
            "modelOverride": True,
        }
        if env.default_model:
            info["defaultModel"] = env.default_model
        if env.host_label:
            info["configuredHost"] = env.host_label
        return info

    async def native_sessions(
        self,
        orch: Orchestrator,
        env: Environment,
        workspace: str,
        query: str,
        archived: bool,
        limit: int,
        cursor: str | None,
    ) -> dict[str, Any]:
        cwd = env.workspaces[workspace]
        page = await env.client.request(
            "thread/list",
            {
                "cwd": cwd,
                "currentAccountOnly": True,
                "modelProviders": [],
                "sortKey": "updated_at",
                "sourceKinds": ["cli", "vscode", "appServer"],
                "searchTerm": query or None,
                "archived": archived,
                "limit": limit,
                "cursor": cursor,
            },
            timeout=15,
        )
        # Recheck the path locally. A host listing must never bypass task ownership.
        threads = [
            t
            for t in page["data"][:limit]
            if t.get("cwd") == cwd and isinstance(t.get("id"), str) and t["id"]
        ]
        tracked = {
            row[0]
            for row in orch.store.db.execute(
                "SELECT DISTINCT thread_id FROM tasks WHERE thread_id IN "
                "(SELECT value FROM json_each(?))",
                (json.dumps([t["id"] for t in threads]),),
            )
        }
        sessions = []
        for t in threads:
            if t["id"] in tracked:
                continue
            prompt = t.get("preview") or ""
            sessions.append(
                {
                    "threadId": t["id"],
                    "workspace": workspace,
                    "title": preview(t.get("name") or prompt, 72),
                    "firstPrompt": preview(prompt, 180),
                    "updated": t.get("updatedAt"),
                    "created": t.get("createdAt"),
                    "status": (t.get("status") or {}).get("type"),
                    "readOnly": True,
                }
            )
        cursor = page.get("nextCursor")
        return {"sessions": sessions, "hasMore": bool(cursor), "nextCursor": cursor}

    async def _unsubscribe(
        self, orch: Orchestrator, env: Environment, task_id: str, tid: str
    ) -> None:
        # Run outside the notification reader, before another turn can resume this thread.
        key = (env.name, tid)
        if orch._listeners.get(key, task_id) != task_id:
            return
        orch._listeners.pop(key, None)
        orch._early_events.pop(task_id, None)
        orch._final_text.pop(task_id, None)
        if env.client.is_closed:
            return
        try:
            await env.client.request("thread/unsubscribe", {"threadId": tid}, timeout=5)
        except Exception as exc:
            # A cleanup failure must never change a durable terminal result.
            logger.warning("thread/unsubscribe failed for %s (%s)", tid, type(exc).__name__)

    async def run_task(
        self,
        orch: Orchestrator,
        task_id: str,
        env: Environment,
        workspace: str,
        mode: str,
        thread_id: str | None,
        *,
        model: str | None = None,
        execution_mode: str | None = None,
    ) -> None:
        _ = execution_mode
        key = (env.name, workspace)
        task = orch.store.task(task_id)
        if not task:
            return
        chosen_model = model or task.get("model") or env.default_model
        if mode == "resume":
            try:
                value = await env.client.request(
                    "thread/resume",
                    {
                        "threadId": thread_id,
                        "cwd": env.workspaces[workspace],
                        "approvalPolicy": env.approval,
                        "approvalsReviewer": env.approvals_reviewer,
                        "sandbox": env.sandbox,
                    },
                    timeout=30,
                )
            except Exception as exc:
                orch._fail_without_turn(task_id, f"owned thread resume failed: {exc}")
                return
            tid = value.get("thread", {}).get("id") if isinstance(value, dict) else None
            thread_status = value.get("thread", {}).get("status", {}).get("type") if tid else None
            if tid != thread_id or not orch._effective_policy_matches(value, env, workspace):
                orch._fail_without_turn(
                    task_id, "resumed thread identity or effective policy mismatch"
                )
                if tid and tid == thread_id and thread_status == "idle":
                    await self._unsubscribe(orch, env, task_id, tid)
                return
            if thread_status != "idle":
                orch._fail_without_turn(task_id, "owned native thread is active or unavailable")
                return
        else:
            orch.store.update(task_id, thread_start_phase="dispatching")
            try:
                start_params: dict[str, Any] = {
                    "cwd": env.workspaces[workspace],
                    "approvalPolicy": env.approval,
                    "approvalsReviewer": env.approvals_reviewer,
                    "sandbox": env.sandbox,
                }
                if chosen_model:
                    start_params["model"] = chosen_model
                value = await env.client.request(
                    "thread/start",
                    start_params,
                    timeout=30,
                )
            except Exception as exc:
                orch._uncertain[key] = task_id
                orch._reservation_events.setdefault(key, asyncio.Event()).clear()
                orch.store.update(task_id, status="submission_unknown", error=str(exc))
                return
            tid = value.get("thread", {}).get("id") if isinstance(value, dict) else None
            if not tid:
                orch.store.update(
                    task_id,
                    status="submission_unknown",
                    error="thread/start response missing id",
                )
                return
            if not orch._effective_policy_matches(value, env, workspace):
                orch._fail_without_turn(
                    task_id, "native effective cwd/policy differs from configured policy"
                )
                if value["thread"].get("status", {}).get("type") == "idle":
                    await self._unsubscribe(orch, env, task_id, tid)
                return
        orch.store.update(task_id, thread_id=tid)
        orch._listeners[(env.name, tid)] = task_id
        waiter = asyncio.get_running_loop().create_future()
        orch._completion[task_id] = waiter
        current_before_turn = orch.store.task(task_id)
        if current_before_turn and current_before_turn["status"] in {
            "completed",
            "failed",
            "interrupted",
        }:
            orch._completion.pop(task_id, None)
            await self._unsubscribe(orch, env, task_id, tid)
            return
        orch.store.update(task_id, turn_start_phase="dispatching")
        try:
            turn_params: dict[str, Any] = {
                "threadId": tid,
                "clientUserMessageId": task_id,
                "input": [{"type": "text", "text": task["input"]}],
            }
            if chosen_model:
                turn_params["model"] = chosen_model
            turns = await env.client.request(
                "turn/start",
                turn_params,
                timeout=45,
            )
        except Exception as exc:
            orch._uncertain[key] = task_id
            orch._reservation_events.setdefault(key, asyncio.Event()).clear()
            orch.store.update(task_id, status="submission_unknown", error=str(exc))
            orch._completion.pop(task_id, None)
            return
        turn = turns.get("turn", {}) if isinstance(turns, dict) else {}
        turn_id = turn.get("id")
        orch.store.update(task_id, turn_id=turn_id, turn_start_phase="confirmed")
        current = orch.store.task(task_id)
        if current and current["status"] not in {"completed", "failed", "interrupted"}:
            orch.store.update(task_id, status="running")
        for method, params in orch._early_events.pop(task_id, []):
            event_turn_id = params.get("turnId") or params.get("turn", {}).get("id")
            if event_turn_id == turn_id:
                await self.handle_notification(orch, env, method, params)
        if turn.get("status") in {"completed", "failed", "interrupted"}:
            orch._finish(task_id, turn)
        elif not waiter.done():
            await waiter
        orch._completion.pop(task_id, None)
        await self._unsubscribe(orch, env, task_id, tid)

    async def handle_notification(
        self, orch: Orchestrator, env: Environment, method: str, params: Any
    ) -> None:
        if not isinstance(params, dict):
            return
        if method == "serverRequest/resolved":
            native_key = ":".join(
                (
                    env.name,
                    str(env.generation),
                    str(params.get("threadId", "")),
                    str(params.get("requestId")),
                )
            )
            rows = orch.store.db.execute(
                "SELECT id FROM interactions WHERE request_id=? AND state='pending'", (native_key,)
            ).fetchall()
            for row in rows:
                orch.store.db.execute(
                    "UPDATE interactions SET state='expired' WHERE id=?", (row["id"],)
                )
                fut = orch._interaction_waiters.pop(row["id"], None)
                if fut and not fut.done():
                    fut.set_exception(ValueError("native interaction expired"))
            return
        tid = params.get("threadId") or params.get("thread", {}).get("id")
        task_id = orch._listeners.get((env.name, tid))
        if not task_id:
            return
        task = orch.store.task(task_id)
        if not task:
            return
        turn_id = params.get("turnId") or params.get("turn", {}).get("id")
        if not task["turn_id"]:
            orch._early_events.setdefault(task_id, []).append((method, params))
            return
        if turn_id and task["turn_id"] != turn_id:
            return
        orch.store.event(task_id, {"method": method, "params": params})
        if method == "item/completed":
            item = params.get("item", {})
            if isinstance(item, dict) and item.get("type") == "agentMessage" and item.get("text"):
                orch._final_text[task_id] = str(item["text"])
        if method.endswith("turn/completed"):
            orch._finish(task_id, params.get("turn", params))

    async def handle_server_request(
        self,
        orch: Orchestrator,
        env: Environment,
        method: str,
        params: Any,
        request_id: Any = None,
    ) -> Any:
        if not isinstance(params, dict):
            raise PermissionError("invalid native request")
        tid = params.get("threadId")
        task_id = orch._listeners.get((env.name, tid))
        if not task_id:
            raise PermissionError("request is not associated with an owned active task")
        supported = {
            "item/commandExecution/requestApproval",
            "item/fileChange/requestApproval",
            "item/permissions/requestApproval",
            "item/tool/requestUserInput",
            "mcpServer/elicitation/request",
        }
        if method not in supported:
            raise PermissionError("unsupported native request")
        if method == "item/tool/requestUserInput" and any(
            question.get("isSecret") is True
            for question in params.get("questions", [])
            if isinstance(question, dict)
        ):
            orch.store.event(
                task_id,
                {"warning": "Secret questions require local Codex UI; remote MCP was not used."},
            )
            return {"answers": {}}
        return await orch._register_and_wait_interaction(
            env=env,
            task_id=task_id,
            tid=str(tid),
            method=method,
            params=params,
            request_id=request_id,
        )

    async def cancel(
        self, orch: Orchestrator, env: Environment, task: dict[str, Any]
    ) -> None:
        if not task["thread_id"] or not task["turn_id"]:
            raise ValueError("task has no confirmed active turn")
        await env.client.request(
            "turn/interrupt",
            {"threadId": task["thread_id"], "turnId": task["turn_id"]},
            timeout=10,
        )
        current = orch.store.task(task["id"])
        if current and current["status"] not in {"completed", "failed", "interrupted"}:
            orch.store.update(task["id"], status="cancelling")

    async def steer(
        self,
        orch: Orchestrator,
        env: Environment,
        task: dict[str, Any],
        payload: Any,
    ) -> None:
        _ = orch
        if not isinstance(payload, dict) or payload.get("expectedTurnId") != task["turn_id"]:
            raise ValueError("steer requires the current expectedTurnId")
        await env.client.request(
            "turn/steer",
            {
                "threadId": task["thread_id"],
                "expectedTurnId": task["turn_id"],
                "input": payload["input"],
            },
        )

    def build_interaction_response(
        self,
        orch: Orchestrator,
        env: Environment,
        row: Any,
        action: str,
        payload: Any,
    ) -> dict[str, Any]:
        _ = env
        native = json.loads(row["params"])
        if row["method"] in {
            "item/commandExecution/requestApproval",
            "item/fileChange/requestApproval",
        }:
            decision = payload.get("decision") if isinstance(payload, dict) else None
            if decision is None:
                decision = "accept" if action == "approve" else "decline"
            allowed = (
                {"accept", "acceptForSession", "decline", "cancel"}
                if row["method"] == "item/commandExecution/requestApproval"
                else {"accept", "decline", "cancel"}
            )
            offered = native.get("availableDecisions")
            if isinstance(offered, list) and decision not in offered:
                raise ValueError("decision was not offered by native App Server")
            if decision not in allowed:
                raise ValueError("unsupported decision")
            return {"decision": decision}
        if row["method"] == "item/permissions/requestApproval":
            if action != "deny":
                raise ValueError("permission grants are not enabled in this server")
            return {
                "permissions": {"fileSystem": {"entries": []}, "network": {"enabled": False}},
                "scope": "turn",
            }
        if row["method"] == "item/tool/requestUserInput":
            answers = payload.get("answers") if isinstance(payload, dict) else None
            expected = {
                q["id"]
                for q in native.get("questions", [])
                if isinstance(q, dict) and "id" in q
            }
            if action != "answer" or not isinstance(answers, dict) or set(answers) != expected:
                raise ValueError("answers must cover exactly the requested question IDs")
            return {
                "answers": {
                    k: {"answers": v if isinstance(v, list) else [str(v)]}
                    for k, v in answers.items()
                }
            }
        if row["method"] == "mcpServer/elicitation/request":
            choice = payload.get("action") if isinstance(payload, dict) else None
            if action == "deny":
                choice = "decline"
            elif action == "approve" and choice is None:
                choice = "accept"
            if choice not in {"accept", "decline", "cancel"}:
                raise ValueError("unsupported elicitation choice")
            result: dict[str, Any] = {"action": choice}
            if choice == "accept":
                result["content"] = orch._validate_mcp_content(native, payload.get("content", {}))
            return result
        raise ValueError("unsupported interaction")

    def enrich_interaction_view(
        self, row: Any, native: dict[str, Any], item: dict[str, Any]
    ) -> None:
        if isinstance(native.get("availableDecisions"), list):
            supported = {"accept", "decline", "cancel"}
            if row["method"] == "item/commandExecution/requestApproval":
                supported.add("acceptForSession")
            item["availableDecisions"] = list(
                dict.fromkeys(
                    value
                    for value in native["availableDecisions"]
                    if isinstance(value, str) and value in supported
                )
            )

    def extract_native_evidence(self, orch: Orchestrator, task_id: str) -> dict[str, Any]:
        return orch._codex_native_evidence(task_id)

    async def recover_active(
        self, orch: Orchestrator, task: dict[str, Any], env: Environment
    ) -> tuple[bool, dict[str, Any] | None]:
        key = (env.name, task["workspace"])
        resumed = await env.client.request(
            "thread/resume",
            {
                "threadId": task["thread_id"],
                "cwd": env.workspaces[task["workspace"]],
                "approvalPolicy": env.approval,
                "approvalsReviewer": env.approvals_reviewer,
                "sandbox": env.sandbox,
            },
        )
        if resumed.get("thread", {}).get("id") != task[
            "thread_id"
        ] or not orch._effective_policy_matches(resumed, env, task["workspace"]):
            raise ValueError("recovered thread identity/effective policy mismatch")
        turns, cursor = [], None
        for _ in range(20):
            page = await env.client.request(
                "thread/turns/list",
                {"threadId": task["thread_id"], "limit": 100, "cursor": cursor},
            )
            turns.extend(page.get("data", []))
            cursor = page.get("nextCursor")
            if not cursor:
                break
        matching = next((turn for turn in turns if turn.get("id") == task["turn_id"]), None)
        if not matching and task["status"] == "submission_unknown":
            for candidate in turns:
                items, item_cursor = [], None
                for _ in range(20):
                    page = await env.client.request(
                        "thread/items/list",
                        {
                            "threadId": task["thread_id"],
                            "turnId": candidate.get("id"),
                            "limit": 100,
                            "cursor": item_cursor,
                        },
                    )
                    items.extend(page.get("data", []))
                    item_cursor = page.get("nextCursor")
                    if not item_cursor:
                        break
                if any(
                    item.get("type") == "userMessage" and item.get("clientId") == task["id"]
                    for item in items
                ):
                    matching = candidate
                    orch.store.update(task["id"], turn_id=candidate.get("id"))
                    break
        if matching and matching.get("status") in {"completed", "failed", "interrupted"}:
            items, cursor = [], None
            for _ in range(20):
                page = await env.client.request(
                    "thread/items/list",
                    {
                        "threadId": task["thread_id"],
                        "turnId": matching.get("id"),
                        "limit": 100,
                        "cursor": cursor,
                    },
                )
                items.extend(page.get("data", []))
                cursor = page.get("nextCursor")
                if not cursor:
                    break
            items = items or matching.get("items", [])
            canonical = [
                item.get("text", "")
                for item in items
                if item.get("type") == "agentMessage" and item.get("phase") == "final_answer"
            ]
            if canonical:
                matching["finalText"] = canonical[-1]
            for item in items:
                orch.store.event(
                    task["id"],
                    {
                        "method": "item/historySnapshot",
                        "params": {
                            "threadId": task["thread_id"],
                            "turnId": matching.get("id"),
                            "item": item,
                        },
                    },
                )
            orch._finish(task["id"], matching)
            orch._reservation_events.setdefault(key, asyncio.Event()).set()
            orch._uncertain.pop(key, None)
            # A live waiter owns cleanup when reconnecting in the same process.
            if task["id"] not in orch._completion:
                await self._unsubscribe(orch, env, task["id"], task["thread_id"])
            return False, None
        if matching:
            orch._listeners[(env.name, task["thread_id"])] = task["id"]
            orch.store.update(task["id"], turn_id=matching.get("id"), status="running")
            if task["id"] not in orch._completion:
                await orch._hold_recovered(
                    task, env, lambda: self._unsubscribe(orch, env, task["id"], task["thread_id"])
                )
            return False, None
        if task["turn_start_phase"] == "not_started":
            orch.store.update(
                task["id"],
                status="queued",
                mode="resume",
                parent_thread_id=task["thread_id"],
                thread_start_phase="confirmed",
            )
            orch._uncertain.pop(key, None)
            orch._reservation_events.setdefault(key, asyncio.Event()).set()
            return True, {
                **task,
                "status": "queued",
                "mode": "resume",
                "parent_thread_id": task["thread_id"],
            }
        orch._uncertain[key] = task["id"]
        orch.store.update(
            task["id"],
            status="submission_unknown",
            error="native history did not prove whether the turn was submitted",
        )
        return False, None

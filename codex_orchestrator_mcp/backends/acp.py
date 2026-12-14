"""Agent Client Protocol (ACP v1) BackendAdapter for Antigravity CLI (`agy acp`) and ACP agents."""

from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import suppress
from typing import TYPE_CHECKING, Any

from .. import __version__
from .base import VALID_ACP_MODES, BackendAdapter

if TYPE_CHECKING:
    from ..config import EnvironmentConfig
    from ..service import Environment, Orchestrator
    from ..transport import JsonRpcClient

ACP_PROMPT_TIMEOUT_SECONDS = 1800.0
MAX_ACP_TOOL_CALLS = 8


class AcpBackendAdapter(BackendAdapter):
    """Drives ACP v1 agents over JSON-RPC 2.0 (stdio or authenticated WS bridge)."""

    def __init__(self, name: str = "agy"):
        self.name = name
        self.webhook_source = name

    async def initialize_client(self, client: JsonRpcClient, env_cfg: EnvironmentConfig) -> Any:
        _ = env_cfg
        return await client.request(
            "initialize",
            {
                "protocolVersion": 1,
                "clientInfo": {"name": "worker-orchestrator-mcp", "version": __version__},
                "clientCapabilities": {},
            },
            timeout=30,
        )

    def describe_execution(self, env: Environment) -> dict[str, Any]:
        info: dict[str, Any] = {
            "backend": self.name,
            "protocol": "acp-v1",
            "transport": env.transport_kind,
            "connected": not env.client.is_closed,
        }
        if self.name == "pi":
            info.update(availableModes=[], modelOverride=False)
        else:
            info.update(
                defaultMode=env.default_mode or "auto", availableModes=sorted(VALID_ACP_MODES)
            )
        if env.default_model:
            info["defaultModel"] = env.default_model
        if env.host_label:
            info["configuredHost"] = env.host_label
        return info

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
        task = orch.store.task(task_id)
        if not task:
            return
        cwd = env.workspaces[workspace]
        chosen_mode = execution_mode or task.get("execution_mode") or env.default_mode or "auto"
        if chosen_mode not in VALID_ACP_MODES:
            orch._fail_without_turn(task_id, f"unsupported ACP execution mode: {chosen_mode!r}")
            return
        chosen_model = model or task.get("model") or env.default_model

        if mode == "resume":
            assert thread_id is not None
            try:
                resumed = await self._resume_session(env.client, thread_id, cwd)
            except Exception as exc:
                orch._fail_without_turn(task_id, f"ACP session resume failed: {exc}")
                return
            sid = (
                resumed.get("sessionId")
                if isinstance(resumed, dict) and resumed.get("sessionId")
                else thread_id
            )
            if sid != thread_id:
                orch._fail_without_turn(task_id, "resumed ACP session ID mismatch")
                return
        else:
            orch.store.update(task_id, thread_start_phase="dispatching")
            try:
                created = await env.client.request(
                    "session/new",
                    {"cwd": cwd, "mcpServers": []},
                    timeout=30,
                )
            except Exception as exc:
                orch._fail_without_turn(task_id, f"ACP session/new failed: {exc}")
                return
            sid = created.get("sessionId") if isinstance(created, dict) else None
            if not isinstance(sid, str) or not sid:
                orch._fail_without_turn(task_id, "ACP session/new response missing sessionId")
                return

        if self.name != "pi":
            try:
                await env.client.request(
                    "session/set_mode",
                    {"sessionId": sid, "modeId": chosen_mode},
                    timeout=15,
                )
                if chosen_model:
                    await env.client.request(
                        "session/set_model",
                        {"sessionId": sid, "modelId": chosen_model},
                        timeout=15,
                    )
            except Exception as exc:
                orch._fail_without_turn(task_id, f"ACP session configuration failed: {exc}")
                return

        turn_id = str(uuid.uuid4())
        orch._final_text[task_id] = ""
        orch.store.update(
            task_id,
            thread_id=sid,
            turn_id=turn_id,
            thread_start_phase="confirmed",
            turn_start_phase="confirmed",
            status="running",
        )
        orch._listeners[(env.name, sid)] = task_id
        waiter = asyncio.get_running_loop().create_future()
        orch._completion[task_id] = waiter
        try:
            prompt_result = await env.client.request(
                "session/prompt",
                {
                    "sessionId": sid,
                    "prompt": [{"type": "text", "text": task["input"]}],
                },
                timeout=ACP_PROMPT_TIMEOUT_SECONDS,
            )
        except Exception as exc:
            current = orch.store.task(task_id)
            status = "interrupted" if current and current["status"] == "cancelling" else "failed"
            final_text = orch._final_text.pop(task_id, "")
            orch._finish(
                task_id,
                {
                    "id": turn_id,
                    "status": status,
                    "finalText": final_text,
                    "error": str(exc),
                },
            )
            orch._completion.pop(task_id, None)
            return
        finally:
            if self.name == "pi":
                # Pi persists session history; release the in-memory runtime after each ticket.
                with suppress(Exception):
                    await env.client.request("session/close", {"sessionId": sid}, timeout=5)

        stop_reason = (
            prompt_result.get("stopReason") if isinstance(prompt_result, dict) else "end_turn"
        )
        if stop_reason in {"end_turn", "max_tokens", "max_turn_requests", None}:
            status = "completed"
        elif stop_reason == "cancelled":
            status = "interrupted"
        else:
            status = "failed"
        final_text = orch._final_text.pop(task_id, "")
        turn_payload: dict[str, Any] = {
            "id": turn_id,
            "status": status,
            "finalText": final_text,
        }
        if stop_reason:
            turn_payload["stopReason"] = stop_reason
        if status == "failed":
            turn_payload["error"] = f"ACP stopReason: {stop_reason}"
        orch._finish(task_id, turn_payload)
        orch._completion.pop(task_id, None)

    @staticmethod
    async def _resume_session(client: JsonRpcClient, session_id: str, cwd: str) -> Any:
        try:
            return await client.request(
                "session/resume",
                {"sessionId": session_id, "cwd": cwd, "mcpServers": []},
                timeout=30,
            )
        except Exception:
            return await client.request(
                "session/load",
                {"sessionId": session_id, "cwd": cwd, "mcpServers": []},
                timeout=30,
            )

    async def handle_notification(
        self, orch: Orchestrator, env: Environment, method: str, params: Any
    ) -> None:
        if method != "session/update" or not isinstance(params, dict):
            return
        sid = params.get("sessionId")
        if not isinstance(sid, str):
            return
        task_id = orch._listeners.get((env.name, sid))
        if not task_id:
            return
        update = params.get("update")
        if not isinstance(update, dict):
            return
        kind = update.get("sessionUpdate")
        if kind == "agent_message_chunk":
            content = update.get("content")
            if isinstance(content, dict) and content.get("type") == "text":
                chunk = content.get("text")
                if isinstance(chunk, str) and chunk:
                    orch._final_text[task_id] = orch._final_text.get(task_id, "") + chunk
            return
        if kind == "agent_thought_chunk":
            return
        if kind == "tool_call_update" and update.get("status") == "pending":
            return
        # Persist structured lifecycle/plan/tool/mode updates without flooding SQLite.
        orch.store.event(task_id, {"method": method, "params": params})

    async def handle_server_request(
        self,
        orch: Orchestrator,
        env: Environment,
        method: str,
        params: Any,
        request_id: Any = None,
    ) -> Any:
        if not isinstance(params, dict):
            raise PermissionError("invalid ACP server request")
        if method != "session/request_permission":
            raise PermissionError(f"unsupported ACP server request: {method}")
        sid = params.get("sessionId")
        task_id = orch._listeners.get((env.name, sid))
        if not task_id:
            raise PermissionError("request is not associated with an owned active ACP task")
        return await orch._register_and_wait_interaction(
            env=env,
            task_id=task_id,
            tid=str(sid),
            method=method,
            params=params,
            request_id=request_id,
        )

    async def cancel(self, orch: Orchestrator, env: Environment, task: dict[str, Any]) -> None:
        if not task["thread_id"]:
            raise ValueError("task has no confirmed active ACP session")
        await env.client.notify("session/cancel", {"sessionId": task["thread_id"]})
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
        _ = (orch, env, task, payload)
        raise ValueError(
            "ACP/AGY backend does not support mid-turn steer; wait for completion and resume, "
            "or cancel the active turn."
        )

    def build_interaction_response(
        self,
        orch: Orchestrator,
        env: Environment,
        row: Any,
        action: str,
        payload: Any,
    ) -> dict[str, Any]:
        _ = (orch, env)
        if row["method"] != "session/request_permission":
            raise ValueError("unsupported ACP interaction method")
        native = json.loads(row["params"])
        options = [
            opt
            for opt in native.get("options", [])
            if isinstance(opt, dict) and opt.get("optionId")
        ]
        decision = payload.get("decision") if isinstance(payload, dict) else None
        if decision == "cancel":
            return {"outcome": {"outcome": "cancelled"}}
        if decision is None:
            decision = "accept" if action == "approve" else "decline"

        by_kind = {str(opt.get("kind", "")): str(opt["optionId"]) for opt in options}
        if decision == "accept":
            opt_id = by_kind.get("allow_once") or by_kind.get("allow_always")
        elif decision == "acceptForSession":
            opt_id = by_kind.get("allow_always") or by_kind.get("allow_once")
        elif decision == "decline":
            opt_id = by_kind.get("reject_once") or by_kind.get("reject_always")
            if not opt_id:
                return {"outcome": {"outcome": "cancelled"}}
        else:
            raise ValueError(f"unsupported ACP permission decision: {decision!r}")

        if not opt_id:
            raise ValueError("matching ACP permission option was not offered by server")
        return {"outcome": {"outcome": "selected", "optionId": opt_id}}

    def enrich_interaction_view(
        self, row: Any, native: dict[str, Any], item: dict[str, Any]
    ) -> None:
        if row["method"] != "session/request_permission":
            return
        options = [
            opt
            for opt in native.get("options", [])
            if isinstance(opt, dict) and opt.get("optionId")
        ]
        if not options:
            return
        kinds = {str(opt.get("kind", "")) for opt in options}
        decisions: list[str] = []
        if "allow_once" in kinds or "allow_always" in kinds:
            decisions.append("accept")
        if "allow_always" in kinds:
            decisions.append("acceptForSession")
        if "reject_once" in kinds or "reject_always" in kinds:
            decisions.append("decline")
        decisions.append("cancel")
        item["availableDecisions"] = decisions

    def extract_native_evidence(self, orch: Orchestrator, task_id: str) -> dict[str, Any]:
        rows = orch.store.db.execute(
            "SELECT seq,payload FROM events "
            "WHERE task_id=? AND json_extract(payload,'$.method') = 'session/update' "
            "ORDER BY seq DESC LIMIT 501",
            (task_id,),
        ).fetchall()
        evidence: dict[str, Any] = {}
        tool_calls: dict[str, dict[str, Any]] = {}
        tool_order: list[str] = []
        for row in reversed(rows):
            record = json.loads(row["payload"])
            update = record.get("params", {}).get("update", {})
            if not isinstance(update, dict):
                continue
            kind = update.get("sessionUpdate")
            if kind == "plan":
                evidence["plan"] = {
                    "eventCursor": row["seq"],
                    "entries": orch._bounded_value(update.get("entries", []), 8192),
                }
            elif kind in {"tool_call", "tool_call_update"}:
                call_id = str(update.get("toolCallId") or f"seq-{row['seq']}")
                entry = tool_calls.get(call_id)
                if entry is None:
                    entry = {"id": call_id, "eventCursor": row["seq"]}
                    tool_calls[call_id] = entry
                    tool_order.append(call_id)
                for field in ("title", "kind", "status"):
                    if field in update and update[field] is not None:
                        entry[field] = orch._bounded_value(update[field], 512)
                if "rawInput" in update and update["rawInput"] is not None:
                    entry["rawInput"] = orch._bounded_value(update["rawInput"], 1024)
                if "rawOutput" in update and update["rawOutput"] is not None:
                    entry["rawOutput"] = orch._bounded_value(update["rawOutput"], 1024)
                entry["eventCursor"] = row["seq"]
        if tool_order:
            ordered = [tool_calls[cid] for cid in tool_order]
            evidence["toolCalls"] = ordered[-MAX_ACP_TOOL_CALLS:]
            if len(ordered) > MAX_ACP_TOOL_CALLS:
                evidence["toolCallsTruncated"] = True
                evidence["toolCallsOmitted"] = len(ordered) - MAX_ACP_TOOL_CALLS
        if len(rows) == 501:
            evidence["evidenceHistoryTruncated"] = True
        return evidence

    async def recover_active(
        self, orch: Orchestrator, task: dict[str, Any], env: Environment
    ) -> tuple[bool, dict[str, Any] | None]:
        key = (env.name, task["workspace"])
        orch._finish(
            task["id"],
            {
                "id": task["turn_id"] or "recovered",
                "status": "interrupted",
                "finalText": orch._final_text.pop(task["id"], ""),
                "error": "ACP transport disconnected during active prompt; resume or resubmit",
            },
        )
        orch._uncertain.pop(key, None)
        orch._reservation_events.setdefault(key, asyncio.Event()).set()
        return False, None

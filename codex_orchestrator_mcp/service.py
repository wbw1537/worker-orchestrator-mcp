"""ACL-enforced orchestration over explicitly configured Codex App Server environments."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from .backends import VALID_ACP_MODES, BackendAdapter, get_backend_adapter
from .bounds import bounded_text, bounded_value, json_size
from .sessions import DEFAULT_SESSION_LIMIT, MAX_QUERY, MAX_SESSION_LIMIT, owned_sessions
from .store import Store
from .transport import JsonRpcClient

logger = logging.getLogger(__name__)

MAX_EVENT_PAGE = 50
MAX_EVENT_BYTES = 4096
MAX_EVENT_PAGE_BYTES = 65536
MAX_RESULT_TEXT = 8000
MAX_WEBHOOK_FINAL_TEXT = 1200
MAX_WEBHOOK_ERROR_BYTES = 512
MAX_WEBHOOK_PAYLOAD_BYTES = 4096
MAX_EVIDENCE_ITEMS = 8
MAX_WAIT_SECONDS = 300

VALID_SANDBOXES = {"workspace-write", "read-only", "danger-full-access"}
VALID_APPROVALS = {"on-request", "untrusted", "on-failure", "never"}
VALID_REVIEWERS = {"user", "auto_review"}


@dataclass(frozen=True)
class Actor:
    platform: str
    umo: str
    user_id: str
    conversation_id: str
    role: str = "user"

    @property
    def key(self) -> str:
        return f"{self.platform}:{self.umo}:{self.user_id}"


@dataclass
class Environment:
    name: str
    client: JsonRpcClient
    workspaces: dict[str, str]
    backend: str = "codex"
    admins: set[str] = field(default_factory=set)
    allowlist: set[str] = field(default_factory=set)
    sandbox: str = "workspace-write"
    approval: str = "on-request"
    approvals_reviewer: str = "user"
    default_mode: str | None = None
    default_model: str | None = None
    host_label: str | None = None
    transport_kind: str = "websocket"
    generation: int = 1
    native_history_workspaces: tuple[str, ...] = ()

    @property
    def adapter(self) -> BackendAdapter:
        return get_backend_adapter(self.backend)


class Orchestrator:
    def __init__(
        self,
        store: Store,
        environments: dict[str, Environment],
        *,
        on_event: Callable[[dict[str, Any]], Any] | None = None,
    ):
        self.store, self.environments = store, environments
        self._on_event = on_event
        self._locks: dict[tuple[str, str], asyncio.Lock] = {}
        self._listeners: dict[tuple[str, str], str] = {}
        self._completion: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._final_text: dict[str, str] = {}
        self._early_events: dict[str, list[tuple[str, Any]]] = {}
        self._interaction_waiters: dict[str, asyncio.Future[Any]] = {}
        self._tasks: set[asyncio.Task[Any]] = set()
        self._scheduled: set[str] = set()
        self._reservation_events: dict[tuple[str, str], asyncio.Event] = {}
        self._uncertain: dict[tuple[str, str], str] = {}
        for env in environments.values():
            env.client.handlers(
                notification=lambda method, params, e=env: self._notification(e, method, params),
                request=lambda method, params, request_id=None, e=env: self._server_request(
                    e, method, params, request_id
                ),
            )

    def _emit_event(self, payload: dict[str, Any]) -> None:
        if not self._on_event:
            return
        event = dict(payload)
        if isinstance(event.get("payload"), dict):
            event["payload"] = self._bound_webhook_payload(event["payload"])
        try:
            maybe_coro = self._on_event(event)
            if inspect.isawaitable(maybe_coro):
                task = asyncio.create_task(self._run_callback(maybe_coro))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
        except Exception as exc:
            logger.warning("Event callback failed: %s", exc)

    @staticmethod
    def _bound_webhook_payload(payload: dict[str, Any]) -> dict[str, Any]:
        bounded = dict(payload)
        if json_size(bounded) <= MAX_WEBHOOK_PAYLOAD_BYTES:
            return bounded
        if "params" in bounded and bounded["params"] is not None:
            bounded["params"] = bounded_value(bounded["params"], 1024)
            bounded["paramsTruncated"] = True
        if "error" in bounded and bounded["error"] is not None:
            bounded["error"] = bounded_value(bounded["error"], MAX_WEBHOOK_ERROR_BYTES)
        if (
            isinstance(bounded.get("finalText"), str)
            and json_size(bounded) > MAX_WEBHOOK_PAYLOAD_BYTES
        ):
            for limit in (600, 256, 0):
                bounded["finalText"] = (
                    bounded_text(bounded["finalText"], limit) if limit > 0 else ""
                )
                bounded["finalTextTruncated"] = True
                if json_size(bounded) <= MAX_WEBHOOK_PAYLOAD_BYTES:
                    break
        if json_size(bounded) > MAX_WEBHOOK_PAYLOAD_BYTES:
            keep = (
                "env",
                "backend",
                "workspace",
                "taskId",
                "threadId",
                "turnId",
                "status",
                "interactionId",
                "method",
            )
            bounded = {k: bounded[k] for k in keep if k in bounded}
            bounded["payloadTruncated"] = True
        return bounded

    @staticmethod
    async def _run_callback(coro: Any) -> None:
        try:
            await coro
        except Exception as exc:
            logger.warning("Async event callback failed: %s", exc)

    @staticmethod
    def _admin(env: Environment, actor: Actor) -> bool:
        return actor.role == "admin" or actor.key in env.admins

    def _allowed(self, env: Environment, actor: Actor) -> bool:
        return self._admin(env, actor) or actor.key in env.allowlist

    def _check(self, env_name: str, actor: Actor) -> Environment:
        env = self.environments.get(env_name)
        if env is None or not self._allowed(env, actor):
            raise PermissionError("not authorized for this Codex environment")
        return env

    def _owned(self, env_name: str, task_id: str, actor: Actor) -> dict[str, Any]:
        self._check(env_name, actor)
        task = self.store.task(task_id)
        if (
            not task
            or task["env"] != env_name
            or task["actor"] != actor.key
            or task["cid"] != actor.conversation_id
        ):
            raise PermissionError("task not found or not owned by actor")
        return task

    def list_environments(self, actor: Actor) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        for env in self.environments.values():
            if not self._allowed(env, actor):
                continue
            items.append(
                {
                    "name": env.name,
                    "backend": env.backend,
                    "workspaces": sorted(env.workspaces.keys()),
                    "execution": env.adapter.describe_execution(env),
                    "nativeHistoryWorkspaces": (
                        sorted(env.native_history_workspaces) if self._admin(env, actor) else []
                    ),
                }
            )
        return items

    async def submit(
        self,
        env_name: str,
        workspace: str,
        text: str,
        actor: Actor,
        *,
        mode: str = "new",
        thread_id: str | None = None,
        request_key: str | None = None,
        model: str | None = None,
        execution_mode: str | None = None,
    ) -> dict[str, Any]:
        env = self._check(env_name, actor)
        if not text.strip() or len(text) > 32000 or mode not in {"new", "resume", "queue"}:
            raise ValueError("invalid task text or mode")
        if workspace not in env.workspaces:
            raise ValueError("unknown workspace alias")
        if mode == "resume" and not thread_id:
            raise ValueError("resume requires an owned thread")
        if thread_id and mode != "resume":
            raise ValueError("thread_id is valid only with explicit resume mode")
        if env.backend == "pi":
            if env.client.is_closed:
                raise ValueError("Pi worker is disconnected; retry after it reconnects")
            if model is not None or execution_mode is not None:
                raise ValueError("Pi uses the configured model and does not accept mode overrides")
        if model is not None:
            if not isinstance(model, str) or not model.strip() or len(model) > 128:
                raise ValueError("invalid model override")
            model = model.strip()
        if execution_mode is not None:
            if not isinstance(execution_mode, str) or execution_mode not in VALID_ACP_MODES:
                raise ValueError(f"unsupported execution_mode: {execution_mode!r}")
        if thread_id:
            owned = self.store.db.execute(
                "SELECT 1 FROM tasks WHERE env=? AND actor=? AND cid=? "
                "AND workspace=? AND thread_id=?",
                (env_name, actor.key, actor.conversation_id, workspace, thread_id),
            ).fetchone()
            if not owned:
                raise PermissionError("thread is not owned in this workspace")
        task = self.store.create_task(
            env=env_name,
            actor=actor.key,
            platform=actor.platform,
            umo=actor.umo,
            cid=actor.conversation_id,
            workspace=workspace,
            text=text,
            request_key=request_key,
            mode="new" if mode == "queue" else mode,
            parent_thread_id=thread_id,
            model=model,
            execution_mode=execution_mode,
        )
        if task["status"] != "submitted" or task["thread_id"] or task["id"] in self._scheduled:
            return task
        self._scheduled.add(task["id"])
        lock = self._locks.setdefault((env_name, workspace), asyncio.Lock())
        reservation_event = self._reservation_events.get((env_name, workspace))
        if reservation_event is None:
            reservation_event = asyncio.Event()
            reservation_event.set()
            self._reservation_events[(env_name, workspace)] = reservation_event
        if not reservation_event.is_set() or lock.locked():
            self.store.update(task["id"], status="queued")
        work = self._run(
            task["id"],
            env,
            actor,
            workspace,
            mode,
            thread_id,
            lock,
            model=model,
            execution_mode=execution_mode,
        )
        job = asyncio.create_task(work)
        self._tasks.add(job)
        job.add_done_callback(self._tasks.discard)
        job.add_done_callback(lambda _t, tid=task["id"]: self._scheduled.discard(tid))
        return self.store.task(task["id"]) or task

    def _effective_policy_matches(self, response: Any, env: Environment, workspace: str) -> bool:
        if not isinstance(response, dict):
            return False
        cwd = env.workspaces[workspace]
        sandbox = response.get("sandbox")
        expected_type = {
            "workspace-write": "workspaceWrite",
            "read-only": "readOnly",
            "danger-full-access": "dangerFullAccess",
        }.get(env.sandbox)
        if response.get("cwd") != cwd or response.get("approvalPolicy") != env.approval:
            return False
        reviewer = response.get("approvalsReviewer")
        if env.approvals_reviewer == "auto_review":
            if reviewer not in {"auto_review", "guardian_subagent"}:
                return False
        elif reviewer != env.approvals_reviewer:
            return False
        if not isinstance(sandbox, dict) or sandbox.get("type") != expected_type:
            return False
        roots = sandbox.get("writableRoots")
        if env.sandbox == "workspace-write":
            if not isinstance(roots, list) or any(root != cwd for root in roots):
                return False
            if sandbox.get("networkAccess") is not False:
                return False
        return True

    async def _run(
        self,
        task_id: str,
        env: Environment,
        actor: Actor,
        workspace: str,
        mode: str,
        thread_id: str | None,
        lock: asyncio.Lock,
        *,
        model: str | None = None,
        execution_mode: str | None = None,
    ) -> None:
        _ = actor
        key = (env.name, workspace)
        reservation = self._reservation_events.get(key)
        if reservation is None:
            reservation = asyncio.Event()
            reservation.set()
            self._reservation_events[key] = reservation
        elif key not in self._uncertain and not reservation.is_set():
            reservation.set()
        await reservation.wait()
        async with lock:
            task = self.store.task(task_id)
            if not task or task["status"] == "interrupted":
                return
            self.store.update(task_id, status="running")
            try:
                await env.adapter.run_task(
                    self,
                    task_id,
                    env,
                    workspace,
                    mode,
                    thread_id,
                    model=model,
                    execution_mode=execution_mode,
                )
            except Exception as exc:
                self.store.update(task_id, status="submission_unknown", error=str(exc))

    def _fail_without_turn(self, task_id: str, error: str) -> None:
        self.store.update(task_id, status="failed", error=error)
        current = self.store.task(task_id)
        if current:
            env = self.environments.get(current["env"])
            source = env.adapter.webhook_source if env else "codex"
            self._emit_event(
                {
                    "source": source,
                    "kind": "ticket.failed",
                    "principal": current["actor"],
                    "dedupeKey": f"{source}:{task_id}:failed",
                    "timestamp": time.time(),
                    "payload": {
                        "env": current["env"],
                        "backend": env.backend if env else "codex",
                        "workspace": current["workspace"],
                        "taskId": task_id,
                        "threadId": current["thread_id"],
                        "turnId": current["turn_id"],
                        "status": "failed",
                        "finalText": "",
                        "finalTextBytes": 0,
                        "finalTextTruncated": False,
                        "error": bounded_text(error, MAX_WEBHOOK_ERROR_BYTES),
                    },
                }
            )

    async def _notification(self, env: Environment, method: str, params: Any) -> None:
        await env.adapter.handle_notification(self, env, method, params)

    def _finish(self, task_id: str, turn: dict[str, Any]) -> None:
        status = turn.get("status")
        if status not in {"completed", "failed", "interrupted"}:
            return
        current = self.store.task(task_id)
        if (
            current
            and current["status"] in {"completed", "failed", "interrupted"}
            and current["result"]
        ):
            return
        canonical_messages = [
            item.get("text", "")
            for item in turn.get("items", [])
            if item.get("type") == "agentMessage" and item.get("phase") == "final_answer"
        ]
        final_text = (
            turn.get("finalText")
            or (canonical_messages[-1] if canonical_messages else "")
            or self._final_text.get(task_id, "")
        )
        final_bytes = len(final_text.encode("utf-8")) if isinstance(final_text, str) else 0
        text_truncated = final_bytes > MAX_RESULT_TEXT
        if text_truncated:
            final_text = bounded_text(final_text, MAX_RESULT_TEXT)
        result: dict[str, Any] = {
            "turn": {key: turn[key] for key in ("id", "status", "stopReason") if key in turn},
            "finalText": final_text,
            "nativeEvidence": self._native_evidence(task_id),
        }
        if turn.get("error") is not None:
            result["turn"]["error"] = self._bounded_value(turn["error"], 2048)
        if text_truncated:
            result["finalTextTruncated"] = True
            result["finalTextOriginalBytes"] = final_bytes
        self.store.finish(task_id, status, result, turn.get("error"))
        key = (current["env"], current["workspace"]) if current else None
        if key:
            if self._uncertain.get(key) == task_id:
                self._uncertain.pop(key, None)
            self._reservation_events.setdefault(key, asyncio.Event()).set()
        waiter = self._completion.get(task_id)
        if waiter and not waiter.done():
            waiter.set_result(result)
        if current:
            env = self.environments.get(current["env"])
            source = env.adapter.webhook_source if env else "codex"
            webhook_text = (
                bounded_text(final_text, MAX_WEBHOOK_FINAL_TEXT)
                if isinstance(final_text, str)
                else ""
            )
            webhook_truncated = final_bytes > MAX_WEBHOOK_FINAL_TEXT or text_truncated
            webhook_error = (
                self._bounded_value(turn.get("error"), MAX_WEBHOOK_ERROR_BYTES)
                if turn.get("error") is not None
                else None
            )
            self._emit_event(
                {
                    "source": source,
                    "kind": f"ticket.{status}",
                    "principal": current["actor"],
                    "dedupeKey": f"{source}:{task_id}:{status}",
                    "timestamp": time.time(),
                    "payload": {
                        "env": current["env"],
                        "backend": env.backend if env else "codex",
                        "workspace": current["workspace"],
                        "taskId": task_id,
                        "threadId": current["thread_id"],
                        "turnId": current["turn_id"],
                        "status": status,
                        "finalText": webhook_text,
                        "finalTextBytes": final_bytes,
                        "finalTextTruncated": webhook_truncated,
                        "error": webhook_error,
                    },
                }
            )

    @staticmethod
    def _bounded_value(value: Any, max_bytes: int = 8192) -> Any:
        return bounded_value(value, max_bytes)

    def _native_evidence(self, task_id: str) -> dict[str, Any]:
        task = self.store.task(task_id)
        env = self.environments.get(task["env"]) if task else None
        if env is not None:
            return env.adapter.extract_native_evidence(self, task_id)
        return self._codex_native_evidence(task_id)

    def _codex_native_evidence(self, task_id: str) -> dict[str, Any]:
        """Summarize observed App Server evidence without mixing it into model text."""
        rows = self.store.db.execute(
            "SELECT seq,payload FROM events "
            "WHERE task_id=? AND json_extract(payload,'$.method') IN (?,?,?,?,?) "
            "ORDER BY seq DESC LIMIT ?",
            (
                task_id,
                "turn/plan/updated",
                "turn/diff/updated",
                "thread/tokenUsage/updated",
                "item/completed",
                "item/historySnapshot",
                501,
            ),
        ).fetchall()
        evidence: dict[str, Any] = {}
        command_items: list[dict[str, Any]] = []
        for row in reversed(rows):
            record = json.loads(row["payload"])
            method, params = record.get("method"), record.get("params", {})
            if method == "turn/plan/updated":
                evidence["plan"] = {
                    "turnId": params.get("turnId"),
                    "eventCursor": row["seq"],
                    "explanation": self._bounded_value(params.get("explanation"), 2048),
                    "steps": self._bounded_value(params.get("plan", []), 8192),
                }
            elif method == "turn/diff/updated":
                evidence["diff"] = {
                    "turnId": params.get("turnId"),
                    "eventCursor": row["seq"],
                    "content": self._bounded_value(params.get("diff", ""), 8192),
                }
            elif method == "thread/tokenUsage/updated":
                evidence["usage"] = {
                    "turnId": params.get("turnId"),
                    "eventCursor": row["seq"],
                    "tokenUsage": self._bounded_value(params.get("tokenUsage", {}), 4096),
                }
            elif method in {"item/completed", "item/historySnapshot"}:
                item = params.get("item", {})
                if isinstance(item, dict) and item.get("type") == "commandExecution":
                    observed = {}
                    for key in (
                        "id",
                        "status",
                        "command",
                        "exitCode",
                        "durationMs",
                        "aggregatedOutput",
                    ):
                        if key in item:
                            max_bytes = 1024 if key in {"command", "aggregatedOutput"} else 512
                            observed[key] = self._bounded_value(item[key], max_bytes)
                    command_items.append(
                        {
                            "source": (
                                "native_item_completed"
                                if method == "item/completed"
                                else "native_history_item"
                            ),
                            "eventCursor": row["seq"],
                            "turnId": params.get("turnId"),
                            "observed": observed,
                        }
                    )
        if command_items:
            clipped = command_items[-MAX_EVIDENCE_ITEMS:]
            evidence["commandExecutions"] = clipped
            if len(command_items) > MAX_EVIDENCE_ITEMS:
                evidence["commandExecutionsTruncated"] = True
                evidence["commandExecutionsOmitted"] = len(command_items) - MAX_EVIDENCE_ITEMS
        if len(rows) == 501:
            evidence["evidenceHistoryTruncated"] = True
        return evidence

    async def _server_request(
        self, env: Environment, method: str, params: Any, request_id: Any = None
    ) -> Any:
        return await env.adapter.handle_server_request(self, env, method, params, request_id)

    async def _register_and_wait_interaction(
        self,
        *,
        env: Environment,
        task_id: str,
        tid: str,
        method: str,
        params: dict[str, Any],
        request_id: Any = None,
    ) -> Any:
        serialized = json.dumps(params, sort_keys=True)
        existing = next(
            (
                row
                for row in self.store.db.execute(
                    "SELECT id,state,params,response FROM interactions "
                    "WHERE task_id=? AND method=? ORDER BY rowid DESC",
                    (task_id, method),
                )
                if row["params"] == serialized
            ),
            None,
        )
        if existing and existing["state"] == "resolved":
            return json.loads(existing["response"] or "{}")
        newly_created = False
        if existing and existing["state"] == "pending":
            interaction_id = existing["id"]
            self.store.db.execute(
                "UPDATE interactions SET generation=?,request_id=? WHERE id=?",
                (
                    env.generation,
                    f"{env.name}:{env.generation}:{tid}:{request_id}"
                    if request_id is not None
                    else None,
                    interaction_id,
                ),
            )
        else:
            newly_created = True
            interaction_id = str(uuid.uuid4())
            self.store.db.execute(
                "INSERT INTO interactions("
                "id,task_id,generation,method,params,state,response,request_id) "
                "VALUES(?,?,?,?,?,?,NULL,?)",
                (
                    interaction_id,
                    task_id,
                    env.generation,
                    method,
                    serialized,
                    "pending",
                    f"{env.name}:{env.generation}:{tid}:{request_id}"
                    if request_id is not None
                    else None,
                ),
            )
            self.store.event(
                task_id, {"interaction": interaction_id, "method": method, "params": params}
            )
        if newly_created:
            task = self.store.task(task_id)
            if task:
                source = env.adapter.webhook_source
                self._emit_event(
                    {
                        "source": source,
                        "kind": "ticket.interaction_required",
                        "principal": task["actor"],
                        "dedupeKey": f"{source}:{task_id}:interaction:{interaction_id}",
                        "timestamp": time.time(),
                        "payload": {
                            "env": env.name,
                            "backend": env.backend,
                            "workspace": task["workspace"],
                            "taskId": task_id,
                            "threadId": tid,
                            "interactionId": interaction_id,
                            "method": method,
                            "params": self._bounded_value(params, 2048),
                        },
                    }
                )
        future = self._interaction_waiters.get(interaction_id)
        if not future or future.done():
            future = asyncio.get_running_loop().create_future()
            self._interaction_waiters[interaction_id] = future
        return await future

    @staticmethod
    def _validate_mcp_content(params: dict[str, Any], content: Any) -> dict[str, Any]:
        if params.get("mode") != "form" or not isinstance(content, dict):
            raise ValueError("only schema-backed MCP form elicitation can be accepted")
        schema = params.get("requestedSchema")
        if not isinstance(schema, dict) or not isinstance(schema.get("properties"), dict):
            raise ValueError("unsupported MCP form schema")
        fields = schema["properties"]
        if set(content) - set(fields) or set(schema.get("required", [])) - set(content):
            raise ValueError("MCP form content has missing or unknown fields")
        for name, value in content.items():
            field_schema = fields[name]
            if not isinstance(field_schema, dict):
                raise ValueError(f"unsupported field schema for {name}")
            supported_keys = {
                "type",
                "title",
                "description",
                "default",
                "enum",
                "oneOf",
                "minimum",
                "maximum",
                "minLength",
                "maxLength",
                "items",
                "minItems",
                "maxItems",
            }
            if set(field_schema) - supported_keys:
                raise ValueError(f"unsupported schema constraint for {name}")
            if field_schema.get("type") not in {"string", "number", "integer", "boolean", "array"}:
                raise ValueError(f"unsupported schema type for {name}")
            if isinstance(field_schema.get("enum"), list) and value not in field_schema["enum"]:
                raise ValueError(f"invalid choice for {name}")
            if isinstance(field_schema.get("oneOf"), list) and value not in [
                x.get("const") for x in field_schema["oneOf"] if isinstance(x, dict)
            ]:
                raise ValueError(f"invalid choice for {name}")
            if field_schema.get("type") == "string":
                if not isinstance(value, str):
                    raise ValueError(f"{name} must be text")
                if len(value) < field_schema.get("minLength", 0) or len(value) > field_schema.get(
                    "maxLength", float("inf")
                ):
                    raise ValueError(f"{name} has invalid text length")
            if field_schema.get("type") in {"number", "integer"}:
                if (
                    isinstance(value, bool)
                    or not isinstance(value, (int, float))
                    or (field_schema.get("type") == "integer" and not isinstance(value, int))
                ):
                    raise ValueError(f"{name} must be numeric")
                if value < field_schema.get("minimum", float("-inf")) or value > field_schema.get(
                    "maximum", float("inf")
                ):
                    raise ValueError(f"{name} is outside its allowed range")
            if field_schema.get("type") == "boolean" and not isinstance(value, bool):
                raise ValueError(f"{name} must be boolean")
            if isinstance(field_schema.get("items"), dict):
                if not isinstance(value, list):
                    raise ValueError(f"{name} must be a list")
                if len(value) < field_schema.get("minItems", 0) or len(value) > field_schema.get(
                    "maxItems", float("inf")
                ):
                    raise ValueError(f"{name} has an invalid number of selections")
                item_enum = field_schema["items"].get("enum")
                if item_enum and any(item not in item_enum for item in value):
                    raise ValueError(f"invalid selection for {name}")
        return content

    async def act(
        self, env_name: str, task_id: str, actor: Actor, action: str, payload: Any = None
    ) -> dict[str, Any]:
        task = self._owned(env_name, task_id, actor)
        env = self.environments[env_name]
        if action == "cancel":
            if task["status"] in {"queued", "submitted"} and not task["thread_id"]:
                self.store.update(
                    task_id, status="interrupted", error="cancelled before native submission"
                )
                return self.task_view(env_name, task_id, actor)
            await env.adapter.cancel(self, env, task)
        elif action == "steer":
            await env.adapter.steer(self, env, task, payload)
        elif action in {"answer", "approve", "deny"}:
            interaction_id = payload.get("interactionId") if isinstance(payload, dict) else None
            row = self.store.db.execute(
                "SELECT * FROM interactions WHERE id=? AND task_id=?", (interaction_id, task_id)
            ).fetchone()
            if not row or row["state"] != "pending" or row["generation"] != env.generation:
                raise ValueError("interaction is expired, already handled, or unknown")
            result = env.adapter.build_interaction_response(self, env, row, action, payload)
            self.store.db.execute(
                "UPDATE interactions SET state='resolved',response=? WHERE id=?",
                (json.dumps(result), interaction_id),
            )
            fut = self._interaction_waiters.pop(interaction_id, None)
            if not fut or fut.done():
                raise ValueError("native interaction is no longer waiting")
            fut.set_result(result)
        else:
            raise ValueError("unsupported action")
        return self.store.task(task_id) or task

    def task_view(
        self,
        env_name: str,
        task_id: str,
        actor: Actor,
        *,
        cursor: int = 0,
        limit: int = 20,
        interaction_offset: int = 0,
        interaction_limit: int = 20,
    ) -> dict[str, Any]:
        task = self._owned(env_name, task_id, actor)
        if isinstance(cursor, bool) or not isinstance(cursor, int) or cursor < 0:
            raise ValueError("cursor must be a non-negative integer")
        if (
            isinstance(limit, bool)
            or not isinstance(limit, int)
            or not 0 <= limit <= MAX_EVENT_PAGE
        ):
            raise ValueError(f"limit must be between 0 and {MAX_EVENT_PAGE}")
        if (
            isinstance(interaction_offset, bool)
            or not isinstance(interaction_offset, int)
            or interaction_offset < 0
        ):
            raise ValueError("interaction_offset must be a non-negative integer")
        if (
            isinstance(interaction_limit, bool)
            or not isinstance(interaction_limit, int)
            or not 1 <= interaction_limit <= 20
        ):
            raise ValueError("interaction_limit must be between 1 and 20")
        result = self._parse_json_value(task["result"])
        error = self._parse_json_value(task["error"])
        view: dict[str, Any] = {
            k: task[k]
            for k in (
                "id",
                "env",
                "workspace",
                "thread_id",
                "turn_id",
                "status",
                "created",
                "updated",
            )
        }
        view["result"] = result
        view["error"] = self._bounded_value(error, 2048) if error is not None else None
        evidence = self._native_evidence(task_id)
        if evidence:
            view["nativeEvidence"] = evidence
        view["events"] = self.store.events_page(
            task_id,
            cursor=cursor,
            limit=limit,
            max_event_bytes=MAX_EVENT_BYTES,
            max_page_bytes=MAX_EVENT_PAGE_BYTES,
        )
        pending = self.store.db.execute(
            "SELECT id,method,params FROM interactions "
            "WHERE task_id=? AND generation=? AND state='pending' ORDER BY rowid",
            (task_id, self.environments[env_name].generation),
        ).fetchall()
        view["interactions"] = []
        end = interaction_offset + interaction_limit
        env = self.environments[env_name]
        for row in pending[interaction_offset:end]:
            native = json.loads(row["params"])
            item: dict[str, Any] = {
                "id": row["id"],
                "method": row["method"],
                "params": self._bounded_value(native, 2048),
            }
            env.adapter.enrich_interaction_view(row, native, item)
            view["interactions"].append(item)
        more = len(pending) > end
        view["interactionsPage"] = {
            "offset": interaction_offset,
            "nextOffset": end if more else None,
            "hasMore": more,
            "total": len(pending),
        }
        if more:
            view["interactionsTruncated"] = True
            view["interactionsOmitted"] = len(pending) - end
        return view

    @staticmethod
    def _parse_json_value(value: Any) -> Any:
        if not isinstance(value, str):
            return value
        try:
            return json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return value

    async def wait_task(
        self,
        env_name: str,
        task_id: str,
        actor: Actor,
        wait_seconds: float = 0,
        *,
        cursor: int = 0,
        limit: int = 20,
        interaction_offset: int = 0,
    ) -> dict[str, Any]:
        self._owned(env_name, task_id, actor)
        if (
            isinstance(wait_seconds, bool)
            or not isinstance(wait_seconds, (int, float))
            or not 0 <= wait_seconds <= MAX_WAIT_SECONDS
        ):
            raise ValueError(f"wait_seconds must be between 0 and {MAX_WAIT_SECONDS}")
        deadline = asyncio.get_running_loop().time() + float(wait_seconds)
        terminal = {"completed", "failed", "interrupted"}
        while wait_seconds:
            task = self.store.task(task_id)
            if not task or task["status"] in terminal:
                break
            pending = self.store.db.execute(
                "SELECT 1 FROM interactions WHERE task_id=? AND generation=? AND state='pending' "
                "LIMIT 1",
                (task_id, self.environments[env_name].generation),
            ).fetchone()
            if pending:
                break
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            waiter = self._completion.get(task_id)
            if waiter:
                try:
                    await asyncio.wait_for(asyncio.shield(waiter), min(0.25, remaining))
                except TimeoutError:
                    pass
            else:
                await asyncio.sleep(min(0.05, remaining))
        return self.task_view(
            env_name,
            task_id,
            actor,
            cursor=cursor,
            limit=limit,
            interaction_offset=interaction_offset,
        )

    async def sessions(
        self,
        env_name: str,
        actor: Actor,
        *,
        workspace: str | None = None,
        query: str = "",
        scope: str = "owned",
        archived: bool = False,
        limit: int = DEFAULT_SESSION_LIMIT,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        env = self._check(env_name, actor)
        if workspace is not None and workspace not in env.workspaces:
            raise ValueError("unknown workspace alias")
        if type(limit) is not int or not 1 <= limit <= MAX_SESSION_LIMIT:
            raise ValueError(f"limit must be between 1 and {MAX_SESSION_LIMIT}")
        if len(query) > MAX_QUERY or (query and not query.strip()):
            raise ValueError("invalid session query")
        if scope == "native":
            if (
                env.backend != "codex"
                or not self._admin(env, actor)
                or not workspace
                or workspace not in env.native_history_workspaces
            ):
                raise PermissionError("choose an authorized nativeHistoryWorkspaces alias")
            return await env.adapter.native_sessions(
                self, env, workspace, query.strip(), archived, limit, cursor
            )
        if scope != "owned" or archived:
            raise ValueError("archived is only available for scope=native")
        return owned_sessions(
            self.store.db,
            env_name,
            actor.key,
            actor.conversation_id,
            workspace=workspace,
            query=query.strip(),
            limit=limit,
            cursor=cursor,
        )

    async def _hold_recovered(
        self, task: dict[str, Any], env: Environment, on_complete: Callable[[], Awaitable[None]]
    ) -> None:
        key = (env.name, task["workspace"])
        lock = self._locks.setdefault(key, asyncio.Lock())
        ready = asyncio.Event()

        async def hold() -> None:
            async with lock:
                waiter = asyncio.get_running_loop().create_future()
                self._completion[task["id"]] = waiter
                ready.set()
                await waiter
                self._completion.pop(task["id"], None)
                await on_complete()

        job = asyncio.create_task(hold())
        self._tasks.add(job)
        job.add_done_callback(self._tasks.discard)
        await ready.wait()

    async def recover(self, env_name: str | None = None) -> None:
        """Reconcile history before restoring writers and known-safe queued work."""
        rows = self.store.db.execute(
            "SELECT * FROM tasks WHERE status IN "
            "('submitted','queued','running','waiting_approval','waiting_input',"
            "'reconnecting','submission_unknown','cancelling') ORDER BY created"
        ).fetchall()
        queued: list[tuple[dict[str, Any], Environment]] = []
        active: list[tuple[dict[str, Any], Environment]] = []
        for raw in rows:
            task = dict(raw)
            env = self.environments.get(task["env"])
            if (env_name and task["env"] != env_name) or not env or env.client.is_closed:
                continue
            key = (env.name, task["workspace"])
            authorized = task["actor"] in env.admins or task["actor"] in env.allowlist
            if (
                task["status"] in {"queued", "submitted"}
                and not task["thread_id"]
                and task["thread_start_phase"] == "not_started"
            ):
                if authorized:
                    queued.append((task, env))
                else:
                    self.store.update(
                        task["id"],
                        status="failed",
                        error="queued task owner is no longer authorized",
                    )
                continue
            self._reservation_events.setdefault(key, asyncio.Event()).clear()
            if not authorized:
                self._uncertain[key] = task["id"]
                self.store.update(
                    task["id"],
                    status="submission_unknown",
                    error="workspace reserved; owner ACL must be restored before reconciliation",
                )
                continue
            if task["thread_id"]:
                active.append((task, env))
            else:
                self._uncertain[key] = task["id"]
                self.store.update(
                    task["id"],
                    status="submission_unknown",
                    error="submission intent requires native reconciliation",
                )
        for task, env in active:
            key = (env.name, task["workspace"])
            try:
                should_requeue, requeue_task = await env.adapter.recover_active(self, task, env)
                if should_requeue and requeue_task:
                    queued.append((requeue_task, env))
            except Exception as exc:
                self._uncertain[key] = task["id"]
                self.store.update(task["id"], status="reconnecting", error=str(exc))
        for task, env in queued:
            key = (env.name, task["workspace"])
            lock = self._locks.setdefault(key, asyncio.Lock())
            actor = Actor(
                task["platform"], task["umo"], task["actor"].split(":", 2)[-1], task["cid"]
            )
            job = asyncio.create_task(
                self._run(
                    task["id"],
                    env,
                    actor,
                    task["workspace"],
                    task["mode"],
                    task["parent_thread_id"],
                    lock,
                    model=task.get("model"),
                    execution_mode=task.get("execution_mode"),
                )
            )
            self._tasks.add(job)
            job.add_done_callback(self._tasks.discard)

    def mark_disconnected(self, env_name: str) -> None:
        rows = self.store.db.execute(
            "SELECT id,workspace FROM tasks WHERE env=? AND status IN "
            "('running','waiting_approval','waiting_input','cancelling')",
            (env_name,),
        ).fetchall()
        for row in rows:
            key = (env_name, row["workspace"])
            self._reservation_events.setdefault(key, asyncio.Event()).clear()
            self._uncertain[key] = row["id"]
            self.store.update(
                row["id"],
                status="reconnecting",
                error="native transport disconnected; reconciling before queue resume",
            )

    async def replace_client(self, env_name: str, client: JsonRpcClient) -> None:
        env = self.environments[env_name]
        previous = env.client
        if previous is not client:
            await previous.close()
        env.client = client
        env.generation += 1
        client.handlers(
            notification=lambda method, params, e=env: self._notification(e, method, params),
            request=lambda method, params, request_id=None, e=env: self._server_request(
                e, method, params, request_id
            ),
        )

    async def close(self) -> None:
        for job in self._tasks:
            job.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self.store.db.execute(
            "UPDATE tasks SET status='reconnecting', "
            "error='server shutdown; remote turn may continue',updated=strftime('%s','now') "
            "WHERE status IN ('running','waiting_approval','waiting_input','cancelling')"
        )
        for env in self.environments.values():
            await env.client.close()

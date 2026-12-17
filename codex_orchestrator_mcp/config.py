"""Validated configuration loader for codex-orchestrator-mcp."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .backends import VALID_ACP_MODES, VALID_BACKENDS
from .service import VALID_APPROVALS, VALID_REVIEWERS, VALID_SANDBOXES, Actor
from .transport import read_secret_file
from .webhook import WebhookConfig

VALID_TOOL_PREFIXES = {"codex", "worker"}


@dataclass(frozen=True)
class EnvironmentConfig:
    name: str
    transport: str
    workspaces: dict[str, str]
    backend: str = "codex"
    url: str | None = None
    command: list[str] | None = None
    cwd: str | None = None
    token_file: str | None = None
    private_ws_opt_in: bool = False
    required: bool = True
    host_label: str | None = None
    admins: tuple[str, ...] = ()
    allowlist: tuple[str, ...] = ()
    sandbox: str = "workspace-write"
    approval: str = "on-request"
    approvals_reviewer: str = "user"
    default_mode: str | None = None
    default_model: str | None = None
    native_history_workspaces: tuple[str, ...] = ()


@dataclass(frozen=True)
class ServerConfig:
    database: str
    environments: tuple[EnvironmentConfig, ...]
    default_actor: Actor = field(
        default_factory=lambda: Actor("mcp", "default", "operator", "default", role="admin")
    )
    allow_interaction_responses: bool = False
    http_bearer_token_file: str | None = None
    http_bearer_token: str | None = None
    webhook: WebhookConfig | None = None
    tool_prefix: str = "codex"

    def resolve_http_token(self) -> str | None:
        token = os.environ.get("CODEX_MCP_BEARER_TOKEN") or self.http_bearer_token
        if not token and self.http_bearer_token_file:
            token = read_secret_file(self.http_bearer_token_file)
        if not token:
            token_file_env = os.environ.get("CODEX_MCP_BEARER_TOKEN_FILE")
            if token_file_env:
                token = read_secret_file(token_file_env)
        if token is not None:
            if len(token) < 24 or any(not 33 <= ord(c) <= 126 for c in token):
                raise ValueError("HTTP bearer token must be at least 24 printable ASCII characters")
        return token


def _parse_actor(raw: Any) -> Actor:
    if raw is None:
        return Actor("mcp", "default", "operator", "default", role="admin")
    if isinstance(raw, str):
        parts = raw.split(":", 2)
        if len(parts) == 3:
            return Actor(parts[0], parts[1], parts[2], "default", role="admin")
        return Actor("mcp", "default", raw, "default", role="admin")
    if isinstance(raw, dict):
        return Actor(
            platform=str(raw.get("platform", "mcp")),
            umo=str(raw.get("umo", "default")),
            user_id=str(raw.get("user_id", "operator")),
            conversation_id=str(raw.get("conversation_id", "default")),
            role=str(raw.get("role", "admin")),
        )
    raise ValueError("default_actor must be a string or object")


def load_config(path: str | Path) -> ServerConfig:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("config root must be a JSON object")

    default_actor = _parse_actor(raw.get("default_actor"))
    database = str(raw.get("database", "./codex-orchestrator.sqlite3"))

    raw_envs = raw.get("environments")
    if not isinstance(raw_envs, list) or not raw_envs:
        raise ValueError("config must define at least one environment")

    seen: set[str] = set()
    envs: list[EnvironmentConfig] = []
    for item in raw_envs:
        if not isinstance(item, dict):
            raise ValueError("environment entry must be an object")
        name = str(item.get("name", "")).strip()
        if not name or name in seen:
            raise ValueError(f"invalid or duplicate environment name: {name!r}")
        seen.add(name)

        backend = str(item.get("backend", "codex")).strip().lower()
        if backend not in VALID_BACKENDS:
            raise ValueError(f"unsupported backend {backend!r} in environment {name}")

        transport = str(item.get("transport", "websocket"))
        if transport not in {"websocket", "stdio"}:
            raise ValueError(f"unsupported transport {transport!r} in environment {name}")
        url = item.get("url")
        command = item.get("command")
        if transport == "websocket" and (not isinstance(url, str) or not url.strip()):
            raise ValueError(f"websocket environment {name} requires url")
        if transport == "stdio" and (
            not isinstance(command, list)
            or not command
            or not all(isinstance(part, str) and part for part in command)
        ):
            raise ValueError(f"stdio environment {name} requires non-empty command list")

        workspaces = item.get("workspaces")
        if not isinstance(workspaces, dict) or not workspaces:
            raise ValueError(f"environment {name} requires at least one workspace alias")
        clean_workspaces: dict[str, str] = {}
        for alias, target in workspaces.items():
            if not isinstance(alias, str) or not alias.strip() or not isinstance(target, str):
                raise ValueError(f"invalid workspace mapping in environment {name}")
            if not os.path.isabs(target):
                raise ValueError(f"workspace path for {alias} must be absolute")
            clean_workspaces[alias.strip()] = target

        native_history = item.get("native_history_workspaces", [])
        if (
            not isinstance(native_history, list)
            or any(not isinstance(w, str) or w not in clean_workspaces for w in native_history)
            or (native_history and backend != "codex")
        ):
            raise ValueError(f"invalid native_history_workspaces in environment {name}")

        sandbox = str(item.get("sandbox", "workspace-write"))
        if sandbox not in VALID_SANDBOXES:
            raise ValueError(f"unsupported sandbox {sandbox!r} in environment {name}")
        approval = str(item.get("approval", "on-request"))
        if approval not in VALID_APPROVALS:
            raise ValueError(f"unsupported approval {approval!r} in environment {name}")
        reviewer = str(item.get("approvals_reviewer", "user"))
        if reviewer not in VALID_REVIEWERS:
            raise ValueError(f"unsupported approvals_reviewer {reviewer!r} in environment {name}")

        required = item.get("required", True)
        if not isinstance(required, bool):
            raise ValueError(f"invalid required flag in environment {name}")
        default_mode = item.get("default_mode")
        if backend == "pi" and default_mode is not None:
            raise ValueError(f"Pi environment {name} does not support execution modes")
        if default_mode is not None:
            if not isinstance(default_mode, str) or default_mode not in VALID_ACP_MODES:
                raise ValueError(f"unsupported default_mode {default_mode!r} in environment {name}")
        default_model = item.get("default_model")
        if default_model is not None:
            if not isinstance(default_model, str) or not default_model.strip():
                raise ValueError(f"invalid default_model in environment {name}")
            default_model = default_model.strip()

        admins = [str(x) for x in item.get("admins", [])]
        allowlist = [str(x) for x in item.get("allowlist", [])]
        # Ensure recovery recognizes the configured operator actor when ACL lists are left empty.
        if not admins and not allowlist:
            admins = [default_actor.key]

        envs.append(
            EnvironmentConfig(
                name=name,
                backend=backend,
                transport=transport,
                workspaces=clean_workspaces,
                url=url,
                command=command,
                cwd=item.get("cwd"),
                token_file=item.get("token_file"),
                private_ws_opt_in=bool(item.get("private_ws_opt_in", False)),
                required=required,
                native_history_workspaces=tuple(native_history),
                host_label=item.get("host_label"),
                admins=tuple(admins),
                allowlist=tuple(allowlist),
                sandbox=sandbox,
                approval=approval,
                approvals_reviewer=reviewer,
                default_mode=default_mode,
                default_model=default_model,
            )
        )

    webhook_cfg: WebhookConfig | None = None
    raw_webhook = raw.get("webhook")
    if raw_webhook is not None:
        if not isinstance(raw_webhook, dict) or not raw_webhook.get("url"):
            raise ValueError("webhook must be an object with url")
        webhook_cfg = WebhookConfig(
            url=str(raw_webhook["url"]),
            token_file=raw_webhook.get("token_file"),
            token=raw_webhook.get("token"),
            timeout_seconds=float(raw_webhook.get("timeout_seconds", 5.0)),
            max_retries=int(raw_webhook.get("max_retries", 2)),
            private_http_opt_in=bool(raw_webhook.get("private_http_opt_in", False)),
        )
        webhook_cfg.validate()

    tool_prefix = str(raw.get("tool_prefix", "codex")).strip()
    if tool_prefix not in VALID_TOOL_PREFIXES:
        allowed = sorted(VALID_TOOL_PREFIXES)
        raise ValueError(f"unsupported tool_prefix {tool_prefix!r}; expected one of {allowed}")

    return ServerConfig(
        database=database,
        environments=tuple(envs),
        default_actor=default_actor,
        allow_interaction_responses=bool(raw.get("allow_interaction_responses", False)),
        http_bearer_token_file=raw.get("http_bearer_token_file"),
        http_bearer_token=raw.get("http_bearer_token"),
        webhook=webhook_cfg,
        tool_prefix=tool_prefix,
    )

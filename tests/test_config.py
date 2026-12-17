"""Tests for configuration validation and secret file permission checks."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from codex_orchestrator_mcp.config import load_config
from codex_orchestrator_mcp.transport import read_secret_file
from codex_orchestrator_mcp.webhook import WebhookConfig


def _base_config(tmp_path: Path) -> dict:
    return {
        "database": str(tmp_path / "tasks.sqlite3"),
        "environments": [
            {
                "name": "codex-host",
                "transport": "websocket",
                "url": "ws://127.0.0.1:14550",
                "workspaces": {"sandbox": str(tmp_path)},
                "sandbox": "workspace-write",
                "approval": "on-request",
                "approvals_reviewer": "auto_review",
            }
        ],
    }


def test_load_valid_config_sets_default_admin(tmp_path: Path) -> None:
    cfg_path = tmp_path / "config.json"
    cfg_path.write_text(json.dumps(_base_config(tmp_path)), encoding="utf-8")
    cfg = load_config(cfg_path)
    assert cfg.environments[0].name == "codex-host"
    assert cfg.environments[0].approvals_reviewer == "auto_review"
    assert cfg.default_actor.key in cfg.environments[0].admins


def test_rejects_relative_workspace_path(tmp_path: Path) -> None:
    data = _base_config(tmp_path)
    data["environments"][0]["workspaces"]["sandbox"] = "relative/path"
    cfg_path = tmp_path / "config.json"
    cfg_path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(ValueError, match="absolute"):
        load_config(cfg_path)


def test_rejects_invalid_reviewer(tmp_path: Path) -> None:
    data = _base_config(tmp_path)
    data["environments"][0]["approvals_reviewer"] = "magic"
    cfg_path = tmp_path / "config.json"
    cfg_path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(ValueError, match="approvals_reviewer"):
        load_config(cfg_path)


def test_secret_file_permissions(tmp_path: Path) -> None:
    token_file = tmp_path / "token"
    token_file.write_text("abcdefghijklmnopqrstuvwxyz012345\n", encoding="utf-8")

    os.chmod(token_file, 0o600)
    assert read_secret_file(str(token_file)) == "abcdefghijklmnopqrstuvwxyz012345"

    # Read-only group mount (root:10001 0440 pattern in Docker containers) is permitted.
    os.chmod(token_file, 0o440)
    assert read_secret_file(str(token_file)) == "abcdefghijklmnopqrstuvwxyz012345"

    # World-readable is rejected.
    os.chmod(token_file, 0o644)
    with pytest.raises(ValueError, match="world-accessible"):
        read_secret_file(str(token_file))

    # Group-writable is rejected.
    os.chmod(token_file, 0o660)
    with pytest.raises(ValueError, match="group-writable"):
        read_secret_file(str(token_file))


def test_http_bearer_token_validation(tmp_path: Path) -> None:
    token_file = tmp_path / "bearer.token"
    token_file.write_text("short", encoding="utf-8")
    os.chmod(token_file, 0o600)

    data = _base_config(tmp_path)
    data["http_bearer_token_file"] = str(token_file)
    cfg_path = tmp_path / "config.json"
    cfg_path.write_text(json.dumps(data), encoding="utf-8")

    cfg = load_config(cfg_path)
    with pytest.raises(ValueError, match="24"):
        cfg.resolve_http_token()


def test_webhook_config_requires_private_opt_in_for_remote_http() -> None:
    with pytest.raises(ValueError, match="private_http_opt_in"):
        WebhookConfig(url="http://service.example.test:4180/internal/v1/triggers").validate()

    WebhookConfig(
        url="http://service.example.test:4180/internal/v1/triggers",
        private_http_opt_in=True,
    ).validate()
    WebhookConfig(url="http://127.0.0.1:4180/internal/v1/triggers").validate()


def test_native_history_requires_configured_codex_aliases(tmp_path: Path) -> None:
    data = _base_config(tmp_path)
    env = data["environments"][0]
    cfg_path = tmp_path / "config.json"
    for value in ("sandbox", ["missing"], [123]):
        env["native_history_workspaces"] = value
        cfg_path.write_text(json.dumps(data))
        with pytest.raises(ValueError, match="native_history_workspaces"):
            load_config(cfg_path)
    env["native_history_workspaces"] = ["sandbox"]
    cfg_path.write_text(json.dumps(data))
    assert load_config(cfg_path).environments[0].native_history_workspaces == ("sandbox",)
    env["backend"] = "agy"
    cfg_path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="native_history_workspaces"):
        load_config(cfg_path)

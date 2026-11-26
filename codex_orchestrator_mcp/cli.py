"""CLI entrypoint for codex-orchestrator-mcp (stdio and Streamable HTTP)."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sqlite3
import sys
import time
from pathlib import Path

import uvicorn

from .config import load_config
from .server import OrchestratorRuntime, create_http_app, run_stdio_server

TERMINAL_STATUSES = frozenset({"completed", "failed", "interrupted"})


def wait_for_task_cli(
    database_path: str,
    task_id: str,
    *,
    timeout_seconds: float = 1800.0,
    poll_interval: float = 1.0,
) -> dict[str, object]:
    """Wait read-only on the WAL SQLite store until task completion or pending interaction."""
    db_file = Path(database_path).resolve()
    deadline = time.monotonic() + max(0.0, timeout_seconds)
    while True:
        if db_file.exists():
            uri = f"file:{db_file}?mode=ro"
            conn = sqlite3.connect(uri, uri=True, timeout=5.0)
            try:
                conn.row_factory = sqlite3.Row
                row = conn.execute(
                    "SELECT id, env, workspace, status, thread_id, turn_id, updated "
                    "FROM tasks WHERE id=?",
                    (task_id,),
                ).fetchone()
                if row is not None:
                    pending = conn.execute(
                        "SELECT id, method FROM interactions "
                        "WHERE task_id=? AND state='pending' ORDER BY rowid",
                        (task_id,),
                    ).fetchall()
                    if row["status"] in TERMINAL_STATUSES or pending:
                        return {
                            "task_id": row["id"],
                            "env": row["env"],
                            "workspace": row["workspace"],
                            "status": row["status"],
                            "thread_id": row["thread_id"],
                            "turn_id": row["turn_id"],
                            "reason": "pending_interaction" if pending else "terminal",
                            "pending_interactions": [
                                {"id": item["id"], "method": item["method"]} for item in pending
                            ],
                        }
            finally:
                conn.close()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return {
                "task_id": task_id,
                "status": "timeout",
                "reason": "timeout",
                "pending_interactions": [],
            }
        time.sleep(min(poll_interval, remaining))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="codex-orchestrator-mcp",
        description="Standalone MCP server for orchestrating Codex App Server workers.",
    )
    parser.add_argument(
        "--config",
        default=os.environ.get("CODEX_MCP_CONFIG"),
        help="Path to JSON config file (or set CODEX_MCP_CONFIG).",
    )
    parser.add_argument(
        "--transport",
        choices=("stdio", "http"),
        default=os.environ.get("CODEX_MCP_TRANSPORT", "stdio"),
        help="MCP transport mode: stdio (default) or http (Streamable HTTP).",
    )
    parser.add_argument(
        "--host",
        default=os.environ.get("CODEX_MCP_HOST", "127.0.0.1"),
        help="Bind host for HTTP mode (default: 127.0.0.1).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("CODEX_MCP_PORT", "4182")),
        help="Bind port for HTTP mode (default: 4182).",
    )
    parser.add_argument(
        "--stateless",
        action="store_true",
        default=os.environ.get("CODEX_MCP_STATELESS", "").lower() in {"1", "true", "yes"},
        help="Run Streamable HTTP in stateless mode (one request per session).",
    )
    parser.add_argument(
        "--json-response",
        action="store_true",
        default=os.environ.get("CODEX_MCP_JSON_RESPONSE", "").lower() in {"1", "true", "yes"},
        help="Prefer application/json responses instead of SSE streams in HTTP mode.",
    )
    parser.add_argument(
        "--no-auth-loopback",
        action="store_true",
        help="Allow unauthenticated HTTP strictly on loopback (127.0.0.1 / ::1) for local dev.",
    )
    parser.add_argument(
        "--wait-task",
        default=None,
        help=(
            "Read-only wait mode: block until task_id reaches terminal status "
            "or pending interaction."
        ),
    )
    parser.add_argument(
        "--wait-timeout",
        type=float,
        default=1800.0,
        help="Timeout in seconds for --wait-task (default: 1800).",
    )
    parser.add_argument(
        "--log-level",
        default=os.environ.get("CODEX_MCP_LOG_LEVEL", "INFO"),
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    os.umask(0o077)
    args = parse_args(argv)
    # Never write logs to stdout because stdio transport owns stdout.
    logging.basicConfig(
        stream=sys.stderr,
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    if not args.config:
        logging.error("Provide --config or set CODEX_MCP_CONFIG")
        raise SystemExit(2)

    config = load_config(args.config)
    if args.wait_task:
        outcome = wait_for_task_cli(
            config.database,
            args.wait_task,
            timeout_seconds=args.wait_timeout,
        )
        print(json.dumps(outcome))
        if outcome["reason"] == "timeout":
            raise SystemExit(124)
        return

    runtime = OrchestratorRuntime(config)

    if args.transport == "stdio":
        asyncio.run(run_stdio_server(runtime))
        return

    token = config.resolve_http_token()
    if not token:
        if args.no_auth_loopback and args.host in {"127.0.0.1", "::1"}:
            logging.warning("Running HTTP MCP without Bearer auth on loopback only")
        else:
            logging.error(
                "HTTP mode requires http_bearer_token_file / CODEX_MCP_BEARER_TOKEN "
                "(or --no-auth-loopback on 127.0.0.1)"
            )
            raise SystemExit(2)

    app = create_http_app(
        runtime,
        bearer_token=token,
        stateless=args.stateless,
        json_response=args.json_response,
    )
    uvicorn.run(app, host=args.host, port=args.port, access_log=False)


if __name__ == "__main__":
    main()

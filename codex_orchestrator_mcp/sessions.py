"""Read-only session discovery. Only task prompts and final answers enter previews."""

from __future__ import annotations

import re
import sqlite3
from typing import Any

from .bounds import json_size

DEFAULT_SESSION_LIMIT = 8
MAX_SESSION_LIMIT = 20
MAX_QUERY = 128
MAX_SESSION_PAGE_BYTES = 12_288


def preview(text: str, length: int, *, start: int = 0) -> str:
    snippet = " ".join(text[start:].split())
    if start:
        snippet = "…" + snippet
    return snippet if len(snippet) <= length else snippet[: length - 1] + "…"


def prompt_title(prompt: str) -> str:
    # Workers often receive structured mandates. Prefer the objective over the heading.
    lines = [line.strip() for line in prompt.splitlines() if line.strip()]
    for line in lines:
        title = re.sub(
            r"^(?:mandate|objective|目标|任务)\s*[:：]\s*", "", line, flags=re.IGNORECASE
        )
        if title and title.casefold() != "mandate":
            return preview(title, 72)
    return preview(prompt, 72)


def owned_sessions(
    db: sqlite3.Connection,
    env: str,
    actor: str,
    cid: str,
    *,
    workspace: str | None,
    query: str,
    limit: int,
    cursor: str | None,
) -> dict[str, Any]:
    if cursor is not None and not (cursor.isascii() and cursor.isdecimal() and len(cursor) <= 15):
        raise ValueError("invalid owned session cursor")
    offset = int(cursor or 0)
    # Rank before filtering so a match in any turn still returns the current task.
    # Keep large prompts and evidence out of the window and fetch only the page's texts.
    rows = db.execute(
        """
        WITH matches AS (
          SELECT rowid AS task,
                 first_value(rowid) OVER w AS first_task,
                 row_number() OVER w AS n,
                 count(*) OVER w AS total,
                 max(CASE WHEN :query != '' AND (
                   instr(lower(input),lower(:query)) OR
                   instr(lower(CASE WHEN json_valid(result)
                         THEN json_extract(result,'$.finalText') END),lower(:query))
                 ) THEN rowid END) OVER w AS matched
          FROM tasks
          WHERE env=:env AND actor=:actor AND cid=:cid AND thread_id != ''
            AND (:workspace IS NULL OR workspace=:workspace)
          WINDOW w AS (PARTITION BY workspace,thread_id ORDER BY created,rowid
                       ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
        )
        SELECT t.id,t.thread_id,t.workspace,t.status,t.updated,t.input,
               f.input AS first_input,f.created,m.total,
               CASE WHEN json_valid(t.result) THEN json_extract(t.result,'$.finalText') END
                 AS reply,
               h.id AS hit_id,h.input AS hit_input,
               CASE WHEN json_valid(h.result) THEN json_extract(h.result,'$.finalText') END
                 AS hit_reply
        FROM matches m JOIN tasks t ON t.rowid=m.task JOIN tasks f ON f.rowid=m.first_task
        LEFT JOIN tasks h ON h.rowid=m.matched
        WHERE m.n=m.total AND (:query='' OR m.matched IS NOT NULL)
        ORDER BY t.updated DESC,t.rowid DESC LIMIT :limit OFFSET :offset
        """,
        dict(
            env=env,
            actor=actor,
            cid=cid,
            workspace=workspace,
            query=query,
            limit=limit + 1,
            offset=offset,
        ),
    )
    sessions = []
    more = False
    for row in rows:
        if len(sessions) == limit:
            more = True
            break
        item = {
            "threadId": row["thread_id"],
            "workspace": row["workspace"],
            "taskId": row["id"],
            "status": row["status"],
            "updated": row["updated"],
            "created": row["created"],
            "taskCount": row["total"],
            "title": prompt_title(row["first_input"]),
            "firstPrompt": preview(row["first_input"], 180),
            "latestPrompt": preview(row["input"], 180),
            "summary": preview(row["reply"], 240) if isinstance(row["reply"], str) else None,
        }
        if row["hit_id"]:
            for field in ("hit_input", "hit_reply"):
                text = row[field]
                if isinstance(text, str) and (pos := text.lower().find(query.lower())) >= 0:
                    item["match"] = {
                        "taskId": row["hit_id"],
                        "snippet": preview(text, 192, start=max(0, pos - 32)),
                    }
                    break
        # Leave room for MCP wrapping below the Agent's 16 KiB tool output threshold.
        if sessions and json_size([*sessions, item]) > MAX_SESSION_PAGE_BYTES:
            more = True
            break
        sessions.append(item)
    return {
        "sessions": sessions,
        "hasMore": more,
        "nextCursor": str(offset + len(sessions)) if more else None,
    }

"""Async fire-and-forget Trigger Ingress webhook dispatcher."""

from __future__ import annotations

import asyncio
import logging
import urllib.parse
from dataclasses import dataclass
from typing import Any

import aiohttp

from .transport import read_secret_file

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class WebhookConfig:
    url: str
    token_file: str | None = None
    token: str | None = None
    timeout_seconds: float = 5.0
    max_retries: int = 2
    private_http_opt_in: bool = False

    def validate(self) -> None:
        parsed = urllib.parse.urlsplit(self.url)
        if parsed.scheme not in {"http", "https"} or parsed.username or parsed.password:
            raise ValueError("webhook url must be http(s) without embedded credentials")
        if (
            parsed.scheme == "http"
            and parsed.hostname not in {"127.0.0.1", "::1", "localhost"}
            and not self.private_http_opt_in
        ):
            raise ValueError("non-loopback http webhook requires private_http_opt_in")
        if self.timeout_seconds <= 0 or self.timeout_seconds > 30:
            raise ValueError("webhook timeout_seconds must be between 0 and 30")
        if self.max_retries < 0 or self.max_retries > 5:
            raise ValueError("webhook max_retries must be between 0 and 5")


class WebhookDispatcher:
    """Delivers Codex lifecycle events to an external Trigger Ingress without blocking tasks."""

    def __init__(self, config: WebhookConfig):
        config.validate()
        self.config = config
        self._token = config.token or (
            read_secret_file(config.token_file) if config.token_file else None
        )
        self._session: aiohttp.ClientSession | None = None
        self._inflight: set[asyncio.Task[Any]] = set()

    def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            headers = {"Content-Type": "application/json"}
            if self._token:
                headers["Authorization"] = f"Bearer {self._token}"
            timeout = aiohttp.ClientTimeout(total=self.config.timeout_seconds)
            self._session = aiohttp.ClientSession(headers=headers, timeout=timeout)
        return self._session

    async def send(self, event: dict[str, Any]) -> bool:
        """Send one event with bounded retry; never raises to callers."""
        session = self._ensure_session()
        attempts = self.config.max_retries + 1
        for attempt in range(attempts):
            try:
                async with session.post(self.config.url, json=event) as response:
                    if 200 <= response.status < 300:
                        return True
                    logger.warning(
                        "Webhook delivery returned HTTP %s for %s (attempt %s/%s)",
                        response.status,
                        event.get("kind"),
                        attempt + 1,
                        attempts,
                    )
            except Exception as exc:
                logger.warning(
                    "Webhook delivery failed for %s (attempt %s/%s): %s",
                    event.get("kind"),
                    attempt + 1,
                    attempts,
                    exc,
                )
            if attempt + 1 < attempts:
                await asyncio.sleep(min(2.0**attempt * 0.5, 4.0))
        return False

    def enqueue(self, event: dict[str, Any]) -> None:
        """Fire-and-forget background dispatch."""
        if len(self._inflight) >= 64:
            logger.warning("Webhook queue full; dropping event %s", event.get("dedupeKey"))
            return
        task = asyncio.create_task(self.send(event))
        self._inflight.add(task)
        task.add_done_callback(self._inflight.discard)

    async def flush(self) -> None:
        if self._inflight:
            await asyncio.gather(*list(self._inflight), return_exceptions=True)

    async def close(self) -> None:
        await self.flush()
        if self._session and not self._session.closed:
            await self._session.close()

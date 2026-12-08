"""Pluggable worker backend adapters (Codex App Server, Antigravity ACP, etc.)."""

from __future__ import annotations

from .acp import AcpBackendAdapter
from .base import VALID_ACP_MODES, VALID_BACKENDS, BackendAdapter
from .codex import CodexBackendAdapter

_ADAPTERS: dict[str, BackendAdapter] = {
    "codex": CodexBackendAdapter(),
    "acp": AcpBackendAdapter("acp"),
    "agy": AcpBackendAdapter("agy"),
    "pi": AcpBackendAdapter("pi"),
}


def get_backend_adapter(name: str) -> BackendAdapter:
    adapter = _ADAPTERS.get(name)
    if adapter is None:
        raise ValueError(f"unsupported backend {name!r}; expected one of {sorted(VALID_BACKENDS)}")
    return adapter


__all__ = [
    "AcpBackendAdapter",
    "BackendAdapter",
    "CodexBackendAdapter",
    "VALID_ACP_MODES",
    "VALID_BACKENDS",
    "get_backend_adapter",
]

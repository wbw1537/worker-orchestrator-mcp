"""Abstract BackendAdapter interface for multi-backend worker orchestration."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ..config import EnvironmentConfig
    from ..service import Environment, Orchestrator
    from ..transport import JsonRpcClient

VALID_BACKENDS = {"codex", "acp", "agy", "pi"}
VALID_ACP_MODES = {"default", "accept-edits", "auto", "plan"}


class BackendAdapter(ABC):
    """Protocol adapter decoupling durable Orchestrator state from worker RPC protocols."""

    name: str
    webhook_source: str

    @abstractmethod
    async def initialize_client(
        self, client: JsonRpcClient, env_cfg: EnvironmentConfig
    ) -> Any:
        """Perform backend-specific RPC handshake after transport connect."""

    @abstractmethod
    def describe_execution(self, env: Environment) -> dict[str, Any]:
        """Return backend-specific execution policy metadata for list_environments."""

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
        raise ValueError("native history is unavailable for this backend")

    @abstractmethod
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
        """Start or resume a native session/thread and drive one turn to completion."""

    @abstractmethod
    async def handle_notification(
        self, orch: Orchestrator, env: Environment, method: str, params: Any
    ) -> None:
        """Process incoming backend notification frames."""

    @abstractmethod
    async def handle_server_request(
        self,
        orch: Orchestrator,
        env: Environment,
        method: str,
        params: Any,
        request_id: Any = None,
    ) -> Any:
        """Process incoming server-to-client approval/input requests."""

    @abstractmethod
    async def cancel(
        self, orch: Orchestrator, env: Environment, task: dict[str, Any]
    ) -> None:
        """Cancel an active native turn."""

    @abstractmethod
    async def steer(
        self,
        orch: Orchestrator,
        env: Environment,
        task: dict[str, Any],
        payload: Any,
    ) -> None:
        """Steer an active native turn if supported by the backend."""

    @abstractmethod
    def build_interaction_response(
        self,
        orch: Orchestrator,
        env: Environment,
        row: Any,
        action: str,
        payload: Any,
    ) -> dict[str, Any]:
        """Validate and construct the native RPC response for a pending interaction."""

    @abstractmethod
    def enrich_interaction_view(
        self, row: Any, native: dict[str, Any], item: dict[str, Any]
    ) -> None:
        """Attach backend-specific decision metadata to a serialized pending interaction."""

    @abstractmethod
    def extract_native_evidence(
        self, orch: Orchestrator, task_id: str
    ) -> dict[str, Any]:
        """Summarize bounded native evidence from stored task events."""

    @abstractmethod
    async def recover_active(
        self, orch: Orchestrator, task: dict[str, Any], env: Environment
    ) -> tuple[bool, dict[str, Any] | None]:
        """Reconcile a previously non-terminal task after reconnect/restart.

        Returns (should_requeue, requeue_task_dict).
        """

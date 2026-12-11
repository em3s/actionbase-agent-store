"""Member-scoped repository contract and the Actionbase HTTP implementation."""

from http import HTTPStatus
from typing import Protocol
from urllib.error import HTTPError
from urllib.parse import urlencode

from claw_adapters.zeroclaw_memory import ActionbaseMemory, ZeroClawMemoryError
from nanobot_turn import request


class RepositoryError(Exception):
    """A safe application error from a storage operation."""

    def __init__(self, status, message, *, delivery_uncertain=False):
        super().__init__(message)
        self.status = status
        self.delivery_uncertain = delivery_uncertain


class MemberRepository(Protocol):
    backend: str
    member_id: int

    def head(self) -> int: ...
    def read_window(self, through_turn: int, limit: int, *, trace_turn: int | None = None) -> tuple[int, dict]: ...
    def append(self, event: dict, checkpoint: dict | None = None) -> tuple[int, dict]: ...
    def read_workspace(self) -> dict: ...
    def replace_workspace(self, snapshot: dict) -> dict: ...
    def recall_memory(self, query: dict) -> dict: ...
    def store_memory(self, fields: dict, query: dict) -> dict: ...
    def forget_memory(self, query: dict) -> dict: ...


class ActionbaseRepository:
    """Keep the current datastore wire contract for one configured member."""

    backend = "actionbase"

    def __init__(self, base_url, member_id, *, checkpoints=None, admission=None, mixed_checkpoints=None):
        base = base_url.rstrip("/")
        api = f"{base}/agent-store/v1"
        self._base = base
        self.member_id = member_id
        self.checkpoints = checkpoints
        self.admission = admission
        self.mixed_checkpoints = mixed_checkpoints
        self._conversation_path = f"/agent-store/v1/conversations/{member_id}"
        self._workspace_url = f"{api}/workspaces/{member_id}"
        self._memory_url = f"{api}/memories/{member_id}"
        self._graph_url = f"{base}/graph/v3/databases/agent_store"

    def head(self):
        _, head = request(f"{self._base}{self._conversation_path}/head")
        return head["throughTurn"]

    def turn_window_path(self, through_turn, limit):
        return f"{self._conversation_path}/turns?limit={limit}&throughTurn={through_turn}"

    def read_window(self, through_turn, limit, *, trace_turn=None):
        path = self.turn_window_path(through_turn, limit)
        headers = {"X-Actionbase-Trace-Turn": str(trace_turn)} if trace_turn is not None else None
        return request(f"{self._base}{path}", headers=headers)

    def append(self, event, checkpoint=None):
        if self.checkpoints is not None:
            return self.checkpoints.append(event, checkpoint)
        return request(f"{self._base}{self._conversation_path}/turns", body=event)

    def read_workspace(self):
        _, snapshot = request(self._workspace_url)
        return snapshot

    def replace_workspace(self, snapshot):
        try:
            _, updated = request(self._workspace_url, body=snapshot, method="PUT")
        except HTTPError as error:
            error.close()
            if error.code == HTTPStatus.CONFLICT:
                raise RepositoryError(HTTPStatus.CONFLICT, "Workspace changed. Reload and try again.") from None
            if error.code == HTTPStatus.BAD_REQUEST:
                raise RepositoryError(HTTPStatus.BAD_REQUEST, "Invalid workspace update.") from None
            raise
        return updated

    def recall_memory(self, query):
        _, result = request(f"{self._memory_url}?{urlencode(query)}")
        return result

    def store_memory(self, fields, query):
        _, result = request(f"{self._memory_url}?{urlencode(query)}", method="POST", body=fields)
        return result

    def forget_memory(self, query):
        _, result = request(f"{self._memory_url}?{urlencode(query)}", method="DELETE")
        return result

    def graph_get(self, route=""):
        _, body = request(f"{self._graph_url}{route}")
        return body


class RepositoryMemory(ActionbaseMemory):
    """Use ZeroClaw's existing tool protocol with reads and writes scoped by the host."""

    def __init__(self, repository, write_memory=None):
        self.repository = repository
        self.write_memory = write_memory

    def _request(self, method, *, fields=None, query=None):
        parameters = {"runtime": "zeroclaw", **(query or {})}
        try:
            if method == "GET":
                return self.repository.recall_memory(parameters)
            if self.write_memory is not None:
                return self.write_memory(method, fields=fields, query=parameters)
            if method == "POST":
                return self.repository.store_memory(fields, parameters)
            return self.repository.forget_memory(parameters)
        except (OSError, RuntimeError, ValueError, RepositoryError) as error:
            if isinstance(error, HTTPError):
                error.close()
            storage = "Actionbase" if self.repository.backend == "actionbase" else "PostgreSQL"
            raise ZeroClawMemoryError(f"{storage} did not confirm the memory operation.") from None

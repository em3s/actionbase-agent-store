"""Runtime and storage contracts for the member-scoped demo host."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from importlib import import_module
from inspect import signature
from typing import Protocol, TYPE_CHECKING

if TYPE_CHECKING:
    from claw_adapters.provider import LiveProvider
    from repository import MemberRepository
    from runtime_workspace import RuntimeWorkspace


class StorageProfile(Enum):
    CONVERSATION = "ordered conversation and next-turn append"
    WORKSPACE = "revisioned workspace read and replace"
    NATIVE_SESSION = "completed native checkpoint read and atomic turn attachment"
    MIXED_NATIVE_SESSION = "admitted mixed native history and checkpoint restore"
    TURN_ADMISSION = "shared turn admission, fencing and receipt recovery"
    ADMITTED_WORKSPACE = "owner-fenced workspace replacement"
    KEYED_MEMORY = "member- and runtime-scoped memory"
    ADMITTED_MEMORY = "owner-fenced keyed memory mutations"
    RECOVERABLE_READ = "private tool checkpoint under an admitted owner"
    RECOVERABLE_WRITE = "atomic workspace replacement, effect and tool checkpoint"


def _has_methods(port, *methods):
    return all(callable(getattr(port, method, None)) for method in methods)


def _accepts(port, method, argument_count, **keywords):
    operation = getattr(port, method, None)
    if not callable(operation):
        return False
    try:
        signature(operation).bind(*([None] * argument_count), **keywords)
    except (TypeError, ValueError):
        return False
    return True


def require_storage(repository: MemberRepository, profiles, *, inflight_checkpoint=None):
    """Require the configured ports for the selected behavior at host binding time."""
    admission = getattr(repository, "admission", None)
    checkpoints = getattr(repository, "checkpoints", None)
    mixed = getattr(repository, "mixed_checkpoints", None)
    runtime = getattr(checkpoints, "runtime", None)
    restore_method = "load_chain" if runtime == "nanobot" else "load_snapshot"
    fixed_restore = isinstance(runtime, str) and bool(runtime) and _accepts(checkpoints, restore_method, 1)
    mixed_session = checkpoints is None and _accepts(mixed, "load_mixed", 4) and _accepts(admission, "complete", 6)
    append = _accepts(repository, "append", 2)
    native_session = mixed_session if mixed is not None else (
        fixed_restore and (_accepts(admission, "complete", 6) if admission is not None else append)
    )
    read_recovery = write_recovery = False
    if profiles & {StorageProfile.RECOVERABLE_READ, StorageProfile.RECOVERABLE_WRITE}:
        from nanobot_inflight import FORMAT, WRITE_FORMAT

        if _has_methods(inflight_checkpoint, "read", "save"):
            format_name = getattr(inflight_checkpoint, "format_name", None)
            read_recovery = format_name == FORMAT
            write_recovery = (format_name == WRITE_FORMAT
                              and _accepts(inflight_checkpoint, "save", 7, workspace_revision=0))

    checks = {
        StorageProfile.CONVERSATION: _has_methods(repository, "head", "read_window") and append,
        StorageProfile.WORKSPACE: _has_methods(repository, "read_workspace", "replace_workspace"),
        StorageProfile.NATIVE_SESSION: native_session,
        StorageProfile.MIXED_NATIVE_SESSION: mixed_session,
        StorageProfile.TURN_ADMISSION: _has_methods(admission, "claim", "start", "renew", "recover", "release", "complete"),
        StorageProfile.ADMITTED_WORKSPACE: _has_methods(admission, "replace_workspace"),
        StorageProfile.KEYED_MEMORY: _has_methods(repository, "recall_memory", "store_memory", "forget_memory"),
        StorageProfile.ADMITTED_MEMORY: _has_methods(admission, "write_memory"),
        StorageProfile.RECOVERABLE_READ: read_recovery,
        StorageProfile.RECOVERABLE_WRITE: write_recovery,
    }
    for profile in StorageProfile:
        if profile in profiles and not checks[profile]:
            raise ValueError(f"The configured storage does not provide {profile.value}.")


@dataclass(frozen=True)
class WorkspaceAccess:
    read: Callable[[], dict]
    replace: Callable[[dict], dict]


@dataclass(frozen=True)
class RuntimeTurn:
    message: str
    history: list[dict]
    prior: dict | None
    provider: LiveProvider | None
    trace: Callable[[str, str, dict], None]
    workspace: RuntimeWorkspace
    workspace_access: WorkspaceAccess | None = None
    progress: Callable[[dict], None] | None = None
    recall_memory: Callable[[dict], dict] | None = None
    read_calendar: Callable[[str, dict], dict] | None = None
    propose_calendar: Callable[[str, dict], dict] | None = None
    approval_result: bool = False


@dataclass(frozen=True)
class RuntimeResult:
    event_id: str
    payload: dict
    workspace_receipt: dict | None
    checkpoint: dict


class RuntimeAdapter(Protocol):
    @property
    def requirements(self) -> frozenset[StorageProfile]: ...

    def run(self, turn: RuntimeTurn) -> RuntimeResult: ...


def _run_picoclaw(executable, turn):
    from claw_adapters.picoclaw import run_snapshot_turn

    access = turn.workspace_access
    if access is None:
        raise ValueError("PicoClaw requires member-scoped workspace access.")
    return run_snapshot_turn(
        turn.message, turn.history, executable, prior=turn.prior, provider=turn.provider,
        trace=turn.trace, workspace=turn.workspace, read_workspace=access.read,
        replace_workspace=access.replace,
    )


def _run_browser_use(executable, turn):
    from browser_use_checkpoint import run_snapshot_turn

    return run_snapshot_turn(
        turn.message, executable, prior=turn.prior, trace=turn.trace,
    )


@dataclass(frozen=True)
class _CompletedAdapter:
    executable: str
    run_native: Callable[[str, RuntimeTurn], tuple]
    requirements: frozenset[StorageProfile]

    def run(self, turn: RuntimeTurn) -> RuntimeResult:
        result = RuntimeResult(*self.run_native(self.executable, turn))
        if not isinstance(result.checkpoint, dict):
            raise ValueError("The runtime did not return a completed native checkpoint.")
        return result


def bind_completed_adapter(runtime, executable, *, openclaw_memory=False) -> RuntimeAdapter:
    """Bind an external runtime independently from the repository and its tokens."""
    requirements = {StorageProfile.CONVERSATION, StorageProfile.NATIVE_SESSION}
    if runtime == "picoclaw":
        runner = _run_picoclaw
        requirements.add(StorageProfile.WORKSPACE)
    elif runtime == "browser-use":
        runner = _run_browser_use
    else:
        if runtime == "openclaw" and openclaw_memory:
            requirements.add(StorageProfile.WORKSPACE)
        module = {"openclaw": "openclaw_checkpoint", "hermes": "hermes_checkpoint", "zeroclaw": "zeroclaw_checkpoint"}
        snapshot_runner = import_module(module[runtime]).run_snapshot_turn

        def runner(executable, turn):
            options = {}
            if runtime == "openclaw" and openclaw_memory:
                if turn.workspace_access is None:
                    raise ValueError("OpenClaw resident memory requires admitted workspace access.")
                options["workspace_access"] = turn.workspace_access
            elif runtime == "zeroclaw":
                if turn.progress is not None:
                    options["progress"] = turn.progress
                if turn.recall_memory is not None:
                    options["recall_memory"] = turn.recall_memory
                if turn.read_calendar is not None:
                    options["read_calendar"] = turn.read_calendar
                if turn.propose_calendar is not None:
                    options["propose_calendar"] = turn.propose_calendar
                if turn.approval_result:
                    options["approval_result"] = True
            return snapshot_runner(turn.message, turn.history, executable, prior=turn.prior,
                                   provider=turn.provider, trace=turn.trace, workspace=turn.workspace, **options)

    return _CompletedAdapter(executable, runner, frozenset(requirements))

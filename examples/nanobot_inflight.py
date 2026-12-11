"""Pinned Nanobot 0.5.0 host seam for one durable managed file operation."""

from asyncio import to_thread
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from http.client import HTTPException
from importlib.metadata import version
import json
import re
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, build_opener

from nanobot.agent.hook import SDKCaptureHook
from nanobot.agent.tools.runtime_control import AgentRuntimeControl
from nanobot.bus.events import INBOUND_META_TURN_ID, InboundMessage
from nanobot.sdk.types import result_from_response
from nanobot.session import turn_continuation
from nanobot.session.manager import Session
from nanobot.session.message_metadata import persisted_message
from nanobot.session.recovery import PENDING_USER_TURN_KEY, RUNTIME_CHECKPOINT_KEY, runtime_checkpoint_is_well_formed
from nanobot.utils.cancellation import shield_and_drain
from nanobot.webui.recovery import RecoveryCoordinator
from nanobot.webui.session_identity import webui_session_key
from nanobot_checkpoint import _NoRedirect
from workspace_file_tools import (
    _ReadFile, StagedWorkspaceWrite, WorkspaceWriteError, managed_replacement, managed_write_result,
)

FORMAT = "nanobot-0.5.0-read-checkpoint-v1"
WRITE_FORMAT = "nanobot-0.5.0-write-checkpoint-v1"
CHAIN_FORMAT = "nanobot-0.5.0-read-write-checkpoint-v1"
RECOVERY_FORMATS = {"read": FORMAT, "write": WRITE_FORMAT, "chain": CHAIN_FORMAT}
TOOL_NAMES = {FORMAT: "read_file", WRITE_FORMAT: "write_file"}
MAX_STATE_BYTES = 64 * 1024
MAX_HTTP_BYTES = 128 * 1024
SAFE_PATHS = {"USER.md", "memory/MEMORY.md"}
KEYS = {"generation", "pendingUser", "runtimeCheckpoint"}
REQUEST = r"[A-Za-z0-9_.:-]{1,128}"


class ReadBoundaryError(RuntimeError):
    """The validated native boundary could not be stored or restored."""

    def __init__(self, message, *, status=409, preserve_attempt=False):
        super().__init__(message)
        self.status = status
        self.preserve_attempt = preserve_attempt


@dataclass(slots=True)
class ReadCheckpointProgress:
    save_attempted: bool = False
    saved: bool = False
    workspace_revision: int | None = None


def _refuse():
    return ReadBoundaryError("The saved native checkpoint does not match the admitted input.")


def _require_pinned():
    if version("nanobot-ai") != "0.5.0":
        raise ReadBoundaryError("This saved checkpoint requires Nanobot 0.5.0.")


def checkpoint_owner_fields(identity, owner):
    """Validate the shared host transport's identity and owner fields."""
    if (not isinstance(identity, dict) or identity.keys() != {"requestId", "inputHash"}
            or not isinstance(identity["requestId"], str) or not re.fullmatch(REQUEST, identity["requestId"])
            or not isinstance(identity["inputHash"], str) or not re.fullmatch(r"[0-9a-f]{64}", identity["inputHash"])
            or not isinstance(owner, str) or not re.fullmatch(REQUEST, owner)):
        raise _refuse()
    return {**identity, "ownerToken": owner}


def _unique_object(fields):
    value = dict(fields)
    if len(value) != len(fields):
        raise ValueError("Duplicate checkpoint field")
    return value


def _tool_call(call, format_name):
    if (not isinstance(call, dict) or call.keys() != {"type", "id", "function"} or call["type"] != "function"
            or not isinstance(call["id"], str) or not re.fullmatch(REQUEST, call["id"])):
        raise _refuse()
    function = call["function"]
    if (not isinstance(function, dict) or function.keys() != {"name", "arguments"}
            or function["name"] != TOOL_NAMES.get(format_name) or not isinstance(function["arguments"], str)
            or len(function["arguments"]) > (512 if format_name == FORMAT else MAX_STATE_BYTES)):
        raise _refuse()
    try:
        arguments = json.loads(function["arguments"], object_pairs_hook=_unique_object)
        if format_name == WRITE_FORMAT:
            managed_replacement(arguments)
        elif (not isinstance(arguments, dict) or arguments.keys() != {"path"}
              or arguments["path"] not in SAFE_PATHS):
            raise _refuse()
    except (TypeError, ValueError, RecursionError, WorkspaceWriteError):
        raise _refuse() from None
    return call["id"], arguments


def managed_write_fields(state):
    """Extract the proposed workspace replacement from a validated typed write state."""
    try:
        calls = state["runtimeCheckpoint"]["assistant_message"]["tool_calls"]
        if not isinstance(calls, list) or len(calls) != 1:
            raise _refuse()
        return _tool_call(calls[0], WRITE_FORMAT)[1]
    except (KeyError, TypeError, IndexError):
        raise _refuse() from None


def _reject_known_secrets(state, reject_secrets, assistant, result, arguments):
    if (not isinstance(reject_secrets, (tuple, list))
            or not all(isinstance(secret, str) and secret for secret in reject_secrets)):
        raise ReadBoundaryError("Invalid native checkpoint credential policy.")
    if not reject_secrets:
        return
    pending = state["pendingUser"]
    checkpoint = state["runtimeCheckpoint"]
    call = assistant["tool_calls"][0]
    fields = (state["generation"], pending["content"], pending["timestamp"], pending["input_id"], checkpoint["model"],
              assistant["content"] or "", call["id"], call["function"]["arguments"], result["content"],
              arguments.get("content", ""))
    for secret in reject_secrets:
        forms = {secret, json.dumps(secret, ensure_ascii=True)[1:-1], json.dumps(secret, ensure_ascii=False)[1:-1]}
        if any(form in field for form in forms for field in fields):
            raise ReadBoundaryError("The saved native checkpoint includes a host credential.")


def _validate_tool_pair(state, assistant, result, format_name, reject_secrets):
    input_id = state["pendingUser"]["input_id"]
    if (assistant.keys() != {"role", "content", "tool_calls", "_meta"}
            or assistant["role"] != "assistant"
            or assistant["content"] is not None and not isinstance(assistant["content"], str)
            or assistant["_meta"] != {"response_input_ids": [input_id]}
            or len(assistant["tool_calls"]) != 1):
        raise _refuse()
    call_id, arguments = _tool_call(assistant["tool_calls"][0], format_name)
    if (result.keys() != {"role", "name", "tool_call_id", "content"}
            or result["role"] != "tool" or result["name"] != TOOL_NAMES[format_name]
            or result["tool_call_id"] != call_id or not isinstance(result["content"], str)
            or format_name == WRITE_FORMAT and result["content"] != managed_write_result(arguments)):
        raise _refuse()
    _reject_known_secrets(state, reject_secrets, assistant, result, arguments)
    return call_id


def validate_chain_advance(previous, following):
    """Require the committed read pair and original user to survive the next save unchanged."""
    before = previous["runtimeCheckpoint"]
    after = following["runtimeCheckpoint"]
    if (before["iteration"] != 0 or after["iteration"] != 1
            or previous["generation"] != following["generation"]
            or previous["pendingUser"] != following["pendingUser"] or before["model"] != after["model"]
            or after["preceding_messages"] != [before["assistant_message"], *before["completed_tool_results"]]):
        raise _refuse()


def validate_state(state, *, event_id, original_text, model, reject_secrets=(), format_name=FORMAT):
    """Return a detached, JSON-bounded state for the selected managed operation."""
    if (not isinstance(format_name, str) or format_name not in RECOVERY_FORMATS.values()
            or not isinstance(event_id, str) or not re.fullmatch(REQUEST, event_id)
            or not isinstance(original_text, str) or not original_text or not isinstance(model, str)
            or not 1 <= len(model) <= 128
            or not isinstance(state, dict) or state.keys() != KEYS
            or not isinstance(state["generation"], str) or not re.fullmatch(r"[0-9a-f]{32}", state["generation"])):
        raise _refuse()
    try:
        encoded = json.dumps(state, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
        if len(encoded) > MAX_STATE_BYTES:
            raise ReadBoundaryError("The saved native checkpoint exceeds its size limit.", status=413)
        state = json.loads(encoded)
        pending = state["pendingUser"]
        if (not isinstance(pending, dict)
                or pending.keys() != {"role", "content", "input_id", "timestamp", INBOUND_META_TURN_ID}
                or pending["role"] != "user" or pending["content"] != original_text
                or not isinstance(pending["timestamp"], str) or not 1 <= len(pending["timestamp"]) <= 64
                or pending[INBOUND_META_TURN_ID] != event_id or pending["input_id"] != "user:" + event_id):
            raise _refuse()
        datetime.fromisoformat(pending["timestamp"])
        checkpoint = state["runtimeCheckpoint"]
        if (not isinstance(checkpoint, dict) or checkpoint.keys() != {
                "phase", "iteration", "model", "assistant_message", "completed_tool_results", "pending_tool_calls",
                "preceding_messages", "consumed_followup_ids", "provider_state_checkpoint_version",
            } or checkpoint["phase"] != "tools_completed" or checkpoint["model"] != model
                or type(checkpoint["iteration"]) is not int
                or checkpoint["iteration"] not in ((0, 1) if format_name == CHAIN_FORMAT else (0,))
                or checkpoint["pending_tool_calls"] != []
                or checkpoint["consumed_followup_ids"] != [] or checkpoint["provider_state_checkpoint_version"] != "v1"
                or not runtime_checkpoint_is_well_formed(checkpoint)):
            raise _refuse()
        chain_write = format_name == CHAIN_FORMAT and checkpoint["iteration"] == 1
        prior = checkpoint["preceding_messages"]
        if (not isinstance(prior, list) or len(prior) != (2 if chain_write else 0)
                or len(checkpoint["completed_tool_results"]) != 1):
            raise _refuse()
        operation = (WRITE_FORMAT if chain_write else FORMAT) if format_name == CHAIN_FORMAT else format_name
        call_id = _validate_tool_pair(state, checkpoint["assistant_message"], checkpoint["completed_tool_results"][0],
                                      operation, reject_secrets)
        if chain_write and _validate_tool_pair(state, *prior, FORMAT, reject_secrets) == call_id:
            raise _refuse()
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, RecursionError):
        raise _refuse() from None
    return state


def encode_checkpoint_state(state, *, event_id, original_text, model, reject_secrets=(), format_name=FORMAT):
    """Encode a validated checkpoint as canonical, bounded UTF-8 for storage."""
    validated = validate_state(state, event_id=event_id, original_text=original_text, model=model,
                               reject_secrets=reject_secrets, format_name=format_name)
    return json.dumps(validated, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()


def decode_checkpoint_state(data, *, event_id, original_text, model, reject_secrets=(), format_name=FORMAT):
    """Revalidate stored bytes without treating corruption as an absent checkpoint."""
    try:
        if not isinstance(data, bytes):
            raise ValueError
        if len(data) > MAX_STATE_BYTES:
            raise ReadBoundaryError("The saved native checkpoint exceeds its size limit.", status=413)
        value = json.loads(data.decode("utf-8"), object_pairs_hook=_unique_object)
        return validate_state(value, event_id=event_id, original_text=original_text, model=model,
                              reject_secrets=reject_secrets, format_name=format_name)
    except ReadBoundaryError as error:
        raise ReadBoundaryError(str(error), status=error.status, preserve_attempt=True) from None
    except (ValueError, RecursionError):
        raise ReadBoundaryError("The stored native checkpoint is invalid.", status=503, preserve_attempt=True) from None


def _valid_revision(revision, *, allow_zero):
    return type(revision) is int and (0 if allow_zero else 1) <= revision < 2**63


def validate_checkpoint_envelope(reply, *, event_id, original_text, model, reject_secrets=(), format_name=FORMAT):
    """Validate a private reply, where only the explicit absent status means no checkpoint."""
    if reply == {"status": "absent"}:
        return None
    if not isinstance(reply, dict) or reply.keys() - {"workspaceRevision"} != {"format", "state"} or reply["format"] != format_name:
        raise ReadBoundaryError("Actionbase returned an invalid native checkpoint.", status=503,
                                preserve_attempt=True)
    try:
        state = validate_state(reply["state"], event_id=event_id, original_text=original_text, model=model,
                               reject_secrets=reject_secrets, format_name=format_name)
    except ReadBoundaryError as error:
        raise ReadBoundaryError(str(error), status=error.status, preserve_attempt=True) from None
    written = format_name == WRITE_FORMAT or (format_name == CHAIN_FORMAT and state["runtimeCheckpoint"]["iteration"] == 1)
    if (("workspaceRevision" in reply) != written
            or written and not _valid_revision(reply["workspaceRevision"], allow_zero=False)):
        raise ReadBoundaryError("Actionbase returned an invalid native checkpoint.", status=503, preserve_attempt=True)
    return {**reply, "state": state}


def portable_runtime(loop):
    """Suppress host path metadata in the native prompt and saved input."""
    loop._runtime_context_providers[:] = [
        callback for callback in loop._runtime_context_providers
        if getattr(callback, "__func__", None) is not AgentRuntimeControl.workspace_context
    ]


def admitted_input(chat_id, event_id, original_text):
    """Construct stock correlation metadata from trusted admission fields."""
    if not isinstance(event_id, str) or not re.fullmatch(REQUEST, event_id):
        raise _refuse()
    return InboundMessage(channel="websocket", sender_id="user", chat_id=chat_id, content=original_text,
                          metadata={INBOUND_META_TURN_ID: event_id})


async def _run_input(loop, inbound):
    capture = SDKCaptureHook()
    response = await loop._process_message(inbound, hooks=[capture])
    result = result_from_response(response, capture)
    if result.error or result.failure_error_kind or not result.content.strip():
        raise ReadBoundaryError("Nanobot did not complete the admitted turn.", status=502)
    return response


async def run_admitted_read_input(loop, chat_id, event_id, original_text):
    return await _run_input(loop, admitted_input(chat_id, event_id, original_text))


def capture_read(manager, key, registry, *, event_id, original_text, model, save, reject_secrets=()):
    return _capture_tool(manager, key, registry, event_id=event_id, original_text=original_text, model=model,
                         save=save, format_name=FORMAT, reject_secrets=reject_secrets)


def capture_write(manager, key, registry, *, event_id, original_text, model, save, reject_secrets=()):
    return _capture_tool(manager, key, registry, event_id=event_id, original_text=original_text, model=model,
                         save=save, format_name=WRITE_FORMAT, reject_secrets=reject_secrets)


@contextmanager
def capture_chain(manager, key, registry, *, event_id, original_text, model, save, saved_read=None,
                  reject_secrets=()):
    """Commit each successful native boundary before the model sees the next tool."""
    _require_pinned()
    read = registry.get("read_file")
    write = registry.get("write_file")
    if not isinstance(write, StagedWorkspaceWrite) or (saved_read is None and not isinstance(read, _ReadFile)):
        raise _refuse()
    if saved_read is not None:
        prior = validate_state(saved_read, event_id=event_id, original_text=original_text, model=model,
                               reject_secrets=reject_secrets, format_name=CHAIN_FORMAT)
        if prior["runtimeCheckpoint"]["iteration"] != 0:
            raise _refuse()
    else:
        prior = None
    completed_write = False
    owner = manager.state
    native = owner.checkpoint_view

    async def capture(draft, payload):
        nonlocal prior, completed_write
        phase = payload.get("phase")
        boundary = draft.key == key and phase in ("awaiting_tools", "tools_completed")
        if boundary:
            if completed_write or payload.get("iteration") != (1 if prior is not None and saved_read is None else 0):
                raise _refuse()
            operation = FORMAT if prior is None else WRITE_FORMAT
            if phase == "awaiting_tools":
                calls = payload.get("pending_tool_calls")
                if not isinstance(calls, list) or len(calls) != 1:
                    raise _refuse()
                _tool_call(calls[0], operation)
        await native(draft, payload)
        if not boundary or phase != "tools_completed":
            return
        saved = await owner.read(key)
        if saved is None or saved.provider_state is not None or not saved.messages:
            raise _refuse()
        checkpoint = saved.metadata[RUNTIME_CHECKPOINT_KEY]
        if prior is None:
            if saved.metadata.get(PENDING_USER_TURN_KEY) is not True:
                raise _refuse()
            pending = saved.messages[-1]
        else:
            before = prior["runtimeCheckpoint"]
            read_pair = [before["assistant_message"], *before["completed_tool_results"]]
            pending = prior["pendingUser"]
            if saved.generation != prior["generation"] or pending not in saved.messages:
                raise _refuse()
            preceding = checkpoint["preceding_messages"]
            if saved_read is None:
                if not isinstance(preceding, list) or len(preceding) != len(read_pair):
                    raise _refuse()
                for actual, expected in zip(preceding, read_pair):
                    if not isinstance(actual, dict) or not isinstance(actual.get("timestamp"), str):
                        raise _refuse()
                    if {name: value for name, value in actual.items() if name != "timestamp"} != persisted_message(expected):
                        raise _refuse()
            elif preceding != []:
                raise _refuse()
            checkpoint = {**checkpoint, "iteration": 1, "preceding_messages": read_pair}
        state = validate_state({"generation": saved.generation, "pendingUser": pending,
                                "runtimeCheckpoint": checkpoint},
                               event_id=event_id, original_text=original_text, model=model,
                               format_name=CHAIN_FORMAT, reject_secrets=reject_secrets)
        if prior is None:
            await save(CHAIN_FORMAT, state)
            prior = state
            return
        validate_chain_advance(prior, state)
        revision = write.expected_revision(managed_write_fields(state))
        if not _valid_revision(revision, allow_zero=True) or revision == 2**63 - 1:
            raise _refuse()
        committed = await save(CHAIN_FORMAT, state, workspace_revision=revision)
        if not _valid_revision(committed, allow_zero=False) or committed != revision + 1:
            raise _refuse()
        completed_write = True

    owner.checkpoint_view = capture
    try:
        yield
    finally:
        owner.checkpoint_view = native


@contextmanager
def _capture_tool(manager, key, registry, *, event_id, original_text, model, save, format_name, reject_secrets):
    """Await checkpoint persistence before the stock runner advances."""
    _require_pinned()
    tool_name = TOOL_NAMES[format_name]
    tool_type = StagedWorkspaceWrite if format_name == WRITE_FORMAT else _ReadFile
    if set(registry.tool_names) != {tool_name}:
        raise ReadBoundaryError("Recoverable execution requires one managed file tool.")
    tool = registry.get(tool_name)
    if not isinstance(tool, tool_type):
        raise ReadBoundaryError("Recoverable execution requires one managed file tool.")
    owner = manager.state
    native = owner.checkpoint_view
    progress = ReadCheckpointProgress()

    async def capture(draft, payload):
        if draft.key == key and payload.get("phase") == "awaiting_tools":
            calls = payload.get("pending_tool_calls")
            if not isinstance(calls, list) or len(calls) != 1 or payload.get("iteration") != 0:
                raise _refuse()
            _tool_call(calls[0], format_name)
        await native(draft, payload)
        if draft.key != key or payload.get("phase") != "tools_completed":
            return
        saved = await owner.read(key)
        if (saved is None or saved.provider_state is not None or not saved.messages
                or saved.metadata.get(PENDING_USER_TURN_KEY) is not True):
            raise _refuse()
        state = validate_state({"generation": saved.generation, "pendingUser": saved.messages[-1],
                                "runtimeCheckpoint": saved.metadata[RUNTIME_CHECKPOINT_KEY]},
                               event_id=event_id, original_text=original_text, model=model, format_name=format_name,
                               reject_secrets=reject_secrets)
        save_kwargs = {}
        if format_name == WRITE_FORMAT:
            try:
                revision = tool.expected_revision(managed_write_fields(state))
                if not _valid_revision(revision, allow_zero=True) or revision == 2**63 - 1:
                    raise _refuse()
            except WorkspaceWriteError:
                raise _refuse() from None
            save_kwargs["workspace_revision"] = revision
        # Save is a host-only coroutine which must fail if the fence/expected
        # head no longer matches. Returning means the backend acknowledged it.
        progress.save_attempted = True
        try:
            committed = await save(format_name, state, **save_kwargs)
            if format_name == WRITE_FORMAT:
                if not _valid_revision(committed, allow_zero=False) or committed != revision + 1:
                    raise ReadBoundaryError("The native write checkpoint has an invalid workspace receipt.", status=503)
                progress.workspace_revision = committed
        except ReadBoundaryError as error:
            raise ReadBoundaryError(str(error), status=error.status, preserve_attempt=True) from None
        except Exception:
            raise ReadBoundaryError("Actionbase did not confirm the native checkpoint.", status=503,
                                    preserve_attempt=True) from None
        progress.saved = True
        if format_name == WRITE_FORMAT:
            registry.unregister(tool_name)

    owner.checkpoint_view = capture
    try:
        yield progress
    finally:
        owner.checkpoint_view = native


def hydrate_read(manager, key, envelope, *, event_id, original_text, model, format_name=FORMAT, reject_secrets=()):
    """Attach the still-pending original user to a fresh RAM owner and completed base."""
    _require_pinned()
    if manager._state is not None:
        raise _refuse()
    envelope = validate_checkpoint_envelope(envelope, event_id=event_id, original_text=original_text, model=model,
                                            format_name=format_name, reject_secrets=reject_secrets)
    if envelope is None:
        raise _refuse()
    state = envelope["state"]
    base = manager._store.load(key)
    pending = state["pendingUser"]
    if base is None:
        # Nanobot's Session timestamps are naive local times, while the exact
        # pending input timestamp is timezone-aware and stays unchanged.
        stamp = datetime.fromisoformat(pending["timestamp"]).astimezone().replace(tzinfo=None)
        base = Session(key=key, generation=state["generation"], created_at=stamp, updated_at=stamp)
    if (base.generation != state["generation"] or base.provider_state is not None
            or any(field in base.metadata for field in (PENDING_USER_TURN_KEY, RUNTIME_CHECKPOINT_KEY, "pending_user_followups"))
            or any(message.get("input_id") == pending["input_id"] for message in base.messages)):
        raise _refuse()
    base.messages.append(pending)
    base.metadata[PENDING_USER_TURN_KEY] = True
    base.metadata[RUNTIME_CHECKPOINT_KEY] = state["runtimeCheckpoint"]
    manager._store.save(base)


def resume_projection(messages, project_chat):
    """Use the trusted stock continuation instruction, not the old user input, as the last user."""
    current = next((row.get("content") for row in reversed(messages) if row.get("role") == "user"), None)
    if not isinstance(current, str) or not current.startswith("Continue the interrupted request from the saved"):
        raise _refuse()
    return project_chat(messages, current)


async def continue_saved_read(loop, manager, registry, chat_id, *, remaining_tools=()):
    """Use scoped stock recovery and consume a single trusted continuation."""
    _require_pinned()
    key = webui_session_key(chat_id)
    bus = loop.bus
    if not bus.inbound.empty():
        raise _refuse()
    for name in list(registry.tool_names):
        if name not in remaining_tools:
            registry.unregister(name)
    recovery = RecoveryCoordinator(manager, bus)
    session = await manager.state.read(key)
    if session is None or session.metadata.get(RUNTIME_CHECKPOINT_KEY, {}).get("phase") != "tools_completed":
        raise _refuse()
    await recovery._recover_session(session, chat_id, unfinished=True)
    restored = await manager.state.read(key)
    decision = restored.metadata["webui_recovery"]
    if decision["status"] != "awaiting_user" or decision["reason"] != "restart_requires_confirmation":
        raise _refuse()
    await recovery.handle_action("continue", {"chat_id": chat_id, "recovery_id": decision["recovery_id"]})
    if bus.inbound.qsize() != 1:
        raise _refuse()
    inbound = bus.inbound.get_nowait()
    if (inbound.session_key != key or not inbound.require_existing_session
            or inbound.metadata.get(turn_continuation.INTERNAL_CONTINUATION_META) is not True
            or inbound.metadata.get(turn_continuation.SKIP_USER_PERSIST_META) is not True
            or not await recovery.admit(inbound)):
        raise _refuse()
    response = await _run_input(loop, inbound)
    await recovery.turn_completed(key)
    return response


class NanobotInflightTransport:
    """Access the private checkpoint for one admitted member and owner."""

    def __init__(self, base_url, member_id, session_token, admission_token, *, timeout=10, format_name=FORMAT):
        endpoint = urlsplit(base_url)
        if (endpoint.scheme not in {"http", "https"} or not endpoint.hostname or endpoint.username is not None
                or endpoint.query or endpoint.fragment):
            raise ValueError("Configure a valid Actionbase server URL for native checkpoints.")
        if type(member_id) is not int or not 1 <= member_id < 2**63:
            raise ValueError("Configure a valid member ID for native checkpoints.")
        for token in (session_token, admission_token):
            if not isinstance(token, str) or not token or any(not 33 <= ord(char) <= 126 for char in token):
                raise ValueError("Configure valid host credentials for native checkpoints.")
        if not isinstance(format_name, str) or format_name not in RECOVERY_FORMATS.values():
            raise ValueError("Configure a supported native checkpoint format.")
        self._url = f"{base_url.rstrip('/')}/agent-store/internal/v1/admission/{member_id}"
        self._headers = {"Authorization": f"Bearer {admission_token}",
                         "X-Actionbase-Session": f"Bearer {session_token}", "Content-Type": "application/json"}
        self._timeout = timeout
        self._format_name = format_name
        self._reject_secrets = (session_token, admission_token) if format_name in (WRITE_FORMAT, CHAIN_FORMAT) else ()

    @property
    def format_name(self):
        return self._format_name

    def _request(self, operation, payload):
        data = json.dumps(payload, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
        if len(data) > MAX_HTTP_BYTES:
            raise ReadBoundaryError("The saved native checkpoint exceeds its size limit.", status=413)
        request = Request(f"{self._url}/tool-checkpoint-{operation}", data=data, method="POST", headers=self._headers)
        try:
            with build_opener(_NoRedirect()).open(request, timeout=self._timeout) as response:
                raw = response.read(MAX_HTTP_BYTES + 1)
                if response.status != 200 or len(raw) > MAX_HTTP_BYTES:
                    raise ValueError
            return json.loads(raw, object_pairs_hook=_unique_object)
        except HTTPError as error:
            error.close()
            status = error.code if error.code in {409, 413} else 503
            raise ReadBoundaryError("Actionbase did not confirm the native checkpoint.", status=status,
                                    preserve_attempt=True) from None
        except (OSError, HTTPException, ValueError, RecursionError):
            raise ReadBoundaryError("Actionbase did not confirm the native checkpoint.", status=503,
                                    preserve_attempt=True) from None

    async def save(self, identity, owner, event_id, original_text, model, format_name, state, *, workspace_revision=None):
        if format_name != self._format_name:
            raise _refuse()
        state = validate_state(state, event_id=event_id, original_text=original_text, model=model,
                               reject_secrets=self._reject_secrets, format_name=format_name)
        payload = {**checkpoint_owner_fields(identity, owner), "state": state}
        written = format_name == WRITE_FORMAT or (format_name == CHAIN_FORMAT and state["runtimeCheckpoint"]["iteration"] == 1)
        if format_name == CHAIN_FORMAT:
            payload["format"] = format_name
        if written:
            if not _valid_revision(workspace_revision, allow_zero=True) or workspace_revision == 2**63 - 1:
                raise _refuse()
            payload.update(format=format_name, workspaceRevision=workspace_revision)
        elif workspace_revision is not None:
            raise _refuse()
        reply = await shield_and_drain(to_thread(self._request, "save", payload))
        if written:
            if (isinstance(reply, dict) and reply.keys() == {"status", "workspaceRevision"}
                    and reply["status"] == "saved" and _valid_revision(reply["workspaceRevision"], allow_zero=False)
                    and reply["workspaceRevision"] == workspace_revision + 1):
                return reply["workspaceRevision"]
        elif reply == {"status": "saved"}:
            return None
        raise ReadBoundaryError("Actionbase did not confirm the native checkpoint.", status=503, preserve_attempt=True)

    def read(self, identity, owner, event_id, original_text, model):
        reply = self._request("read", checkpoint_owner_fields(identity, owner))
        return validate_checkpoint_envelope(reply, event_id=event_id, original_text=original_text, model=model,
                                            format_name=self._format_name, reject_secrets=self._reject_secrets)

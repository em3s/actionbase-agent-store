"""Run nanobot 0.5.0's session owner with a per-turn in-memory SQLite store."""

from contextlib import closing, contextmanager
from copy import deepcopy
from datetime import datetime
import json
import re
import sqlite3
from threading import RLock
from uuid import uuid4

from nanobot.session import sqlite_archive
from nanobot.providers.base import ProviderConversationState
from nanobot.session.history_visibility import HIDDEN_HISTORY_META
from nanobot.session.manager import Session, SessionManager
from nanobot.session.summary import is_summary_checkpoint
from nanobot.session.sqlite_store import SqliteSessionStore, _SCHEMA_MIGRATIONS
from nanobot.session.types import SessionTypes


class MemorySessionStore(SqliteSessionStore):
    def __init__(self, workspace):
        super().__init__(workspace)
        self.uri = f"file:agent-store-demo-{uuid4().hex}?mode=memory&cache=shared"
        # Memory SQLite has no WAL mode. Serialize the native store's short
        # transactions within this turn while keeping other turns independent.
        self.lock = RLock()

    def _open_connection(self, *, worker=False, timeout=5):
        connection = sqlite3.connect(self.uri, uri=True, timeout=timeout, isolation_level=None,
                                     check_same_thread=not worker)
        try:
            connection.row_factory = sqlite3.Row
            connection.create_function("archive_decode", 1, sqlite_archive.inflate, deterministic=True)
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA temp_store = MEMORY")
        except BaseException:
            connection.close()
            raise
        return connection

    @contextmanager
    def transaction(self, *, write=True):
        with self.lock, super().transaction(write=write) as connection:
            yield connection


class MemorySessionManager(SessionManager):
    def __init__(self, workspace, store):
        # Avoid SessionLocation and the native on-disk initialization/migration
        # path. SessionManager.state still supplies the native asynchronous owner.
        self.workspace = workspace
        self._store = store
        self._delete_observer = None
        self.types = SessionTypes()
        self._generation_exclusions = set()
        self._state = None
        self._restored_wire_bytes = 0
        self._restored_offset = 0
        self._restored_summary = None


@contextmanager
def memory_sessions(workspace):
    store = MemorySessionStore(workspace)
    # The keeper holds the database for the native owner and its worker threads.
    with closing(store._open_connection()) as keeper:
        for migration in _SCHEMA_MIGRATIONS:
            migration(keeper)
        yield MemorySessionManager(workspace, store)


COMPLETED_SESSION_FORMAT = "nanobot-0.5.0-completed-v1"
MAX_COMPLETED_TURN_BYTES = 128 * 1024
MAX_SESSION_HEADER_BYTES = 64 * 1024
MAX_RESTORED_SESSION_BYTES = 4 * 1024 * 1024
MAX_RESTORED_MESSAGES = 2048
_ACTIVE_FIELDS = {"pending_user_turn", "runtime_checkpoint", "pending_user_followups"}
_WIRE_FIELDS = {"format", "start", "messages", "state"}
_STATE_FIELDS = {"generation", "createdAt", "updatedAt", "lastArchived", "metadata", "providerState"}


def _encoded_size(value):
    try:
        return len(json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8"))
    except (TypeError, UnicodeError, ValueError) as error:
        raise ValueError("Invalid JSON in the completed nanobot session.") from error


def _text_content(content):
    return (content is None or isinstance(content, str)
            or (isinstance(content, list) and all(
                isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str)
                for block in content
            )))


def _decode_turn(turn, start, generation):
    if (not isinstance(turn, dict) or turn.keys() != _WIRE_FIELDS
            or turn["format"] != COMPLETED_SESSION_FORMAT
            or type(turn["start"]) is not int or turn["start"] != start):
        raise ValueError("Invalid or noncontiguous nanobot continuation.")
    state, messages = turn["state"], turn["messages"]
    if not isinstance(state, dict) or state.keys() != _STATE_FIELDS or not isinstance(messages, list) or not messages:
        raise ValueError("Invalid completed nanobot session data.")
    if not all(isinstance(message, dict) and message.get("role") in {"user", "assistant", "tool", "system"}
               and "content" in message and _text_content(message["content"]) for message in messages):
        raise ValueError("Invalid text-only native nanobot message.")
    identity = state["generation"]
    if (not isinstance(identity, str) or re.fullmatch(r"[0-9a-f]{32}", identity) is None
            or (generation is not None and generation != identity)):
        raise ValueError("The native nanobot session generation changed.")
    metadata = state["metadata"]
    if not isinstance(metadata, dict) or _ACTIVE_FIELDS.intersection(metadata):
        raise ValueError("Only completed nanobot sessions can be restored.")
    last_archived = state["lastArchived"]
    if type(last_archived) is not int or not 0 <= last_archived <= start + len(messages):
        raise ValueError("Invalid native nanobot summary boundary.")
    try:
        created = datetime.fromisoformat(state["createdAt"])
        updated = datetime.fromisoformat(state["updatedAt"])
    except (TypeError, ValueError) as error:
        raise ValueError("Invalid native nanobot session timestamps.") from error
    private_provider = state["providerState"]
    provider_state = ProviderConversationState.from_private_record(private_provider)
    if private_provider is not None and provider_state is None:
        raise ValueError("Invalid private nanobot provider state.")
    size = _encoded_size(turn)
    if size > MAX_COMPLETED_TURN_BYTES or _encoded_size(state) > MAX_SESSION_HEADER_BYTES:
        raise ValueError("Completed nanobot state exceeds its storage limit.")
    return size, messages, {
        "generation": identity, "created_at": created, "updated_at": updated, "last_consolidated": last_archived,
        "metadata": metadata, "provider_state": provider_state,
    }


def _summary_boundary(start, messages, header):
    """Validate an ordinary stock compacted v1 delta and identify its anchor."""
    boundary = header["last_consolidated"]
    summary = header["metadata"].get("_last_summary")
    markers = [index for index, message in enumerate(messages) if is_summary_checkpoint(message)]
    if boundary == 0:
        if "_last_summary" in header["metadata"] or markers:
            raise ValueError("Native nanobot summary has no archive boundary.")
        return None
    if (not isinstance(summary, dict) or summary.keys() != {"text", "last_active"}
            or not isinstance(summary["text"], str) or not summary["text"].strip()
            or header["provider_state"] is not None or boundary >= start + len(messages)):
        raise ValueError("Invalid native nanobot summary.")
    try:
        datetime.fromisoformat(summary["last_active"])
        if boundary >= start:
            boundary_index = boundary - start
            marker = messages[boundary_index]
            if (markers != [boundary_index] or marker.keys() != {"role", "content", HIDDEN_HISTORY_META, "timestamp"}
                    or marker["role"] != "user" or marker[HIDDEN_HISTORY_META] is not True):
                raise ValueError("Invalid native nanobot summary anchor.")
            datetime.fromisoformat(marker["timestamp"])
        elif markers:
            raise ValueError("Unexpected native nanobot summary anchor.")
    except (TypeError, ValueError) as error:
        raise ValueError("Invalid native nanobot summary anchor.") from error
    return boundary, summary


async def export_completed_turn(manager, key, *, previous_messages=(), allow_summary=False):
    """Export only an appended native turn and its current private state header."""
    session = await manager.state.read(key)
    if session is None or not session.policy.persist:
        raise ValueError("No completed native nanobot session exists.")
    local_start = len(previous_messages)
    start = manager._restored_offset + local_start
    if list(previous_messages) != session.messages[:local_start]:
        raise ValueError("The native session rewrote its committed transcript prefix.")
    turn = {
        "format": COMPLETED_SESSION_FORMAT,
        "start": start,
        "messages": session.messages[local_start:],
        "state": {
            "generation": session.generation,
            "createdAt": session.created_at.isoformat(),
            "updatedAt": session.updated_at.isoformat(),
            "lastArchived": manager._restored_offset + session.last_archived,
            "metadata": session.metadata,
            "providerState": session.provider_state.to_private_record() if session.provider_state else None,
        },
    }
    size, messages, header = _decode_turn(turn, start, session.generation)
    wire_bytes = manager._restored_wire_bytes + size
    message_count = len(session.messages)
    if allow_summary:
        summary = _summary_boundary(start, messages, header)
        if summary is not None and summary[0] >= start:
            wire_bytes, message_count = size, len(messages) - (summary[0] - start)
        elif summary != manager._restored_summary:
            raise ValueError("Native nanobot changed its retained summary.")
    if message_count > MAX_RESTORED_MESSAGES or wire_bytes > MAX_RESTORED_SESSION_BYTES:
        raise ValueError("The native nanobot continuation exceeds the restore limit.")
    return turn


def restore_completed_session(manager, key, turns, *, allow_summary=False):
    """Hydrate a fresh RAM store from ordered private records before its owner starts."""
    if manager._state is not None or manager._store.load(key, history=False) is not None:
        raise ValueError("Restore requires a fresh nanobot session owner.")
    messages = []
    size_total = 0
    restored = None
    offset = 0
    expected_summary = None
    for index, turn in enumerate(turns):
        generation = restored["generation"] if restored else None
        start = offset + len(messages)
        if allow_summary and index == 0:
            start = turn.get("start") if isinstance(turn, dict) else None
            if type(start) is not int or start < 0:
                raise ValueError("Invalid native nanobot starting offset.")
        size, suffix, restored = _decode_turn(turn, start, generation)
        if allow_summary:
            summary = _summary_boundary(start, suffix, restored)
            if index == 0 and summary is not None and summary[0] >= start:
                expected_summary = summary
                offset = summary[0]
                suffix = suffix[offset - start:]
            if summary != expected_summary or (index == 0 and start and expected_summary is None):
                raise ValueError("Native nanobot retained summary does not match its anchor.")
        size_total += size
        if size_total > MAX_RESTORED_SESSION_BYTES or len(messages) + len(suffix) > MAX_RESTORED_MESSAGES:
            raise ValueError("The native nanobot continuation exceeds the restore limit.")
        messages.extend(suffix)
    if restored is not None:
        # Stock save validates its atomic write and initializes a new local
        # revision. Generation, message offsets and native metadata survive.
        restored["last_consolidated"] -= offset
        manager._store.save(Session(key=key, messages=deepcopy(messages), **deepcopy(restored)))
    manager._restored_wire_bytes = size_total
    manager._restored_offset = offset
    manager._restored_summary = expected_summary
    return tuple(deepcopy(messages))

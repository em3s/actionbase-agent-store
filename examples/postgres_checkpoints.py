"""PostgreSQL transport for completed native runtime checkpoints."""

from hashlib import sha256
from hmac import compare_digest
import json
from time import monotonic

from browser_use_checkpoint import BrowserUseCheckpointTransport
from nanobot_checkpoint import (
    MAX_DISPLAY_BYTES,
    MAX_EVENT_BYTES,
    CheckpointError,
    NanobotCheckpointTransport,
    PicoClawCheckpointTransport,
    _encode,
    _event_id,
    checkpoint_attachment,
)
from repository import RepositoryError


def initialize_checkpoints(connection):
    connection.execute("""
        CREATE TABLE IF NOT EXISTS agent_demo.checkpoints (
            member_id bigint NOT NULL,
            event_id text NOT NULL,
            runtime text NOT NULL,
            format text NOT NULL,
            state bytea NOT NULL CHECK (octet_length(state) BETWEEN 1 AND 131072),
            digest bytea NOT NULL CHECK (octet_length(digest) = 32),
            PRIMARY KEY (member_id, event_id),
            FOREIGN KEY (member_id, event_id)
                REFERENCES agent_demo.turns (member_id, event_id)
        )
    """)


def encode_checkpoint(event, checkpoint):
    if checkpoint is None:
        return None
    runtime = event["payload"].get("runtime")
    attachment = checkpoint_attachment(runtime, checkpoint)
    if len(_encode(event | {"checkpoint": attachment})) > MAX_EVENT_BYTES:
        raise CheckpointError(413, "limit", "The native turn exceeds its size limit.")
    try:
        state = json.dumps(checkpoint, ensure_ascii=False, allow_nan=False,
                           sort_keys=True, separators=(",", ":")).encode("utf-8")
    except (TypeError, UnicodeError, ValueError, RecursionError):
        raise CheckpointError(502, "invalid", "Invalid native checkpoint data.") from None
    return runtime, attachment["format"], state, sha256(state).digest()


def insert_checkpoint(connection, member_id, event_id, turn, encoded):
    """Insert alongside the matching turn in the caller’s transaction."""
    if encoded is None:
        return
    runtime, format_name, state, digest = encoded
    inserted = connection.execute("""
        INSERT INTO agent_demo.checkpoints (member_id, event_id, runtime, format, state, digest)
        SELECT member_id, event_id, %s, %s, %s, %s FROM agent_demo.turns
        WHERE member_id = %s AND turn = %s AND event_id = %s
        RETURNING event_id
    """, (runtime, format_name, state, digest, member_id, turn, event_id)).fetchone()
    if inserted is None:
        raise CheckpointError(409, "stale", "The native checkpoint does not match the stored turn.")


def _time_remaining(deadline):
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise CheckpointError(503, "unavailable", "The native checkpoint read timed out.")
    return remaining


class _PostgresCheckpointReads:
    def __init__(self, repository):
        self._repository = repository

    def _public_window(self, through_turn, limit, deadline):
        _time_remaining(deadline)
        try:
            _, response = self._repository.read_window(through_turn, limit)
        except RepositoryError:
            raise CheckpointError(503, "unavailable", "The conversation window could not be restored.") from None
        _time_remaining(deadline)
        if len(_encode(response)) > MAX_DISPLAY_BYTES:
            raise CheckpointError(413, "limit", "The conversation window exceeds the restore limit.")
        return response.get("turns")

    def _read_state(self, turn, event_id, deadline):
        if type(turn) is not int or not 1 <= turn <= self.max_turns or not _event_id(event_id):
            raise CheckpointError(409, "stale", "The native checkpoint does not match the stored turn.")
        try:
            with self._repository.connection() as connection:
                remaining = _time_remaining(deadline)
                connection.execute("SELECT set_config('statement_timeout', %s, true)",
                                   (str(max(1, min(5000, int(remaining * 1000)))),))
                record = connection.execute("""
                    SELECT turn.payload, checkpoint.runtime, checkpoint.format, checkpoint.state, checkpoint.digest
                    FROM agent_demo.turns AS turn
                    LEFT JOIN agent_demo.checkpoints AS checkpoint
                        USING (member_id, event_id)
                    WHERE turn.member_id = %s AND turn.turn = %s AND turn.event_id = %s
                """, (self._repository.member_id, turn, event_id)).fetchone()
        except RepositoryError:
            raise CheckpointError(503, "unavailable", "The native checkpoint service is unavailable.") from None
        _time_remaining(deadline)
        if record is None:
            raise CheckpointError(409, "stale", "The native checkpoint does not match the stored turn.")
        payload, runtime, format_name, state, digest = record
        try:
            payload = json.loads(payload)
        except (UnicodeError, ValueError, RecursionError):
            raise CheckpointError(503, "invalid", "The stored conversation turn is invalid.") from None
        if not isinstance(payload, dict) or payload.get("runtime") != self.runtime:
            raise CheckpointError(409, "stale", "The native checkpoint does not match the stored turn.")
        if runtime is None:
            raise CheckpointError(409, "absent", "This turn has no native session checkpoint.")
        if runtime != self.runtime or format_name != self.format:
            raise CheckpointError(409, "unsupported", "The native checkpoint format is unavailable.")
        if len(state) > self.state_bytes or not compare_digest(sha256(state).digest(), digest):
            raise CheckpointError(503, "invalid", "The native checkpoint failed its integrity check.")
        try:
            return json.loads(state)
        except (UnicodeError, ValueError, RecursionError):
            raise CheckpointError(503, "invalid", "The native checkpoint failed its integrity check.") from None


class _PostgresNanobotCheckpoints(_PostgresCheckpointReads, NanobotCheckpointTransport):
    pass


class _PostgresPicoClawCheckpoints(_PostgresCheckpointReads, PicoClawCheckpointTransport):
    pass


class _PostgresBrowserUseCheckpoints(_PostgresCheckpointReads, BrowserUseCheckpointTransport):
    pass


def postgres_checkpoints(repository, runtime):
    if runtime == "nanobot":
        return _PostgresNanobotCheckpoints(repository)
    if runtime == "picoclaw":
        return _PostgresPicoClawCheckpoints(repository)
    if runtime == "browser-use":
        return _PostgresBrowserUseCheckpoints(repository)
    raise CheckpointError(409, "unsupported", "This runtime has no native session checkpoint support.")

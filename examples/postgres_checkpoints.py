"""PostgreSQL transport for completed native runtime checkpoints."""

from hashlib import sha256
from hmac import compare_digest
import json
import re
from time import monotonic

from browser_use_checkpoint import BrowserUseCheckpointTransport
from hermes_checkpoint import HermesCheckpointTransport
from openclaw_checkpoint import OpenClawCheckpointTransport
from claw_adapters.picoclaw_snapshot import MAX_STATE_BYTES
from mixed_checkpoint import FORMATS, MAX_PAGE_BYTES, MAX_PAGE_TURNS, restore_mixed_tail
from nanobot_checkpoint import (
    MAX_DISPLAY_BYTES,
    MAX_EVENT_BYTES,
    MAX_NATIVE_PAGE_BYTES,
    MAX_NATIVE_PAGE_TURNS,
    CheckpointError,
    NanobotCheckpointTransport,
    PicoClawCheckpointTransport,
    _encode,
    _event_id,
    checkpoint_attachment,
)
from nanobot_session import MAX_COMPLETED_TURN_BYTES
from repository import RepositoryError
from zeroclaw_checkpoint import ZeroClawCheckpointTransport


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

    def _read_state(self, turn, event_id, deadline, *, format_name=None):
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
        payload, runtime, stored_format, state, digest = record
        if _stored_payload(payload).get("runtime") != self.runtime:
            raise CheckpointError(409, "stale", "The native checkpoint does not match the stored turn.")
        return _checkpoint_state(runtime, stored_format, state, digest, self.runtime,
                                 self.format if format_name is None else format_name, self.state_bytes)


def _stored_payload(payload):
    try:
        value = json.loads(payload)
    except (UnicodeError, ValueError, RecursionError):
        value = None
    if not isinstance(value, dict):
        raise CheckpointError(503, "invalid", "The stored conversation turn is invalid.")
    return value


def _checkpoint_state(runtime, format_name, state, digest, expected_runtime, expected_format, limit):
    if runtime is None:
        raise CheckpointError(409, "absent", "This turn has no native session checkpoint.")
    if runtime != expected_runtime or format_name != expected_format:
        raise CheckpointError(409, "unsupported", "The native checkpoint format is unavailable.")
    if (not isinstance(state, bytes) or not isinstance(digest, bytes)
            or not 1 <= len(state) <= limit or not compare_digest(sha256(state).digest(), digest)):
        raise CheckpointError(503, "invalid", "The native checkpoint failed its integrity check.")
    try:
        return json.loads(state)
    except (UnicodeError, ValueError, RecursionError):
        raise CheckpointError(503, "invalid", "The native checkpoint failed its integrity check.") from None


class PostgresMixedCheckpoints:
    """Resume a bounded private native tail while holding its member grant."""

    def __init__(self, repository):
        self._repository = repository

    def load_mixed(self, runtime, through_turn, identity, owner):
        if (not isinstance(identity, dict) or identity.keys() != {"requestId", "inputHash"}
                or not _event_id(identity["requestId"]) or not isinstance(identity["inputHash"], str)
                or not re.fullmatch(r"[0-9a-f]{64}", identity["inputHash"]) or not _event_id(owner)):
            raise CheckpointError(409, "stale", "The native restore does not match the admitted turn.")

        def read_page(before, deadline):
            return self._read_page(runtime, through_turn, identity, owner, before, deadline)

        return restore_mixed_tail(runtime, through_turn, read_page)

    def _require_lease(self, connection, identity, owner, through_turn):
        record = connection.execute("""
            SELECT member.head
            FROM agent_demo.turn_attempts AS attempt
            JOIN agent_demo.members AS member USING (member_id)
            WHERE attempt.member_id = %s AND attempt.request_id = %s AND attempt.input_hash = %s
                AND attempt.owner_token = %s AND attempt.through_turn = %s
                AND attempt.status IN ('ready', 'running') AND attempt.deadline > clock_timestamp()
        """, (self._repository.member_id, identity["requestId"], identity["inputHash"], owner, through_turn)).fetchone()
        if record is None or record[0] > through_turn:
            raise CheckpointError(409, "stale", "The native restore does not match the admitted turn.")
        if record[0] < through_turn:
            raise CheckpointError(503, "pending", "The native checkpoint has not been durably applied yet.")

    def _read_page(self, runtime, through_turn, identity, owner, before, deadline):
        last = through_turn if before is None else before - 1
        first = max(1, last - MAX_PAGE_TURNS + 1)
        try:
            with self._repository.connection() as connection:
                remaining = _time_remaining(deadline)
                connection.execute("SELECT set_config('statement_timeout', %s, true)",
                                   (str(max(1, min(5000, int(remaining * 1000)))),))
                # Same lock order as completion and expiry. Recheck the database
                # clock after reading because the lease can expire under the lock.
                connection.execute("SELECT member_id FROM agent_demo.members WHERE member_id = %s FOR UPDATE",
                                   (self._repository.member_id,))
                self._require_lease(connection, identity, owner, through_turn)
                rows = connection.execute("""
                    SELECT turn.turn, turn.event_id, turn.payload,
                        checkpoint.runtime, checkpoint.format, checkpoint.state, checkpoint.digest
                    FROM agent_demo.turns AS turn
                    LEFT JOIN agent_demo.checkpoints AS checkpoint USING (member_id, event_id)
                    WHERE turn.member_id = %s AND turn.turn BETWEEN %s AND %s
                    ORDER BY turn.turn DESC
                """, (self._repository.member_id, first, last)).fetchall() if last else []
                if [row[0] for row in rows] != list(range(last, first - 1, -1)):
                    raise CheckpointError(503, "pending", "The durable conversation tail is incomplete.")
                page = self._checked_page(runtime, through_turn, rows)
                self._require_lease(connection, identity, owner, through_turn)
        except RepositoryError:
            raise CheckpointError(503, "unavailable", "PostgreSQL could not read the native conversation tail.") from None
        _time_remaining(deadline)
        return page, len(_encode(page))

    @staticmethod
    def _checked_page(runtime, through_turn, rows):
        format_name = FORMATS[runtime]
        limit = MAX_COMPLETED_TURN_BYTES if runtime == "nanobot" else MAX_STATE_BYTES
        checkpoint, gap, oldest = None, [], 0
        remaining = MAX_PAGE_BYTES - 1024  # Reserve the envelope and separators.
        for turn, event_id, source, stored_runtime, stored_format, state, digest in rows:
            if not _event_id(event_id):
                raise CheckpointError(503, "invalid", "The stored conversation turn is invalid.")
            payload = _stored_payload(source)
            matched = payload.get("runtime") == runtime
            if matched:
                decoded = _checkpoint_state(stored_runtime, stored_format, state, digest, runtime, format_name, limit)
                record = {"runtime": runtime, "format": format_name, "turnNumber": turn, "eventId": event_id,
                          "state": decoded}
            else:
                record = {"turn": turn, "eventId": event_id, "payload": payload}
            remaining -= len(_encode(record)) + 1
            if remaining < 0:
                if not oldest:
                    raise CheckpointError(413, "limit", "The mixed native continuation exceeds its restore limit.")
                break
            oldest = turn
            if matched:
                checkpoint = record
                break
            gap.append(record)
        return {"throughTurn": through_turn, "runtime": runtime, "format": format_name, "checkpoint": checkpoint,
                "gap": gap[::-1], "beforeTurn": oldest if oldest > 1 else None}


class _PostgresNanobotCheckpoints(_PostgresCheckpointReads, NanobotCheckpointTransport):
    def _read_chain_page(self, through_turn, before, deadline):
        last = through_turn if before is None else before - 1
        first = max(1, last - MAX_NATIVE_PAGE_TURNS + 1)
        try:
            with self._repository.connection() as connection:
                remaining = _time_remaining(deadline)
                connection.execute("SELECT set_config('statement_timeout', %s, true)",
                                   (str(max(1, min(5000, int(remaining * 1000)))),))
                rows = connection.execute("""
                    SELECT member.head, turn.turn, turn.event_id, turn.payload,
                           checkpoint.runtime, checkpoint.format, checkpoint.state, checkpoint.digest
                    FROM agent_demo.members AS member
                    LEFT JOIN agent_demo.turns AS turn
                      ON turn.member_id = member.member_id AND member.head >= %s AND turn.turn BETWEEN %s AND %s
                    LEFT JOIN agent_demo.checkpoints AS checkpoint
                      ON checkpoint.member_id = turn.member_id AND checkpoint.event_id = turn.event_id
                    WHERE member.member_id = %s
                    ORDER BY turn.turn DESC
                """, (through_turn, first, last, self._repository.member_id)).fetchall()
        except RepositoryError:
            raise CheckpointError(503, "unavailable", "PostgreSQL could not read the native checkpoint page.") from None
        _time_remaining(deadline)
        if not rows or rows[0][0] < through_turn:
            raise CheckpointError(503, "pending", "The native checkpoint has not been durably applied yet.")
        if [row[1] for row in rows] != list(range(last, first - 1, -1)):
            raise CheckpointError(503, "pending", "The durable nanobot checkpoint chain is incomplete.")

        checkpoints = []
        remaining = MAX_NATIVE_PAGE_BYTES - 1024
        for _, turn, event_id, payload, runtime, stored_format, state, digest in rows:
            if not _event_id(event_id) or _stored_payload(payload).get("runtime") != self.runtime:
                raise CheckpointError(503, "invalid", "The stored nanobot turn does not match its checkpoint.")
            try:
                decoded = _checkpoint_state(runtime, stored_format, state, digest,
                                            self.runtime, self.format, self.state_bytes)
            except CheckpointError:
                raise CheckpointError(503, "invalid", "The stored nanobot checkpoint is unavailable.") from None
            record = {"runtime": self.runtime, "format": self.format, "turnNumber": turn,
                      "eventId": event_id, "state": decoded}
            remaining -= len(_encode(record)) + 1
            if remaining < 0:
                if not checkpoints:
                    raise CheckpointError(413, "limit", "The durable nanobot checkpoint exceeds its page limit.")
                break
            checkpoints.append(record)
        oldest = checkpoints[-1]["turnNumber"]
        return {"throughTurn": through_turn, "beforeTurn": oldest if oldest > 1 else None,
                "checkpoints": checkpoints[::-1]}


class _PostgresPicoClawCheckpoints(_PostgresCheckpointReads, PicoClawCheckpointTransport):
    pass


class _PostgresBrowserUseCheckpoints(_PostgresCheckpointReads, BrowserUseCheckpointTransport):
    pass


class _PostgresOpenClawCheckpoints(_PostgresCheckpointReads, OpenClawCheckpointTransport):
    pass


class _PostgresHermesCheckpoints(_PostgresCheckpointReads, HermesCheckpointTransport):
    pass


class _PostgresZeroClawCheckpoints(_PostgresCheckpointReads, ZeroClawCheckpointTransport):
    pass


def postgres_checkpoints(repository, runtime):
    if runtime == "nanobot":
        return _PostgresNanobotCheckpoints(repository)
    if runtime == "picoclaw":
        return _PostgresPicoClawCheckpoints(repository)
    if runtime == "browser-use":
        return _PostgresBrowserUseCheckpoints(repository)
    if runtime == "openclaw":
        return _PostgresOpenClawCheckpoints(repository)
    if runtime == "hermes":
        return _PostgresHermesCheckpoints(repository)
    if runtime == "zeroclaw":
        return _PostgresZeroClawCheckpoints(repository)
    raise CheckpointError(409, "unsupported", "This runtime has no native session checkpoint support.")

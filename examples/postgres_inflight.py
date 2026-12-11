"""Store a private Nanobot tool boundary under PostgreSQL admission."""

from asyncio import to_thread
from contextlib import contextmanager
from hashlib import sha256
from hmac import compare_digest
import json

from nanobot.utils.cancellation import shield_and_drain
from nanobot_inflight import (
    CHAIN_FORMAT,
    FORMAT,
    WRITE_FORMAT,
    ReadBoundaryError,
    checkpoint_owner_fields,
    decode_checkpoint_state,
    encode_checkpoint_state,
    managed_write_fields,
    validate_chain_advance,
)
from turn_admission import AdmissionError, recovery_fingerprint_mode, request_fingerprint


def _unavailable():
    return ReadBoundaryError("The stored native checkpoint is unavailable.", status=503, preserve_attempt=True)


def checkpoint_digest(encoded, format_name, revision):
    if format_name == CHAIN_FORMAT:
        encoded = f"{format_name}:{revision or 0}:".encode("ascii") + encoded
    return sha256(encoded).digest()


class PostgresInflightCheckpoint:
    def __init__(self, admission, *, recover_write=False, recover_chain=False, reject_secrets=()):
        if recover_write and recover_chain:
            raise ValueError("Choose one Nanobot checkpoint mode.")
        self._admission = admission
        mode = "chain" if recover_chain else "write" if recover_write else "read"
        self._format = {"chain": CHAIN_FORMAT, "write": WRITE_FORMAT, "read": FORMAT}[mode]
        self._fingerprint_mode = recovery_fingerprint_mode("live", mode)
        self._reject_secrets = reject_secrets

    @property
    def format_name(self):
        return self._format

    def _bound_attempt(self, connection, fields, event_id, head):
        row = self._admission._find(connection, fields["requestId"])
        if (row is None or not row["live"] or row["status"] != "running"
                or row["owner_token"] != fields["ownerToken"] or row["event_id"] != event_id
                or row["input_hash"] != fields["inputHash"] or row["through_turn"] != head):
            raise ReadBoundaryError("The native checkpoint does not match a live admitted turn.", preserve_attempt=True)
        if row["has_effects"] and row["tool_checkpoint_revision"] is None:
            raise ReadBoundaryError("This turn has an effect outside its native checkpoint.", preserve_attempt=True)
        if not row["has_effects"] and row["tool_checkpoint_revision"] is not None:
            raise _unavailable()
        return row

    @contextmanager
    def _transaction(self, identity, owner, event_id, original_text):
        fields = checkpoint_owner_fields(identity, owner)
        if (not isinstance(original_text, str)
                or request_fingerprint(original_text, "nanobot", self._fingerprint_mode) != fields["inputHash"]):
            raise ReadBoundaryError("The native checkpoint does not match the admitted input.")
        try:
            with self._admission._transaction() as (connection, head):
                row = self._bound_attempt(connection, fields, event_id, head)
                yield connection, row
                self._bound_attempt(connection, fields, event_id, head)
        except AdmissionError as error:
            raise ReadBoundaryError("PostgreSQL did not confirm the native checkpoint.",
                                    status=error.status, preserve_attempt=True) from None

    def _stored_state(self, connection, row):
        record = connection.execute("""
            SELECT request_id, input_hash, through_turn, event_id, format, state
            FROM agent_demo.turn_tool_checkpoints WHERE member_id = %s
        """, (self._admission.member,)).fetchone()
        digest = row["tool_checkpoint_digest"]
        revision = row["tool_checkpoint_revision"]
        if record is None and digest is None and revision is None:
            return None
        expected = (row["request_id"], row["input_hash"], row["through_turn"], row["event_id"], self._format)
        if (record is None or not isinstance(digest, bytes) or record[:5] != expected
                or not compare_digest(checkpoint_digest(record[5], self._format, revision), digest)
                or (self._format != CHAIN_FORMAT and (revision is not None) != (self._format == WRITE_FORMAT))):
            raise _unavailable()
        return record[5]

    def _save(self, identity, owner, event_id, original_text, model, state, workspace_revision):
        encoded = encode_checkpoint_state(state, event_id=event_id, original_text=original_text, model=model,
                                          format_name=self._format, reject_secrets=self._reject_secrets)
        state = json.loads(encoded)
        writes = self._format == WRITE_FORMAT or (self._format == CHAIN_FORMAT and state["runtimeCheckpoint"]["iteration"] == 1)
        if writes:
            if type(workspace_revision) is not int or not 0 <= workspace_revision < 2**63 - 1:
                raise ReadBoundaryError("Invalid workspace revision for the native write.")
        elif workspace_revision is not None:
            raise ReadBoundaryError("The native read cannot change the workspace.")
        written_revision = workspace_revision + 1 if writes else None
        with self._transaction(identity, owner, event_id, original_text) as (connection, row):
            stored = self._stored_state(connection, row)
            if stored is not None:
                if compare_digest(encoded, stored) and row["tool_checkpoint_revision"] == written_revision:
                    return written_revision
                if self._format != CHAIN_FORMAT or not writes or row["tool_checkpoint_revision"] is not None:
                    raise ReadBoundaryError("The saved native checkpoint differs from this request.",
                                            preserve_attempt=True)
                prior = decode_checkpoint_state(stored, event_id=event_id, original_text=original_text, model=model,
                                                format_name=CHAIN_FORMAT, reject_secrets=self._reject_secrets)
                validate_chain_advance(prior, state)
            elif self._format == CHAIN_FORMAT and writes:
                raise ReadBoundaryError("The managed write requires its saved native read.", preserve_attempt=True)
            member = self._admission.member
            if written_revision is not None:
                repository = self._admission.repository
                write = managed_write_fields(state)
                filename = write["path"].removeprefix("memory/")
                snapshot = repository.read_workspace_in_transaction(connection)
                repository.replace_workspace_in_transaction(connection, {
                    "revision": workspace_revision,
                    "files": {**snapshot["files"], filename: write["content"]},
                })
            if stored is None:
                connection.execute("""
                    INSERT INTO agent_demo.turn_tool_checkpoints
                        (member_id, request_id, input_hash, through_turn, event_id, format, state)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                """, (member, row["request_id"], row["input_hash"], row["through_turn"], event_id, self._format, encoded))
            else:
                connection.execute("""
                    UPDATE agent_demo.turn_tool_checkpoints SET state = %s WHERE member_id = %s
                """, (encoded, member))
            connection.execute("""
                UPDATE agent_demo.turn_attempts SET tool_checkpoint_digest = %s, tool_checkpoint_revision = %s,
                    has_effects = %s
                WHERE member_id = %s AND request_id = %s
            """, (checkpoint_digest(encoded, self._format, written_revision), written_revision, writes, member, row["request_id"]))
            return written_revision

    async def save(self, identity, owner, event_id, original_text, model, format_name, state, *, workspace_revision=None):
        if format_name != self._format:
            raise ReadBoundaryError("The native checkpoint format is unsupported.")
        return await shield_and_drain(to_thread(
            self._save, identity, owner, event_id, original_text, model, state, workspace_revision,
        ))

    def read(self, identity, owner, event_id, original_text, model):
        with self._transaction(identity, owner, event_id, original_text) as (connection, row):
            stored = self._stored_state(connection, row)
            if stored is None:
                return None
            state = decode_checkpoint_state(stored, event_id=event_id, original_text=original_text, model=model,
                                            format_name=self._format, reject_secrets=self._reject_secrets)
            reply = {"format": self._format, "state": state}
            revision = row["tool_checkpoint_revision"]
            if self._format == CHAIN_FORMAT and (revision is not None) != (state["runtimeCheckpoint"]["iteration"] == 1):
                raise _unavailable()
            if revision is not None:
                reply["workspaceRevision"] = revision
            return reply

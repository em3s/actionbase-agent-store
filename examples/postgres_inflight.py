"""Store one private Nanobot tool boundary under PostgreSQL admission."""

from asyncio import to_thread
from contextlib import contextmanager
from hashlib import sha256
from hmac import compare_digest
import json

from nanobot.utils.cancellation import shield_and_drain
from nanobot_inflight import (
    FORMAT,
    WRITE_FORMAT,
    ReadBoundaryError,
    checkpoint_owner_fields,
    decode_checkpoint_state,
    encode_checkpoint_state,
    managed_write_fields,
)
from turn_admission import AdmissionError, request_fingerprint


def _unavailable():
    return ReadBoundaryError("The stored native checkpoint is unavailable.", status=503, preserve_attempt=True)


class PostgresInflightCheckpoint:
    def __init__(self, admission, *, recover_write=False, reject_secrets=()):
        self._admission = admission
        self._format = WRITE_FORMAT if recover_write else FORMAT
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
        mode = "live:recover-write" if self._format == WRITE_FORMAT else "live"
        if (not isinstance(original_text, str)
                or request_fingerprint(original_text, "nanobot", mode) != fields["inputHash"]):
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
        format_name = WRITE_FORMAT if revision is not None else FORMAT
        expected = (row["request_id"], row["input_hash"], row["through_turn"], row["event_id"], format_name)
        if (record is None or not isinstance(digest, bytes) or record[:5] != expected or format_name != self._format
                or not compare_digest(sha256(record[5]).digest(), digest)):
            raise _unavailable()
        return record[5]

    def _save(self, identity, owner, event_id, original_text, model, state, workspace_revision):
        encoded = encode_checkpoint_state(state, event_id=event_id, original_text=original_text, model=model,
                                          format_name=self._format, reject_secrets=self._reject_secrets)
        written_revision = workspace_revision + 1 if self._format == WRITE_FORMAT else None
        with self._transaction(identity, owner, event_id, original_text) as (connection, row):
            stored = self._stored_state(connection, row)
            if stored is not None:
                if not compare_digest(encoded, stored) or row["tool_checkpoint_revision"] != written_revision:
                    raise ReadBoundaryError("The saved native checkpoint differs from this request.",
                                            preserve_attempt=True)
                return written_revision
            member = self._admission.member
            if written_revision is not None:
                repository = self._admission.repository
                write = managed_write_fields(json.loads(encoded))
                filename = write["path"].removeprefix("memory/")
                snapshot = repository.read_workspace_in_transaction(connection)
                repository.replace_workspace_in_transaction(connection, {
                    "revision": workspace_revision,
                    "files": {**snapshot["files"], filename: write["content"]},
                })
            connection.execute("""
                INSERT INTO agent_demo.turn_tool_checkpoints
                    (member_id, request_id, input_hash, through_turn, event_id, format, state)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (member, row["request_id"], row["input_hash"], row["through_turn"], event_id, self._format, encoded))
            connection.execute("""
                UPDATE agent_demo.turn_attempts SET tool_checkpoint_digest = %s, tool_checkpoint_revision = %s,
                    has_effects = %s
                WHERE member_id = %s AND request_id = %s
            """, (sha256(encoded).digest(), written_revision, written_revision is not None, member, row["request_id"]))
            return written_revision

    async def save(self, identity, owner, event_id, original_text, model, format_name, state, *, workspace_revision=None):
        if format_name != self._format:
            raise ReadBoundaryError("The native checkpoint format is unsupported.")
        if format_name == WRITE_FORMAT:
            if type(workspace_revision) is not int or not 0 <= workspace_revision < 2**63 - 1:
                raise ReadBoundaryError("Invalid workspace revision for the native write.")
        elif workspace_revision is not None:
            raise ReadBoundaryError("The native read cannot change the workspace.")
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
            if revision is not None:
                reply["workspaceRevision"] = revision
            return reply

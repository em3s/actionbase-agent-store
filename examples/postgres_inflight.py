"""Store one private, read-only Nanobot boundary under PostgreSQL admission."""

from asyncio import to_thread
from contextlib import contextmanager
from hashlib import sha256
from hmac import compare_digest

from nanobot.utils.cancellation import shield_and_drain
from nanobot_inflight import (
    FORMAT,
    ReadBoundaryError,
    checkpoint_owner_fields,
    decode_checkpoint_state,
    encode_checkpoint_state,
)
from turn_admission import AdmissionError, request_fingerprint


def _unavailable():
    return ReadBoundaryError("The stored native read is unavailable.", status=503, preserve_attempt=True)


class PostgresInflightCheckpoint:
    def __init__(self, admission, *, reject_secrets=()):
        self._admission = admission
        self._reject_secrets = reject_secrets

    def _bound_attempt(self, connection, fields, event_id, head):
        row = self._admission._find(connection, fields["requestId"])
        if (row is None or not row["live"] or row["status"] != "running" or row["has_effects"]
                or row["owner_token"] != fields["ownerToken"] or row["event_id"] != event_id
                or row["input_hash"] != fields["inputHash"] or row["through_turn"] != head):
            raise ReadBoundaryError("The native read does not match a live admitted turn.", preserve_attempt=True)
        return row

    @contextmanager
    def _transaction(self, identity, owner, event_id, original_text):
        fields = checkpoint_owner_fields(identity, owner)
        if (not isinstance(original_text, str)
                or request_fingerprint(original_text, "nanobot", "live") != fields["inputHash"]):
            raise ReadBoundaryError("The native read does not match the admitted input.")
        try:
            with self._admission._transaction() as (connection, head):
                row = self._bound_attempt(connection, fields, event_id, head)
                yield connection, row
                self._bound_attempt(connection, fields, event_id, head)
        except AdmissionError as error:
            raise ReadBoundaryError("PostgreSQL did not confirm the native read checkpoint.",
                                    status=error.status, preserve_attempt=True) from None

    def _stored_state(self, connection, row):
        record = connection.execute("""
            SELECT request_id, input_hash, through_turn, event_id, format, state
            FROM agent_demo.turn_tool_checkpoints WHERE member_id = %s
        """, (self._admission.member,)).fetchone()
        digest = row["tool_checkpoint_digest"]
        if record is None and digest is None:
            return None
        expected = (row["request_id"], row["input_hash"], row["through_turn"], row["event_id"], FORMAT)
        if (record is None or not isinstance(digest, bytes) or record[:5] != expected
                or not compare_digest(sha256(record[5]).digest(), digest)):
            raise _unavailable()
        return record[5]

    def _save(self, identity, owner, event_id, original_text, model, state):
        encoded = encode_checkpoint_state(state, event_id=event_id, original_text=original_text, model=model,
                                          reject_secrets=self._reject_secrets)
        with self._transaction(identity, owner, event_id, original_text) as (connection, row):
            stored = self._stored_state(connection, row)
            if stored is not None:
                if not compare_digest(encoded, stored):
                    raise ReadBoundaryError("The saved native read differs from this request.", preserve_attempt=True)
                return
            member = self._admission.member
            connection.execute("""
                INSERT INTO agent_demo.turn_tool_checkpoints
                    (member_id, request_id, input_hash, through_turn, event_id, format, state)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (member, row["request_id"], row["input_hash"], row["through_turn"], event_id, FORMAT, encoded))
            connection.execute("""
                UPDATE agent_demo.turn_attempts SET tool_checkpoint_digest = %s
                WHERE member_id = %s AND request_id = %s
            """, (sha256(encoded).digest(), member, row["request_id"]))

    async def save(self, identity, owner, event_id, original_text, model, format_name, state):
        if format_name != FORMAT:
            raise ReadBoundaryError("The native read checkpoint format is unsupported.")
        await shield_and_drain(to_thread(self._save, identity, owner, event_id, original_text, model, state))

    def read(self, identity, owner, event_id, original_text, model):
        with self._transaction(identity, owner, event_id, original_text) as (connection, row):
            stored = self._stored_state(connection, row)
            if stored is None:
                return None
            state = decode_checkpoint_state(stored, event_id=event_id, original_text=original_text, model=model,
                                            reject_secrets=self._reject_secrets)
            return {"format": FORMAT, "state": state}

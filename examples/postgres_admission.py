"""Durable turn admission for a member using the PostgreSQL repository."""

from contextlib import contextmanager
from hashlib import sha256
from hmac import compare_digest
import json
import os
import re
from uuid import uuid4

from psycopg import Error
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from repository import RepositoryError
from nanobot_inflight import CHAIN_FORMAT, FORMAT as READ_FORMAT, WRITE_FORMAT, ReadBoundaryError, decode_checkpoint_state
from postgres_inflight import checkpoint_digest
from turn_admission import AdmissionError, EVENT_ID, _failure, recovery_fingerprint_mode, request_fingerprint


LEASE_ENV = "ACTIONBASE_AGENT_STORE_ADMISSION_LEASE_SECONDS"
ACTIVE = {"ready", "running"}
TERMINAL = {"completed", "interrupted", "stopped"}


def initialize_admission(connection):
    connection.execute("""
        CREATE TABLE IF NOT EXISTS agent_demo.turn_attempts (
            member_id bigint NOT NULL,
            request_id text NOT NULL,
            input_hash text NOT NULL,
            through_turn bigint NOT NULL,
            event_id text NOT NULL,
            status text NOT NULL,
            owner_token text,
            deadline timestamptz,
            has_effects boolean NOT NULL DEFAULT false,
            completion_hash text,
            receipt jsonb,
            PRIMARY KEY (member_id, request_id)
        )
    """)
    connection.execute("""
        ALTER TABLE agent_demo.turn_attempts ADD COLUMN IF NOT EXISTS tool_checkpoint_digest bytea
            CHECK (octet_length(tool_checkpoint_digest) = 32)
    """)
    connection.execute("""
        ALTER TABLE agent_demo.turn_attempts ADD COLUMN IF NOT EXISTS tool_checkpoint_revision bigint
            CHECK (tool_checkpoint_revision > 0)
    """)
    connection.execute("""
        CREATE TABLE IF NOT EXISTS agent_demo.turn_tool_checkpoints (
            member_id bigint PRIMARY KEY,
            request_id text NOT NULL,
            input_hash text NOT NULL,
            through_turn bigint NOT NULL CHECK (through_turn >= 0),
            event_id text NOT NULL,
            format text NOT NULL,
            state bytea NOT NULL CHECK (octet_length(state) BETWEEN 1 AND 65536),
            FOREIGN KEY (member_id, request_id) REFERENCES agent_demo.turn_attempts (member_id, request_id)
        )
    """)
    connection.execute("""
        CREATE UNIQUE INDEX IF NOT EXISTS turn_attempts_active_member
        ON agent_demo.turn_attempts (member_id) WHERE status IN ('ready', 'running')
    """)


class PostgresAdmission:
    def __init__(self, repository, *, lease_seconds=None):
        lease_seconds = int(os.getenv(LEASE_ENV, "75")) if lease_seconds is None else lease_seconds
        if type(lease_seconds) is not int or not 1 <= lease_seconds <= 3600:
            raise ValueError(f"{LEASE_ENV} must be between 1 and 3600")
        self.repository = repository
        self.member = repository.member_id
        self.lease_seconds = lease_seconds
        self.schedule = {"leaseDurationMs": lease_seconds * 1000, "renewAfterMs": lease_seconds * 1000 // 3}

    @contextmanager
    def _transaction(self, *, timeout=None, write=True, existing_member=False):
        try:
            with self.repository.connection(write=write) as connection:
                if timeout is not None:
                    milliseconds = max(1, int(min(timeout, 5) * 1000))
                    connection.execute("SELECT set_config('statement_timeout', %s, true)", (str(milliseconds),))
                if existing_member:
                    member = connection.execute(
                        "SELECT head FROM agent_demo.members WHERE member_id = %s FOR UPDATE", (self.member,),
                    ).fetchone()
                    head = member[0] if member is not None else None
                else:
                    head = self.repository.lock_member(connection)[0] if write else None
                yield connection, head
        except RepositoryError as error:
            raise AdmissionError(error.status, str(error), delivery_uncertain=error.delivery_uncertain) from None
        except Error:
            raise AdmissionError(503, "PostgreSQL could not confirm turn admission.",
                                 delivery_uncertain=True) from None

    @staticmethod
    def _coordinates(request_id, through_turn):
        if (not isinstance(request_id, str) or not EVENT_ID.fullmatch(request_id)
                or type(through_turn) is not int or not 0 <= through_turn < 2**63 - 1):
            raise AdmissionError(400, "Invalid turn request identity or cursor.")

    @classmethod
    def _identity(cls, identity, through_turn=0):
        if (not isinstance(identity, dict) or identity.keys() != {"requestId", "inputHash"}
                or not isinstance(identity["inputHash"], str) or not re.fullmatch(r"[0-9a-f]{64}", identity["inputHash"])):
            raise AdmissionError(400, "Invalid turn request identity or cursor.")
        cls._coordinates(identity["requestId"], through_turn)
        return identity["requestId"], identity["inputHash"]

    def _find(self, connection, request_id):
        with connection.cursor(row_factory=dict_row) as cursor:
            return cursor.execute("""
                SELECT *, deadline > clock_timestamp() AS live FROM agent_demo.turn_attempts
                WHERE member_id = %s AND request_id = %s
            """, (self.member, request_id)).fetchone()

    def _active(self, connection):
        with connection.cursor(row_factory=dict_row) as cursor:
            return cursor.execute("""
                SELECT *, deadline > clock_timestamp() AS live FROM agent_demo.turn_attempts
                WHERE member_id = %s AND status IN ('ready', 'running')
            """, (self.member,)).fetchone()

    @staticmethod
    def _check(row, input_hash, through_turn=None):
        if row["input_hash"] != input_hash or (through_turn is not None and row["through_turn"] != through_turn):
            raise AdmissionError(409, "Turn request identity does not match.")

    def _discard_checkpoint(self, connection, request_id, *, other=False):
        relation = "<>" if other else "="
        connection.execute(f"""
            DELETE FROM agent_demo.turn_tool_checkpoints WHERE member_id = %s AND request_id {relation} %s
        """, (self.member, request_id))
        connection.execute(f"""
            UPDATE agent_demo.turn_attempts SET tool_checkpoint_digest = NULL, tool_checkpoint_revision = NULL
            WHERE member_id = %s AND request_id {relation} %s
                AND (tool_checkpoint_digest IS NOT NULL OR tool_checkpoint_revision IS NOT NULL)
        """, (self.member, request_id))

    def _retire(self, connection, row, *, retain_read=False):
        status = "interrupted" if row["has_effects"] else "released"
        if not retain_read or row["has_effects"]:
            self._discard_checkpoint(connection, row["request_id"])
        connection.execute("""
            UPDATE agent_demo.turn_attempts SET status = %s, owner_token = NULL, deadline = NULL
            WHERE member_id = %s AND request_id = %s
        """, (status, self.member, row["request_id"]))
        return {**row, "status": status}

    @staticmethod
    def _terminal(row):
        if row["status"] == "completed":
            return row["receipt"]
        status = "stopped" if row["status"] == "stopped" else "interrupted"
        return {"status": status, "turnNumber": row["through_turn"] + 1, "hasEffects": row["has_effects"]}

    def claim(self, identity, through_turn, *, if_unseen=False):
        request_id, input_hash = self._identity(identity, through_turn)
        with self._transaction() as (connection, head):
            row = self._find(connection, request_id)
            if row is not None:
                self._check(row, input_hash, through_turn)
                if if_unseen:
                    raise AdmissionError(503, "Turn outcome is not confirmed.", delivery_uncertain=True)
                if row["status"] in TERMINAL:
                    return self._terminal(row)
            active = self._active(connection)
            if if_unseen and active is not None:
                raise AdmissionError(503, "Turn outcome is not confirmed.", delivery_uncertain=True)
            if active is not None and not active["live"]:
                same_request = active["request_id"] == request_id
                if not same_request or active["tool_checkpoint_revision"] is None:
                    retired = self._retire(connection, active, retain_read=same_request)
                    if same_request and retired["status"] == "interrupted":
                        return self._terminal(retired)
                active = None
            if active is not None:
                if active["request_id"] != request_id:
                    raise _failure(409, "claim", "Another turn attempt is unresolved")
                if active["status"] == "running":
                    raise _failure(409, "claim", "Turn attempt is already running")
            if head != through_turn:
                raise _failure(409, "claim", "Conversation head changed")
            self._discard_checkpoint(connection, request_id, other=True)
            event_id = "attempt:" + sha256(f"{self.member}:{request_id}".encode("ascii")).hexdigest()
            owner = str(uuid4())
            connection.execute("""
                INSERT INTO agent_demo.turn_attempts
                    (member_id, request_id, input_hash, through_turn, event_id, status, owner_token, deadline)
                VALUES (%s, %s, %s, %s, %s, 'ready', %s, clock_timestamp() + %s * interval '1 second')
                ON CONFLICT (member_id, request_id) DO UPDATE SET
                    status = 'ready', owner_token = EXCLUDED.owner_token, deadline = EXCLUDED.deadline
            """, (self.member, request_id, input_hash, through_turn, event_id, owner, self.lease_seconds))
            return {"status": "ready", "ownerToken": owner, "eventId": event_id,
                    "turnNumber": through_turn + 1, **self.schedule}

    def recover(self, identity, through_turn):
        request_id, input_hash = self._identity(identity, through_turn)
        with self._transaction() as (connection, _):
            row = self._find(connection, request_id)
            if row is None:
                raise _failure(409, "recover", "No matching turn attempt to recover")
            self._check(row, input_hash, through_turn)
            if row["status"] not in ACTIVE:
                return self._terminal(row)
            if not row["live"]:
                if row["tool_checkpoint_revision"] is not None:
                    raise AdmissionError(503, "Retry the same request to recover its saved workspace write.",
                                         delivery_uncertain=True)
                return self._terminal(self._retire(connection, row, retain_read=True))
            message = "Turn attempt is already running" if row["status"] == "running" else "Another turn attempt is unresolved"
            raise _failure(409, "recover", message)

    def resume_checkpoint(self, identity, through_turn, format_name):
        request_id, input_hash = self._identity(identity, through_turn)
        if format_name not in (READ_FORMAT, WRITE_FORMAT, CHAIN_FORMAT):
            raise AdmissionError(400, "Invalid native checkpoint format.")
        uncertain = AdmissionError(503, "The native checkpoint is unconfirmed.", delivery_uncertain=True)
        with self._transaction(existing_member=True) as (connection, head):
            row = self._find(connection, request_id) if head is not None else None
            if row is None:
                raise uncertain
            self._check(row, input_hash, through_turn)
            if row["status"] in TERMINAL:
                return self._terminal(row)
            if head != through_turn:
                raise AdmissionError(409, "Conversation head changed.")
            expired = row["status"] in ACTIVE and row["live"] is False and row["owner_token"] is not None
            released = row["status"] == "released" and row["owner_token"] is None and row["deadline"] is None
            active = self._active(connection)
            if not (expired or released) or (active is not None and active["request_id"] != request_id):
                raise uncertain
            revision = row["tool_checkpoint_revision"]
            stored = connection.execute("""
                SELECT request_id, input_hash, through_turn, event_id, format, state
                FROM agent_demo.turn_tool_checkpoints WHERE member_id = %s
            """, (self.member,)).fetchone()
            digest = row["tool_checkpoint_digest"]
            if (stored is None or not isinstance(digest, bytes)
                    or stored[:4] != (request_id, input_hash, through_turn, row["event_id"])
                    or stored[4] not in (READ_FORMAT, WRITE_FORMAT, CHAIN_FORMAT)
                    or not compare_digest(checkpoint_digest(stored[5], stored[4], revision), digest)):
                raise uncertain
            writes = stored[4] == WRITE_FORMAT
            if stored[4] == CHAIN_FORMAT:
                try:
                    state = json.loads(stored[5])
                    original_text = state["pendingUser"]["content"]
                    model = state["runtimeCheckpoint"]["model"]
                    if request_fingerprint(original_text, "nanobot", recovery_fingerprint_mode("live", "chain")) != input_hash:
                        raise uncertain
                    state = decode_checkpoint_state(stored[5], event_id=row["event_id"], original_text=original_text,
                                                    model=model, format_name=CHAIN_FORMAT)
                    writes = state["runtimeCheckpoint"]["iteration"] == 1
                except (ReadBoundaryError, KeyError, TypeError, ValueError, RecursionError):
                    raise uncertain from None
                if writes and released:
                    raise uncertain
            if row["has_effects"] != writes or (revision is not None) != writes or (writes and revision < 1):
                raise uncertain
            if writes:
                current_revision, = connection.execute(
                    "SELECT workspace_revision FROM agent_demo.members WHERE member_id = %s", (self.member,),
                ).fetchone()
                if current_revision < revision:
                    raise uncertain
            if stored[4] != format_name:
                raise AdmissionError(409, "Native checkpoint format does not match.")
            owner = str(uuid4())
            connection.execute("""
                UPDATE agent_demo.turn_attempts
                SET status = 'ready', owner_token = %s, deadline = clock_timestamp() + %s * interval '1 second'
                WHERE member_id = %s AND request_id = %s
            """, (owner, self.lease_seconds, self.member, request_id))
            return {"status": "ready", "ownerToken": owner, "eventId": row["event_id"],
                    "turnNumber": through_turn + 1, **self.schedule}

    def stop(self, identity, through_turn):
        request_id, input_hash = self._identity(identity, through_turn)
        with self._transaction() as (connection, _):
            row = self._find(connection, request_id)
            if row is not None:
                self._check(row, input_hash, through_turn)
                if row["status"] in TERMINAL:
                    return self._terminal(row)
            if row is None or row["status"] not in ACTIVE:
                raise AdmissionError(503, "The turn Stop outcome is unconfirmed.", delivery_uncertain=True)
            self._discard_checkpoint(connection, request_id)
            connection.execute("""
                UPDATE agent_demo.turn_attempts SET status = 'stopped', owner_token = NULL, deadline = NULL
                WHERE member_id = %s AND request_id = %s
            """, (self.member, request_id))
            return self._terminal({**row, "status": "stopped"})

    def settle(self, identity, through_turn):
        request_id, input_hash = self._identity(identity, through_turn)
        with self._transaction(existing_member=True) as (connection, head):
            row = self._find(connection, request_id) if head is not None else None
            if row is None:
                raise AdmissionError(503, "The turn outcome is unconfirmed.", delivery_uncertain=True)
            self._check(row, input_hash, through_turn)
            phase = row["status"]
            if phase in TERMINAL:
                return self._terminal(row)
            if head != through_turn:
                raise AdmissionError(409, "Conversation head changed.")
            active = self._active(connection)
            expired = phase in ACTIVE and row["live"] is False and row["owner_token"] is not None
            released = phase == "released" and row["owner_token"] is None and row["deadline"] is None
            if (not (expired or released)
                    or (active is not None and active["request_id"] != request_id)
                    or row["tool_checkpoint_digest"] is not None or row["tool_checkpoint_revision"] is not None
                    or connection.execute(
                        "SELECT 1 FROM agent_demo.turn_tool_checkpoints WHERE member_id = %s AND request_id = %s",
                        (self.member, request_id),
                    ).fetchone() is not None):
                raise AdmissionError(503, "The turn outcome is unconfirmed.", delivery_uncertain=True)
            connection.execute("""
                UPDATE agent_demo.turn_attempts SET status = 'interrupted', owner_token = NULL, deadline = NULL
                WHERE member_id = %s AND request_id = %s
            """, (self.member, request_id))
            return self._terminal({**row, "status": "interrupted"})

    def receipt(self, request_id, through_turn, *, include_admission=False):
        self._coordinates(request_id, through_turn)
        with self._transaction(write=False) as (connection, _):
            if include_admission:
                # Share the member row lock with other readers and serialize
                # against admission writers without creating a missing member.
                member = connection.execute(
                    "SELECT head FROM agent_demo.members WHERE member_id = %s FOR SHARE", (self.member,),
                ).fetchone()
            row = self._find(connection, request_id)
            if row is not None and row["through_turn"] != through_turn:
                raise AdmissionError(409, "Turn request identity does not match.")
            if row is not None and row["status"] in TERMINAL:
                receipt = self._terminal(row)
                if include_admission and row["status"] == "completed" and (
                    not isinstance(receipt, dict)
                    or receipt.keys() - {"workspaceRevision"} != {"status", "eventId", "turnNumber", "cached"}
                    or receipt["status"] != "completed" or receipt["eventId"] != row["event_id"]
                    or type(receipt["cached"]) is not bool
                    or ("workspaceRevision" in receipt and (type(receipt["workspaceRevision"]) is not int
                                                          or receipt["workspaceRevision"] < 0))
                ):
                    raise AdmissionError(503, "The turn outcome is unconfirmed.", delivery_uncertain=True)
                return receipt
            if include_admission:
                if row is not None and (row["status"] in ACTIVE or row["status"] == "released"):
                    return {"status": "recorded", "turnNumber": through_turn + 1}
                if row is None:
                    head = member[0] if member is not None else 0
                    if head != through_turn:
                        raise AdmissionError(409, "Conversation head changed.")
                    if self._active(connection) is None:
                        # A missing member cannot be locked. Detect any initial
                        # admission committed between the lookup statements.
                        if member is not None or connection.execute(
                            "SELECT 1 FROM agent_demo.members WHERE member_id = %s", (self.member,),
                        ).fetchone() is None:
                            return {"status": "unseen", "turnNumber": through_turn + 1}
            raise AdmissionError(503, "The turn outcome is unconfirmed.", delivery_uncertain=True)

    @staticmethod
    def _require_owner(row, owner, statuses):
        if row is None or row["owner_token"] != owner or not row["live"] or row["status"] not in statuses:
            raise AdmissionError(409, "The turn no longer has its execution grant.", reason="lease-ended")

    def _renew(self, identity, owner, statuses, timeout=None):
        request_id, input_hash = self._identity(identity)
        with self._transaction(timeout=timeout) as (connection, _):
            row = self._find(connection, request_id)
            self._require_owner(row, owner, statuses)
            self._check(row, input_hash)
            connection.execute("""
                UPDATE agent_demo.turn_attempts
                SET status = 'running', deadline = clock_timestamp() + %s * interval '1 second'
                WHERE member_id = %s AND request_id = %s
            """, (self.lease_seconds, self.member, request_id))
        return self.schedule["renewAfterMs"] / 1000

    def start(self, identity, owner):
        return self._renew(identity, owner, ACTIVE)

    def renew(self, identity, owner, *, timeout):
        return self._renew(identity, owner, {"running"}, timeout)

    def release(self, identity, owner):
        request_id, input_hash = self._identity(identity)
        with self._transaction() as (connection, _):
            row = self._find(connection, request_id)
            self._require_owner(row, owner, ACTIVE)
            self._check(row, input_hash)
            if row["has_effects"]:
                raise _failure(409, "release", "Turn attempt cannot be safely released")
            self._retire(connection, row)

    def complete(self, identity, owner, through_turn, event, checkpoint, workspace_revision=None):
        request_id, input_hash = self._identity(identity, through_turn)
        if (workspace_revision is not None and
                (type(workspace_revision) is not int or not 0 <= workspace_revision < 2**63)):
            raise AdmissionError(400, "Invalid workspace revision receipt.")
        try:
            encoded = json.dumps([event, checkpoint, workspace_revision], sort_keys=True,
                                 ensure_ascii=True, allow_nan=False, separators=(",", ":")).encode("ascii")
        except (TypeError, ValueError, RecursionError):
            raise AdmissionError(400, "Invalid admitted turn event.") from None
        digest = sha256(encoded).hexdigest()
        with self._transaction() as (connection, _):
            row = self._find(connection, request_id)
            if row is not None:
                self._check(row, input_hash, through_turn)
                if row["status"] == "completed":
                    if row["completion_hash"] != digest:
                        raise AdmissionError(409, "The completed turn differs from this request.")
                    return self._terminal(row)
            self._require_owner(row, owner, {"running"})
            if (not isinstance(event, dict) or event.get("eventId") != row["event_id"]
                    or type(event.get("turnNumber")) is not int or event["turnNumber"] != through_turn + 1
                    or not isinstance(event.get("payload"), dict) or event["payload"].get("requestId") != request_id):
                raise AdmissionError(409, "Turn event does not match its admission.")
            saved_revision = row["tool_checkpoint_revision"]
            if saved_revision is not None and (not row["has_effects"] or row["tool_checkpoint_digest"] is None
                                               or workspace_revision != saved_revision):
                raise AdmissionError(409, "The saved workspace write receipt does not match this turn.")
            _, appended = self.repository.append_in_transaction(connection, event, checkpoint)
            receipt = {"status": "completed", "eventId": row["event_id"],
                       "turnNumber": through_turn + 1, "cached": appended["cached"]}
            if workspace_revision is not None:
                receipt["workspaceRevision"] = workspace_revision
            self._discard_checkpoint(connection, request_id)
            connection.execute("""
                UPDATE agent_demo.turn_attempts SET status = 'completed', owner_token = NULL, deadline = NULL,
                    completion_hash = %s, receipt = %s
                WHERE member_id = %s AND request_id = %s
            """, (digest, Jsonb(receipt), self.member, request_id))
            return receipt

    def _managed(self, owner, write, *, workspace=False, deleting=False):
        with self._transaction() as (connection, _):
            row = self._active(connection)
            try:
                self._require_owner(row, owner, {"running"})
            except AdmissionError:
                if workspace:
                    raise AdmissionError(412, "This turn no longer authorizes the managed workspace edit.") from None
                raise
            if (row["tool_checkpoint_digest"] is not None or row["tool_checkpoint_revision"] is not None
                    or connection.execute(
                "SELECT 1 FROM agent_demo.turn_tool_checkpoints WHERE member_id = %s",
                (self.member,),
            ).fetchone() is not None):
                raise AdmissionError(409, "Another managed effect cannot follow a saved tool checkpoint.")
            result = write(connection)
            if not deleting or result["removed"]:
                connection.execute("""
                    UPDATE agent_demo.turn_attempts SET has_effects = true
                    WHERE member_id = %s AND request_id = %s
                """, (self.member, row["request_id"]))
            return result

    def replace_workspace(self, owner, snapshot):
        return self._managed(owner, lambda conn: self.repository.replace_workspace_in_transaction(conn, snapshot),
                             workspace=True)

    def write_memory(self, owner, method, *, fields, query):
        return self._managed(owner, lambda conn: self.repository.write_memory_in_transaction(conn, method, fields, query),
                             deleting=method == "DELETE")

"""PostgreSQL persistence for the demo host, independent of Actionbase services."""

from contextlib import contextmanager
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
import re

from repository import HISTORY_LIMIT, HISTORY_ROW_BUDGET, RepositoryError, history_page_end
from runtime_workspace import decode_workspace


MAX_BIGINT = 2**63 - 1
EVENT_ID = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
REQUEST_ID = re.compile(r"[0-9a-f]{32}")
MEMORY_RUNTIME = re.compile(r"[a-z][a-z0-9_-]{0,31}")
MEMORY_TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}"
                              r"(?:\.[0-9]{1,9})?(?:[Zz]|[+-][0-9]{2}:[0-9]{2})")
SCHEMA = (
    "CREATE SCHEMA IF NOT EXISTS agent_demo",
    """
    CREATE TABLE IF NOT EXISTS agent_demo.members (
        member_id bigint PRIMARY KEY CHECK (member_id > 0),
        head bigint NOT NULL DEFAULT 0 CHECK (head >= 0),
        workspace_revision bigint NOT NULL DEFAULT 0 CHECK (workspace_revision >= 0),
        workspace_files text NOT NULL DEFAULT '{}'
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS agent_demo.turns (
        member_id bigint NOT NULL REFERENCES agent_demo.members,
        turn bigint NOT NULL CHECK (turn > 0),
        event_id text NOT NULL,
        request_id text,
        payload text NOT NULL,
        digest bytea NOT NULL,
        PRIMARY KEY (member_id, turn),
        UNIQUE (member_id, event_id),
        UNIQUE (member_id, request_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS agent_demo.memories (
        member_id bigint NOT NULL REFERENCES agent_demo.members,
        runtime text NOT NULL,
        key bytea NOT NULL,
        content text NOT NULL,
        category text NOT NULL,
        created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        PRIMARY KEY (member_id, runtime, key)
    )
    """,
)
MEMORY_COLUMNS = "key, content, category, created_at, updated_at"


def checked_int(value, minimum, maximum, label):
    if type(value) is not int or not minimum <= value <= maximum:
        raise RepositoryError(400, f"Invalid {label}.")
    return value


def json_text(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False)


def memory_text(text, limit, label):
    try:
        valid = isinstance(text, str) and len(text.encode("utf-8")) <= limit
    except UnicodeError:
        valid = False
    if not valid:
        raise RepositoryError(400, f"Invalid {label}.")
    return text


def memory_key(value):
    key = memory_text(value, 256, "memory key")
    if not key or key.startswith("p|"):
        raise RepositoryError(400, "Invalid memory key.")
    return key.encode("utf-8")


def memory_scope(query, allowed):
    runtime = query.get("runtime")
    if set(query) - allowed or not isinstance(runtime, str) or not MEMORY_RUNTIME.fullmatch(runtime):
        raise RepositoryError(400, "Invalid memory scope.")
    return runtime


def instant(value):
    if value is None:
        return None
    if not isinstance(value, str) or not MEMORY_TIMESTAMP.fullmatch(value):
        raise RepositoryError(400, "Invalid memory timestamp.")
    try:
        return datetime.fromisoformat(value.upper())
    except ValueError:
        raise RepositoryError(400, "Invalid memory timestamp.") from None


def memory_entry(row):
    key, content, category, created, updated = row
    return {"key": bytes(key).decode("utf-8"), "content": json.loads(content), "category": json.loads(category),
            "createdAt": created.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
            "updatedAt": updated.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")}


class PostgresRepository:
    backend = "postgres"
    checkpoints = None
    admission = None

    def __init__(self, dsn, member_id, *, checkpoints_runtime=None, admission=False, mixed_native=False,
                 recover_nanobot_read=False, recover_nanobot_write=False, recover_nanobot_chain=False,
                 inflight_secrets=()):
        if mixed_native and (not admission or checkpoints_runtime is not None):
            raise RepositoryError(400, "Mixed native checkpoints require admission and their own restore mode.")
        recovery_modes = (recover_nanobot_read, recover_nanobot_write, recover_nanobot_chain)
        if sum(map(bool, recovery_modes)) > 1:
            raise RepositoryError(400, "Choose one Nanobot recovery mode.")
        recover_tool = any(recovery_modes)
        if recover_tool and (not admission or mixed_native or checkpoints_runtime != "nanobot"):
            raise RepositoryError(400, "Native tool recovery requires Nanobot checkpoint admission.")
        self.member_id = checked_int(member_id, 1, MAX_BIGINT, "member ID")
        if not dsn:
            raise RepositoryError(400, "Set ACTIONBASE_DEMO_POSTGRES_DSN for PostgreSQL.")
        try:
            import psycopg
        except ImportError:
            raise RepositoryError(503, "Install the optional psycopg dependency for PostgreSQL.") from None
        self.driver = psycopg
        self.dsn = dsn
        self.checkpoints = None
        self.mixed_checkpoints = None
        self.inflight_checkpoint = None
        self.admission = None
        if mixed_native:
            from postgres_checkpoints import PostgresMixedCheckpoints

            self.mixed_checkpoints = PostgresMixedCheckpoints(self)
        if checkpoints_runtime is not None:
            from postgres_checkpoints import postgres_checkpoints

            self.checkpoints = postgres_checkpoints(self, checkpoints_runtime)
        if admission:
            from postgres_admission import PostgresAdmission

            self.admission = PostgresAdmission(self)
        if recover_tool:
            from postgres_inflight import PostgresInflightCheckpoint

            try:
                password = psycopg.conninfo.conninfo_to_dict(dsn).get("password")
            except psycopg.Error:
                raise RepositoryError(400, "Configure a valid PostgreSQL DSN.") from None
            passwords = tuple(value for value in (password, os.getenv("PGPASSWORD")) if value)
            self.inflight_checkpoint = PostgresInflightCheckpoint(
                self.admission, recover_write=recover_nanobot_write, recover_chain=recover_nanobot_chain,
                reject_secrets=(*inflight_secrets, *passwords),
            )
        self.initialize()

    @contextmanager
    def connection(self, *, write=False):
        started = False
        try:
            with self.driver.connect(
                self.dsn, connect_timeout=5,
                options="-c statement_timeout=5000 -c lock_timeout=3000",
            ) as connection:
                started = True
                yield connection
        except (self.driver.errors.QueryCanceled, self.driver.errors.LockNotAvailable):
            raise RepositoryError(503, "PostgreSQL storage is busy. Retry the request.") from None
        except self.driver.OperationalError:
            raise RepositoryError(503, "PostgreSQL storage is temporarily unavailable.",
                                  delivery_uncertain=write and started) from None
        except self.driver.Error:
            raise RepositoryError(503, "PostgreSQL could not complete the storage operation.",
                                  delivery_uncertain=write and started) from None

    def initialize(self):
        with self.connection() as connection:
            # Serialize idempotent DDL when independent demo hosts start together.
            connection.execute("SELECT pg_advisory_xact_lock(193816, 1)")
            for statement in SCHEMA:
                connection.execute(statement)
            if self.checkpoints is not None or self.mixed_checkpoints is not None:
                from postgres_checkpoints import initialize_checkpoints

                initialize_checkpoints(connection)
            if self.admission is not None:
                from postgres_admission import initialize_admission

                initialize_admission(connection)

    def lock_member(self, connection):
        connection.execute(
            "INSERT INTO agent_demo.members (member_id) VALUES (%s) ON CONFLICT DO NOTHING",
            (self.member_id,),
        )
        return connection.execute(
            "SELECT head, workspace_revision FROM agent_demo.members WHERE member_id = %s FOR UPDATE",
            (self.member_id,),
        ).fetchone()

    def head(self):
        with self.connection() as connection:
            row = connection.execute("SELECT head FROM agent_demo.members WHERE member_id = %s",
                                     (self.member_id,)).fetchone()
        return row[0] if row else 0

    def read_window(self, through_turn, limit, *, trace_turn=None):
        checked_int(through_turn, 1, MAX_BIGINT, "throughTurn")
        checked_int(limit, 1, 100, "limit")
        start = max(1, through_turn - limit + 1)
        with self.connection() as connection:
            rows = connection.execute(
                "SELECT turn, event_id, payload FROM agent_demo.turns "
                "WHERE member_id = %s AND turn BETWEEN %s AND %s ORDER BY turn",
                (self.member_id, start, through_turn),
            ).fetchall()
        if len(rows) != through_turn - start + 1:
            raise RepositoryError(503, "Recent turns are temporarily unavailable.")
        return 200, {"turns": [{"turn": turn, "eventId": event_id, "payload": json.loads(payload)}
                               for turn, event_id, payload in rows]}

    def read_history(self, through_turn, before_turn=None):
        end = history_page_end(through_turn, before_turn)
        if through_turn > self.head():
            raise RepositoryError(503, "Conversation history is temporarily unavailable.")
        if end == 0:
            return {"throughTurn": through_turn, "beforeTurn": None, "turns": []}
        try:
            _, window = self.read_window(end, HISTORY_LIMIT)
            remaining = HISTORY_ROW_BUDGET
            kept = []
            for row in reversed(window["turns"]):
                encoded = json.dumps(row, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
                size = len(encoded) + 1
                if size > remaining:
                    if not kept:
                        raise RepositoryError(413, "A conversation turn exceeds the history page limit.")
                    break
                kept.append(row)
                remaining -= size
        except (ValueError, RecursionError):
            raise RepositoryError(503, "Conversation history is temporarily unavailable.") from None
        oldest = kept[-1]["turn"]
        return {"throughTurn": through_turn, "beforeTurn": oldest if oldest > 1 else None, "turns": kept[::-1]}

    def append(self, event, checkpoint=None):
        if self.admission is not None:
            raise RepositoryError(403, "Turn admission is required.")
        with self.connection(write=True) as connection:
            return self.append_in_transaction(connection, event, checkpoint)

    def append_in_transaction(self, connection, event, checkpoint=None):
        if not isinstance(event, dict) or set(event) != {"eventId", "turnNumber", "payload"}:
            raise RepositoryError(400, "Invalid turn.")
        event_id, turn, payload = event["eventId"], event["turnNumber"], event["payload"]
        checked_int(turn, 1, MAX_BIGINT, "turn number")
        if not isinstance(event_id, str) or not EVENT_ID.fullmatch(event_id) or not isinstance(payload, dict):
            raise RepositoryError(400, "Invalid turn.")
        request_id = payload.get("requestId")
        if "requestId" in payload and (not isinstance(request_id, str) or not REQUEST_ID.fullmatch(request_id)):
            raise RepositoryError(400, "Invalid request ID.")
        try:
            encoded = json_text(payload)
            digest = sha256(json_text(event).encode("ascii")).digest()
        except (TypeError, ValueError, RecursionError):
            raise RepositoryError(400, "Invalid turn payload.") from None
        if len(encoded) > 1024 * 1024:
            raise RepositoryError(400, "Turn payload exceeds the size limit.")
        prepared = None
        if checkpoint is not None:
            if self.checkpoints is None and self.mixed_checkpoints is None:
                raise RepositoryError(400, "PostgreSQL native checkpoints are disabled.")
            from postgres_checkpoints import encode_checkpoint

            prepared = encode_checkpoint(event, checkpoint)
            digest = sha256(b"completed-native\x00" + digest + prepared[-1]).digest()

        head, _ = self.lock_member(connection)
        previous = connection.execute(
            "SELECT event_id, digest FROM agent_demo.turns "
            "WHERE member_id = %s AND (event_id = %s OR request_id = %s)",
            (self.member_id, event_id, request_id),
        ).fetchall()
        if previous:
            if len(previous) != 1 or bytes(previous[0][1]) != digest:
                raise RepositoryError(409, "Turn replay conflicts with a stored request.")
        else:
            if turn != head + 1:
                raise RepositoryError(409, "Conversation changed. Reload and try again.")
            connection.execute(
                "INSERT INTO agent_demo.turns (member_id, turn, event_id, request_id, payload, digest) "
                "VALUES (%s, %s, %s, %s, %s, %s)",
                (self.member_id, turn, event_id, request_id, encoded, digest),
            )
            connection.execute("UPDATE agent_demo.members SET head = %s WHERE member_id = %s",
                               (turn, self.member_id))
            if prepared is not None:
                from postgres_checkpoints import insert_checkpoint

                insert_checkpoint(connection, self.member_id, event_id, turn, prepared)
        return 202, {"eventId": event_id, "cached": False}

    def read_workspace(self):
        with self.connection() as connection:
            return self.read_workspace_in_transaction(connection)

    def read_workspace_in_transaction(self, connection):
        row = connection.execute(
            "SELECT workspace_revision, workspace_files FROM agent_demo.members WHERE member_id = %s",
            (self.member_id,),
        ).fetchone()
        if row is None:
            return {"revision": 0, "files": {}}
        return {"revision": row[0], "files": json.loads(row[1])}

    def replace_workspace(self, snapshot):
        with self.connection(write=True) as connection:
            return self.replace_workspace_in_transaction(connection, snapshot)

    def replace_workspace_in_transaction(self, connection, snapshot):
        try:
            revision, files = decode_workspace(snapshot)
            encoded = json_text(files)
        except (ValueError, UnicodeError) as error:
            raise RepositoryError(400, str(error)) from None
        _, current = self.lock_member(connection)
        if revision != current:
            raise RepositoryError(409, "Workspace changed. Reload and try again.")
        if revision == MAX_BIGINT:
            raise RepositoryError(409, "Workspace revision limit reached.")
        connection.execute(
            "UPDATE agent_demo.members SET workspace_revision = %s, workspace_files = %s WHERE member_id = %s",
            (revision + 1, encoded, self.member_id),
        )
        return {"revision": revision + 1, "files": dict(files)}

    def recall_memory(self, query):
        if isinstance(query, dict) and "key" in query:
            runtime = memory_scope(query, {"runtime", "key"})
            key = memory_key(query["key"])
            with self.connection() as connection:
                row = connection.execute(
                    f"SELECT {MEMORY_COLUMNS} FROM agent_demo.memories "
                    "WHERE member_id = %s AND runtime = %s AND key = %s",
                    (self.member_id, runtime, key),
                ).fetchone()
            return {"memories": [memory_entry(row)] if row is not None else []}
        runtime = memory_scope(query, {"runtime", "query", "limit", "since", "until"})
        try:
            requested = query.get("limit", 5)
            limit = int(requested) if (type(requested) is int or isinstance(requested, str)
                                       and re.fullmatch(r"[+-]?[0-9]+", requested)) else None
        except ValueError:
            limit = None
        checked_int(limit, 0, 100, "memory limit")
        needle = memory_text(query.get("query", ""), 1024, "memory query").strip().lower()
        since, until = instant(query.get("since")), instant(query.get("until"))
        if since is not None and until is not None and since >= until:
            raise RepositoryError(400, "Since must be before until.")
        if limit == 0:
            return {"memories": []}
        with self.connection() as connection:
            rows = connection.execute(
                f"SELECT {MEMORY_COLUMNS} FROM agent_demo.memories "
                "WHERE member_id = %s AND runtime = %s LIMIT 1025",
                (self.member_id, runtime),
            ).fetchall()
        if len(rows) > 1024:
            raise RepositoryError(503, "Memory recall exceeds the scan limit.")
        rows.sort(key=lambda row: bytes(row[0]).decode("utf-8").encode("utf-16-be"))
        rows.sort(key=lambda row: row[4], reverse=True)
        matches = []
        for row in rows:
            if (since is not None and row[3] < since) or (until is not None and row[3] > until):
                continue
            entry = memory_entry(row)
            if needle in ("", "*") or any(needle in entry[field].lower() for field in ("key", "content", "category")):
                matches.append(entry)
                if len(matches) == limit:
                    break
        return {"memories": matches}

    def store_memory(self, fields, query):
        with self.connection(write=True) as connection:
            return self.write_memory_in_transaction(connection, "POST", fields, query)

    def forget_memory(self, query):
        with self.connection(write=True) as connection:
            return self.write_memory_in_transaction(connection, "DELETE", None, query)

    def write_memory_in_transaction(self, connection, method, fields, query):
        if method == "DELETE":
            return self.delete_memory(connection, query)
        if method != "POST":
            raise RepositoryError(400, "Invalid memory write method.")
        runtime = memory_scope(query, {"runtime"})
        if not isinstance(fields, dict) or set(fields) - {"key", "content", "category"}:
            raise RepositoryError(400, "Invalid memory fields.")
        key = memory_key(fields.get("key"))
        content = json_text(memory_text(fields.get("content"), 16 * 1024, "memory content"))
        category = json_text(memory_text(fields.get("category", "core"), 256, "memory category"))
        self.lock_member(connection)
        row = connection.execute(
            f"INSERT INTO agent_demo.memories (member_id, runtime, key, content, category) "
            "VALUES (%s, %s, %s, %s, %s) "
            "ON CONFLICT (member_id, runtime, key) DO UPDATE "
            "SET content = EXCLUDED.content, category = EXCLUDED.category, "
            "updated_at = GREATEST(clock_timestamp(), agent_demo.memories.updated_at + interval '1 microsecond') "
            f"RETURNING {MEMORY_COLUMNS}",
            (self.member_id, runtime, key, content, category),
        ).fetchone()
        return memory_entry(row)

    def delete_memory(self, connection, query):
        runtime = memory_scope(query, {"runtime", "key"})
        key = memory_key(query.get("key"))
        self.lock_member(connection)
        removed = connection.execute(
            "DELETE FROM agent_demo.memories WHERE member_id = %s AND runtime = %s AND key = %s RETURNING 1",
            (self.member_id, runtime, key),
        ).fetchone()
        return {"removed": removed is not None}

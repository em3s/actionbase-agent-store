"""Run nanobot 0.5.0's session owner with a per-turn in-memory SQLite store."""

from contextlib import closing, contextmanager
import sqlite3
from threading import RLock
from uuid import uuid4

from nanobot.session import sqlite_archive
from nanobot.session.manager import SessionManager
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


@contextmanager
def memory_sessions(workspace):
    store = MemorySessionStore(workspace)
    # The keeper holds the database for the native owner and its worker threads.
    with closing(store._open_connection()) as keeper:
        for migration in _SCHEMA_MIGRATIONS:
            migration(keeper)
        yield MemorySessionManager(workspace, store)

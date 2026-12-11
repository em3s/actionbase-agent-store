"""Adapt the pinned Hermes MemoryStore's file boundary to a workspace snapshot."""

from contextlib import nullcontext
from pathlib import Path

from tools.memory_tool import MemoryStore
from tools.memory_tool_store import ENTRY_DELIMITER, _BACKUP_FAILED


class WorkspaceMemoryStore(MemoryStore):
    """Keep Hermes parsing, mutation, safety gates, and prompt formatting intact."""

    def __init__(self, documents, **options):
        super().__init__(**options)
        self.documents = dict(documents)
        self.changed = {}

    def _file_lock(self, path: Path):
        # One subprocess owns the snapshot. The server enforces revision CAS.
        return nullcontext()

    def _read_raw_checked(self, path: Path):
        text = self.documents.get(path.name, "").removeprefix("\ufeff")
        return text.replace("\r\n", "\n").replace("\r", "\n"), True

    def _read_file(self, path: Path):
        return self._parse_entries(self._read_raw_checked(path)[0])

    def _write_file(self, path: Path, entries):
        raw = ENTRY_DELIMITER.join(entries)
        if raw != self.documents.get(path.name, ""):
            self.documents[path.name] = raw
            self.changed[path.name] = raw

    def _drift_backup(self, target, raw):
        # Refuse a destructive rewrite when Hermes requires a local backup.
        return "Actionbase memory snapshot" + _BACKUP_FAILED

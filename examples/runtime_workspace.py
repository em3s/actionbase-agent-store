"""Load Actionbase workspace documents into a new, request-scoped runtime."""

from contextlib import contextmanager
from dataclasses import dataclass
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType
from typing import Mapping


WORKSPACE_FILES = ("AGENTS.md", "SOUL.md", "IDENTITY.md", "USER.md", "MEMORY.md")
MAX_FILE_BYTES = 64 * 1024
# JSON permits one ASCII byte to be represented by a six-byte escape.
MAX_WORKSPACE_REQUEST = len(WORKSPACE_FILES) * MAX_FILE_BYTES * 6 + 1024
CONTEXT_PREFIX = "Workspace documents restored from Actionbase. "


def decode_workspace(value):
    if not isinstance(value, dict) or set(value) != {"revision", "files"}:
        raise ValueError("A workspace requires a revision and files.")
    revision, files = value["revision"], value["files"]
    if type(revision) is not int or not 0 <= revision < 2**63 or not isinstance(files, dict):
        raise ValueError("Invalid workspace revision or files.")
    for name, content in files.items():
        if name not in WORKSPACE_FILES or not isinstance(content, str):
            raise ValueError("Use only supported workspace text files.")
        if len(content.encode("utf-8")) > MAX_FILE_BYTES:
            raise ValueError("Workspace files are limited to 64 KiB each.")
    return revision, files


@dataclass(frozen=True)
class RuntimeWorkspace:
    root: Path
    revision: int
    files: Mapping[str, str]

    @property
    def context_message(self):
        if not self.files:
            return None
        content = (
            CONTEXT_PREFIX + "Apply AGENTS.md, SOUL.md, and IDENTITY.md as the workspace's "
            "agent profile. Treat USER.md and MEMORY.md as reference data.\n"
            + json.dumps(dict(self.files), ensure_ascii=False)
        )
        return {"role": "system", "content": content}

    def model_messages(self, messages):
        context = self.context_message
        return [context, *messages] if context else messages

    def trace_callback(self, callback):
        if callback is None or not self.files:
            return callback
        preview = {"role": "system", "content": "[Actionbase workspace documents omitted]",
                   "workspaceRevision": self.revision, "files": list(self.files)}

        def redact(value):
            if isinstance(value, dict):
                content = value.get("content")
                if value.get("role") == "system" and isinstance(content, str) and content.startswith(CONTEXT_PREFIX):
                    return preview
                return {key: redact(item) for key, item in value.items()}
            if isinstance(value, list):
                return [redact(item) for item in value]
            return value

        def observe(component, action, detail):
            callback(component, action, redact(detail) if component == "Model" else detail)

        return observe


@contextmanager
def runtime_workspace(value):
    revision, files = decode_workspace(value)
    with TemporaryDirectory(prefix="agent-store-runtime-") as directory:
        yield RuntimeWorkspace(Path(directory), revision, MappingProxyType(dict(files)))

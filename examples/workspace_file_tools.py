"""Run nanobot's managed Markdown file tools against a member's Actionbase workspace."""

import asyncio
from contextlib import contextmanager
from io import BytesIO
from pathlib import Path
from urllib.error import HTTPError

from nanobot.agent.tools.apply_patch import ApplyPatchTool
from nanobot.agent.tools.base import ToolResult
from nanobot.agent.tools.file_state import FileStates
from nanobot.agent.tools.filesystem import ReadFileTool, WriteFileTool
from nanobot.agent.tools.registry import is_tool_error_result
from nanobot.execution.files import FileSnapshot

from runtime_workspace import decode_workspace


PATH_KEYS = {
    "AGENTS.md": "AGENTS.md",
    "SOUL.md": "SOUL.md",
    "IDENTITY.md": "IDENTITY.md",
    "USER.md": "USER.md",
    "memory/MEMORY.md": "MEMORY.md",
}
WRITE_KEYS = {"USER.md", "MEMORY.md"}
CAS_ATTEMPTS = 3


class WorkspaceWriteError(RuntimeError):
    """A managed file change was not confirmed by Actionbase."""


class _ReadTarget:
    def __init__(self, path, content):
        self.path = path
        self.data = content.encode("utf-8")
        self.size = len(self.data)

    @contextmanager
    def open(self):
        with BytesIO(self.data) as stream:
            yield stream, self.size

    def open_size(self, _stream):
        return self.size


class _StagedTarget:
    def __init__(self, path, key, files):
        self.path = path
        self.key = key
        self.files = files

    def exists(self):
        return self.key in self.files

    def read_bytes(self):
        return self.files[self.key].encode("utf-8")

    def write(self, content, *, create_parents=False):
        # The stock patch tool stages all edits here. Only the outer CAS
        # commits them, so its local-file rollback branch is never needed.
        self.files[self.key] = content

    def snapshot(self, max_bytes):
        if not self.exists():
            return FileSnapshot(exists=False, text="")
        content = self.read_bytes()
        text = content.decode("utf-8") if len(content) <= max_bytes and b"\x00" not in content else None
        return FileSnapshot(exists=True, text=text)


class _WorkspaceView:
    def __init__(self, root, files):
        self.display_workspace = root
        self.files = files
        self.targets = {}

    def target(self, path):
        candidate = Path(path)
        if candidate.is_absolute():
            try:
                candidate = candidate.relative_to(self.display_workspace)
            except ValueError:
                raise PermissionError("Path is outside the Actionbase workspace.") from None
        name = candidate.as_posix()
        if name not in PATH_KEYS:
            raise PermissionError("Path is outside the managed Actionbase workspace files.")
        return self.display_workspace / candidate, PATH_KEYS[name]

    def read_file(self, path):
        target, key = self.target(path)
        if key not in self.files:
            raise FileNotFoundError(path)
        return _ReadTarget(target, self.files[key])

    def edit_target(self, path):
        target, key = self.target(path)
        if key not in WRITE_KEYS:
            raise PermissionError("This Actionbase workspace file is read-only.")
        if key not in self.targets:
            self.targets[key] = _StagedTarget(target, key, self.files)
        return self.targets[key]


class _ReadFile(ReadFileTool):
    def __init__(self, owner):
        super().__init__(file_states=owner.states)
        self.owner = owner

    async def execute(self, **arguments):
        self._files = _WorkspaceView(self.owner.root, self.owner.files)
        return await super().execute(**arguments)


class _ManagedWrite:
    def __init__(self, owner):
        super().__init__(file_states=owner.states)
        self.owner = owner
        self._files = _WorkspaceView(owner.root, owner.files.copy())

    async def execute(self, **arguments):
        async with self.owner.lock:
            before = self.owner.files
            self._files = _WorkspaceView(self.owner.root, before.copy())
            try:
                result = await super().execute(**arguments)
                if is_tool_error_result(result):
                    self.owner.failure = "Nanobot's workspace edit did not succeed."
                    return result
                changed = {key: text for key, text in self._files.files.items() if before.get(key) != text}
                if not changed:
                    return result
                await asyncio.to_thread(self.owner.commit, before, changed)
            except WorkspaceWriteError as error:
                self.owner.failure = str(error)
                return ToolResult.error(f"Error: {error}")
            self.owner.failure = None
            return result


class _ApplyPatch(_ManagedWrite, ApplyPatchTool):
    pass


class _WriteFile(_ManagedWrite, WriteFileTool):
    pass


def _snapshot(value):
    try:
        revision, files = decode_workspace(value)
    except (UnicodeError, ValueError) as error:
        raise WorkspaceWriteError("Actionbase returned an invalid workspace revision or file.") from error
    return revision, dict(files)


def managed_replacement(arguments):
    """Validate the exact portable arguments shared by staging and checkpoint storage."""
    if (not isinstance(arguments, dict) or arguments.keys() != {"path", "content"}
            or not isinstance(arguments["path"], str) or PATH_KEYS.get(arguments["path"]) not in WRITE_KEYS
            or not isinstance(arguments["content"], str)):
        raise WorkspaceWriteError("The managed replacement requires a managed file path and text.")
    _snapshot({"revision": 0, "files": {PATH_KEYS[arguments["path"]]: arguments["content"]}})
    return arguments


def managed_write_result(arguments):
    return f"Successfully wrote {len(arguments['content'])} characters to {arguments['path']}"


class StagedWorkspaceWrite(WriteFileTool):
    """Run the stock writer against RAM until the checkpoint authority commits the replacement."""

    def __init__(self, snapshot, *, root):
        super().__init__(file_states=FileStates())
        self.revision, self._base_files = _snapshot(snapshot)
        self._files = _WorkspaceView(Path(root), self._base_files.copy())
        self._staged = None
        self._lock = asyncio.Lock()

    async def execute(self, **arguments):
        async with self._lock:
            if self._staged is not None:
                return ToolResult.error("Only one managed replacement is allowed.")
            try:
                change = managed_replacement(arguments)
                expected = self._expected_files(change)
                _snapshot({"revision": self.revision, "files": expected})
                result = await super().execute(**change)
            except WorkspaceWriteError:
                return ToolResult.error("The managed replacement was invalid.")
            if is_tool_error_result(result) or self._files.files != expected:
                return ToolResult.error("Nanobot could not stage the managed replacement.")
            self._staged = change.copy()
            return managed_write_result(change)

    def _expected_files(self, change):
        return self._base_files | {PATH_KEYS[change["path"]]: change["content"]}

    def expected_revision(self, change):
        if self._staged != change or self._files.files != self._expected_files(change):
            raise WorkspaceWriteError("The workspace replacement does not match the staged tool result.")
        return self.revision


class WorkspaceFileTools:
    """Provide the stock tool shapes and read receipts with Actionbase as the file store."""

    def __init__(self, snapshot, read_workspace, replace_workspace, *, root):
        self.revision, self.files = _snapshot(snapshot)
        self.root = Path(root)
        self.read_workspace = read_workspace
        self.replace_workspace = replace_workspace
        self.states = FileStates()
        self.lock = asyncio.Lock()
        self.receipt = None
        self.failure = None
        self.tools = (_ReadFile(self), _ApplyPatch(self), _WriteFile(self))

    def commit(self, before, changed):
        for _ in range(CAS_ATTEMPTS):
            candidate = {"revision": self.revision, "files": self.files | changed}
            try:
                decode_workspace(candidate)
            except (UnicodeError, ValueError) as error:
                raise WorkspaceWriteError("The proposed workspace file is invalid or too large.") from error
            try:
                response = self.replace_workspace(candidate)
            except Exception as error:
                status = getattr(error, "status", getattr(error, "code", None))
                if isinstance(error, HTTPError):
                    error.close()
                if status != 409:
                    raise WorkspaceWriteError("Actionbase did not confirm the workspace edit.") from error
                try:
                    self.revision, self.files = _snapshot(self.read_workspace())
                except Exception as read_error:
                    raise WorkspaceWriteError("Actionbase could not reload the workspace after a conflict.") from read_error
                if all(self.files.get(key) == text for key, text in changed.items()):
                    break
                if any(self.files.get(key) != before.get(key) for key in changed):
                    raise WorkspaceWriteError("The edited workspace file changed. Read it again before retrying.") from None
                continue
            revision, files = _snapshot(response)
            if revision != candidate["revision"] + 1 or files != candidate["files"]:
                raise WorkspaceWriteError("Actionbase returned an invalid workspace edit acknowledgment.")
            self.revision, self.files = revision, files
            break
        else:
            raise WorkspaceWriteError("Actionbase workspace kept changing. Read it again before retrying.")
        self.receipt = {
            "revision": self.revision,
            "files": sorted(path for path, key in PATH_KEYS.items() if key in changed),
        }

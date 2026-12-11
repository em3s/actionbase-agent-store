#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0"]
# ///
"""Exercise native nanobot managed-file tools over an Actionbase CAS fixture."""

import asyncio
from copy import deepcopy
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from nanobot.agent.tools.registry import is_tool_error_result

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))

from workspace_file_tools import WorkspaceFileTools


class Conflict(RuntimeError):
    status = 409


class CasFixture:
    def __init__(self):
        self.snapshot = {"revision": 0, "files": {"USER.md": "# User\n", "SOUL.md": "# Fixed profile\n"}}
        self.before_write = None
        self.writes = 0

    def read(self):
        return deepcopy(self.snapshot)

    def replace(self, candidate):
        if self.before_write:
            method, self.before_write = self.before_write, None
            method(candidate)
        if candidate["revision"] != self.snapshot["revision"]:
            raise Conflict()
        self.snapshot = deepcopy(candidate)
        self.snapshot["revision"] += 1
        self.writes += 1
        return self.read()

    def concurrent_update(self, **files):
        self.snapshot["revision"] += 1
        self.snapshot["files"].update(files)


async def run(root):
    fixture = CasFixture()
    files = WorkspaceFileTools(fixture.read(), fixture.read, fixture.replace, root=root)
    tools = {tool.name: tool for tool in files.tools}
    read, patch, write = (tools[name] for name in ("read_file", "apply_patch", "write_file"))
    assert "1| # User" in await read.execute(path="USER.md")
    foreign = root.parent / "unmanaged.md"
    for path in ("../USER.md", "memory/../USER.md", "MEMORY.md", str(foreign)):
        assert is_tool_error_result(await read.execute(path=path))
    assert is_tool_error_result(await write.execute(path="SOUL.md", content="foreign change"))

    add = {"path": "USER.md", "action": "add", "new_text": "- 별명: 보라별"}
    dry = await patch.execute(edits=[add], dry_run=True)
    assert dry.startswith("Patch dry-run succeeded") and fixture.writes == 0
    protect = {"path": "SOUL.md", "action": "add", "new_text": "- Forbidden"}
    assert is_tool_error_result(await patch.execute(edits=[add, protect]))
    assert fixture.writes == 0

    fixture.before_write = lambda _: fixture.concurrent_update(**{"AGENTS.md": "# Concurrent edit"})
    result = await patch.execute(edits=[add])
    assert str(result) == "Patch applied:\n- update USER.md (+1/-0)"
    assert files.failure is None
    assert files.receipt == {"revision": 2, "files": ["USER.md"]}
    assert fixture.read()["files"]["AGENTS.md"] == "# Concurrent edit"
    assert "보라별" in await read.execute(path=str(root / "USER.md"))
    assert fixture.writes == 1

    fixture.before_write = lambda _: fixture.concurrent_update(**{"USER.md": "# A newer profile"})
    failed = await patch.execute(edits=[add])
    assert is_tool_error_result(failed) and files.failure
    assert fixture.read()["files"]["USER.md"] == "# A newer profile"
    assert fixture.writes == 1

    def outage(_):
        raise OSError("fixture network outage")

    fixture.before_write = outage
    assert is_tool_error_result(await write.execute(path="memory/MEMORY.md", content="# Project"))
    assert "MEMORY.md" not in fixture.read()["files"] and files.failure
    assert is_tool_error_result(await write.execute(path="memory/MEMORY.md", content="a" * 65_537))
    assert fixture.writes == 1

    # A concurrent writer already saved the exact proposed content.
    fixture.before_write = lambda candidate: fixture.concurrent_update(**candidate["files"])
    assert not is_tool_error_result(await write.execute(path="memory/MEMORY.md", content="# Project"))
    assert fixture.writes == 1 and files.failure is None
    assert files.receipt == {"revision": 4, "files": ["memory/MEMORY.md"]}
    assert fixture.read()["files"]["MEMORY.md"] == "# Project"
    assert "1| # Project" in await read.execute(path="memory/MEMORY.md")
    assert not any(root.iterdir())


if __name__ == "__main__":
    with TemporaryDirectory(prefix="nanobot-native-files-contract-") as scratch:
        asyncio.run(run(Path(scratch)))
    print("Native nanobot file tools passed Actionbase CAS, failure, scope, and no-local-state checks.")

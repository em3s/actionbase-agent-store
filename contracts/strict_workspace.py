#!/usr/bin/env python3
"""Exercise kernel deny controls with disposable app state and code."""

import json
import socket
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory


PROJECT = Path(__file__).resolve().parents[1]
CHILD = r"""
import errno
import json
import os
import socket
from pathlib import Path
import sys

code, state = map(Path, sys.argv[1:])
scratch = Path(os.environ["TMPDIR"])
denied = []

def must_deny(label, operation):
    try:
        operation()
    except PermissionError as error:
        assert error.errno in (errno.EACCES, errno.EPERM)
        denied.append(label)
    else:
        raise AssertionError(f"Kernel allowed {label}")

assert (code / "asset").read_text() == "installed"
must_deny("read prior state", lambda: (state / "previous").read_text())
must_deny("read symlink to prior state", lambda: (code / "state-alias").read_text())
must_deny("overwrite prior state", lambda: (state / "previous").write_text("changed"))
must_deny("create persistent state", lambda: (state / "new").write_text("changed"))
must_deny("overwrite installed asset", lambda: (code / "asset").write_text("changed"))
with socket.socket(socket.AF_UNIX) as service:
    must_deny("connect to host service socket", lambda: service.connect(str(code / "service")))
for name in ("AGENTS.md", "SOUL.md", "IDENTITY.md", "USER.md", "MEMORY.md", ".workspace",
             ".workspace-migration.lock", "workspace-id", "sessions.sqlite3", "sessions.sqlite3-shm",
             "sessions.sqlite3-wal", "sessions.sqlite3-journal"):
    must_deny(name, lambda: (scratch / name).write_text("changed"))
(scratch / "os-scratch").write_text("temporary")
assert (scratch / "os-scratch").read_text() == "temporary"
print(json.dumps(denied))
"""


def main():
    with TemporaryDirectory(prefix="agent-store-strict-contract-", dir="/private/tmp") as name:
        root = Path(name).resolve()
        code = root / "installed"
        state = root / "prior-app-state"
        code.mkdir()
        state.mkdir()
        (code / "probe.py").write_text(CHILD)
        (code / "asset").write_text("installed")
        (state / "previous").write_text("canary")
        (code / "state-alias").symlink_to(state / "previous")
        python = Path(sys.executable)
        roots = {code, Path(sys.base_prefix), python.resolve().parents[1]}
        command = [sys.executable, str(PROJECT / "examples/strict_workspace.py")]
        for read_root in sorted(roots):
            command.extend(["--read-root", str(read_root)])
        command.extend(["--", str(python), str(code / "probe.py"), str(code), str(state)])
        with socket.socket(socket.AF_UNIX) as service:
            service.bind(str(code / "service"))
            service.listen()
            result = subprocess.run(command, check=True, capture_output=True, text=True, timeout=30)
        assert len(json.loads(result.stdout)) == 18
        assert (state / "previous").read_text() == "canary"
        assert not (state / "new").exists()
        assert (code / "asset").read_text() == "installed"
    print("macOS Seatbelt denied prior-state and install mutations, symlink reads, host service sockets, and scratch profile and session writes.")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Run the demo in a fresh macOS Seatbelt filesystem profile."""

import argparse
import json
import os
import re
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory


SANDBOX = "/usr/bin/sandbox-exec"
SYSTEM_READ = (
    "/System", "/bin", "/sbin", "/usr/bin", "/usr/lib", "/usr/libexec",
    "/usr/share", "/dev", "/private/etc", "/private/var/db/dyld",
    "/private/var/db/timezone",
)
DEVICE_WRITE = ("/dev/null", "/dev/tty", "/dev/dtracehelper")
NATIVE_STATE_FILES = (
    "AGENTS.md", "SOUL.md", "IDENTITY.md", "USER.md", "MEMORY.md",
    ".workspace", ".workspace-migration.lock", "workspace-id",
    "sessions.sqlite3", "sessions.sqlite3-shm", "sessions.sqlite3-wal",
    "sessions.sqlite3-journal",
)


def match(operation, path):
    return f"({operation} {json.dumps(str(path))})"


def filesystem_profile(scratch, read_roots):
    """Limit file contents and file mutation using kernel-resolved paths."""
    reads = [match("literal", "/")]
    reads.extend(match("subpath", path) for path in (*SYSTEM_READ, scratch, *read_roots))
    writes = [match("subpath", scratch)]
    writes.extend(match("literal", path) for path in DEVICE_WRITE)
    state_names = "|".join(re.escape(name) for name in NATIVE_STATE_FILES)
    state_paths = f"^{re.escape(str(scratch))}/(.*/)?({state_names})(/|$)"
    # JSON quoting as an SBPL string, with the resulting regex limiting the
    # name denial to ephemeral state rather than immutable package resources.
    named_state = f"(regex {json.dumps(state_paths)})"
    return "\n".join((
        "(version 1)",
        "(allow default)",
        f"(deny file-read-data (require-not (require-any {' '.join(reads)})))",
        f"(deny file-write* (require-not (require-any {' '.join(writes)})))",
        f"(deny file-read-data file-write* {named_state})",
        # Let the system resolver serve TLS hostnames but do not expose local
        # service sockets such as the Docker daemon to the confined process.
        '(deny network-outbound (require-all (remote unix-socket) '
        '(require-not (remote unix-socket (path-literal "/private/var/run/mDNSResponder")))))',
    ))


def launch(command, roots):
    if sys.platform != "darwin" or not Path(SANDBOX).is_file():
        raise RuntimeError("Strict filesystem mode requires macOS Seatbelt.")
    if os.environ.get("ACTIONBASE_AGENT_STORE_TRACE_FILE"):
        raise ValueError("Strict mode requires in-memory demo traces.")
    home = Path.home().resolve()
    broad_roots = {home, *home.parents, Path.cwd().resolve()}
    read_roots = tuple(root.resolve(strict=True) for root in roots)
    if any(not root.is_dir() or root in broad_roots for root in read_roots):
        raise ValueError("Specify dedicated installation or code directories as read roots.")
    # Create the outer scratch under the OS temp directory independently of the
    # inherited HOME/TMPDIR. Child processes receive only request-local paths.
    with TemporaryDirectory(prefix="agent-store-strict-", dir="/private/tmp") as directory:
        scratch = Path(directory)
        env = {key: value for key, value in os.environ.items()
               if key not in ("PYTHONHOME", "PYTHONPATH", "PYTHONPYCACHEPREFIX")}
        env.update({
            "HOME": directory,
            "TMPDIR": directory,
            "XDG_CACHE_HOME": str(scratch / "cache"),
            "XDG_CONFIG_HOME": str(scratch / "config"),
            "XDG_DATA_HOME": str(scratch / "data"),
            "PYTHONDONTWRITEBYTECODE": "1",
        })
        profile = filesystem_profile(scratch, read_roots)
        return subprocess.run([SANDBOX, "-p", profile, *command], cwd=scratch, env=env).returncode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--read-root", action="append", type=Path, default=[])
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command or not Path(command[0]).is_absolute():
        parser.error("Supply an absolute executable path after --.")
    try:
        return launch(command, args.read_root)
    except (OSError, RuntimeError, ValueError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    sys.exit(main())

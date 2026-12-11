#!/usr/bin/env python3
"""Check durable, isolated Actionbase workspace storage over HTTP."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import sys
from threading import Barrier
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from immutable_edge import Contract, expect


FILES = {
    "AGENTS.md": "# Agents\nRead before starting.\n",
    "IDENTITY.md": "# Identity\nName: Demo assistant\n",
    "MEMORY.md": "서울 — café — 🌱\r\nTwo spaces  \n",
    "SOUL.md": "# Soul\nMake things clear.\n",
    "USER.md": "",
}
MEMBER_TWO_FILES = {"USER.md": "A separate member.\n", "MEMORY.md": "Separate memory.\n"}
FINAL_FILES = {**FILES, "SOUL.md": "", "MEMORY.md": "이전 내용 그대로 — 🐚\r\n"}
del FINAL_FILES["IDENTITY.md"]


def snapshot(revision, files):
    return {"revision": revision, "files": files}


class WorkspaceStorageContract(Contract):
    def path(self, member):
        return f"/agent-store/v1/workspaces/{member}"

    def get(self, member, expected):
        expect(self.request("GET", self.path(member)), expected, f"member {member} workspace")

    def put(self, member, revision, files, status=200):
        return self.request("PUT", self.path(member), expected_status=status, body=snapshot(revision, files))

    def race(self, member):
        start = Barrier(2, timeout=5)

        def replace(note):
            files = {**FILES, "MEMORY.md": note}
            request = Request(
                self.base_url + self.path(member),
                data=json.dumps(snapshot(1, files)).encode(),
                headers={"Content-Type": "application/json"},
                method="PUT",
            )
            start.wait()
            try:
                with urlopen(request, timeout=15) as response:
                    return response.status, json.load(response), files
            except HTTPError as error:
                with error:
                    return error.code, None, files

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(replace, ("One writer.\n", "Other writer.\n")))
        expect(sorted(code for code, _, _ in results), [200, 409], "same-revision concurrent writes")
        _, saved, files = next(result for result in results if result[0] == 200)
        expect(saved, snapshot(2, files), "winning workspace")
        self.get(member, saved)

    def seed(self, member):
        self.get(member, snapshot(0, {}))
        self.get(member + 1, snapshot(0, {}))
        expect(self.put(member, 0, FILES), snapshot(1, FILES), "initial five-file workspace")
        self.get(member, snapshot(1, FILES))
        expect(self.put(member + 1, 0, MEMBER_TWO_FILES), snapshot(1, MEMBER_TWO_FILES), "second member workspace")

        invalid = [
            snapshot(True, {}),
            snapshot(-1, {}),
            snapshot(1.0, {}),
            snapshot("1", {}),
            snapshot(1, []),
            snapshot(1, {"MEMORY.md": None}),
            snapshot(1, {"MEMORY.md": "ok", "../MEMORY.md": "invalid"}),
            snapshot(1, {"MEMORY.md": "é" * 32_769}),
            {**snapshot(1, {}), "metadata": {}},
            {"files": {}},
        ]
        for body in invalid:
            self.request("PUT", self.path(member), expected_status=400, body=body)
        self.get(member, snapshot(1, FILES))
        self.race(member)
        self.put(member, 1, {}, status=409)
        expect(self.put(member, 2, FINAL_FILES), snapshot(3, FINAL_FILES), "replace with blank and omitted files")

    def verify(self, member):
        self.get(member, snapshot(3, FINAL_FILES))
        self.get(member + 1, snapshot(1, MEMBER_TWO_FILES))
        self.get(member + 2, snapshot(0, {}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "verify"))
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--member", type=int, help="Initial fixture member ID, required for verify")
    args = parser.parse_args()
    if args.command == "verify" and args.member is None:
        parser.error("verify requires --member")
    member = args.member if args.member is not None else (uuid4().int & ((1 << 48) - 1)) * 4 + 1
    if not 0 < member < (1 << 63) - 2:
        parser.error("--member must leave space for two adjacent positive member IDs")
    contract = WorkspaceStorageContract(args.base_url, "", None)
    try:
        if args.command == "check":
            contract.seed(member)
        contract.verify(member)
    except (AssertionError, KeyError, TypeError, ValueError, OSError) as error:
        print(f"Workspace contract failed for member {member}: {error}", file=sys.stderr)
        return 1
    print(member)
    return 0


if __name__ == "__main__":
    sys.exit(main())

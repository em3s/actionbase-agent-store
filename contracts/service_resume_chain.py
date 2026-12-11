#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Prove one sequential managed read and write across either native crash boundary."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from hashlib import sha256
import json
import os
from pathlib import Path
from secrets import token_hex
import signal
from tempfile import TemporaryDirectory

from nanobot_inflight_browser import observe_checkpoint
from owner_agents import completion, eventually, model_fixture, tool_call, unused_actionbase
from service_reconcile import LEASE_ENV
from service_resume_checkpoint import FINAL, PEER, PRIMARY, PROMPT, ResumeCheckpoint


FORMAT = "nanobot-0.5.0-read-write-checkpoint-v1"
READ_ID = "fixture_chain_read"
WRITE_ID = "fixture_chain_write"
READ = {"path": "USER.md"}
WRITE_PATH = "memory/MEMORY.md"
CASES = ("live", "after-read", "after-write")


class ResumeChain(ResumeCheckpoint):
    def __init__(self, args, backend, logs, shared, scenario):
        super().__init__(args, backend, logs, "chain", shared)
        self.scenario = scenario
        self.write_arguments = {"path": WRITE_PATH, "content": self.write_value}
        self.read_pair = None
        self.write_pair = None
        self.issued = []

    def respond(self, request):
        rows = request["messages"]
        users = [row["content"] for row in rows if row["role"] == "user"]
        calls = [call for row in rows if row["role"] == "assistant" for call in row.get("tool_calls") or ()]
        results = [row for row in rows if row["role"] == "tool"]
        offered = [tool["function"]["name"] for tool in request.get("tools") or ()]
        assert users.count(PROMPT) == 1
        assert len(calls) == len(results) <= 2
        if not results:
            assert users == [PROMPT] and offered == ["read_file"] and not self.issued
            self.issued.append(READ_ID)
            return tool_call(READ_ID, "read_file", READ)

        first_call, first_result = calls[0], results[0]
        assert first_call["id"] == first_result["tool_call_id"] == READ_ID
        assert first_call["function"]["name"] == "read_file"
        assert json.loads(first_call["function"]["arguments"]) == READ
        assert self.original_value in first_result["content"] and self.replacement not in first_result["content"]
        if self.read_pair is None:
            self.read_pair = (first_call, first_result)
        assert (first_call, first_result) == self.read_pair

        if len(results) == 1:
            assert offered == ["write_file"] and self.issued == [READ_ID]
            if self.scenario == "after-read" and not self.entered.is_set():
                return self.hold_provider()
            self.issued.append(WRITE_ID)
            return tool_call(WRITE_ID, "write_file", self.write_arguments)

        second_call, second_result = calls[1], results[1]
        assert second_call["id"] == second_result["tool_call_id"] == WRITE_ID
        assert second_call["function"]["name"] == "write_file"
        assert json.loads(second_call["function"]["arguments"]) == self.write_arguments
        assert second_result["content"] == f"Successfully wrote {len(self.write_value)} characters to {WRITE_PATH}"
        assert not offered and self.issued == [READ_ID, WRITE_ID]
        if self.write_pair is None:
            self.write_pair = (second_call, second_result)
        assert (second_call, second_result) == self.write_pair
        if self.scenario == "after-write" and not self.entered.is_set():
            return self.hold_provider()
        return completion(FINAL)

    def hold_provider(self):
        self.entered.set()
        assert self.release_result.wait(25)
        return None

    def finish(self, body, initial=None):
        result = None

        def accepted():
            nonlocal result
            status, candidate = self.resume(body) if initial is None else initial
            if status == 503:
                status, candidate = self.invoke("GET", PRIMARY, self.receipt(body))
            assert status in (200, 503), (status, candidate)
            if status == 200:
                result = candidate
            return result is not None

        eventually("exact chain accepted", accepted)
        assert result["status"] == "accepted" and result["requestId"] == body["requestId"]
        assert result["runtime"] == "nanobot" and result["turn"] == 1
        assert result["messages"] == [{"role": "user", "content": PROMPT}, {"role": "assistant", "content": FINAL}]
        assert self.resume(body) == (200, result)
        return result

    def check_saves(self, observed, body, stages):
        saves = observed(body["requestId"], "tool-checkpoint-save")
        assert len(saves) == stages, (len(saves), stages)
        for index, (request, _reply) in enumerate(saves):
            assert request["format"] == FORMAT
            assert request["state"]["runtimeCheckpoint"]["iteration"] == index
            assert ("workspaceRevision" in request) == (index == 1)

    def run(self):
        repo = self.repository(self.members[PRIMARY])
        body = self.body(token_hex(16), PROMPT)
        assert repo.replace_workspace({"revision": 0, "files": self.files}) == {"revision": 1, "files": self.files}
        expected = {"revision": 2, "files": self.files | {"MEMORY.md": self.write_value}}
        if PEER in self.members:
            other = self.repository(self.members[PEER])
            peer = {"revision": 1, "files": {"USER.md": "Unrelated chain scope."}}
            assert other.replace_workspace(peer | {"revision": 0}) == peer
        observer = observe_checkpoint(self.args.actionbase_url) if self.backend == "actionbase" else nullcontext((None, None))
        with (unused_actionbase() as (poisoned, unexpected), observer as (proxy, observed),
              model_fixture(self.respond) as (provider, requests)):
            origin = proxy or poisoned
            if self.scenario == "live":
                with self.service(self.members, origin, provider, "live"):
                    result = self.finish(body, self.execute_body(PRIMARY, body))
            else:
                after_write = self.scenario == "after-write"
                with ThreadPoolExecutor(max_workers=1) as pool:
                    with self.killable(origin, provider) as process:
                        pending = pool.submit(self.execute_body, PRIMARY, body)
                        try:
                            assert self.entered.wait(15), "The actual model did not reach the crash gate."
                            assert repo.head() == 0 and self.resume(body) == self.unknown(body)
                            assert self.admission_receipt(PRIMARY, body["requestId"], 1) == (
                                503, {"status": "recorded", "requestId": body["requestId"], "turn": 1},
                            )
                            assert repo.read_workspace() == (expected if after_write else {"revision": 1, "files": self.files})
                            if PEER in self.members:
                                assert self.resume(body, credential=PEER)[0] == 401
                                assert self.resume(body, name=PEER) == self.unknown(body)
                            if observed:
                                self.check_saves(observed, body, 2 if after_write else 1)
                            else:
                                row = self.sql_boundary(repo, body["requestId"])
                                assert row[0] == "running" and row[1] == row[3] and row[4] == FORMAT
                                revision = expected["revision"] if after_write else 0
                                bound_state = f"{FORMAT}:{revision}:".encode("ascii") + row[5]
                                assert sha256(bound_state).digest() == row[2]
                                assert json.loads(row[5])["runtimeCheckpoint"]["iteration"] == int(after_write)
                            os.killpg(process.pid, signal.SIGKILL)
                            assert process.wait(timeout=10) == -signal.SIGKILL
                        finally:
                            self.release_result.set()
                        try:
                            pending.result(timeout=10)
                        except ConnectionError:
                            pass
                        else:
                            raise AssertionError("The killed worker returned a result.")
                if not after_write:
                    changed_files = self.files | {"USER.md": self.replacement}
                    assert repo.replace_workspace({"revision": 1, "files": changed_files}) == {
                        "revision": 2, "files": changed_files,
                    }
                    expected = {"revision": 3, "files": changed_files | {"MEMORY.md": self.write_value}}
                with self.service(self.members, origin, provider, "resume"):
                    result = self.finish(body)

            with self.service(self.members, origin, provider, "receipt"):
                assert self.admission_receipt(PRIMARY, body["requestId"], 1) == (200, result)
                assert self.resume(body) == (200, result)
            assert self.issued == [READ_ID, WRITE_ID]
            assert len(requests) == (3 if self.scenario == "live" else 4)
            assert repo.head() == 1 and repo.read_workspace() == expected
            if PEER in self.members:
                assert other.head() == 0 and other.read_workspace() == peer
            if observed:
                self.check_saves(observed, body, 2)
                assert observed(body["requestId"], "claim")[0][1]["eventId"] == result["eventId"]
            else:
                row = self.sql_boundary(repo, body["requestId"])
                assert row[0:2] == ("completed", result["eventId"]) and row[2:] == (None, None, None, None)
            assert not unexpected
        print(f"{self.backend}/{self.case}/{self.scenario}: exact native read then one write and one accepted turn.")
        return result["messages"], self.read_pair, self.write_pair


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="both")
    parser.add_argument("--layout", choices=("standalone", "shared", "both"), default="both")
    parser.add_argument("--scenario", choices=(*CASES, "all"), default="all")
    parser.add_argument("--actionbase-url", default=os.getenv("ACTIONBASE_AGENT_STORE_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--port", type=int, default=29726)
    args = parser.parse_args()
    if not 4 <= int(os.getenv(LEASE_ENV, "0")) <= 8:
        parser.error(f"Run the disposable authority and contract with {LEASE_ENV} between 4 and 8.")
    backends = ("actionbase", "postgres") if args.backend == "both" else (args.backend,)
    layouts = ("standalone", "shared") if args.layout == "both" else (args.layout,)
    scenarios = CASES if args.scenario == "all" else (args.scenario,)
    with TemporaryDirectory(prefix="service-checkpoint-chain-") as directory:
        expected = None
        for backend in backends:
            for layout in layouts:
                for scenario in scenarios:
                    logs = Path(directory) / f"{backend}-{layout}-{scenario}"
                    logs.mkdir()
                    result = ResumeChain(args, backend, logs, layout == "shared", scenario).run()
                    if expected is None:
                        expected = result
                    assert result == expected, "Crash recovery changed the native pair or visible messages."


if __name__ == "__main__":
    main()

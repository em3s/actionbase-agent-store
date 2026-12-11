#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Resume an exact expired native read or write checkpoint through the scoped service."""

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
from threading import Event
from time import monotonic, sleep

from nanobot_inflight_browser import observe_checkpoint
from owner_agents import NAMES, call, completion, eventually, model_fixture, route, tool_call, unused_actionbase
from service_reconcile import LEASE_ENV, ReconcileContract
from turn_admission import TurnAdmission, request_fingerprint

PRIMARY, PEER = NAMES
PROMPT = "Use the scoped managed file tool and continue only from its exact result."
FINAL = "The original result was restored."
TOOL_ID = "fixture_resume_exact_tool"


class ResumeCheckpoint(ReconcileContract):
    def __init__(self, args, backend, logs, mode, shared):
        super().__init__(args, backend, logs)
        self.mode = mode
        self.case = "shared" if shared else "standalone"
        if not shared:
            del self.members[PEER]
        self.entered, self.release_result = Event(), Event()
        self.original_pair = None
        self.restores = 0
        self.original_value = "Synthetic original 한글 🧪.\n"
        self.replacement = "Synthetic edited source after process loss."
        self.write_value = "Synthetic authorized full-file replacement 새 메모.\n"
        self.tool = f"{mode}_file"
        self.arguments = {"path": "USER.md"} if mode == "read" else {
            "path": "memory/MEMORY.md", "content": self.write_value,
        }
        self.files = {"USER.md": self.original_value, "SOUL.md": "Retain this other file."}

    def settings(self, *args):
        command, env = super().settings(*args)
        return [*command, "--service-recover-nanobot", f"{PRIMARY}={self.mode}"], env

    def respond(self, request):
        rows = request["messages"]
        users = [row["content"] for row in rows if row["role"] == "user"]
        calls = [call for row in rows if row["role"] == "assistant" for call in row.get("tool_calls") or ()]
        tools = [row for row in rows if row["role"] == "tool"]
        assert users.count(PROMPT) == 1
        if not tools:
            assert not self.entered.is_set() and not calls
            assert users == [PROMPT]
            return tool_call(TOOL_ID, self.tool, self.arguments)
        assert len(calls) == len(tools) == 1
        assert calls[0]["id"] == tools[0]["tool_call_id"] == TOOL_ID
        assert calls[0]["function"]["name"] == self.tool
        assert json.loads(calls[0]["function"]["arguments"]) == self.arguments
        if self.tool == "read_file":
            assert self.original_value in tools[0]["content"] and self.replacement not in tools[0]["content"]
        else:
            assert tools[0]["content"] == f"Successfully wrote {len(self.write_value)} characters to memory/MEMORY.md"
        if self.original_pair is None:
            assert users == [PROMPT]
            self.original_pair = (calls[0], tools[0])
            self.entered.set()
            assert self.release_result.wait(25)
            return None
        assert (calls[0], tools[0]) == self.original_pair
        assert users[-1].startswith("Continue the interrupted request from the saved")
        assert not request.get("tools")
        self.restores += 1
        return completion(FINAL)

    def resume(self, body, name=PRIMARY, credential=None):
        return self.invoke("POST", name, "resume-checkpoint", body=body, credential=credential)

    def sql_boundary(self, repo, request_id):
        with repo.connection() as connection:
            return connection.execute(
                """SELECT a.status, a.event_id, a.tool_checkpoint_digest, c.event_id, c.format, c.state
                   FROM agent_demo.turn_attempts a
                   LEFT JOIN agent_demo.turn_tool_checkpoints c
                     ON c.member_id=a.member_id AND c.request_id=a.request_id
                   WHERE a.member_id=%s AND a.request_id=%s""",
                (repo.member_id, request_id),
            ).fetchone()

    def run(self):
        repo = self.repository(self.members[PRIMARY])
        assert repo.replace_workspace({"revision": 0, "files": self.files}) == {"revision": 1, "files": self.files}
        body = self.body(token_hex(16), PROMPT)
        earlier = self.body(token_hex(16), "Recorded before any native tool boundary.")
        admission = (TurnAdmission.from_environment(self.args.actionbase_url, repo.member_id)
                     if self.backend == "actionbase" else repo.admission)
        mode = "live:recover-write" if self.mode == "write" else "live"
        earlier_identity = {"requestId": earlier["requestId"],
                            "inputHash": request_fingerprint(earlier["message"], "nanobot", mode)}
        lease = int(os.environ[LEASE_ENV])
        observed_scope = observe_checkpoint(self.args.actionbase_url) if self.backend == "actionbase" else nullcontext((None, None))
        if PEER in self.members:
            peer_repo = self.repository(self.members[PEER])
            peer_state = {"revision": 1, "files": {"USER.md": "Unrelated synthetic scope."}}
            assert peer_repo.replace_workspace(peer_state | {"revision": 0}) == peer_state
        with (unused_actionbase() as (poisoned, unexpected), observed_scope as (proxy, observed),
              model_fixture(self.respond) as (provider, requests)):
            origin = proxy or poisoned
            with ThreadPoolExecutor(max_workers=1) as pool:
                with self.killable(origin, provider) as process:
                    assert self.resume(body) == self.unknown(body)
                    assert self.admission_receipt(PRIMARY, body["requestId"], 1)[1]["status"] == "unseen"
                    grant = admission.claim(earlier_identity, 0)
                    assert grant["leaseDurationMs"] == lease * 1000
                    admission.start(earlier_identity, grant["ownerToken"])
                    sleep(lease + .15)
                    assert self.resume(earlier) == self.unknown(earlier)
                    assert not requests and repo.head() == 0

                    pending = pool.submit(self.execute_body, PRIMARY, body)
                    try:
                        if not self.entered.wait(12):
                            reply_status = pending.result()[0] if pending.done() else None
                            raise AssertionError(
                                f"The native provider never reached the saved boundary "
                                f"(HTTP {reply_status}, {len(requests)} provider requests)."
                            )
                        assert self.resume(body) == self.unknown(body)
                        for mismatch in ({"message": "Wrong message."}, {"throughTurn": 1}):
                            assert self.resume(body | mismatch)[0] in (409, 503)
                        if PEER in self.members:
                            assert self.resume(body, credential=PEER)[0] == 401
                            assert self.resume(body, name=PEER) == self.unknown(body)
                        assert len(requests) == 2 and not pending.done()
                        assert repo.head() == 0
                        if observed:
                            saves = observed(body["requestId"], "tool-checkpoint-save")
                            assert len(saves) == 1, "The actual runtime must save exactly one boundary."
                        else:
                            row = self.sql_boundary(repo, body["requestId"])
                            assert row[0] == "running" and row[1] == row[3]
                            assert self.mode in row[4] and sha256(row[5]).digest() == row[2]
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

            if self.mode == "read":
                expected = {"revision": 2, "files": self.files | {"USER.md": self.replacement}}
                assert repo.replace_workspace(expected | {"revision": 1}) == expected
            else:
                expected = {"revision": 2, "files": self.files | {"MEMORY.md": self.write_value}}
                assert repo.read_workspace() == expected

            correct_mode = self.mode
            self.mode = "write" if correct_mode == "read" else "read"
            try:
                with self.service(self.members, origin, provider, "wrong-mode"):
                    assert self.resume(body)[0] in (409, 503)
                    assert len(requests) == 2
            finally:
                self.mode = correct_mode

            with self.service(self.members, origin, provider, "resume"):
                result = None

                def accepted():
                    nonlocal result
                    status, candidate = self.resume(body)
                    if status == 503:
                        status, candidate = self.invoke("GET", PRIMARY, self.receipt(body))
                    assert status in (200, 503), (status, candidate)
                    if status == 200:
                        result = candidate
                    return result is not None

                eventually("exact saved native checkpoint resumes", accepted)
                assert result["status"] == "accepted" and result["requestId"] == body["requestId"]
                assert result["runtime"] == "nanobot" and result["turn"] == 1
                assert result["messages"] == [{"role":"user", "content": PROMPT}, {"role":"assistant", "content": FINAL}]
                assert self.resume(body) == (200, result)
                assert self.invoke("GET", PRIMARY, self.receipt(body)) == (200, result)
            with self.service(self.members, origin, provider, "receipt"):
                assert self.resume(body) == (200, result)
                assert self.admission_receipt(PRIMARY, body["requestId"], 1) == (200, result)
            assert len(requests) == 3 and self.restores == 1
            assert repo.head() == 1 and repo.read_workspace() == expected
            if PEER in self.members:
                assert peer_repo.head() == 0 and peer_repo.read_workspace() == peer_state
            if observed:
                saves = observed(body["requestId"], "tool-checkpoint-save")
                assert len(saves) == 1
                grant = observed(body["requestId"], "claim")[0][1]
                assert grant["eventId"] == result["eventId"]
            else:
                row = self.sql_boundary(repo, body["requestId"])
                assert row[0:2] == ("completed", result["eventId"]) and row[2:] == (None, None, None, None)
            assert not unexpected
        print(f"{self.backend}/{self.case}/{self.mode}: saved native frame resumed once after worker loss.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="both")
    parser.add_argument("--mode", choices=("read", "write", "both"), default="both")
    parser.add_argument("--layout", choices=("standalone", "shared", "both"), default="both")
    parser.add_argument("--actionbase-url", default=os.getenv("ACTIONBASE_AGENT_STORE_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--port", type=int, default=29726)
    args = parser.parse_args()
    if not 4 <= int(os.getenv(LEASE_ENV, "0")) <= 8:
        parser.error(f"Run the disposable authority and contract with {LEASE_ENV} between 4 and 8.")
    backends = ("actionbase", "postgres") if args.backend == "both" else (args.backend,)
    modes = ("read", "write") if args.mode == "both" else (args.mode,)
    layouts = ("standalone", "shared") if args.layout == "both" else (args.layout,)
    with TemporaryDirectory(prefix="service-checkpoint-resume-") as directory:
        for backend in backends:
            for mode in modes:
                for layout in layouts:
                    logs = Path(directory) / f"{backend}-{mode}-{layout}"
                    logs.mkdir()
                    ResumeCheckpoint(args, backend, logs, mode, layout == "shared").run()


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Stop an admitted native run on either store before its final reply can be accepted."""

import argparse
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from secrets import randbits, token_hex
from tempfile import TemporaryDirectory
from threading import Event
from time import monotonic, sleep

from owner_agents import (
    Contract, CheckpointError, NAMES, call, completion, model_fixture, route, tool_call, unused_actionbase,
)

ALPHA, BETA = NAMES
BEFORE = "Hold an ordinary synthetic response until the stop retires this run."
EFFECT = "Write a synthetic workspace file, then hold the response."
PEER = "Complete a separate synthetic sibling request."
COMPLETE = "Complete a new synthetic request after the stop."
COMMITTED = "Synthetic workspace change saved before Stop."
LATE = "Synthetic workspace change that must be denied after Stop."
PLAIN_REPLY = "A late provider response."
WINNER_REPLY = "The completed result is authoritative."


class StopContract(Contract):
    def __init__(self, args, backend, logs):
        super().__init__(args, backend, logs, [token_hex(16) for _ in range(3)])
        root = randbits(60) + 1
        self.members = {ALPHA: root, BETA: root + 1}
        self.waiting = {BEFORE: Event(), EFFECT: Event()}
        self.release = {BEFORE: Event(), EFFECT: Event()}
        self.denied = Event()

    def respond(self, request):
        messages = request["messages"]
        turn, = (row["content"] for row in messages if row["role"] == "user")
        results = [(row["tool_call_id"], row["content"]) for row in messages if row["role"] == "tool"]
        if turn in (PEER, COMPLETE):
            assert not results
            return completion(WINNER_REPLY)
        if turn == BEFORE:
            assert not results
            self.waiting[turn].set()
            assert self.release[turn].wait(20)
            return completion(PLAIN_REPLY)
        assert turn == EFFECT, turn
        if not results:
            return tool_call("before-stop", "write_file", {"path": "USER.md", "content": COMMITTED})
        result_id, success = results[0]
        action = f"Successfully wrote {len(COMMITTED)} characters to "
        assert result_id == "before-stop" and success.startswith(action)
        assert Path(success.removeprefix(action)).name == "USER.md"
        if len(results) == 1:
            self.waiting[turn].set()
            assert self.release[turn].wait(20)
            return tool_call("after-stop", "write_file", {"path": "USER.md", "content": LATE})
        assert len(results) == 2 and results[-1][0] == "after-stop"
        assert "error" in results[-1][1].lower() and "successfully wrote" not in results[-1][1].lower()
        self.denied.set()
        return completion(PLAIN_REPLY)

    def invoke(self, method, name, action, *, credential=None, body=None):
        return call(self.args.port, method, route(name, action), self.tokens[credential or name], body)

    def execute_body(self, name, body):
        return self.invoke("POST", name, "execute", body=body)

    @staticmethod
    def body(identity, text, through=0):
        return {"requestId": identity, "throughTurn": through, "message": text}

    @staticmethod
    def receipt(body):
        return f"turns/{body['requestId']}?turn={body['throughTurn'] + 1}"

    def accepted(self, name, body):
        status, reply = self.execute_body(name, body)
        deadline = monotonic() + 30
        while status == 503:
            assert monotonic() < deadline
            sleep(.05)
            status, reply = self.invoke("GET", name, self.receipt(body))
        assert status == 200 and reply["status"] == "accepted", (status, reply)
        assert reply["requestId"] == body["requestId"] and reply["turn"] == 1
        assert reply["messages"] == [{"role": "user", "content": body["message"]},
                                     {"role": "assistant", "content": WINNER_REPLY}]
        assert self.invoke("POST", name, "stop", body=body) == (200, reply)
        assert self.invoke("GET", name, self.receipt(body)) == (200, reply)
        return reply

    def assert_no_turn(self, repo):
        assert repo.head() == 0
        if self.backend == "postgres":
            with repo.connection() as connection:
                for table in ("turns", "checkpoints"):
                    values = connection.execute(
                        f"SELECT count(*) FROM agent_demo.{table} WHERE member_id=%s", (repo.member_id,),
                    ).fetchone()
                    assert values == (0,), (table, values)
        else:
            try:
                repo.checkpoints._read_state(1, "none:" + token_hex(16), monotonic() + 5)
            except CheckpointError as error:
                assert error.status == 409, (error.status, error.reason)
            else:
                raise AssertionError("A stopped run published a native checkpoint")

    def stop(self, body, repo, *, has_effects=False, peer=None):
        text = body["message"]
        receipt = self.receipt(body)
        final = {"status": "stopped", "requestId": body["requestId"], "turn": 1,
                 "managedChangesPreserved": has_effects}
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(self.execute_body, ALPHA, body)
            try:
                assert self.waiting[text].wait(12), "The actual native model never reached the hold point"
                assert self.invoke("GET", ALPHA, receipt)[0] == 503
                assert self.invoke("POST", ALPHA, "stop", body=body, credential=BETA)[0] == 401
                assert self.invoke("POST", ALPHA, "stop", body=body, credential="other/alpha")[0] == 401
                for wrong in (body | {"message": "Changed text"}, body | {"throughTurn": 1}):
                    assert self.invoke("POST", ALPHA, "stop", body=wrong)[0] == 409
                assert self.invoke("GET", ALPHA, receipt)[0] == 503
                assert repo.read_workspace() == ({"revision": 1, "files": {"USER.md": COMMITTED}} if has_effects
                                                else {"revision": 0, "files": {}})
                if peer is not None:
                    self.accepted(BETA, peer)
                assert self.invoke("POST", ALPHA, "stop", body=body) == (200, final)
                assert self.invoke("GET", ALPHA, receipt) == (200, final)
                assert not pending.done(), "Final provider response escaped the test gate"
            finally:
                self.release[text].set()
            assert pending.result(timeout=25) == (409, final)
        assert self.invoke("GET", ALPHA, receipt) == (200, final)
        assert self.invoke("POST", ALPHA, "stop", body=body) == (200, final)
        assert self.execute_body(ALPHA, body) == (409, final)
        self.assert_no_turn(repo)
        return final

    def run(self):
        alpha, beta = (self.repository(self.members[name]) for name in (ALPHA, BETA))
        stopped_before = self.body(self.identities[0], BEFORE)
        stopped_effect = self.body(self.identities[1], EFFECT)
        peer = self.body(self.identities[0], PEER)
        complete = self.body(self.identities[2], COMPLETE)
        with unused_actionbase() as (poisoned, unexpected), model_fixture(self.respond) as (provider, requests):
            origin = self.args.actionbase_url if self.backend == "actionbase" else poisoned
            with self.service(self.members, origin, provider, "before-restart"):
                missing = self.body(token_hex(16), BEFORE)
                assert self.invoke("POST", ALPHA, "stop", body=missing)[0] == 503
                self.assert_no_turn(alpha)
                clean = self.stop(stopped_before, alpha, peer=peer)
                effect = self.stop(stopped_effect, alpha, has_effects=True)
                assert self.denied.is_set(), "No native tool rejection was observed after the Stop receipt"
                assert alpha.read_workspace() == {"revision": 1, "files": {"USER.md": COMMITTED}}
                assert beta.read_workspace() == {"revision": 0, "files": {}}
            with self.service(self.members, origin, provider, "after-restart"):
                for body, final in ((stopped_before, clean), (stopped_effect, effect)):
                    assert self.invoke("GET", ALPHA, self.receipt(body)) == (200, final)
                    assert self.invoke("POST", ALPHA, "stop", body=body) == (200, final)
                    assert self.execute_body(ALPHA, body) == (409, final)
                self.assert_no_turn(alpha)
                result = self.accepted(ALPHA, complete)
                assert alpha.checkpoints._read_state(1, result["eventId"], monotonic() + 10)["messages"]
                for body, final in ((stopped_before, clean), (stopped_effect, effect)):
                    assert self.invoke("GET", ALPHA, self.receipt(body)) == (200, final)
                    assert self.execute_body(ALPHA, body) == (409, final)
                assert alpha.head() == beta.head() == 1 and len(requests) == 6
                assert alpha.read_workspace() == {"revision": 1, "files": {"USER.md": COMMITTED}}
            assert not unexpected
        print(f"{self.backend}: exact durable Stop on restart, late reply and write fenced, committed effect preserved, sibling isolated and completion winner exact")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="both")
    parser.add_argument("--actionbase-url", default=os.getenv("ACTIONBASE_AGENT_STORE_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--port", type=int, default=29757)
    args = parser.parse_args()
    backends = ("actionbase", "postgres") if args.backend == "both" else (args.backend,)
    with TemporaryDirectory(prefix="service-stop-contract-") as directory:
        for backend in backends:
            logs = Path(directory) / backend
            logs.mkdir()
            StopContract(args, backend, logs).run()
    print("Service Stop contract passed.")


if __name__ == "__main__":
    main()

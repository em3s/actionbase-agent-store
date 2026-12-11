#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Verify tool-free approved/declined continuation against both durable stores."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
from secrets import randbits, token_hex, token_urlsafe
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from calendar_proposal import Callback, PROPOSAL, TOOL, ProposalContract
from owner_agents import FOREIGN, NAMES, call, completion, model_fixture, route, tool_call, unused_actionbase

DENIED_TOOL = "studio/tool-denied"
SECOND = PROPOSAL | {"title": "A second independent appointment"}
PENDING_SECOND = "Propose a second independent appointment."
OUTCOMES = {NAMES[0]: "succeeded", NAMES[1]: "denied", DENIED_TOOL: "failed"}


def outcome_body(origin, ordinal, approval, outcome):
    request = sha256(f"approval-result-v1:{origin}:{approval}".encode("ascii")).hexdigest()[:32]
    return {"requestId": request, "throughTurn": ordinal, "originRequestId": origin,
            "originTurn": 1, "approvalId": approval, "outcome": outcome}


class ApprovalContract(ProposalContract):
    def __init__(self, args, backend, logs, identities):
        super().__init__(args, backend, logs, identities)
        self.tokens[DENIED_TOOL] = token_urlsafe(40)

    @staticmethod
    def first_prompt(name):
        return f"Synthetic calendar proposal for {name}."

    def command(self, name, action, body=None, token=None):
        method = "POST" if body is not None else "GET"
        return call(self.args.port, method, route(name, action), token or self.tokens[name], body)

    def settle(self, name, body, status, reply):
        receipt = f"turns/{body['requestId']}?turn={body['throughTurn']+1}"
        deadline = monotonic() + 30
        while status == 503:
            assert monotonic() < deadline, "The accepted native result did not become visible"
            sleep(.05)
            status, reply = self.command(name, receipt)
        assert status == 200 and reply["status"] == "accepted", (status, reply)
        assert reply["requestId"] == body["requestId"] and reply["turn"] == body["throughTurn"] + 1
        assert self.command(name, receipt) == (200, reply)
        return reply

    def layout(self, shared, origin):
        layout = "shared" if shared else "standalone"
        member = randbits(60) + 1
        members = {name: member + offset for offset, name in enumerate((*NAMES, FOREIGN, DENIED_TOOL))}
        callback = Callback(members, proposals=(PROPOSAL, SECOND))
        historical, outcomes = {}, {}
        success_calls = dict.fromkeys(NAMES, 0)
        invalid_calls = 0
        identity = self.identities[0]

        def respond(request):
            nonlocal invalid_calls
            rows = request["messages"]
            users = [row["content"] for row in rows if row["role"] == "user"]
            name, = [name for name in OUTCOMES if users[0] == self.first_prompt(name)]
            tool_names = [spec["function"]["name"] for spec in request.get("tools") or ()]
            facts = [(row["tool_call_id"], row["content"]) for row in rows if row["role"] == "tool"]
            if users[-1] in (self.first_prompt(name), PENDING_SECOND):
                later = users[-1] == PENDING_SECOND
                if len(facts) == int(later):
                    assert TOOL in tool_names
                    return tool_call("later-proposal" if later else "one-original-proposal", TOOL,
                                     SECOND if later else PROPOSAL)
                source_id = self.identities[1] if later else identity
                assert len(facts) == int(later) + 1 and json.loads(facts[-1][1]) == callback.receipt(name, source_id)
                historical[name] = facts
                return completion("The proposed appointment requires approval.")
            prefix = [self.first_prompt(name)] + ([PENDING_SECOND] if name == NAMES[0] else [])
            assert users == [*prefix, f"Calendar approval outcome for the proposal at turn 1: {OUTCOMES[name]}."]
            assert facts == [(tool_id, '{"status":"approval_required"}') for tool_id, _ in historical[name]]
            assert all(json.loads(content)["approvalId"] not in json.dumps(rows) for _, content in historical[name])
            original_calls = [tool["function"] for row in rows for tool in row.get("tool_calls") or ()]
            assert all(tool["name"] == TOOL for tool in original_calls)
            assert [json.loads(tool["arguments"]) for tool in original_calls] == ([PROPOSAL, SECOND] if name == NAMES[0] else [PROPOSAL])
            assert not tool_names, "The result continuation advertised a tool"
            if name == DENIED_TOOL:
                invalid_calls += 1
                return tool_call("forbidden-follow-up-proposal", TOOL, PROPOSAL)
            success_calls[name] += 1
            return completion(f"The approval outcome is {OUTCOMES[name]}.")

        with callback.server() as self.callbacks, model_fixture(respond) as (provider, _):
            groups = [(*NAMES, FOREIGN, DENIED_TOOL)] if shared else [(name,) for name in (*NAMES, DENIED_TOOL)]
            for group in groups:
                selected = [name for name in group if name in OUTCOMES]
                bindings = {name: members[name] for name in group}
                label = f"{layout}-{selected[0].split('/')[-1]}"
                with self.service(bindings, origin, provider, label + "-source"):
                    for name in selected:
                        draft = {"requestId": identity, "throughTurn": 0, "message": self.first_prompt(name)}
                        status, response = self.command(name, "execute", draft)
                        original = self.settle(name, draft, status, response)
                        assert original["messages"][-1]["content"] == "The proposed appointment requires approval."
                        if name == NAMES[0]:
                            second = {"requestId": self.identities[1], "throughTurn": 1, "message": PENDING_SECOND}
                            status, response = self.command(name, "execute", second)
                            self.settle(name, second, status, response)
                with self.service(bindings, origin, provider, label + "-result"):
                    for name in selected:
                        approval = callback.receipt(name, identity)["approvalId"]
                        through = 2 if name == NAMES[0] else 1
                        body = outcome_body(identity, through, approval, OUTCOMES[name])
                        if shared:
                            sibling = NAMES[1] if name == NAMES[0] else NAMES[0]
                            borrowed = outcome_body(identity, 1, callback.receipt(sibling, identity)["approvalId"], OUTCOMES[name])
                            assert self.command(name, "approval-result", borrowed)[0] == 409
                            assert self.command(name, "approval-result", body, token=self.tokens[sibling])[0] == 401
                        assert self.command(name, "approval-result", body | {"requestId": token_hex(16)})[0] == 400
                        if name == NAMES[0]:
                            assert self.command(name, "approval-result", body | {"originTurn": 2})[0] == 409
                            wrong_accepted = outcome_body(self.identities[1], through, approval, OUTCOMES[name])
                            assert self.command(name, "approval-result", wrong_accepted | {"originTurn": 2})[0] == 409
                        else:
                            assert self.command(name, "approval-result", body | {"originTurn": 2})[0] == 400
                        fake = outcome_body(identity, 1, token_hex(16), OUTCOMES[name])
                        assert self.command(name, "approval-result", fake)[0] == 409
                        status, response = self.command(name, "approval-result", body)
                        if name == DENIED_TOOL:
                            assert status in (409, 503) and self.repository(members[name]).head() == 1
                            continue
                        response = self.settle(name, body, status, response)
                        assert response["messages"] == [
                            {"role": "user", "content": f"Calendar approval outcome for the proposal at turn 1: {OUTCOMES[name]}."},
                            {"role": "assistant", "content": f"The approval outcome is {OUTCOMES[name]}."},
                        ]
                        assert self.command(name, "approval-result", body) == (200, response)
                        assert self.command(name, "stop-approval-result", body) == (200, response)
                        changed = "denied" if OUTCOMES[name] == "succeeded" else "succeeded"
                        assert self.command(name, "approval-result", body | {"outcome": changed})[0] == 409
                        assert self.repository(members[name]).head() == through + 1
                        outcomes[name] = {key: value for key, value in response.items()
                                          if key not in ("eventId", "requestId")}
            assert all(value == 1 for value in success_calls.values())
            assert invalid_calls >= 1
        assert len(callback.attempts) == 8 and len(callback.proposals) == 4
        assert self.repository(members[FOREIGN]).head() == 0
        print(f"{self.backend}/{layout}: tool-free exact follow-up, retained proposal, invalid origin/outcome denied")
        return outcomes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="both")
    parser.add_argument("--actionbase-url", default=os.getenv("ACTIONBASE_AGENT_STORE_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--port", type=int, default=29757)
    parser.add_argument("--runner", required=True, type=Path)
    args = parser.parse_args()
    args.runner = args.runner.resolve(strict=True)
    backends = ("actionbase", "postgres") if args.backend == "both" else (args.backend,)
    with TemporaryDirectory(prefix="calendar-approval-result-") as directory:
        identities = tuple(token_hex(16) for _ in range(3))
        results = []
        for backend in backends:
            logs = Path(directory) / backend
            logs.mkdir()
            results.append(ApprovalContract(args, backend, logs, identities).run())
        assert all(result == results[0] for result in results)
    print("Approval result continuation contract passed.")


if __name__ == "__main__":
    main()

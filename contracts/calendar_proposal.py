#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Verify scoped native Calendar proposals without performing an event write."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from secrets import randbits, token_hex, token_urlsafe
import socket
from tempfile import TemporaryDirectory
from threading import Lock, Thread
from time import monotonic, sleep

from owner_agents import Contract, FOREIGN, NAMES, call, completion, model_fixture, route, tool_call, unused_actionbase

TOOL = "app__calendar_propose"
PROPOSAL = {"title": "Synthetic proposed appointment",
            "start": "2027-04-08T09:00:00+09:00", "end": "2027-04-08T09:30:00+09:00"}
CHANGED = PROPOSAL | {"title": "Changed synthetic proposal"}


class Callback:
    def __init__(self, scopes, *, proposals=(PROPOSAL,)):
        self.allowed_proposals = proposals
        self.tokens = {name: token_urlsafe(40) for name in scopes}
        self.reads, self.attempts = {}, []
        self.lock = Lock()
        self.proposals = {}

    def receipt(self, scope, request_id):
        return self.proposals[scope, request_id]


    @contextmanager
    def server(self):
        callback = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                scope = self.path.removeprefix("/fixture/")
                if scope not in callback.tokens or self.headers.get("Authorization") != "Bearer " + callback.tokens[scope]:
                    self.send_error(401)
                    return
                payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                assert payload.keys() == {"requestId", "throughTurn", "toolCallId", "arguments"}
                key = (scope, payload["requestId"], payload["throughTurn"], payload["toolCallId"])
                with callback.lock:
                    callback.attempts.append((key, payload))
                    if payload["arguments"] not in callback.allowed_proposals:
                        self.send_error(409)
                        return
                    existing = callback.reads.get(key)
                    if existing is None:
                        approval = sha256("/".join(map(str, key)).encode()).hexdigest()[:32]
                        staged = {"status": "approval_required", "approvalId": approval}
                        callback.reads[key] = (payload, staged)
                        callback.proposals[scope, payload["requestId"]] = staged
                        # The authority staged one approval; omit the acknowledgement.
                        try:
                            self.connection.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass
                        self.close_connection = True
                        return
                    assert existing[0] == payload, "Retry changed the callback identity or date arguments"
                data = json.dumps(existing[1], ensure_ascii=False).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                yield {name: {"url": f"http://127.0.0.1:{server.server_port}/fixture/{name}", "token": token}
                       for name, token in self.tokens.items()}
            finally:
                server.shutdown()
                thread.join()


class ProposalContract(Contract):
    def __init__(self, args, backend, logs, identities):
        super().__init__(args, backend, logs, identities)

    def settings(self, bindings, origin, provider, tag):
        command, env = super().settings(bindings, origin, provider, tag)
        for index in range(1, len(command)):
            if command[index - 1] == "--service-agent":
                command[index] = command[index].removesuffix(":nanobot") + ":zeroclaw"
        mapping = self.logs / f"{tag}-calendar-proposal.json"
        with os.fdopen(os.open(mapping, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
            json.dump({scope: entry for scope, entry in self.callbacks.items() if scope in bindings}, stream)
        command += ["--runtime", f"zeroclaw={self.args.runner}", "--service-calendar-proposal-file", str(mapping)]
        return command, env

    @staticmethod
    def prompt(name, phase):
        return f"Synthetic {phase} calendar proposal for {name}."

    def calls_for(self, prompt):
        return sum(next(row["content"] for row in reversed(item["messages"]) if row["role"] == "user") == prompt
                   for item in self.model_requests)

    def execute(self, name, phase, ordinal, identity):
        prompt = self.prompt(name, phase)
        token = self.tokens[name]
        body = {"requestId": identity, "throughTurn": ordinal, "message": prompt}
        status, result = call(self.args.port, "POST", route(name, "execute"), token, body)
        receipt = route(name, f"turns/{identity}?turn={ordinal + 1}")
        deadline = monotonic() + 25
        while status == 503:
            assert monotonic() < deadline, "Durable result was not received"
            sleep(.05)
            status, result = call(self.args.port, "GET", receipt, token)
        assert status == 200 and result["status"] == "accepted", (status, result)
        assert result["requestId"] == identity and result["turn"] == ordinal + 1
        assert "approvalId" not in json.dumps(result) and not any(k in result for k in ("created", "eventCreated"))
        assert result["messages"] == [{"role": "user", "content": prompt},
                                     {"role": "assistant", "content": f"Calendar {phase} awaits user review for {name}."}]
        succeeded = self.calls_for(prompt)
        assert succeeded == (2 if phase == "first" else 1)
        assert call(self.args.port, "GET", receipt, token) == (200, result)
        assert call(self.args.port, "POST", route(name, "execute"), token, body) == (200, result)
        assert self.calls_for(prompt) == succeeded, "Exact replay reran the model"
        return result

    def layout(self, shared, origin):
        layout = "shared" if shared else "standalone"
        first = randbits(60) + 1
        members = {name: first + index for index, name in enumerate((*NAMES, FOREIGN))}
        callback = Callback(members)
        history, receipts = {}, {}

        def respond(request):
            rows = request["messages"]
            users = [row["content"] for row in rows if row["role"] == "user"]
            current = users[-1]
            name, phase = next((scope, phase) for scope in NAMES for phase in ("first", "cold", "changed")
                               if self.prompt(scope, phase) == current)
            tools = [row["function"]["name"] for row in request.get("tools") or ()]
            observed = [(row["tool_call_id"], json.loads(row["content"])) for row in rows if row["role"] == "tool"]
            if phase == "changed":
                assert observed[:1] == history[name]
                if len(observed) == 1:
                    assert TOOL in tools
                    return tool_call("proposal-change", TOOL, PROPOSAL)
                assert len(observed) == 2 and observed[-1][1] == callback.receipt(name, self.identities[2])
                return tool_call(observed[-1][0], TOOL, CHANGED)
            if phase == "cold":
                assert users == [self.prompt(name, "first"), current]
                assert observed == history[name], "Original typed Calendar frame changed during cold restoration"
                return completion(f"Calendar {phase} awaits user review for {name}.")
            assert users == [current]
            if not observed:
                assert TOOL in tools
                return tool_call("proposal-first", TOOL, PROPOSAL)
            assert len(observed) == 1 and observed[0][1] == callback.receipt(name, self.identities[0])
            assert name not in history
            history[name] = observed
            return completion(f"Calendar {phase} awaits user review for {name}.")

        with callback.server() as self.callbacks, model_fixture(respond) as (provider, requests):
            self.model_requests = requests
            groups = [(*NAMES, FOREIGN)] if shared else [(name,) for name in NAMES]
            for group in groups:
                selected = [name for name in group if name in NAMES]
                bindings = {name: members[name] for name in group}
                label = layout + "-" + selected[0].split("/")[-1]
                with self.service(bindings, origin, provider, label + "-before"):
                    for name in selected:
                        payload = {"requestId": self.identities[0], "throughTurn": 0, "message": self.prompt(name, "first")}
                        assert call(self.args.port, "POST", route(name, "execute"), self.tokens[FOREIGN], payload)[0] == 401
                        sibling = next(other for other in NAMES if other != name)
                        assert call(self.args.port, "POST", route(name, "execute"), self.tokens[sibling], payload)[0] == 401
                    with ThreadPoolExecutor(max_workers=len(selected)) as pool:
                        for name, receipt in zip(selected, pool.map(lambda scope: self.execute(scope, "first", 0, self.identities[0]), selected), strict=True):
                            receipts[name] = [receipt]
                with self.service(bindings, origin, provider, label + "-restart"):
                    for name in selected:
                        original = receipts[name][0]
                        old = route(name, f"turns/{self.identities[0]}?turn=1")
                        assert call(self.args.port, "GET", old, self.tokens[name]) == (200, original)
                        body = {"requestId": self.identities[0], "throughTurn": 0, "message": self.prompt(name, "first")}
                        assert call(self.args.port, "POST", route(name, "execute"), self.tokens[name], body) == (200, original)
                        assert self.calls_for(self.prompt(name, "first")) == 2
                        receipts[name].append(self.execute(name, "cold", 1, self.identities[1]))
                        before = len(callback.attempts)
                        changed = {"requestId": self.identities[2], "throughTurn": 2, "message": self.prompt(name, "changed")}
                        status, _ = call(self.args.port, "POST", route(name, "execute"), self.tokens[name], changed)
                        assert status in (409, 503), status
                        assert len(callback.attempts) == before + 2, "Changed arguments caused another callback"
                        assert self.repository(members[name]).head() == 2
            assert all(self.calls_for(self.prompt(name, "changed")) >= 2 for name in NAMES)
        assert len(callback.proposals) == len(callback.reads) == 4 and len(callback.attempts) == 8
        for name in NAMES:
            keys = [key for key in callback.reads if key[0] == name and key[1] == self.identities[0]]
            assert len(keys) == 1 and keys[0][1:3] == (self.identities[0], 0)
            assert [key for key, _ in callback.attempts].count(keys[0]) == 2
            assert history[name][0][0] == keys[0][3]
        assert self.repository(members[FOREIGN]).head() == 0
        assert len({body["approvalId"] for body in callback.proposals.values()}) == 4
        print(f"{self.backend}/{layout}: one scoped approval despite lost acknowledgement, cold typed proposal frame, no replay or changed-arguments callback")
        return {name: [{key: value for key, value in receipt.items() if key != "eventId"}
                       for receipt in rows] for name, rows in receipts.items()}

    def run(self):
        with unused_actionbase() as (poison, calls):
            origin = self.args.actionbase_url if self.backend == "actionbase" else poison
            solo = self.layout(False, origin)
            assert self.layout(True, origin) == solo and not calls
            return solo


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="both")
    parser.add_argument("--actionbase-url", default=os.getenv("ACTIONBASE_AGENT_STORE_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--port", type=int, default=29757)
    parser.add_argument("--runner", required=True, type=Path, help="Pinned ZeroClaw native runner executable")
    args = parser.parse_args()
    args.runner = args.runner.resolve(strict=True)
    backends = ("actionbase", "postgres") if args.backend == "both" else (args.backend,)
    with TemporaryDirectory(prefix="calendar-callback-contract-") as directory:
        results = []
        identities = tuple(token_hex(16) for _ in range(3))
        for backend in backends:
            logs = Path(directory) / backend
            logs.mkdir()
            results.append(ProposalContract(args, backend, logs, identities).run())
        assert all(result == results[0] for result in results)
    print("Calendar proposal service contract passed.")


if __name__ == "__main__":
    main()

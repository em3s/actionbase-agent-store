#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Verify that a completed ZeroClaw tool pair survives six service turns."""

import argparse
import json
import os
from pathlib import Path
from secrets import randbits, token_hex
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from owner_agents import Contract, NAMES, call, completion, model_fixture, route, tool_call, unused_actionbase

from postgres_repository import PostgresRepository
from zeroclaw_checkpoint import ZeroClawCheckpointTransport
from zeroclaw_snapshot import TOOL_NAME


AGENT = NAMES[0]
PROMPTS = tuple(f"Synthetic ordinary turn {turn}." for turn in range(1, 7))
STATS = {"turns": 0, "userMessages": 0, "assistantMessages": 0}


class ToolHistory(Contract):
    def settings(self, *args):
        command, env = super().settings(*args)
        for index, argument in enumerate(command):
            if argument.endswith(":nanobot"):
                command[index] = argument.removesuffix(":nanobot") + ":zeroclaw"
        return [*command, "--runtime", f"zeroclaw={self.args.runner}"], env

    def execute_turn(self, index):
        request_id = self.identities[index]
        token = self.tokens[AGENT]
        payload = {"requestId": request_id, "throughTurn": index, "message": PROMPTS[index]}
        receipt = route(AGENT, f"turns/{request_id}?turn={index + 1}")
        assert call(self.args.port, "GET", receipt, token) == (
            503, {"status": "unknown", "requestId": request_id, "turn": index + 1},
        )
        status, result = call(self.args.port, "POST", route(AGENT, "execute"), token, payload)
        deadline = monotonic() + 10
        while status == 503:
            assert monotonic() < deadline, f"Turn {index + 1} did not gain a durable receipt."
            sleep(.05)
            status, result = call(self.args.port, "GET", receipt, token)
        assert status == 200
        assert result["messages"] == [{"role": "user", "content": PROMPTS[index]},
                                      {"role": "assistant", "content": f"Exact response {index + 1}."}]
        assert call(self.args.port, "GET", receipt, token) == (200, result)
        return result

    def run(self):
        member = randbits(60) + 1
        observations = []
        original_pair = None

        def respond(request):
            nonlocal original_pair
            rows = request["messages"]
            users = [row["content"] for row in rows if row["role"] == "user"]
            turn = len(users)
            assert users == list(PROMPTS[:turn])
            calls = [call for row in rows if row["role"] == "assistant" for call in row.get("tool_calls") or []]
            tools = [row for row in rows if row["role"] == "tool"]
            observations.append((turn, len(tools)))
            if turn == 1 and not tools:
                assert [tool["function"]["name"] for tool in request["tools"]] == [TOOL_NAME]
                return tool_call("fixture_stats", TOOL_NAME, {"last_n": 3})
            assert len(calls) == len(tools) == 1
            assert calls[0]["id"] == tools[0]["tool_call_id"] and json.loads(tools[0]["content"]) == STATS
            if original_pair is None:
                original_pair = (calls[0], tools[0])
            assert (calls[0], tools[0]) == original_pair
            return completion(f"Exact response {turn}.")

        with unused_actionbase() as (poisoned, unexpected), model_fixture(respond) as (provider, requests):
            origin = self.args.actionbase_url if self.backend == "actionbase" else poisoned
            with self.service({AGENT: member}, origin, provider, "before-restart"):
                first, _, third = [self.execute_turn(index) for index in range(3)]
            with self.service({AGENT: member}, origin, provider, "after-restart"):
                receipt = route(AGENT, f"turns/{third['requestId']}?turn=3")
                assert call(self.args.port, "GET", receipt, self.tokens[AGENT]) == (200, third)
                _, _, sixth = [self.execute_turn(index) for index in range(3, 6)]
            assert not unexpected
            assert len(requests) == 7 and observations == [(1, 0), *[(turn, 1) for turn in range(1, 7)]]

        if self.backend == "actionbase":
            checkpoints = ZeroClawCheckpointTransport(origin, member, self.session_token)
        else:
            checkpoints = PostgresRepository(self.dsn, member, checkpoints_runtime="zeroclaw").checkpoints
        earliest = checkpoints.read_accepted_state(1, first["eventId"], monotonic() + 20)
        latest = checkpoints.read_accepted_state(6, sixth["eventId"], monotonic() + 20)
        assert len(earliest["history"]) == 4 and len(latest["history"]) == 14
        assert latest["history"][:4] == earliest["history"]
        print(f"{self.backend}: six exact native turns with one retained stats pair across service restart.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="both")
    parser.add_argument("--actionbase-url", default=os.getenv("ACTIONBASE_AGENT_STORE_BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--port", type=int, default=29757)
    parser.add_argument("--runner", type=Path, required=True)
    args = parser.parse_args()
    args.runner = args.runner.resolve(strict=True)
    backends = ("actionbase", "postgres") if args.backend == "both" else (args.backend,)
    with TemporaryDirectory(prefix="zero-tool-history-") as directory:
        identities = tuple(token_hex(16) for _ in PROMPTS)
        for backend in backends:
            logs = Path(directory) / backend
            logs.mkdir()
            ToolHistory(args, backend, logs, identities).run()


if __name__ == "__main__":
    main()

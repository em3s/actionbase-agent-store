#!/usr/bin/env python3
"""Verify bounded private Nanobot v1 chain pages on either durable backend."""

import argparse
import json
import os
from pathlib import Path
import tempfile
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from conversation_history import COLD_ONLY_ENV, MAX_PAGE_BYTES, HistoryContract
from session_checkpoint import FORMAT, MEMBER, PICO_FORMAT, PICO_RUNTIME, RUNTIME, SESSION_PATH, turn


THROUGH = 109
WIDE = MEMBER + 1
MIXED = MEMBER + 2
MISSING = MEMBER + 3
GAP = MEMBER + 4
PEER = MEMBER + 5
PRIVATE = "nanobot-chain-private-marker"


def candidate(number, width=0):
    return {
        **turn(number),
        "checkpoint": {
            "runtime": RUNTIME,
            "format": FORMAT,
            "state": {"format": FORMAT, "start": number - 1,
                      "messages": [{"role": "user", "content": PRIVATE + "é" * width}]},
        },
    }


def record(row):
    return {**row["checkpoint"], "eventId": row["eventId"], "turnNumber": row["turnNumber"]}


class ChainContract(HistoryContract):
    def chain(self, query, *, member=MEMBER, status=200, authorized=True):
        headers = {"Authorization": f"Bearer {self.session_token}"} if authorized else {}
        url = self.base_url + SESSION_PATH.format(member) + "/nanobot-chain?" + query
        try:
            response = urlopen(Request(url, headers=headers), timeout=15)
        except HTTPError as error:
            response = error
        with response:
            assert response.status == status, (response.status, status)
            assert response.headers["Cache-Control"] == "no-store"
            raw = response.read(MAX_PAGE_BYTES + 1)
        assert len(raw) <= MAX_PAGE_BYTES
        if status != 200:
            assert PRIVATE.encode() not in raw
        return json.loads(raw)

    def run_chain(self, storage):
        rows = [candidate(number) for number in range(1, THROUGH + 1)]
        wide = [candidate(number, width=58 * 1024) for number in range(1, 17)]
        mixed = {**turn(1, PICO_RUNTIME), "checkpoint": {
            "runtime": PICO_RUNTIME, "format": PICO_FORMAT,
            "state": {"format": PICO_FORMAT, "messages": [], "summary": ""},
        }}
        peer = {**candidate(1), "eventId": "distinct-peer-event"}
        self.seed(indexed=[(MEMBER, row) for row in rows[:60]], storage=storage)
        remainder = [*((MEMBER, row) for row in rows[60:]), *((WIDE, row) for row in wide),
                     (MIXED, mixed), (MISSING, turn(1)), (GAP, candidate(1)), (GAP, candidate(3)), (PEER, peer)]
        for start in range(0, len(remainder), 60):
            self.seed(indexed=remainder[start:start + 60], storage=storage)
        config = {
            "ACTIONBASE_AGENT_STORE_STORAGE": storage,
            "ACTIONBASE_AGENT_STORE_REDIS_KEYSPACE": f"conversation-history-{self.run_id}",
            "ACTIONBASE_AGENT_STORE_SESSION_TOKEN": self.session_token,
        }
        for setting in COLD_ONLY_ENV:
            os.environ.pop(setting, None)
        query = f"throughTurn={THROUGH}"
        with self.process("chain", extra_env=config):
            first = self.chain(query)
            assert first == {"throughTurn": THROUGH, "beforeTurn": THROUGH - 15,
                             "checkpoints": [record(row) for row in rows[-16:]]}
            assert self.chain("throughTurn=0", member=PEER) == {
                "throughTurn": 0, "beforeTurn": None, "checkpoints": [],
            }
            assert self.chain("throughTurn=1", member=PEER)["checkpoints"] == [record(peer)]
            self.chain("throughTurn=1", status=401, authorized=False)
            self.chain("throughTurn=2", member=PEER, status=503)
            for member, anchor in ((MIXED, 1), (MISSING, 1), (GAP, 3)):
                self.chain(f"throughTurn={anchor}", member=member, status=503)
            for bad in ("", "throughTurn=-1", "throughTurn=2&throughTurn=2", "beforeTurn=2",
                        "throughTurn=3&beforeTurn=1", "throughTurn=3&beforeTurn=4", "throughTurn=2&limit=2"):
                self.chain(bad, status=400)
            wide_page = self.chain("throughTurn=16", member=WIDE)
            count = len(wide_page["checkpoints"])
            assert 1 <= count < 16
            assert wide_page["checkpoints"] == [record(row) for row in wide[-count:]]
            assert wide_page["beforeTurn"] == 17 - count
            assert self.private("GET", THROUGH, 200, token=self.session_token) == record(rows[-1])

        self.seed(indexed=[(MEMBER, candidate(THROUGH + 1))], storage=storage)
        with self.process("chain-restarted", extra_env=config):
            assert self.chain(query) == first
            assert self.chain(f"throughTurn={THROUGH + 1}")["checkpoints"][-1] == record(candidate(THROUGH + 1))
            pages = [first["checkpoints"]]
            cursor = first["beforeTurn"]
            while cursor is not None:
                page = self.chain(f"{query}&beforeTurn={cursor}")
                assert page["throughTurn"] == THROUGH and page["checkpoints"][-1]["turnNumber"] == cursor - 1
                pages.append(page["checkpoints"])
                cursor = page["beforeTurn"]
            assert [row for page in reversed(pages) for row in page] == [record(row) for row in rows]
        print(f"{storage}: private chain traversed {THROUGH} exact checkpoints across cold restart and a later append")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--storage", choices=("slatedb", "redis"), required=True)
    parser.add_argument("--port", type=int, default=29731)
    parser.add_argument("--server", type=Path, default=Path(__file__).resolve().parents[1] /
                        "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    args = parser.parse_args()
    setting = "ACTIONBASE_AGENT_STORE_REDIS_URI" if args.storage == "redis" else "ACTIONBASE_AGENT_STORE_SLATE_URL"
    if not os.getenv(setting):
        parser.error(f"set {setting} to the disposable test service")
    with tempfile.TemporaryDirectory(prefix="agent-store-nanobot-chain-") as directory:
        ChainContract(args.server.resolve(), None, None, args.port, Path(directory)).run_chain(args.storage)


if __name__ == "__main__":
    main()

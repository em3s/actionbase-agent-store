#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0"]
# ///
"""Verify private native checkpoint send and restore against a loopback HTTP fixture."""

import asyncio
from copy import deepcopy
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))

from nanobot_checkpoint import COMPLETED_SESSION_FORMAT, CheckpointError, NanobotCheckpointTransport
from nanobot_session import export_completed_turn, memory_sessions, restore_completed_session
from nanobot.session.summary import SUMMARY_CONTINUATION_TEXT


TOKEN = "fixture-session-auth-only"
PRIVATE = "fixture-private-tool-result-only"
SESSION = "/agent-store/internal/v1/sessions/42"
CHAIN = SESSION + "/nanobot-chain"
DISPLAY = [{"turn": index, "eventId": f"nanobot:event-{index}", "payload": {"runtime": "nanobot"}}
           for index in (1, 2)]


def checkpoint(start):
    return {"format": COMPLETED_SESSION_FORMAT, "start": start,
            "messages": [{"role": "tool", "content": PRIVATE}],
            "state": {"generation": "a" * 32, "createdAt": "2026-12-01T12:00:00",
                      "updatedAt": "2026-12-01T12:00:00", "lastArchived": 0,
                      "metadata": {}, "providerState": None}}


class Fixture(BaseHTTPRequestHandler):
    requests = []
    failure = None
    post_reply = None
    redirect_target = None
    mismatch = False
    mutation = None

    def log_message(self, *_args):
        pass

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.requests.append((self.command, self.path, self.headers.get("Authorization"), request))
        assert self.path == SESSION + "/turns"
        if self.redirect_target:
            self.send_response(307)
            self.send_header("Location", self.redirect_target)
            self.end_headers()
            return
        if self.post_reply is not None:
            self.reply(*self.post_reply)
            return
        self.reply(202, {"eventId": request["eventId"], "cached": True})

    def do_GET(self):
        path = urlsplit(self.path)
        query = parse_qs(path.query)
        self.requests.append((self.command, path.path, self.headers.get("Authorization"), query))
        if path.path == "/redirected":
            raise AssertionError("Private native request followed a redirect.")
        assert path.path == CHAIN and self.headers.get("Authorization") == f"Bearer {TOKEN}"
        assert query.keys() <= {"throughTurn", "beforeTurn"}
        if self.failure is not None:
            status, message = self.failure
            self.reply(status, {"message": message, "secret": PRIVATE})
            return
        through = int(query["throughTurn"][0])
        last = int(query["beforeTurn"][0]) - 1 if "beforeTurn" in query else through
        first = max(1, last - 15)
        records = [
            {"runtime": "nanobot", "format": COMPLETED_SESSION_FORMAT, "turnNumber": turn,
             "eventId": f"nanobot:event-{turn}" if not self.mismatch else "nanobot:other",
             "state": checkpoint(turn - 1)}
            for turn in range(first, last + 1)
        ]
        page = {"throughTurn": through, "beforeTurn": first if first > 1 else None, "checkpoints": records}
        if self.mutation is not None:
            type(self).mutation(page)
        self.reply(200, page)


def expect_failure(reason, operation, *, uncertain=False):
    try:
        operation()
    except CheckpointError as error:
        assert error.reason == reason, error.reason
        assert error.delivery_uncertain is uncertain
        assert PRIVATE not in str(error) and TOKEN not in str(error)
    else:
        raise AssertionError(f"The checkpoint transport did not report {reason}.")


def archived_restore(transport):
    anchor_turn = 4980
    boundary = 6001
    timestamp = datetime(2026, 12, 1, 12).isoformat()
    summary = {"text": "An archived fact", "last_active": timestamp}
    marker = {"role": "user", "content": SUMMARY_CONTINUATION_TEXT,
              "_hidden_history": True, "timestamp": timestamp}

    def compacted(page):
        for record in page["checkpoints"]:
            turn = record["turnNumber"]
            state = record["state"]
            if turn < anchor_turn:
                continue
            state["state"].update(lastArchived=boundary, metadata={"_last_summary": dict(summary)})
            if turn == anchor_turn:
                state.update(start=boundary - 1, messages=[{"role": "user", "content": "Archived input"},
                                                          dict(marker), {"role": "assistant", "content": "After marker"}])
            else:
                state.update(start=boundary + 1 + turn - anchor_turn)
    Fixture.mutation = compacted
    requests = len(Fixture.requests)
    restored = transport.load_chain(5000, allow_summary=True)
    assert len(Fixture.requests) == requests + 2
    assert len(restored) == 21 and restored[0]["start"] == boundary - 1
    with TemporaryDirectory() as directory, memory_sessions(Path(directory)) as manager:
        retained = restore_completed_session(manager, "test:summary", restored, allow_summary=True)
        assert len(retained) == 22 and retained[0] == marker
        assert manager._restored_offset == boundary
        local = manager._store.load("test:summary")
        assert local.last_archived == 0 and local.metadata["_last_summary"] == summary
        assert all(message["content"] != SUMMARY_CONTINUATION_TEXT for message in local.get_history())
        local.add_message("user", "New input")
        local.add_message("assistant", "New reply")
        manager._store.save(local)
        exported = asyncio.run(export_completed_turn(manager, "test:summary",
                                                     previous_messages=retained, allow_summary=True))
        assert exported["start"] == boundary + len(retained)
        assert exported["state"]["lastArchived"] == boundary
        assert [message["content"] for message in exported["messages"]] == ["New input", "New reply"]

    second_summary = "An archived fact; a newer retained fact"
    with TemporaryDirectory() as directory, memory_sessions(Path(directory)) as manager:
        prior = restore_completed_session(manager, "test:summary", (*restored, exported), allow_summary=True)
        local = manager._store.load("test:summary")
        local.add_message("user", "Second archive trigger")
        local.commit_summary_checkpoint(second_summary, insert_at=len(prior) + 1)
        local.add_message("assistant", "After second archive")
        manager._store.save(local)
        second_anchor = asyncio.run(export_completed_turn(
            manager, "test:summary", previous_messages=prior, allow_summary=True,
        ))
    second_boundary = boundary + len(prior) + 1
    assert second_anchor["start"] == second_boundary - 1
    assert second_anchor["state"]["lastArchived"] == second_boundary
    assert second_anchor["state"]["generation"] == restored[0]["state"]["generation"]

    with TemporaryDirectory() as directory, memory_sessions(Path(directory)) as manager:
        prior = restore_completed_session(manager, "test:summary", (second_anchor,), allow_summary=True)
        local = manager._store.load("test:summary")
        assert local.last_archived == 0 and local.metadata["_last_summary"]["text"] == second_summary
        local.add_message("user", "Second cold input")
        local.add_message("assistant", "Second cold reply")
        manager._store.save(local)
        second_tail = asyncio.run(export_completed_turn(
            manager, "test:summary", previous_messages=prior, allow_summary=True,
        ))
        assert second_tail["start"] == second_boundary + len(prior)
        assert second_tail["state"]["lastArchived"] == second_boundary

    def recompacted(page):
        compacted(page)
        appends = {5001: exported, 5002: second_anchor, 5003: second_tail}
        for record in page["checkpoints"]:
            if record["turnNumber"] in appends:
                record["state"] = deepcopy(appends[record["turnNumber"]])

    Fixture.mutation = recompacted
    requests = len(Fixture.requests)
    final = transport.load_chain(5003, allow_summary=True)
    assert final == (second_anchor, second_tail) and len(Fixture.requests) == requests + 1
    with TemporaryDirectory() as directory, memory_sessions(Path(directory)) as manager:
        prior = restore_completed_session(manager, "test:summary", final, allow_summary=True)
        local = manager._store.load("test:summary")
        assert manager._restored_offset == second_boundary
        assert local.metadata["_last_summary"] == second_anchor["state"]["metadata"]["_last_summary"]
        assert [message["content"] for message in prior[1:]] == [
            "After second archive", "Second cold input", "Second cold reply",
        ]
    for corrupt in (
        lambda row: row["state"].update(generation="b" * 32),
        lambda row: row["state"].update(lastArchived=second_boundary - 1),
    ):
        def invalid_second_anchor(page):
            recompacted(page)
            for record in page["checkpoints"]:
                if record["turnNumber"] == 5002:
                    corrupt(record["state"])
        Fixture.mutation = invalid_second_anchor
        expect_failure("stale", lambda: transport.load_chain(5003, allow_summary=True))

    # Wrong marker, broken retained offsets, and mutated summary metadata all
    # fail without reading earlier pages as a fallback.
    for corrupt in (
        lambda state: state["messages"][1].update(_hidden_history=False),
        lambda state: state.update(start=boundary - 2),
        lambda state: state["state"].update(metadata={"_last_summary": {"text": "Changed", "last_active": timestamp}}),
    ):
        def malformed(page):
            compacted(page)
            for record in page["checkpoints"]:
                if record["turnNumber"] == anchor_turn:
                    corrupt(record["state"])
        Fixture.mutation = malformed
        expect_failure("stale", lambda: transport.load_chain(5000, allow_summary=True))
    Fixture.mutation = None


def verify(base):
    transport = NanobotCheckpointTransport(base, 42, TOKEN)
    original = {"eventId": DISPLAY[0]["eventId"], "turnNumber": 1, "payload": {"runtime": "nanobot"}}
    status, ack = transport.append(original, checkpoint(0))
    assert status == 202 and ack == {"eventId": original["eventId"], "cached": True}
    assert Fixture.requests[-1] == ("POST", SESSION + "/turns", f"Bearer {TOKEN}",
                                    original | {"checkpoint": {"runtime": "nanobot",
                                                               "format": COMPLETED_SESSION_FORMAT,
                                                               "state": checkpoint(0)}})
    assert "checkpoint" not in original
    assert transport.load_chain(0) == ()
    assert transport.load_chain(2) == (checkpoint(0), checkpoint(1))
    assert Fixture.requests[-1] == ("GET", CHAIN, f"Bearer {TOKEN}", {"throughTurn": ["2"]})
    start = len(Fixture.requests)
    assert transport.load_chain(101) == tuple(checkpoint(index) for index in range(101))
    calls = Fixture.requests[start:]
    assert len(calls) == 7 and all(call[:3] == ("GET", CHAIN, f"Bearer {TOKEN}") for call in calls)
    assert [call[3].get("beforeTurn") for call in calls] == [None, ["86"], ["70"], ["54"], ["38"], ["22"], ["6"]]

    before = len(Fixture.requests)
    mixed = [DISPLAY[0], DISPLAY[1] | {"payload": {"runtime": "zeroclaw"}}]
    expect_failure("unsupported", lambda: transport.load_chain(2, history=mixed))
    expect_failure("stale", lambda: transport.load_chain(2, history=DISPLAY[1:]))
    expect_failure("limit", lambda: transport.load_chain(2049))
    oversized = checkpoint(0)
    oversized["messages"] *= 10_000
    expect_failure("limit", lambda: transport.append(original, oversized))
    assert len(Fixture.requests) == before

    for status, message, outcome in (
        (409, "Native checkpoint is unavailable for this turn", "absent"),
        (409, "Native checkpoint provenance does not match", "stale"),
        (503, "Native checkpoint turn is awaiting durable apply", "pending"),
        (503, PRIVATE, "unavailable"),
        (401, PRIVATE, "authorization"),
    ):
        Fixture.failure = status, message
        expect_failure(outcome, lambda: transport.load_chain(1, history=DISPLAY[:1]))
    Fixture.failure = None
    Fixture.mismatch = True
    expect_failure("stale", lambda: transport.load_chain(1, history=DISPLAY[:1]))
    Fixture.mismatch = False
    for mutation in (
        lambda page: page.update(beforeTurn=True),
        lambda page: page["checkpoints"].pop(1),
        lambda page: page["checkpoints"][1]["state"].update(start=4),
        lambda page: page["checkpoints"][1]["state"]["state"].update(generation="b" * 32),
        lambda page: page["checkpoints"][1].update(eventId=page["checkpoints"][0]["eventId"]),
        lambda page: page["checkpoints"][1]["state"]["state"].update(metadata={"runtime_checkpoint": {}}),
    ):
        Fixture.mutation = mutation
        expect_failure("stale", lambda: transport.load_chain(2))
    Fixture.mutation = None

    def expand(page):
        for record in page["checkpoints"]:
            record["state"]["messages"][0]["content"] = "x" * (44 * 1024)

    Fixture.mutation = expand
    expect_failure("limit", lambda: transport.load_chain(101))
    Fixture.mutation = None
    archived_restore(transport)

    for status, reply, reason, uncertain in (
        (403, {"message": PRIVATE}, "authorization", False),
        (503, {"message": PRIVATE}, "unavailable", True),
        (202, {"eventId": "nanobot:mismatch", "cached": True}, "invalid", True),
    ):
        Fixture.post_reply = status, reply
        expect_failure(reason, lambda: transport.append(original, checkpoint(0)), uncertain=uncertain)
    Fixture.post_reply = None

    Fixture.redirect_target = base + "/redirected"
    before = len(Fixture.requests)
    expect_failure("unavailable", lambda: transport.append(original, checkpoint(0)), uncertain=True)
    assert len(Fixture.requests) == before + 1


if __name__ == "__main__":
    with ThreadingHTTPServer(("127.0.0.1", 0), Fixture) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            verify(f"http://127.0.0.1:{server.server_port}")
        finally:
            server.shutdown()
            thread.join()
    print("Private checkpoint HTTP encoding, exact event chain, size limits, and failure handling passed.")

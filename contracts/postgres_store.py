#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "psycopg[binary]==3.3.2"]
# ///
"""Run the direct PostgreSQL contract against ACTIONBASE_DEMO_POSTGRES_DSN."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sys
from threading import Barrier
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))

from claw_adapters.picoclaw_snapshot import FORMAT
from nanobot_checkpoint import CheckpointError
from nanobot_session import COMPLETED_SESSION_FORMAT
from postgres_repository import PostgresRepository
from repository import RepositoryError
from turn_admission import AdmissionError, request_fingerprint


RUNTIME = "picoclaw"


def member():
    return (uuid4().int % (2**63 - 1)) + 1


def identity(prompt, runtime=RUNTIME):
    return {"requestId": uuid4().hex, "inputHash": request_fingerprint(prompt, runtime, "live")}


def event(grant, request, prompt, runtime=RUNTIME):
    return {"eventId": grant["eventId"], "turnNumber": grant["turnNumber"],
            "payload": {"runtime": runtime, "requestId": request["requestId"],
                        "messages": [{"role": "user", "content": prompt},
                                     {"role": "assistant", "content": "Fixture reply."}]}}


def native_state(turn):
    return {"format": FORMAT, "summary": "private-checkpoint-canary",
            "messages": turn["payload"]["messages"]}


def rejects(error_type, status, call, *args):
    try:
        call(*args)
    except error_type as error:
        assert error.status == status, (error.status, str(error))
        return error
    else:
        raise AssertionError(f"{call.__name__} should reject with {status}")


def admission_and_checkpoint(dsn):
    member_id = member()
    repo = PostgresRepository(dsn, member_id, admission=True, checkpoints_runtime=RUNTIME)
    admission = repo.admission
    request = identity("Remember the fixture.")
    grant = admission.claim(request, 0)
    owner = grant["ownerToken"]
    admission.start(request, owner)
    turn = event(grant, request, "Remember the fixture.")
    checkpoint = native_state(turn)
    rejects(RepositoryError, 403, repo.append, turn, checkpoint)

    # Compare recovery from a different host connection to the original exact
    # completion, as when the client loses the first completion response.
    receipt = admission.complete(request, owner, 0, turn, checkpoint)
    reopened = PostgresRepository(dsn, member_id, admission=True, checkpoints_runtime=RUNTIME)
    assert reopened.admission.recover(request, 0) == reopened.admission.claim(request, 0) == receipt
    assert reopened.admission.complete(request, owner, 0, turn, checkpoint) == receipt
    rejects(AdmissionError, 409, reopened.admission.complete, request, owner, 0, turn,
            {**checkpoint, "summary": "different checkpoint"})
    rejects(AdmissionError, 409, reopened.admission.recover, {**request, "inputHash": "f" * 64}, 0)
    assert reopened.head() == 1 and reopened.checkpoints.load_snapshot(1) == checkpoint
    assert "private-checkpoint-canary" not in json.dumps(reopened.read_window(1, 1)[1])

    # Record a managed effect, expire this synthetic row by the database clock,
    # then verify the next repository observes the fence and preserves the effect.
    interrupted = identity("Write a managed preference.")
    second = admission.claim(interrupted, 1)
    old_owner = second["ownerToken"]
    admission.start(interrupted, old_owner)
    saved = admission.replace_workspace(old_owner, {"revision": 0, "files": {"USER.md": "Fixture preference."}})
    with repo.connection(write=True) as connection:
        repo.lock_member(connection)
        changed = connection.execute(
            "UPDATE agent_demo.turn_attempts SET deadline = clock_timestamp() - interval '1 second' "
            "WHERE member_id = %s AND request_id = %s AND owner_token = %s",
            (member_id, interrupted["requestId"], old_owner),
        )
        assert changed.rowcount == 1
    assert reopened.admission.recover(interrupted, 1) == {
        "status": "interrupted", "turnNumber": 2, "hasEffects": True,
    }
    rejects(AdmissionError, 409, admission.complete, interrupted, old_owner, 1,
            event(second, interrupted, "Write a managed preference."), None)
    rejects(AdmissionError, 412, admission.replace_workspace, old_owner, saved)
    assert reopened.head() == 1 and reopened.read_workspace() == saved

    # Simulate failure after SQL wrote both the turn and the checkpoint, before
    # commit. Another connection must see neither write nor the head advance.
    class RollbackProbe(Exception):
        pass

    probe_request = identity("Rollback checkpoint.")
    probe_turn = event({"eventId": "fixture:rollback", "turnNumber": 2}, probe_request, "Rollback checkpoint.")
    try:
        with reopened.connection(write=True) as connection:
            reopened.append_in_transaction(connection, probe_turn, native_state(probe_turn))
            raise RollbackProbe
    except RollbackProbe:
        pass
    assert repo.head() == 1
    rejects(CheckpointError, 503, repo.checkpoints.load_snapshot, 2)
    with repo.connection() as connection:
        row = connection.execute(
            "SELECT count(*) FROM agent_demo.checkpoints WHERE member_id = %s AND event_id = %s",
            (member_id, probe_turn["eventId"]),
        ).fetchone()
        assert row == (0,)



def fixed_nanobot_checkpoint_pages(dsn):
    repo = PostgresRepository(dsn, member(), checkpoints_runtime="nanobot")
    state = {"generation": uuid4().hex, "createdAt": "2026-01-01T00:00:00+00:00",
             "updatedAt": "2026-01-01T00:00:00+00:00", "lastArchived": 0, "metadata": {}, "providerState": None}
    expected = []
    with repo.connection(write=True) as connection:
        for number in range(1, 102):
            request = identity(f"Native page fixture turn {number}.", "nanobot")
            grant = {"eventId": f"nanobot:page-{number}", "turnNumber": number}
            turn = event(grant, request, f"Native page fixture turn {number}.", "nanobot")
            checkpoint = {"format": COMPLETED_SESSION_FORMAT, "start": 2 * (number - 1),
                          "state": state, "messages": turn["payload"]["messages"]}
            repo.append_in_transaction(connection, turn, checkpoint)
            expected.append(checkpoint)
    reopened = PostgresRepository(dsn, repo.member_id, checkpoints_runtime="nanobot")
    assert reopened.checkpoints.load_chain(101) == tuple(expected)
    peer = PostgresRepository(dsn, member(), checkpoints_runtime="nanobot")
    rejects(CheckpointError, 503, peer.checkpoints.load_chain, 101)
    # A failure far behind the newest page must still block an exact restore.
    try:
        with repo.connection(write=True) as connection:
            # Commit only the corruption while testing, so the regular loader
            # reads the changed row through a separate scope-bound connection.
            connection.execute("UPDATE agent_demo.checkpoints SET digest = %s WHERE member_id = %s AND event_id = %s",
                               (bytes(32), repo.member_id, "nanobot:page-3"))
        error = rejects(CheckpointError, 503, reopened.checkpoints.load_chain, 101)
        assert error.reason == "invalid"
    finally:
        with repo.connection(write=True) as connection:
            connection.execute("DELETE FROM agent_demo.checkpoints WHERE member_id = %s", (repo.member_id,))
            connection.execute("DELETE FROM agent_demo.turns WHERE member_id = %s", (repo.member_id,))
            connection.execute("DELETE FROM agent_demo.members WHERE member_id = %s", (repo.member_id,))


def mixed_checkpoint(dsn):
    member_id = member()
    repo = PostgresRepository(dsn, member_id, admission=True, mixed_native=True)
    session = {"generation": uuid4().hex, "createdAt": "2026-01-01T00:00:00+00:00",
               "updatedAt": "2026-01-01T00:00:00+00:00", "lastArchived": 0, "metadata": {}, "providerState": None}
    turns, snapshots = [], []
    for number, runtime in enumerate(("nanobot", "picoclaw", "nanobot"), 1):
        request = identity(f"Mixed fixture turn {number}.", runtime)
        grant = repo.admission.claim(request, number - 1)
        owner = grant["ownerToken"]
        repo.admission.start(request, owner)
        turn = event(grant, request, f"Mixed fixture turn {number}.", runtime)
        messages = turn["payload"]["messages"]
        if number == 3:
            messages = turns[1]["payload"]["messages"] + messages
        state = (native_state(turn) if runtime == "picoclaw" else
                 {"format": COMPLETED_SESSION_FORMAT, "start": 2 if number == 3 else 0,
                  "state": session, "messages": messages})
        repo.admission.complete(request, owner, number - 1, turn, state)
        turns.append(turn)
        snapshots.append(state)

    reopened = PostgresRepository(dsn, member_id, admission=True, mixed_native=True)
    request = identity("Next mixed turn.", "nanobot")
    owner = reopened.admission.claim(request, 3)["ownerToken"]
    reopened.admission.start(request, owner)
    reader = reopened.mixed_checkpoints
    with patch("postgres_checkpoints.MAX_PAGE_TURNS", 1):
        nano = reader.load_mixed("nanobot", 3, request, owner)
        pico = reader.load_mixed("picoclaw", 3, request, owner)
    assert nano.native_state == (snapshots[0], snapshots[2]) and nano.checkpoint_turn == 3
    assert pico.native_state == {**snapshots[1], "messages": snapshots[1]["messages"] + turns[2]["payload"]["messages"]}
    assert pico.checkpoint_turn == 2
    rejects(CheckpointError, 409, reader.load_mixed, "nanobot", 2, request, owner)
    rejects(CheckpointError, 409, reader.load_mixed, "nanobot", 3, request, str(uuid4()))
    rejects(CheckpointError, 409, reader.load_mixed, "nanobot", 3, {**request, "inputHash": "f" * 64}, owner)
    peer = PostgresRepository(dsn, member(), admission=True, mixed_native=True)
    rejects(CheckpointError, 409, peer.mixed_checkpoints.load_mixed, "nanobot", 3, request, owner)

    # Deliberately damage only the fixtures. Missing or corrupt same-runtime
    # state must never fall back to a public transcript.
    with repo.connection(write=True) as connection:
        connection.execute("UPDATE agent_demo.checkpoints SET digest = %s WHERE member_id = %s AND event_id = %s",
                           (bytes(32), member_id, turns[1]["eventId"]))
        connection.execute("DELETE FROM agent_demo.checkpoints WHERE member_id = %s AND event_id = %s",
                           (member_id, turns[2]["eventId"]))
    assert rejects(CheckpointError, 503, reader.load_mixed, "picoclaw", 3, request, owner).reason == "invalid"
    assert rejects(CheckpointError, 409, reader.load_mixed, "nanobot", 3, request, owner).reason == "absent"
    with repo.connection(write=True) as connection:
        connection.execute("DELETE FROM agent_demo.turns WHERE member_id = %s AND turn = 3", (member_id,))
    assert rejects(CheckpointError, 503, reader.load_mixed, "nanobot", 3, request, owner).reason == "pending"

    # Expire the lease immediately after the checked-page work. A read for an
    # intact empty tail must check the real database clock again before release.
    empty = PostgresRepository(dsn, member(), admission=True, mixed_native=True)
    pending = identity("Check post-read lease.", "nanobot")
    granted = empty.admission.claim(pending, 0)
    empty.admission.start(pending, granted["ownerToken"])
    check_page = empty.mixed_checkpoints._checked_page

    def expire_after_read(*args):
        page = check_page(*args)
        with empty.connection(write=True) as connection:
            connection.execute(
                "UPDATE agent_demo.turn_attempts SET deadline = clock_timestamp() - interval '1 second' "
                "WHERE member_id = %s AND request_id = %s AND owner_token = %s",
                (empty.member_id, pending["requestId"], granted["ownerToken"]),
            )
        return page

    with patch.object(empty.mixed_checkpoints, "_checked_page", side_effect=expire_after_read):
        rejects(CheckpointError, 409, empty.mixed_checkpoints.load_mixed,
                "nanobot", 0, pending, granted["ownerToken"])


def one_winner(left, right, operation):
    barrier = Barrier(2, timeout=10)
    def attempt(repo):
        barrier.wait()
        try:
            operation(repo)
            return "saved"
        except RepositoryError as error:
            assert error.status == 409, (error.status, str(error))
            return "conflict"
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(attempt, (left, right))) == ["conflict", "saved"]


def compare_and_write(dsn):
    first, other = member(), member()
    with ThreadPoolExecutor(max_workers=3) as pool:
        left, right, isolated = pool.map(lambda owner: PostgresRepository(dsn, owner), (first, first, other))
    one_winner(left, right, lambda repo: repo.append(event(
        {"eventId": uuid4().hex, "turnNumber": 1}, identity("Competing turn."), "Competing turn.",
    )))
    one_winner(left, right, lambda repo: repo.replace_workspace({"revision": 0, "files": {"USER.md": uuid4().hex}}))
    assert right.head() == 1 and right.read_workspace()["revision"] == 1
    assert isolated.head() == 0 and isolated.read_workspace() == {"revision": 0, "files": {}}

    scope = {"runtime": "zeroclaw"}
    before = left.store_memory({"key": "preference", "content": "Synthetic coffee"}, scope)
    after = right.store_memory({"key": "preference", "content": "Synthetic tea"}, scope)
    assert after["createdAt"] == before["createdAt"] and after["updatedAt"] > before["updatedAt"]
    assert left.recall_memory(scope | {"query": "TEA"}) == {"memories": [after]}
    assert isolated.recall_memory(scope) == left.recall_memory({"runtime": "picoclaw"}) == {"memories": []}
    assert left.forget_memory(scope | {"key": "preference"}) == {"removed": True}
    assert right.recall_memory(scope) == {"memories": []}


def main():
    dsn = os.environ.get("ACTIONBASE_DEMO_POSTGRES_DSN")
    if not dsn:
        raise SystemExit("Set ACTIONBASE_DEMO_POSTGRES_DSN to an isolated PostgreSQL fixture.")
    admission_and_checkpoint(dsn)
    mixed_checkpoint(dsn)
    fixed_nanobot_checkpoint_pages(dsn)
    compare_and_write(dsn)
    print("PostgreSQL direct contract passed admission recovery and fencing, mixed and fixed native restore, atomicity, and scoped storage.")


if __name__ == "__main__":
    main()

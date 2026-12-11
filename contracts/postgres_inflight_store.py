#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0", "psycopg[binary]==3.3.2"]
# ///
"""Verify the private in-flight Nanobot boundary against disposable PostgreSQL."""

import asyncio
from copy import deepcopy
from unittest.mock import patch
import os

from postgres_store import PostgresRepository, identity, member, rejects
from nanobot_inflight import FORMAT, ReadBoundaryError
from turn_admission import AdmissionError
from turn_tool_checkpoint import snapshot


PROMPT = "Read my saved preference."
MODEL = "demo-model"
CREDENTIAL = "local-test-credential-canary"


def admitted(repo, request, *, start=True):
    grant = repo.admission.claim(request, 0)
    if start:
        repo.admission.start(request, grant["ownerToken"])
    return request, grant["ownerToken"], grant["eventId"], PROMPT, MODEL


def expire(repo, args, *, effects=False):
    with repo.connection(write=True) as connection:
        repo.lock_member(connection)
        updated = connection.execute("""
            UPDATE agent_demo.turn_attempts SET deadline = clock_timestamp() - interval '1 second', has_effects = %s
            WHERE member_id = %s AND request_id = %s AND owner_token = %s
        """, (effects, repo.member_id, args[0]["requestId"], args[1]))
        assert updated.rowcount == 1


def stored(repo, request):
    with repo.connection() as connection:
        return connection.execute("""
            SELECT attempt.tool_checkpoint_digest, checkpoint.state
            FROM agent_demo.turn_attempts AS attempt
            LEFT JOIN agent_demo.turn_tool_checkpoints AS checkpoint USING (member_id, request_id)
            WHERE attempt.member_id = %s AND attempt.request_id = %s
        """, (repo.member_id, request["requestId"])).fetchone()


def save(repo, args, state):
    asyncio.run(repo.inflight_checkpoint.save(*args, FORMAT, state))


def new_repo(dsn, member_id=None):
    return PostgresRepository(dsn, member_id or member(), admission=True, checkpoints_runtime="nanobot",
                              recover_nanobot_read=True, inflight_secrets=(CREDENTIAL,))


def verify(dsn):
    repo = new_repo(dsn)
    request = identity(PROMPT, "nanobot")
    args = admitted(repo, request, start=False)
    read = repo.inflight_checkpoint.read
    rejects(ReadBoundaryError, 409, read, *args)
    repo.admission.start(request, args[1])
    assert read(*args) is None
    state = snapshot(args[2], PROMPT)
    sensitive = deepcopy(state)
    sensitive["runtimeCheckpoint"]["completed_tool_results"][0]["content"] = CREDENTIAL
    rejects(ReadBoundaryError, 409, save, repo, args, sensitive)
    invalid = deepcopy(state)
    invalid["runtimeCheckpoint"]["assistant_message"]["tool_calls"][0]["function"]["name"] = "write_file"
    rejects(ReadBoundaryError, 409, save, repo, args, invalid)
    save(repo, args, state)
    save(repo, args, state)
    assert read(*args) == {"format": FORMAT, "state": state}
    assert repo.head() == 0
    rejects(ReadBoundaryError, 409, save, repo, args, snapshot(args[2], PROMPT))
    for invalid_args in ((request, "wrong-owner", *args[2:]),
                         (request, args[1], "wrong-event", *args[3:]),
                         (request, args[1], args[2], "different prompt", args[4])):
        rejects(ReadBoundaryError, 409, read, *invalid_args)
    rejects(AdmissionError, 409, repo.admission.replace_workspace, args[1],
            {"revision": 0, "files": {"USER.md": "must never be written"}})
    assert repo.read_workspace()["revision"] == 0
    peer = new_repo(dsn)
    rejects(ReadBoundaryError, 409, peer.inflight_checkpoint.read, *args)

    expire(repo, args)
    reopened = new_repo(dsn, repo.member_id)
    assert reopened.admission.recover(request, 0)["hasEffects"] is False
    resumed = admitted(reopened, request)
    assert resumed[1] != args[1] and resumed[2] == args[2]
    rejects(ReadBoundaryError, 409, reopened.inflight_checkpoint.read, *args)
    assert reopened.inflight_checkpoint.read(*resumed) == {"format": FORMAT, "state": state}
    turn = {"eventId": resumed[2], "turnNumber": 1, "payload": {
        "runtime": "nanobot", "requestId": request["requestId"], "messages": [
            {"role": "user", "content": PROMPT}, {"role": "assistant", "content": "Fixture reply."},
        ],
    }}
    reopened.admission.complete(request, resumed[1], 0, turn, None)
    assert stored(repo, request) == (None, None) and reopened.head() == 1
    assert state["runtimeCheckpoint"]["completed_tool_results"][0]["content"] not in str(reopened.read_window(1, 1))

    # Move the lease clock beyond its deadline after writing the checkpoint
    # but before commit. Both writes must roll back when the final fence fails.
    candidate = new_repo(dsn)
    attempt = identity(PROMPT, "nanobot")
    fields = admitted(candidate, attempt)
    transport = candidate.inflight_checkpoint
    bound = transport._bound_attempt
    checks = 0

    def expire_after_write(connection, *args):
        nonlocal checks
        checks += 1
        if checks == 2:
            connection.execute(
                "UPDATE agent_demo.turn_attempts SET deadline = clock_timestamp() - interval '1 second' "
                "WHERE member_id = %s AND request_id = %s AND owner_token = %s",
                (candidate.member_id, attempt["requestId"], fields[1]),
            )
        return bound(connection, *args)

    with patch.object(transport, "_bound_attempt", side_effect=expire_after_write):
        rejects(ReadBoundaryError, 409, save, candidate, fields, snapshot(fields[2], PROMPT))
    assert checks == 2 and stored(candidate, attempt) == (None, None)
    assert transport.read(*fields) is None

    for retirement in ("release", "takeover", "effectful-expiry", "missing-sidecar"):
        candidate = new_repo(dsn)
        attempt = identity(PROMPT, "nanobot")
        fields = admitted(candidate, attempt)
        save(candidate, fields, snapshot(fields[2], PROMPT))
        if retirement == "release":
            candidate.admission.release(attempt, fields[1])
        elif retirement == "takeover":
            expire(candidate, fields)
            candidate.admission.recover(attempt, 0)
            successor = admitted(candidate, identity(PROMPT, "nanobot"))
            assert candidate.inflight_checkpoint.read(*successor) is None
        elif retirement == "effectful-expiry":
            # Corrupt only the synthetic attempt to exercise fail-closed cleanup.
            # Normal writes cannot set this flag while a saved read exists.
            expire(candidate, fields, effects=True)
            assert candidate.admission.recover(attempt, 0)["hasEffects"] is True
        else:
            with candidate.connection(write=True) as connection:
                connection.execute("DELETE FROM agent_demo.turn_tool_checkpoints WHERE member_id = %s",
                                   (candidate.member_id,))
            assert rejects(ReadBoundaryError, 503, candidate.inflight_checkpoint.read, *fields).preserve_attempt
            rejects(ReadBoundaryError, 503, save, candidate, fields, snapshot(fields[2], PROMPT))
            candidate.admission.release(attempt, fields[1])
        assert stored(candidate, attempt) == (None, None), retirement


if __name__ == "__main__":
    dsn = os.environ.get("ACTIONBASE_DEMO_POSTGRES_DSN")
    if not dsn:
        raise SystemExit("Set ACTIONBASE_DEMO_POSTGRES_DSN to an isolated PostgreSQL fixture.")
    verify(dsn)
    print("PostgreSQL in-flight contract passed owner fencing, exact replay, cleanup, privacy, and scoped recovery.")

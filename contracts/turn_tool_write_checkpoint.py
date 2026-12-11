#!/usr/bin/env python3
"""Verify atomic workspace write recovery after a real authority crash."""

from copy import deepcopy
import json
from secrets import randbits
from signal import SIGKILL
from time import sleep

from immutable_edge import expect
from turn_tool_checkpoint import TABLE, ToolCheckpointContract, main, request_identity, snapshot


FORMAT = "nanobot-0.5.0-write-checkpoint-v1"
CONTENT = "Synthetic Korean 한글 and rocket 🚀"
READ = "tool-checkpoint-read"
SAVE = "tool-checkpoint-save"


def write_snapshot(event_id, message, *, path="memory/MEMORY.md", content=CONTENT):
    state = snapshot(event_id, message)
    checkpoint = state["runtimeCheckpoint"]
    function = checkpoint["assistant_message"]["tool_calls"][0]["function"]
    function.update(name="write_file", arguments=json.dumps({"path": path, "content": content}))
    checkpoint["completed_tool_results"][0].update(
        name="write_file", content=f"Successfully wrote {len(content)} characters to {path}",
    )
    return state


class ToolWriteCheckpointContract(ToolCheckpointContract):
    def workspace(self, member, status=200, *, replacement=None):
        return self.request(f"/agent-store/v1/workspaces/{member}", status,
                            method="PUT" if replacement is not None else "GET", data=replacement)

    def run(self):
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        member, peer, unknown = (randbits(60) + 1 for _ in range(3))
        text = "Write the synthetic workspace note."
        identity = request_identity(text)
        claim = {**identity, "throughTurn": 0}
        baseline = {"revision": 1, "files": {"USER.md": "Keep this document."}}
        expected = {"revision": 2, "files": {**baseline["files"], "MEMORY.md": CONTENT}}
        saved = {"status": "saved", "workspaceRevision": 2}
        with self.authority("before-write-crash") as authority:
            self.workspace(member, replacement={"revision": 0, "files": baseline["files"]})
            event_id, owner = self.start(member, identity)
            state = write_snapshot(event_id, text)
            payload = {**owner, "format": FORMAT, "workspaceRevision": 1, "state": state}
            self.call(member, SAVE, 401, payload, session=False)
            wrong_result = deepcopy(payload)
            wrong_result["state"]["runtimeCheckpoint"]["completed_tool_results"][0]["content"] = "wrong"
            self.call(member, SAVE, 400, wrong_result)
            self.call(member, SAVE, 409, {**payload, "workspaceRevision": 0})
            expect(self.workspace(member), baseline, "conflicted write left exact workspace bytes")
            expect(self.call(member, READ, 200, owner), {"status": "absent"}, "conflicted write saved no frame")
            expect(self.call(member, SAVE, 200, payload), saved, "atomic write receipt")
            expect(self.call(member, SAVE, 200, payload), saved, "exact same receipt after retry")
            self.call(member, SAVE, 409, {**payload, "workspaceRevision": 2})
            self.call(member, SAVE, 409, {**payload, "state": write_snapshot(event_id, text, content="changed")})
            expect(self.workspace(member), expected, "one revision with non-target file preserved")
            self.call(peer, READ, 409, owner)
            self.request(f"{TABLE}/edges/get?source={member}&target=active", 403)
            self.call(member, "release", 409, {**owner, "noEffects": True})
            self.call(member, "claim", 409, {**request_identity("other"), "throughTurn": 0})
            expect(self.end_offset(), 0, "managed effect alone publishes no Kafka turn")
            authority.kill()
            expect(authority.wait(timeout=10), -SIGKILL, "authority lost without graceful shutdown")

        sleep(self.lease_seconds + 0.2)
        with self.authority("after-write-crash"):
            expect(self.workspace(member), expected, "cold workspace preserves committed bytes")
            self.call(member, "recover", 409, claim)
            grant = self.call(member, "claim", 200, claim)
            expect(grant["eventId"], event_id, "same request keeps the original event")
            expect(grant["ownerToken"] != owner["ownerToken"], True, "new owner replaces expired lease")
            successor = {**identity, "ownerToken": grant["ownerToken"]}
            self.call(member, READ, 409, owner)
            self.call(member, "release", 409, {**successor, "noEffects": True})
            self.call(member, "start", 200, successor)
            expected_read = {"format": FORMAT, "state": state, "workspaceRevision": 2}
            expect(self.call(member, READ, 200, successor), expected_read, "cold exact native tool receipt")
            expect(self.call(member, SAVE, 200, {**payload, **successor}), saved, "successor exact replay")
            self.call(member, SAVE, 409, payload)
            self.verify_completed(member, claim, successor, event_id, text, expected)
            self.verify_unknown_effect(unknown)

    def verify_completed(self, member, claim, successor, event_id, text, expected):
        self.request(f"/agent-store/internal/v1/admission/{member}/workspace", 409,
                     method="PUT", owner_token=successor["ownerToken"], data=expected)
        event = {"eventId": event_id, "turnNumber": 1, "payload": {
            "requestId": claim["requestId"], "runtime": "nanobot",
            "messages": [{"role": "user", "content": text}, {"role": "assistant", "content": "Finished."}],
        }}
        self.call(member, "complete", 409, {**successor, "event": event})
        receipt = self.call(member, "complete", 200, {**successor, "event": event, "workspaceRevision": 2})
        expect(receipt["workspaceRevision"], 2, "completion carries atomic effect revision")
        expect(self.call(member, "recover", 200, claim), receipt, "exact completion replay")
        self.call(member, READ, 409, successor)
        expect(self.end_offset(), 1, "completion publishes one record")
        expect(self.workspace(member), expected, "resume does not repeat the workspace write")

    def verify_unknown_effect(self, member):
        identity = request_identity("Legacy managed effect.")
        _, owner = self.start(member, identity)
        mutation = {"revision": 0, "files": {"USER.md": CONTENT}}
        self.request(f"/agent-store/internal/v1/admission/{member}/workspace", 200,
                     method="PUT", owner_token=owner["ownerToken"], data=mutation)
        self.call(member, READ, 409, owner)
        sleep(self.lease_seconds + 0.2)
        expect(self.call(member, "claim", 200, {**identity, "throughTurn": 0}),
               {"status": "interrupted", "turnNumber": 1, "hasEffects": True}, "unknown effects remain interrupted")
        expect(self.workspace(member), {**mutation, "revision": 1}, "legacy effects remain durable")


if __name__ == "__main__":
    main(ToolWriteCheckpointContract)

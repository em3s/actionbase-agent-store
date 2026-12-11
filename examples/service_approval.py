"""Validate a Calendar approval outcome against its originating native turn."""

from hashlib import sha256
import json
import re

from zeroclaw_snapshot import CALENDAR_PROPOSAL_TOOL_NAME, calendar_proposal_result, unique_fields, validate_snapshot


DOMAIN = "approval-result-v1"
ID = re.compile(r"[0-9a-f]{32}")
FIELDS = {"requestId", "throughTurn", "originRequestId", "originTurn", "approvalId", "outcome"}
OUTCOMES = ("succeeded", "denied", "failed", "unknown")


def approval_request(value):
    if not isinstance(value, dict) or value.keys() != FIELDS:
        raise ValueError("Invalid approval outcome.")
    request_id, origin, approval = (value[name] for name in ("requestId", "originRequestId", "approvalId"))
    if any(not isinstance(value, str) or not ID.fullmatch(value) for value in (request_id, origin, approval)):
        raise ValueError("Invalid approval identity.")
    derived = sha256(f"{DOMAIN}:{origin}:{approval}".encode("ascii")).hexdigest()[:32]
    if request_id != derived or request_id == origin:
        raise ValueError("Invalid approval result request ID.")
    through, origin_turn, outcome = (value[name] for name in ("throughTurn", "originTurn", "outcome"))
    if (type(through) is not int or type(origin_turn) is not int
            or not 1 <= origin_turn <= through < 2**63 - 1 or outcome not in OUTCOMES):
        raise ValueError("Invalid approval cursor or outcome.")
    identity = {name: value[name] for name in ("approvalId", "originRequestId", "originTurn", "outcome")}
    return json.dumps(identity, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def matches_proposal(state, messages, approval_id):
    frames = validate_snapshot(state)
    boundary = next(index for index in range(len(frames) - 1, -1, -1) if frames[index]["role"] == "user")
    latest = frames[boundary:]
    if [latest[0], latest[-1]] != messages:
        raise ValueError("Approval origin projection and checkpoint differ.")
    if len(latest) != 4:
        return False
    assistant, tool = latest[1:3]
    call = assistant["tool_calls"][0]
    if call["function"]["name"] != CALENDAR_PROPOSAL_TOOL_NAME or tool["tool_call_id"] != call["id"]:
        return False
    result = calendar_proposal_result(json.loads(tool["content"], object_pairs_hook=unique_fields))
    return result["approvalId"] == approval_id

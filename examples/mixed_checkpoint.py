"""Restore native session state at one member's admitted conversation cursor."""

from dataclasses import dataclass
from http.client import HTTPException
from itertools import chain
import json
import re
from time import monotonic
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, build_opener

from claw_adapters.picoclaw_snapshot import FORMAT as PICOCLAW_FORMAT
from nanobot_checkpoint import (
    CheckpointError, MAX_CHAIN_SECONDS, MAX_DISPLAY_BYTES, MAX_NATIVE_TURNS,
    _NoRedirect, _encode, _event_id, _http_failure, _native_turn, _pico_snapshot,
)
from nanobot_session import (
    COMPLETED_SESSION_FORMAT, MAX_COMPLETED_TURN_BYTES, MAX_RESTORED_MESSAGES,
    MAX_RESTORED_SESSION_BYTES, _decode_turn,
)


FORMATS = {"nanobot": COMPLETED_SESSION_FORMAT, "picoclaw": PICOCLAW_FORMAT}
MAX_PAGE_TURNS = 16
MAX_PAGE_BYTES = 1024 * 1024
MAX_READ_BYTES = MAX_RESTORED_SESSION_BYTES + MAX_DISPLAY_BYTES
MAX_SCAN_TURNS = 4096
_HASH = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True)
class MixedRestore:
    native_state: tuple[dict, ...] | dict | None
    gap_messages: tuple[dict, ...]
    checkpoint_turn: int


def _stale():
    return CheckpointError(409, "stale", "The native restore plan does not match the admitted turn.")


def _limit():
    return CheckpointError(413, "limit", "The mixed native continuation exceeds its restore limit.")


def _provenance(row, turn, turn_key):
    return (isinstance(row, dict) and type(row.get(turn_key)) is int and row[turn_key] == turn
            and _event_id(row.get("eventId")))


def _validate_page(page, identity, upper):
    if (not isinstance(page, dict) or page.keys() != {*identity, "checkpoint", "gap", "beforeTurn"}
            or type(page["throughTurn"]) is not int or any(page[key] != value for key, value in identity.items())
            or not isinstance(page["gap"], list)):
        raise _stale()
    checkpoint, gap, before = page["checkpoint"], page["gap"], page["beforeTurn"]
    first = upper - len(gap) + 1
    if checkpoint is not None:
        first -= 1
        if (not _provenance(checkpoint, first, "turnNumber")
                or checkpoint.keys() != {"runtime", "format", "turnNumber", "eventId", "state"}
                or checkpoint["runtime"] != identity["runtime"] or checkpoint["format"] != identity["format"]):
            raise _stale()
    count = len(gap) + int(checkpoint is not None)
    if (count > MAX_PAGE_TURNS or (upper > 0 and (count == 0 or first < 1))
            or (upper == 0 and count != 0)
            or (before is not None and type(before) is not int)
            or before != (first if first > 1 else None)):
        raise _stale()
    return checkpoint, gap, before, count


def _public_messages(row, turn, runtime):
    if not _provenance(row, turn, "turn") or row.keys() != {"turn", "eventId", "payload"}:
        raise _stale()
    payload = row["payload"]
    other = "picoclaw" if runtime == "nanobot" else "nanobot"
    if not isinstance(payload, dict) or payload.get("runtime") != other:
        raise _stale()
    messages = payload.get("messages")
    if not isinstance(messages, list) or len(messages) != 2:
        raise _stale()
    for message, role in zip(messages, ("user", "assistant"), strict=True):
        if (not isinstance(message, dict) or message.keys() != {"role", "content"}
                or message["role"] != role or not isinstance(message["content"], str)):
            raise _stale()
    return messages


def _nanobot_restore(segments, initial_gap):
    checkpoints = []
    count, total_bytes, generation = 0, 0, None
    gap = initial_gap
    for record, next_gap in reversed(segments):
        state = record["state"]
        _native_turn(state)
        try:
            size, messages, header = _decode_turn(state, count, generation)
        except ValueError:
            raise _stale() from None
        # Each earlier foreign gap must already be in its following delta.
        # Append only the final gap, after the newest native checkpoint.
        if messages[:len(gap)] != list(gap):
            raise _stale()
        count += len(messages)
        total_bytes += size
        generation = header["generation"]
        checkpoints.append(state)
        gap = next_gap

    gap_bytes = len(_encode(gap))
    if (count + len(gap) + 2 > MAX_RESTORED_MESSAGES
            or total_bytes + gap_bytes > MAX_RESTORED_SESSION_BYTES
            or gap_bytes >= MAX_COMPLETED_TURN_BYTES):
        raise _limit()
    return MixedRestore(tuple(checkpoints), gap, segments[0][0]["turnNumber"] if segments else 0)


def _picoclaw_restore(checkpoint, gap):
    if checkpoint is None and not gap:
        return MixedRestore(None, (), 0)
    state = checkpoint["state"] if checkpoint is not None else {"format": PICOCLAW_FORMAT, "messages": [], "summary": ""}
    _pico_snapshot(state)
    merged = {**state, "messages": [*state["messages"], *gap]}
    _pico_snapshot(merged)
    return MixedRestore(merged, (), checkpoint["turnNumber"] if checkpoint is not None else 0)


def restore_mixed_tail(runtime, through_turn, read_page):
    """Assemble a plan from a reader already scoped to the admitted owner and cursor."""
    if (not isinstance(runtime, str) or runtime not in FORMATS
            or type(through_turn) is not int or not 0 <= through_turn < 2**63 - 1):
        raise _stale()
    expected = {"throughTurn": through_turn, "runtime": runtime, "format": FORMATS[runtime]}
    deadline = monotonic() + MAX_CHAIN_SECONDS
    before, upper = None, through_turn
    seen_ids, segments, gap_pages = set(), [], []
    read_bytes, scanned = 0, 0
    while True:
        page, size = read_page(before, deadline)
        if type(size) is not int or not 0 < size <= MAX_PAGE_BYTES:
            raise _limit()
        checkpoint, gap, before, count = _validate_page(page, expected, upper)
        read_bytes += size
        scanned += count
        if read_bytes > MAX_READ_BYTES or scanned > MAX_SCAN_TURNS:
            raise _limit()

        rows = []
        for turn, row in enumerate(gap, upper - len(gap) + 1):
            rows.extend(_public_messages(row, turn, runtime))
        records = gap if checkpoint is None else [checkpoint, *gap]
        for record in records:
            event_id = record["eventId"]
            if event_id in seen_ids:
                raise _stale()
            seen_ids.add(event_id)
        gap_pages.append(rows)
        if checkpoint is not None or before is None:
            messages = tuple(chain.from_iterable(reversed(gap_pages)))
            if runtime == "picoclaw":
                return _picoclaw_restore(checkpoint, messages)
            if checkpoint is not None:
                segments.append((checkpoint, messages))
                if len(segments) > MAX_NATIVE_TURNS:
                    raise _limit()
                gap_pages.clear()
                messages = ()
            if before is None:
                return _nanobot_restore(segments, messages)
        upper = before - 1


class MixedCheckpointTransport:
    def __init__(self, base_url, member_id, session_token, admission_token, *, timeout=10):
        endpoint = urlsplit(base_url)
        if (endpoint.scheme not in {"http", "https"} or not endpoint.hostname or endpoint.username is not None
                or endpoint.query or endpoint.fragment):
            raise ValueError("Configure a valid Actionbase server URL for native checkpoints.")
        if type(member_id) is not int or not 1 <= member_id < 2**63:
            raise ValueError("Configure a valid member ID for native checkpoints.")
        for token in (session_token, admission_token):
            if not isinstance(token, str) or not token or any(not 33 <= ord(char) <= 126 for char in token):
                raise ValueError("Configure valid host credentials for mixed native checkpoints.")
        self._url = f"{base_url.rstrip('/')}/agent-store/internal/v1/admission/{member_id}/tail"
        self._headers = {"Authorization": f"Bearer {admission_token}",
                         "X-Actionbase-Session": f"Bearer {session_token}", "Content-Type": "application/json"}
        self._timeout = timeout

    def _read_page(self, body, deadline):
        timeout = min(self._timeout, deadline - monotonic())
        if timeout <= 0:
            raise CheckpointError(503, "unavailable", "The mixed native checkpoint read timed out.")
        request = Request(self._url, data=_encode(body), method="POST", headers=self._headers)
        try:
            with build_opener(_NoRedirect()).open(request, timeout=timeout) as response:
                data, status = response.read(MAX_PAGE_BYTES + 1), response.status
        except HTTPError as error:
            with error:
                try:
                    detail = json.loads(error.read(4096))
                except (OSError, HTTPException, ValueError, RecursionError):
                    detail = None
            message = detail.get("message") if isinstance(detail, dict) else None
            if error.code == 503 and message == "Durable conversation tail is awaiting apply":
                raise CheckpointError(503, "pending", "The native checkpoint has not been durably applied yet.") from None
            raise _http_failure(error.code, message, read_checkpoint=True) from None
        except (OSError, HTTPException, ValueError):
            raise CheckpointError(503, "unavailable", "Actionbase could not confirm the mixed native checkpoint read.") from None
        if len(data) > MAX_PAGE_BYTES:
            raise _limit()
        if monotonic() > deadline:
            raise CheckpointError(503, "unavailable", "The mixed native checkpoint read timed out.")
        try:
            if status != 200:
                raise ValueError
            return json.loads(data), len(data)
        except (ValueError, RecursionError):
            raise CheckpointError(502, "invalid", "Actionbase returned an invalid mixed native checkpoint response.") from None

    def load_mixed(self, runtime, through_turn, identity, owner):
        """Return a private, bounded plan for the active owner's exact cursor."""
        if (not isinstance(identity, dict) or identity.keys() != {"requestId", "inputHash"}
                or not _event_id(identity["requestId"]) or not isinstance(identity["inputHash"], str)
                or not _HASH.fullmatch(identity["inputHash"]) or not _event_id(owner)):
            raise _stale()

        def read_page(before, deadline):
            payload = {**identity, "ownerToken": owner, "throughTurn": through_turn,
                       "runtime": runtime, "format": FORMATS[runtime]}
            if before is not None:
                payload["beforeTurn"] = before
            return self._read_page(payload, deadline)

        return restore_mixed_tail(runtime, through_turn, read_page)

"""Private Actionbase host transport for completed nanobot continuation records."""

import json
import os
import re
from http.client import HTTPException
from time import monotonic
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from nanobot_session import (
    COMPLETED_SESSION_FORMAT,
    MAX_COMPLETED_TURN_BYTES,
    MAX_RESTORED_MESSAGES,
    MAX_RESTORED_SESSION_BYTES,
)


TOKEN_ENV = "ACTIONBASE_AGENT_STORE_SESSION_TOKEN"
MAX_NATIVE_TURNS = 100
MAX_CHAIN_SECONDS = 15
MAX_EVENT_BYTES = 512 * 1024
MAX_DISPLAY_BYTES = 4 * 1024 * 1024
_RUNTIME = "nanobot"
_EVENT_ID = re.compile(r"[a-zA-Z0-9._:-]{1,128}")


class CheckpointError(RuntimeError):
    """A private continuation operation failed without exposing the server body."""

    def __init__(self, status, reason, message, *, delivery_uncertain=False):
        super().__init__(message)
        self.status = status
        self.reason = reason
        self.delivery_uncertain = delivery_uncertain


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        return None


def _encode(value):
    try:
        return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, UnicodeError, ValueError, RecursionError):
        raise CheckpointError(502, "invalid", "Invalid native nanobot checkpoint data.") from None


def _native_turn(state):
    if not (isinstance(state, dict) and state.get("format") == COMPLETED_SESSION_FORMAT
            and type(state.get("start")) is int and state["start"] >= 0
            and isinstance(state.get("messages"), list) and state["messages"]
            and isinstance(state.get("state"), dict)):
        raise CheckpointError(502, "invalid", "Invalid native nanobot checkpoint data.")
    size = len(_encode(state))
    if size > MAX_COMPLETED_TURN_BYTES:
        raise CheckpointError(413, "limit", "The native nanobot checkpoint exceeds its size limit.")
    return size


def _event_id(value):
    return isinstance(value, str) and _EVENT_ID.fullmatch(value) is not None


def _http_failure(status, detail, *, read_checkpoint):
    if status == 409 and read_checkpoint:
        if detail == "Native checkpoint is unavailable for this turn":
            return CheckpointError(409, "absent", "This turn has no native nanobot checkpoint.")
        if detail == "Native checkpoint format is not supported":
            return CheckpointError(409, "unsupported", "The native checkpoint format is unavailable.")
        return CheckpointError(409, "stale", "The native checkpoint does not match the committed turn.")
    if status == 503 and read_checkpoint and detail == "Native checkpoint turn is awaiting durable apply":
        return CheckpointError(503, "pending", "The native checkpoint has not been durably applied yet.")
    if status == 413:
        return CheckpointError(413, "limit", "The native nanobot checkpoint exceeds its size limit.")
    if status in {401, 403}:
        return CheckpointError(503, "authorization", "The native checkpoint service could not authorize the host.")
    if status == 404:
        return CheckpointError(503, "unavailable", "The native checkpoint service is unavailable.")
    return CheckpointError(status if 400 <= status < 600 else 502, "unavailable",
                           "Actionbase could not confirm the native checkpoint operation.")


class NanobotCheckpointTransport:
    """Attach and restore exact Actionbase event records for one configured member."""

    def __init__(self, base_url, member_id, token, *, timeout=10):
        endpoint = urlsplit(base_url)
        if (not endpoint.hostname or endpoint.scheme not in {"http", "https"}
                or endpoint.username is not None or endpoint.query or endpoint.fragment):
            raise ValueError("Configure a valid Actionbase server URL for native checkpoints.")
        if type(member_id) is not int or not 1 <= member_id < 2**63:
            raise ValueError("Configure a valid member ID for native checkpoints.")
        if (not isinstance(token, str) or not token
                or any(not 33 <= ord(character) <= 126 for character in token)):
            raise ValueError("Configure a valid bearer credential for native checkpoints.")
        base = base_url.rstrip("/")
        self._session_url = f"{base}/agent-store/internal/v1/sessions/{member_id}"
        self._history_url = f"{base}/agent-store/v1/conversations/{member_id}/turns"
        self._token = token
        self._timeout = timeout

    @classmethod
    def from_environment(cls, base_url, member_id):
        token = os.getenv(TOKEN_ENV)
        return cls(base_url, member_id, token) if token is not None else None

    def _request(self, url, *, method="GET", body=None, response_limit, private=True,
                 read_checkpoint=False, deadline=None):
        headers = {"Authorization": f"Bearer {self._token}"} if private else {}
        if body is not None:
            headers["Content-Type"] = "application/json"
        timeout = self._timeout if deadline is None else min(self._timeout, deadline - monotonic())
        if timeout <= 0:
            raise CheckpointError(503, "unavailable", "The native checkpoint read timed out.")
        request = Request(url, data=body, headers=headers, method=method)
        try:
            with build_opener(_NoRedirect()).open(request, timeout=timeout) as response:
                data, status = response.read(response_limit + 1), response.status
        except HTTPError as error:
            with error:
                try:
                    detail = json.loads(error.read(4096))
                except (OSError, HTTPException, UnicodeError, ValueError, RecursionError):
                    detail = None
            message = detail.get("message") if isinstance(detail, dict) else None
            failure = _http_failure(error.code, message, read_checkpoint=read_checkpoint)
            failure.delivery_uncertain = method == "POST" and not 400 <= error.code < 500
            raise failure from None
        except (OSError, HTTPException, ValueError):
            raise CheckpointError(503, "unavailable", "Actionbase could not confirm the native checkpoint operation.",
                                  delivery_uncertain=method == "POST") from None
        if len(data) > response_limit:
            raise CheckpointError(413, "limit", "The native checkpoint response exceeds its size limit.",
                                  delivery_uncertain=method == "POST")
        try:
            return status, json.loads(data)
        except (UnicodeError, ValueError, RecursionError):
            raise CheckpointError(502, "invalid", "Actionbase returned an invalid native checkpoint response.",
                                  delivery_uncertain=method == "POST") from None

    def append(self, event, completed_turn):
        """Submit one event with its private suffix. The caller owns any retry."""
        if not (isinstance(event, dict) and event.keys() == {"eventId", "turnNumber", "payload"}
                and _event_id(event["eventId"]) and type(event["turnNumber"]) is int
                and 1 <= event["turnNumber"] <= MAX_NATIVE_TURNS and isinstance(event["payload"], dict)
                and event["payload"].get("runtime") == _RUNTIME):
            raise CheckpointError(409, "unsupported", "Native checkpoints require a contiguous nanobot turn.")
        _native_turn(completed_turn)
        body = _encode(event | {"checkpoint": {
            "runtime": _RUNTIME, "format": COMPLETED_SESSION_FORMAT, "state": completed_turn,
        }})
        if len(body) > MAX_EVENT_BYTES:
            raise CheckpointError(413, "limit", "The native nanobot turn exceeds its size limit.")
        status, ack = self._request(f"{self._session_url}/turns", method="POST", body=body, response_limit=4096)
        if (status != 202 or not isinstance(ack, dict) or ack.keys() != {"eventId", "cached"}
                or ack["eventId"] != event["eventId"] or type(ack["cached"]) is not bool):
            raise CheckpointError(502, "invalid", "Actionbase returned an invalid native turn acknowledgment.",
                                  delivery_uncertain=True)
        return status, ack

    def load_chain(self, through_turn, *, history=None):
        """Load an entire completed nanobot chain from turn 1, or refuse the restore."""
        if type(through_turn) is not int or not 0 <= through_turn <= MAX_NATIVE_TURNS:
            raise CheckpointError(409, "unsupported", "This native nanobot history is outside the supported window.")
        deadline = monotonic() + MAX_CHAIN_SECONDS
        if history is None and through_turn:
            query = urlencode({"limit": through_turn, "throughTurn": through_turn})
            status, response = self._request(f"{self._history_url}?{query}", private=False,
                                             response_limit=MAX_DISPLAY_BYTES, deadline=deadline)
            if status != 200 or not isinstance(response, dict):
                raise CheckpointError(502, "invalid", "Actionbase returned an invalid conversation window.")
            history = response.get("turns")
        elif history is None:
            history = ()
        if not isinstance(history, (tuple, list)) or len(history) != through_turn:
            raise CheckpointError(409, "stale", "Native checkpoints require the full ordered conversation window.")

        identities = []
        for ordinal, display in enumerate(history, 1):
            if (not isinstance(display, dict) or type(display.get("turn")) is not int or display["turn"] != ordinal
                    or not _event_id(display.get("eventId"))):
                raise CheckpointError(409, "stale", "The conversation window has an invalid checkpoint provenance.")
            if not isinstance(display.get("payload"), dict) or display["payload"].get("runtime") != _RUNTIME:
                raise CheckpointError(409, "unsupported", "Native checkpoints require nanobot for every turn.")
            identities.append(display["eventId"])

        chain, total_bytes, message_count = [], 0, 0
        for ordinal, event_id in enumerate(identities, 1):
            query = urlencode({
                "runtime": _RUNTIME, "format": COMPLETED_SESSION_FORMAT,
                "throughTurn": ordinal, "eventId": event_id,
            })
            status, record = self._request(f"{self._session_url}/checkpoint?{query}", read_checkpoint=True,
                                           response_limit=MAX_COMPLETED_TURN_BYTES + 4096, deadline=deadline)
            if (status != 200 or not isinstance(record, dict)
                    or record.keys() != {"runtime", "format", "turnNumber", "eventId", "state"}):
                raise CheckpointError(502, "invalid", "Actionbase returned an invalid native checkpoint record.")
            if (record["runtime"] != _RUNTIME or record["format"] != COMPLETED_SESSION_FORMAT
                    or type(record["turnNumber"]) is not int or record["turnNumber"] != ordinal
                    or record["eventId"] != event_id):
                raise CheckpointError(409, "stale", "The native checkpoint does not match the committed turn.")
            state = record["state"]
            total_bytes += _native_turn(state)
            if state["start"] != message_count:
                raise CheckpointError(409, "stale", "The native checkpoint chain is not contiguous.")
            message_count += len(state["messages"])
            if total_bytes > MAX_RESTORED_SESSION_BYTES or message_count > MAX_RESTORED_MESSAGES:
                raise CheckpointError(413, "limit", "This native nanobot history exceeds the restore limit.")
            chain.append(state)
        return tuple(chain)

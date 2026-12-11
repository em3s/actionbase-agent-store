"""Private Actionbase host transport for completed native session records."""

import json
import os
import re
from http.client import HTTPException
from time import monotonic
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

import browser_use_runtime
import hermes_snapshot
import openclaw_snapshot
import zeroclaw_snapshot
from claw_adapters import picoclaw_snapshot
from nanobot_session import (
    COMPLETED_SESSION_FORMAT,
    MAX_COMPLETED_TURN_BYTES,
    MAX_RESTORED_MESSAGES,
    MAX_RESTORED_SESSION_BYTES,
    _decode_turn,
    _summary_boundary,
)


TOKEN_ENV = "ACTIONBASE_AGENT_STORE_SESSION_TOKEN"
MAX_NATIVE_TURNS = 100  # Mixed-runtime v1 restore still has this bound.
MAX_NATIVE_PAGE_TURNS = 16
MAX_NATIVE_PAGE_BYTES = 1024 * 1024
MAX_CHAIN_SECONDS = 15
MAX_EVENT_BYTES = 512 * 1024
MAX_DISPLAY_BYTES = 4 * 1024 * 1024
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
        raise CheckpointError(502, "invalid", "Invalid native checkpoint data.") from None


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


def _pico_snapshot(state):
    try:
        picoclaw_snapshot.validate_snapshot(state)
    except OverflowError:
        raise CheckpointError(413, "limit", "The native PicoClaw checkpoint exceeds its size limit.") from None
    except (TypeError, ValueError, RecursionError):
        raise CheckpointError(502, "invalid", "Invalid native PicoClaw checkpoint data.") from None


def _browser_use_snapshot(state):
    try:
        browser_use_runtime.validate_snapshot(state)
    except OverflowError:
        raise CheckpointError(413, "limit", "The Browser Use checkpoint exceeds its size limit.") from None
    except (TypeError, ValueError):
        raise CheckpointError(502, "invalid", "The Browser Use checkpoint is invalid.") from None


def checkpoint_attachment(runtime, state):
    if runtime == "nanobot":
        _native_turn(state)
        format_name = COMPLETED_SESSION_FORMAT
    elif runtime == "picoclaw":
        _pico_snapshot(state)
        format_name = picoclaw_snapshot.FORMAT
    elif runtime == "browser-use":
        _browser_use_snapshot(state)
        format_name = browser_use_runtime.FORMAT
    elif runtime == "hermes":
        try:
            hermes_snapshot.validate_snapshot(state)
        except OverflowError:
            raise CheckpointError(413, "limit", "The native Hermes checkpoint exceeds its size limit.") from None
        except (TypeError, ValueError, RecursionError):
            raise CheckpointError(502, "invalid", "Invalid native Hermes checkpoint data.") from None
        format_name = hermes_snapshot.FORMAT
    elif runtime == "openclaw":
        try:
            openclaw_snapshot.validate_snapshot(state)
        except OverflowError:
            raise CheckpointError(413, "limit", "The native OpenClaw checkpoint exceeds its size limit.") from None
        except (TypeError, ValueError, RecursionError):
            raise CheckpointError(502, "invalid", "Invalid native OpenClaw checkpoint data.") from None
        format_name = openclaw_snapshot.FORMAT
    elif runtime == "zeroclaw":
        try:
            zeroclaw_snapshot.validate_snapshot(state)
        except OverflowError:
            raise CheckpointError(413, "limit", "The native ZeroClaw checkpoint exceeds its size limit.") from None
        except (TypeError, ValueError, RecursionError):
            raise CheckpointError(502, "invalid", "Invalid native ZeroClaw checkpoint data.") from None
        format_name = state["format"]
    else:
        raise CheckpointError(409, "unsupported", "This runtime has no native session checkpoint support.")
    return {"runtime": runtime, "format": format_name, "state": state}


def _http_failure(status, detail, *, read_checkpoint):
    if status == 409 and read_checkpoint:
        if detail == "Native checkpoint is unavailable for this turn":
            return CheckpointError(409, "absent", "This turn has no native session checkpoint.")
        if detail == "Native checkpoint format is not supported":
            return CheckpointError(409, "unsupported", "The native checkpoint format is unavailable.")
        return CheckpointError(409, "stale", "The native checkpoint does not match the committed turn.")
    if status == 503 and read_checkpoint and detail == "Native checkpoint turn is awaiting durable apply":
        return CheckpointError(503, "pending", "The native checkpoint has not been durably applied yet.")
    if status == 413:
        return CheckpointError(413, "limit", "The native checkpoint exceeds its size limit.")
    if status in {401, 403}:
        return CheckpointError(503, "authorization", "The native checkpoint service could not authorize the host.")
    if status == 404:
        return CheckpointError(503, "unavailable", "The native checkpoint service is unavailable.")
    return CheckpointError(status if 400 <= status < 600 else 502, "unavailable",
                           "Actionbase could not confirm the native checkpoint operation.")


class SessionCheckpointTransport:
    """Attach and restore exact Actionbase event records for one configured member."""

    max_turns = 2**63 - 1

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
        """Submit one event with its private state. The caller owns any retry."""
        if not (isinstance(event, dict) and event.keys() == {"eventId", "turnNumber", "payload"}
                and _event_id(event["eventId"]) and type(event["turnNumber"]) is int
                and 1 <= event["turnNumber"] <= self.max_turns and isinstance(event["payload"], dict)
                and event["payload"].get("runtime") == self.runtime):
            raise CheckpointError(409, "unsupported", "The turn does not match the native checkpoint runtime.")
        body = _encode(event | {"checkpoint": checkpoint_attachment(self.runtime, completed_turn)})
        if len(body) > MAX_EVENT_BYTES:
            raise CheckpointError(413, "limit", "The native turn exceeds its size limit.")
        status, ack = self._request(f"{self._session_url}/turns", method="POST", body=body, response_limit=4096)
        if (status != 202 or not isinstance(ack, dict) or ack.keys() != {"eventId", "cached"}
                or ack["eventId"] != event["eventId"] or type(ack["cached"]) is not bool):
            raise CheckpointError(502, "invalid", "Actionbase returned an invalid native turn acknowledgment.",
                                  delivery_uncertain=True)
        return status, ack

    def _public_window(self, through_turn, limit, deadline):
        query = urlencode({"limit": limit, "throughTurn": through_turn})
        status, response = self._request(f"{self._history_url}?{query}", private=False,
                                         response_limit=MAX_DISPLAY_BYTES, deadline=deadline)
        if status != 200 or not isinstance(response, dict):
            raise CheckpointError(502, "invalid", "Actionbase returned an invalid conversation window.")
        return response.get("turns")

    def _display_event(self, display, turn):
        if (not isinstance(display, dict) or type(display.get("turn")) is not int or display["turn"] != turn
                or not _event_id(display.get("eventId"))):
            raise CheckpointError(409, "stale", "The conversation window has an invalid checkpoint provenance.")
        if not isinstance(display.get("payload"), dict) or display["payload"].get("runtime") != self.runtime:
            raise CheckpointError(409, "unsupported", f"Native checkpoints require {self.runtime} for this turn.")
        return display["eventId"]

    def _read_state(self, turn, event_id, deadline, *, format_name=None):
        requested_format = self.format if format_name is None else format_name
        query = urlencode({"runtime": self.runtime, "format": requested_format, "throughTurn": turn, "eventId": event_id})
        status, record = self._request(f"{self._session_url}/checkpoint?{query}", read_checkpoint=True,
                                       response_limit=self.state_bytes + 4096, deadline=deadline)
        if (status != 200 or not isinstance(record, dict)
                or record.keys() != {"runtime", "format", "turnNumber", "eventId", "state"}):
            raise CheckpointError(502, "invalid", "Actionbase returned an invalid native checkpoint record.")
        if (record["runtime"] != self.runtime or record["format"] != requested_format
                or type(record["turnNumber"]) is not int or record["turnNumber"] != turn
                or record["eventId"] != event_id):
            raise CheckpointError(409, "stale", "The native checkpoint does not match the committed turn.")
        return record["state"]


class NanobotCheckpointTransport(SessionCheckpointTransport):
    runtime = "nanobot"
    format = COMPLETED_SESSION_FORMAT
    state_bytes = MAX_COMPLETED_TURN_BYTES

    def _read_chain_page(self, through_turn, before, deadline):
        query = {"throughTurn": through_turn}
        if before is not None:
            query["beforeTurn"] = before
        status, page = self._request(f"{self._session_url}/nanobot-chain?{urlencode(query)}",
                                     response_limit=MAX_NATIVE_PAGE_BYTES, read_checkpoint=True, deadline=deadline)
        if status != 200:
            raise CheckpointError(502, "invalid", "Actionbase returned an invalid native checkpoint page.")
        return page

    def load_chain(self, through_turn, *, history=None, allow_summary=False):
        """Restore exact v1 checkpoints using bounded private pages."""
        if type(through_turn) is not int or not 0 <= through_turn <= self.max_turns:
            raise CheckpointError(409, "unsupported", "This native nanobot history is outside the supported window.")
        if through_turn > MAX_RESTORED_MESSAGES and not allow_summary:
            raise CheckpointError(413, "limit", "This native nanobot history exceeds the restore limit.")
        identities = None
        if history is not None:
            if not isinstance(history, (tuple, list)) or len(history) != through_turn:
                raise CheckpointError(409, "stale", "Native checkpoints require the full ordered conversation window.")
            identities = [self._display_event(display, ordinal) for ordinal, display in enumerate(history, 1)]
        if through_turn == 0:
            return ()

        def stale():
            return CheckpointError(409, "stale", "The native checkpoint chain is not contiguous.")

        deadline = monotonic() + MAX_CHAIN_SECONDS
        newest, seen_ids = [], set()
        bytes_used, message_count, next_start, generation = 0, 0, None, None
        upper, before = through_turn, None
        latest_summary = None
        while upper:
            page = self._read_chain_page(through_turn, before, deadline)
            if monotonic() >= deadline:
                raise CheckpointError(503, "unavailable", "The native checkpoint read timed out.")
            if (not isinstance(page, dict) or page.keys() != {"throughTurn", "beforeTurn", "checkpoints"}
                    or type(page["throughTurn"]) is not int or page["throughTurn"] != through_turn
                    or not isinstance(page["checkpoints"], list)
                    or not 1 <= len(page["checkpoints"]) <= min(upper, MAX_NATIVE_PAGE_TURNS)):
                raise stale()
            records = page["checkpoints"]
            first = upper - len(records) + 1
            before = page["beforeTurn"]
            if (before is not None and type(before) is not int) or before != (first if first > 1 else None):
                raise stale()
            for ordinal, record in zip(range(upper, first - 1, -1), reversed(records), strict=True):
                if (not isinstance(record, dict) or record.keys() != {"runtime", "format", "turnNumber", "eventId", "state"}
                        or record["runtime"] != self.runtime or record["format"] != self.format
                        or type(record["turnNumber"]) is not int or record["turnNumber"] != ordinal
                        or not _event_id(record["eventId"]) or record["eventId"] in seen_ids
                        or (identities is not None and record["eventId"] != identities[ordinal - 1])):
                    raise stale()
                seen_ids.add(record["eventId"])
                state = record["state"]
                start = state.get("start") if isinstance(state, dict) else None
                if type(start) is not int or start < 0:
                    raise stale()
                try:
                    size, messages, header = _decode_turn(state, start, generation)
                    summary = _summary_boundary(start, messages, header) if allow_summary else None
                except ValueError:
                    raise stale() from None
                bytes_used += size
                if next_start is not None and start + len(messages) != next_start:
                    raise stale()
                generation, next_start = header["generation"], start
                anchored = summary is not None and summary[0] >= start
                message_count += len(messages) - (summary[0] - start if anchored else 0)
                if bytes_used > MAX_RESTORED_SESSION_BYTES or message_count > MAX_RESTORED_MESSAGES:
                    raise CheckpointError(413, "limit", "This native nanobot history exceeds the restore limit.")
                if not newest:
                    latest_summary = summary
                elif summary != latest_summary:
                    raise stale()
                newest.append(state)
                if anchored:
                    return tuple(reversed(newest))
            upper = first - 1
        if next_start != 0 or latest_summary is not None:
            raise stale()
        return tuple(reversed(newest))


class PicoClawCheckpointTransport(SessionCheckpointTransport):
    runtime = "picoclaw"
    format = picoclaw_snapshot.FORMAT
    state_bytes = picoclaw_snapshot.MAX_STATE_BYTES

    def load_snapshot(self, through_turn):
        """Load the latest completed replacement snapshot at the accepted cursor."""
        if type(through_turn) is not int or not 0 <= through_turn <= self.max_turns:
            raise CheckpointError(409, "unsupported", "This native PicoClaw history is outside the supported window.")
        if through_turn == 0:
            return None
        deadline = monotonic() + MAX_CHAIN_SECONDS
        history = self._public_window(through_turn, 1, deadline)
        if not isinstance(history, list) or len(history) != 1:
            raise CheckpointError(409, "stale", "The accepted conversation turn is unavailable for native restore.")
        event_id = self._display_event(history[0], through_turn)
        state = self._read_state(through_turn, event_id, deadline)
        _pico_snapshot(state)
        return state

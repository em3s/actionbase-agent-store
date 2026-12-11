"""Bounded, operator-configured Calendar read and approval proposal callbacks."""

from dataclasses import dataclass, field
from hashlib import sha256
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from ipaddress import ip_address
import json
import os
import re
from socket import SHUT_RDWR
import stat
from threading import Timer
from time import monotonic
from urllib.parse import SplitResult, urlsplit

from tenant_auth import MAX_FILE_BYTES, PASSWORD, unique_fields


MAX_RESPONSE_BYTES = 32 * 1024
CALL_SECONDS = 5
REQUEST_ID = re.compile(r"[0-9a-f]{32}")
TOOL_CALL_ID = re.compile(r"[A-Za-z0-9_:-]{1,128}")


class CalendarCallbackError(RuntimeError):
    """A safe failure suitable for the operator-facing runtime boundary."""


class _RetryableResponse(Exception):
    pass


def _validate_url(value):
    if (not isinstance(value, str) or not 1 <= len(value) <= 2048
            or not all("!" <= character <= "~" for character in value)
            or any(character in value for character in "\\?#")):
        raise ValueError("Use a fixed HTTPS URL or literal loopback HTTP callback URL.")
    url = urlsplit(value)
    if (url.scheme not in {"http", "https"} or not url.hostname or url.username is not None
            or not url.path.startswith("/") or url.path.startswith("//") or url.port == 0):
        raise ValueError("Use a fixed HTTPS URL or literal loopback HTTP callback URL.")
    if url.scheme == "http":
        try:
            loopback = ip_address(url.hostname).is_loopback
        except ValueError:
            loopback = False
        if not loopback:
            raise ValueError("HTTP Calendar callbacks require a literal loopback address.")
    return url


def _shutdown(socket):
    try:
        socket.shutdown(SHUT_RDWR)
    except OSError:
        pass


@dataclass(frozen=True)
class _CalendarCallback:
    _target: SplitResult = field(repr=False)
    _token: str = field(repr=False)

    @property
    def token_digest(self):
        return sha256(self._token.encode("ascii")).digest()

    def _invoke(self, request_id, through_turn, tool_call_id, arguments, validate_arguments, validate_result):
        try:
            if (not isinstance(request_id, str) or not REQUEST_ID.fullmatch(request_id)
                    or type(through_turn) is not int or not 0 <= through_turn < 2**63 - 1
                    or not isinstance(tool_call_id, str) or not TOOL_CALL_ID.fullmatch(tool_call_id)):
                raise ValueError
            arguments = validate_arguments(arguments)
            if self._token in tool_call_id or any(self._token in text for text in arguments.values()):
                raise ValueError
            body = json.dumps({
                "requestId": request_id, "throughTurn": through_turn, "toolCallId": tool_call_id,
                "arguments": arguments,
            }, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("ascii")
        except (ValueError, TypeError, RecursionError):
            raise CalendarCallbackError("Invalid Calendar callback request.") from None

        for _ in range(2):
            try:
                return validate_result(self._post(body), arguments)
            except (OSError, HTTPException, _RetryableResponse):
                continue
            except (ValueError, TypeError, RecursionError):
                break
        raise CalendarCallbackError("Calendar result is unavailable.") from None

    def _post(self, body):
        target = self._target
        connection_type = HTTPSConnection if target.scheme == "https" else HTTPConnection
        connection = connection_type(target.hostname, target.port, timeout=CALL_SECONDS)
        deadline = monotonic() + CALL_SECONDS
        try:
            connection.connect()
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError
            # Close the connected socket at the deadline even if a peer trickles bytes.
            timer = Timer(remaining, _shutdown, args=(connection.sock,))
            timer.daemon = True
            timer.start()
            try:
                connection.request("POST", target.path, body, {
                    "Authorization": "Bearer " + self._token,
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                    "Connection": "close",
                })
                with connection.getresponse() as response:
                    if response.status in (500, 502, 503, 504):
                        raise _RetryableResponse
                    if response.status != 200 or response.headers.get_content_type() != "application/json":
                        raise ValueError
                    lengths = response.headers.get_all("Content-Length", [])
                    transfer = response.headers.get_all("Transfer-Encoding", [])
                    encoding = response.headers.get_all("Content-Encoding", [])
                    if (len(lengths) > 1 or (lengths and transfer) or transfer not in ([], ["chunked"])
                            or encoding not in ([], ["identity"])):
                        raise ValueError
                    if lengths and (not re.fullmatch(r"[0-9]{1,8}", lengths[0])
                                    or int(lengths[0]) > MAX_RESPONSE_BYTES):
                        raise ValueError
                    data = response.read(MAX_RESPONSE_BYTES + 1)
                    if (monotonic() >= deadline
                            or lengths and len(data) != int(lengths[0])):
                        raise TimeoutError
                    if len(data) > MAX_RESPONSE_BYTES:
                        raise ValueError
                    return json.loads(data.decode("utf-8"), object_pairs_hook=unique_fields)
            finally:
                timer.cancel()
        finally:
            connection.close()


class CalendarCallback(_CalendarCallback):
    def read(self, request_id, through_turn, tool_call_id, arguments):
        from zeroclaw_snapshot import calendar_arguments, calendar_result

        def checked_result(value, arguments):
            result = calendar_result(value, arguments)
            if any(self._token in text for event in result["events"] for text in event.values()):
                raise ValueError
            return result

        return self._invoke(request_id, through_turn, tool_call_id, arguments, calendar_arguments, checked_result)


class CalendarProposalCallback(_CalendarCallback):
    def propose(self, request_id, through_turn, tool_call_id, arguments):
        from zeroclaw_snapshot import calendar_proposal_arguments, calendar_proposal_result

        def checked_result(value, _arguments):
            return calendar_proposal_result(value)

        return self._invoke(
            request_id, through_turn, tool_call_id, arguments, calendar_proposal_arguments, checked_result,
        )


class CalendarCallbacks:
    callback_type = CalendarCallback

    @classmethod
    def from_file(cls, path, scopes, *, reserved_tokens=(), reserved_digests=()):
        try:
            descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(descriptor, "rb") as source:
                details = os.fstat(source.fileno())
                if not stat.S_ISREG(details.st_mode) or details.st_uid != os.geteuid() or details.st_mode & 0o077:
                    raise ValueError("The Calendar callback file must be a private regular file owned by the server user.")
                raw = source.read(MAX_FILE_BYTES + 1)
        except OSError:
            raise ValueError("Could not open the private Calendar callback file.") from None
        if len(raw) > MAX_FILE_BYTES:
            raise ValueError("The Calendar callback file exceeds its size limit.")
        try:
            settings = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_fields)
        except (ValueError, RecursionError):
            raise ValueError("The Calendar callback file must contain JSON with unique scope fields.") from None
        if not isinstance(settings, dict) or not settings or settings.keys() - set(scopes):
            raise ValueError("Calendar callbacks require a nonempty subset of configured owner/agent scopes.")
        callbacks = {}
        tokens = set(reserved_tokens)
        digests = set(reserved_digests)
        for scope, settings_value in settings.items():
            if not isinstance(settings_value, dict) or settings_value.keys() != {"url", "token"}:
                raise ValueError("Each Calendar callback requires exactly a URL and token.")
            token = settings_value["token"]
            if (not isinstance(token, str) or not PASSWORD.fullmatch(token) or token in tokens
                    or sha256(token.encode("ascii")).digest() in digests):
                raise ValueError("Use a distinct generated URL-safe bearer for each Calendar callback.")
            try:
                target = _validate_url(settings_value["url"])
            except ValueError:
                raise ValueError("Invalid Calendar callback URL.") from None
            callbacks[scope] = cls.callback_type(target, token)
            tokens.add(token)
        return callbacks


class CalendarProposalCallbacks(CalendarCallbacks):
    callback_type = CalendarProposalCallback

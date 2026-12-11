"""Opt-in, member-scoped server-to-server execution of admitted native turns."""

from hashlib import sha256
from hmac import compare_digest
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler
import json
import os
import re
import stat
from time import monotonic
from urllib.parse import urlsplit

from nanobot_checkpoint import MAX_CHAIN_SECONDS, _event_id, checkpoint_attachment
from repository import RepositoryError
from tenant_auth import MAX_FILE_BYTES, PASSWORD, unique_fields


PREFIX = "/agent-store/service/v1/scopes/"
MAX_REQUEST_BYTES = 25 * 1024
MAX_MESSAGE = 2000
MAX_CURSOR = 2**63 - 1
REQUEST_ID = re.compile(r"[0-9a-f]{32}")
ROUTE = re.compile(PREFIX + r"([a-z][a-z0-9-]{0,31})/(execute|turns/([0-9a-f]{32}))")
BEARER = re.compile(r"(?i:Bearer) ([A-Za-z0-9_-]{43,128})")
DUMMY_DIGEST = bytes(sha256().digest_size)


def _bearer_hash(value):
    return sha256(value.encode("ascii")).digest()


class ServiceAccess:
    def __init__(self, digests):
        self._digests = digests

    @classmethod
    def from_file(cls, path, scopes, *, reserved_tokens=()):
        try:
            descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(descriptor, "rb") as source:
                details = os.fstat(source.fileno())
                if not stat.S_ISREG(details.st_mode) or details.st_uid != os.geteuid() or details.st_mode & 0o077:
                    raise ValueError("The service auth file must be a private regular file owned by the server user.")
                raw = source.read(MAX_FILE_BYTES + 1)
        except OSError:
            raise ValueError("Could not open the private service auth file.") from None
        if len(raw) > MAX_FILE_BYTES:
            raise ValueError("The service auth file exceeds its size limit.")
        try:
            settings = json.loads(raw, object_pairs_hook=unique_fields)
        except (ValueError, RecursionError):
            raise ValueError("The service auth file must contain JSON with unique scope fields.") from None
        if not isinstance(settings, dict) or settings.keys() != set(scopes):
            raise ValueError("The service auth file must define exactly the configured scopes.")
        tokens = set(reserved_tokens)
        for token in settings.values():
            if not isinstance(token, str) or not PASSWORD.fullmatch(token) or token in tokens:
                raise ValueError("Use a distinct generated URL-safe bearer of at least 43 characters for each scope.")
            tokens.add(token)
        return cls({name: _bearer_hash(token) for name, token in settings.items()})

    def authorizes(self, scope, headers):
        match = BEARER.fullmatch(headers[0]) if len(headers) == 1 else None
        if match is None:
            return False
        stored = self._digests.get(scope, DUMMY_DIGEST)
        return compare_digest(_bearer_hash(match[1]), stored) and scope in self._digests


def _coordinates(request_id, turn):
    return {"requestId": request_id, "turn": turn}


def _unknown(request_id, turn):
    return 503, {"status": "unknown", **_coordinates(request_id, turn)}


def _projection(conversation, request_id, turn, *, expected_message=None):
    """Read only the accepted projection for this exact request and turn."""
    try:
        status, response = conversation.repository.read_window(turn, 1)
        rows = response.get("turns") if isinstance(response, dict) else None
        if status != 200 or not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
            return _unknown(request_id, turn)
        row = rows[0]
        event_id, payload = row.get("eventId"), row.get("payload")
        if type(row.get("turn")) is not int or row["turn"] != turn or not _event_id(event_id) or not isinstance(payload, dict):
            return _unknown(request_id, turn)
        if payload.get("requestId") != request_id:
            return 404, {"status": "not_found", **_coordinates(request_id, turn)}
        runtime, messages = payload.get("runtime"), payload.get("messages")
        if (runtime != conversation.checkpoint_runtime or not isinstance(messages, list) or len(messages) != 2
                or any(not isinstance(message, dict) or message.keys() != {"role", "content"}
                       or message["role"] != role or not isinstance(message["content"], str)
                       for role, message in zip(("user", "assistant"), messages))):
            return _unknown(request_id, turn)
        if expected_message is not None and messages[0]["content"] != expected_message:
            return 409, {"status": "rejected", **_coordinates(request_id, turn)}
        # An accepted projection may be available in the hot cache before the
        # private checkpoint is durable. Read the exact sidecar before confirming.
        state = conversation.checkpoints._read_state(turn, event_id, monotonic() + MAX_CHAIN_SECONDS)
        checkpoint_attachment(runtime, state)
    except (OSError, HTTPException, RuntimeError, ValueError, TypeError, KeyError, RepositoryError):
        return _unknown(request_id, turn)
    return 200, {"status": "accepted", **_coordinates(request_id, turn), "eventId": event_id,
                 "runtime": runtime, "messages": messages}


def _execute(conversation, provider, request):
    request_id, through, message = (request[name] for name in ("requestId", "throughTurn", "message"))
    turn = through + 1
    try:
        receipt = conversation.append(message, through, conversation.checkpoint_runtime, provider, request_id)
    except RepositoryError as error:
        if error.delivery_uncertain:
            return _unknown(request_id, turn)
        preserved = getattr(error, "interrupted_effects", None)
        if preserved is not None:
            return 409, {"status": "interrupted", **_coordinates(request_id, turn),
                         "managedChangesPreserved": preserved}
        if 400 <= error.status < 500:
            return 409, {"status": "rejected", **_coordinates(request_id, turn)}
        return _unknown(request_id, turn)
    except (OSError, HTTPException, RuntimeError, ValueError, TypeError, KeyError):
        return _unknown(request_id, turn)
    if not isinstance(receipt, dict) or receipt.get("throughTurn") != turn:
        return _unknown(request_id, turn)
    return _projection(conversation, request_id, turn, expected_message=message)


def create_service_handler(scopes, access, provider):
    if not scopes or provider not in {"demo", "live"}:
        raise ValueError("Service execution requires configured scopes and a model mode.")
    for conversation in scopes.values():
        if (conversation.checkpoint_runtime is None or conversation.admission is None
                or conversation.mixed_checkpoints is not None or conversation.recovery_mode is not None):
            raise ValueError("Service execution requires admission and one fixed completed-native runtime per scope.")
        if provider == "live" and (conversation.provider is None or conversation.checkpoint_runtime == "browser-use"):
            raise ValueError("Each service scope must support the configured model mode.")

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def respond(self, status, body):
            encoded = json.dumps(body, ensure_ascii=True, separators=(",", ":")).encode("ascii")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if status == 401:
                self.send_header("WWW-Authenticate", "Bearer")
            if status == 503:
                self.send_header("Retry-After", "1")
            try:
                self.end_headers()
                self.wfile.write(encoded)
            except (ConnectionError, TimeoutError):
                pass

        def dispatch(self):
            try:
                url = urlsplit(self.path)
                route = ROUTE.fullmatch(url.path) if not (url.scheme or url.netloc or url.fragment) else None
            except ValueError:
                route = None
            if route is None:
                return self.respond(404, {"status": "not_found"})
            scope, action, request_id = route.groups()
            headers = self.headers.get_all("Authorization", [])
            if not access.authorizes(scope, headers):
                return self.respond(401, {"status": "unauthorized"})
            conversation = scopes[scope]
            if self.command == "GET" and request_id is not None:
                match = re.fullmatch(r"turn=([1-9][0-9]{0,18})", url.query)
                if match is None or int(match[1]) > MAX_CURSOR:
                    return self.respond(400, {"status": "not_sent"})
                return self.respond(*_projection(conversation, request_id, int(match[1])))
            if self.command != "POST" or action != "execute":
                return self.respond(405, {"status": "not_sent"})
            if url.query or self.headers.get_content_type() != "application/json" or self.headers.get_all("Transfer-Encoding"):
                return self.respond(400, {"status": "not_sent"})
            lengths = self.headers.get_all("Content-Length", [])
            if len(lengths) != 1 or not re.fullmatch(r"[1-9][0-9]{0,8}", lengths[0]):
                return self.respond(400, {"status": "not_sent"})
            length = int(lengths[0])
            if length > MAX_REQUEST_BYTES:
                return self.respond(413, {"status": "not_sent"})
            self.connection.settimeout(10)
            try:
                data = self.rfile.read(length)
                if len(data) != length:
                    return self.respond(400, {"status": "not_sent"})
                request = json.loads(data.decode("utf-8"), object_pairs_hook=unique_fields)
                if not isinstance(request, dict) or request.keys() != {"requestId", "throughTurn", "message"}:
                    raise ValueError
                request_id, through, message = (request[key] for key in ("requestId", "throughTurn", "message"))
                if (not isinstance(request_id, str) or not REQUEST_ID.fullmatch(request_id)
                        or type(through) is not int or not 0 <= through < MAX_CURSOR
                        or not isinstance(message, str) or not message.strip()):
                    raise ValueError
                if conversation.checkpoint_runtime != "zeroclaw":
                    message = message.strip()
                    if message.startswith("/"):
                        raise ValueError
                if headers[0].split(" ", 1)[1] in message or len(message) > MAX_MESSAGE or any(
                    ord(character) == 127 or ord(character) < 32 and character not in "\t\r\n"
                    for character in message
                ):
                    raise ValueError
                message.encode("utf-8")
                request["message"] = message
            except (OSError, ValueError, RecursionError):
                return self.respond(400, {"status": "not_sent"})
            return self.respond(*_execute(conversation, provider, request))

        do_GET = dispatch
        do_POST = dispatch

    return Handler

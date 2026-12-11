"""Opt-in, member-scoped server-to-server execution of admitted native turns."""

from hashlib import sha256
from hmac import compare_digest
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler
import json
import os
from queue import Empty, Queue
import re
import stat
from threading import BoundedSemaphore, Event, Lock, Thread
from time import monotonic
from urllib.error import HTTPError
from urllib.parse import urlsplit

from nanobot_checkpoint import MAX_CHAIN_SECONDS, _event_id, checkpoint_attachment
from repository import RepositoryError
from runtime_workspace import MAX_WORKSPACE_REQUEST, decode_workspace
import service_approval
import service_memory
from tenant_auth import MAX_FILE_BYTES, PASSWORD, unique_fields
from turn_admission import AdmissionError, recovery_fingerprint_mode, request_fingerprint
from zeroclaw_snapshot import TOOL_NAME, _CALL_ID


PREFIX = "/agent-store/service/v1/scopes/"
OWNER_PREFIX = "/agent-store/service/v1/owners/"
SLUG = r"[a-z][a-z0-9-]{0,31}"
AGENT_SCOPE = re.compile(rf"{SLUG}/{SLUG}")
MAX_REQUEST_BYTES = 25 * 1024
MAX_MESSAGE = 2000
MAX_CURSOR = 2**63 - 1
MAX_PROGRESS_EVENTS = 64
MAX_PROGRESS_CHARACTERS = 16_384
MAX_PROGRESS_STREAMS = 8
REQUEST_ID = re.compile(r"[0-9a-f]{32}")
ACTIONS = r"execute|execute-if-unseen|resume-checkpoint|reconcile|stop|turns/(?P<request_id>[0-9a-f]{32})"
ROUTE = re.compile(rf"{PREFIX}(?P<scope>{SLUG})/(?P<action>{ACTIONS})")
OWNER_ROUTE = re.compile(rf"{OWNER_PREFIX}(?P<owner>{SLUG})/agents/(?P<agent>{SLUG})/(?P<action>{ACTIONS}|workspace|memories|approval-result|stop-approval-result)")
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


def _projection(conversation, request_id, turn, *, expected_message=None, expected_event=None, verify_state=None):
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
        if expected_event is not None and event_id != expected_event:
            return _unknown(request_id, turn)
        if payload.get("requestId") != request_id:
            if expected_event is not None:
                return _unknown(request_id, turn)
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
        checkpoints = conversation.checkpoints
        read_state = getattr(checkpoints, "read_accepted_state", None)
        if read_state is None:
            read_state = checkpoints._read_state
        state = read_state(turn, event_id, monotonic() + MAX_CHAIN_SECONDS)
        if verify_state is None:
            checkpoint_attachment(runtime, state)
        elif not verify_state(state, messages):
            return 409, {"status": "rejected", **_coordinates(request_id, turn)}
    except (OSError, HTTPException, RuntimeError, ValueError, TypeError, KeyError, RepositoryError, OverflowError):
        return _unknown(request_id, turn)
    return 200, {"status": "accepted", **_coordinates(request_id, turn), "eventId": event_id,
                 "runtime": runtime, "messages": messages}


def _terminal_effects(status, request_id, turn, has_effects):
    return {"status": status, **_coordinates(request_id, turn), "managedChangesPreserved": has_effects}


def _terminal_receipt(conversation, request_id, turn, receipt, *, expected_message=None):
    if not isinstance(receipt, dict) or type(receipt.get("turnNumber")) is not int or receipt["turnNumber"] != turn:
        return _unknown(request_id, turn)
    status = receipt.get("status")
    if status == "completed" and _event_id(receipt.get("eventId")):
        return _projection(conversation, request_id, turn, expected_message=expected_message,
                           expected_event=receipt["eventId"])
    if status in ("stopped", "interrupted") and type(receipt.get("hasEffects")) is bool:
        return (200 if status == "stopped" else 409), _terminal_effects(status, request_id, turn, receipt["hasEffects"])
    return _unknown(request_id, turn)


def _lookup_receipt(conversation, request_id, turn, *, include_admission=False):
    read_receipt = getattr(conversation.admission, "receipt", None)
    if read_receipt is not None:
        try:
            if include_admission:
                receipt = read_receipt(request_id, turn - 1, include_admission=True)
            else:
                receipt = read_receipt(request_id, turn - 1)
        except AdmissionError as error:
            if error.status == 409:
                return _unknown(request_id, turn)
        except (OSError, HTTPException, RepositoryError, RuntimeError, ValueError, TypeError, KeyError):
            return _unknown(request_id, turn)
        else:
            if (include_admission and isinstance(receipt, dict) and receipt.keys() == {"status", "turnNumber"}
                    and type(receipt["turnNumber"]) is int and receipt["turnNumber"] == turn
                    and receipt["status"] in ("unseen", "recorded")):
                status = receipt["status"]
                return (404 if status == "unseen" else 503), {"status": status, **_coordinates(request_id, turn)}
            return _terminal_receipt(conversation, request_id, turn, receipt)
    # An independently verified completed projection remains safe to read if
    # the admission receipt is unavailable, including older authorities.
    status, body = _projection(conversation, request_id, turn)
    if include_admission and status != 200:
        return _unknown(request_id, turn)
    return status, body


def _stop(conversation, provider, request, *, approval_identity=None):
    request_id, through, message = (request[name] for name in ("requestId", "throughTurn", "message"))
    turn = through + 1
    fingerprint_input = message if approval_identity is None else approval_identity
    fingerprint_mode = recovery_fingerprint_mode(provider, conversation.recovery_mode)
    if approval_identity is not None:
        fingerprint_mode = f"{provider}:{service_approval.DOMAIN}"
    identity = {"requestId": request_id,
                "inputHash": request_fingerprint(fingerprint_input, conversation.checkpoint_runtime, fingerprint_mode)}
    try:
        receipt = conversation.admission.stop(identity, through)
    except AdmissionError as error:
        if error.status == 409 and not error.delivery_uncertain:
            return 409, {"status": "rejected", **_coordinates(request_id, turn)}
        return _unknown(request_id, turn)
    except (OSError, HTTPException, RepositoryError, RuntimeError, ValueError, TypeError, KeyError):
        return _unknown(request_id, turn)
    return _terminal_receipt(conversation, request_id, turn, receipt, expected_message=message)


def _reconcile(conversation, provider, request):
    request_id, through, message = (request[name] for name in ("requestId", "throughTurn", "message"))
    turn = through + 1
    settle = getattr(conversation.admission, "settle", None)
    if settle is None:
        return _unknown(request_id, turn)
    mode = recovery_fingerprint_mode(provider, conversation.recovery_mode)
    identity = {"requestId": request_id,
                "inputHash": request_fingerprint(message, conversation.checkpoint_runtime, mode)}
    try:
        receipt = settle(identity, through)
    except AdmissionError as error:
        if error.status == 409 and not error.delivery_uncertain:
            return 409, {"status": "rejected", **_coordinates(request_id, turn)}
        return _unknown(request_id, turn)
    except (OSError, HTTPException, RepositoryError, RuntimeError, ValueError, TypeError, KeyError):
        return _unknown(request_id, turn)
    return _terminal_receipt(conversation, request_id, turn, receipt, expected_message=message)


def _execute(conversation, provider, request, *, progress=None, approval_identity=None, if_unseen=False,
             resume_checkpoint=False):
    request_id, through, message = (request[name] for name in ("requestId", "throughTurn", "message"))
    turn = through + 1
    try:
        if approval_identity is not None:
            receipt = conversation.append_approval_result(message, through, request_id, identity_message=approval_identity)
        else:
            options = {"progress": progress} if progress is not None else {}
            if if_unseen:
                options["if_unseen"] = True
            if resume_checkpoint:
                options["resume_checkpoint"] = True
            receipt = conversation.append(message, through, conversation.checkpoint_runtime, provider, request_id, **options)
    except RepositoryError as error:
        if error.delivery_uncertain:
            return _unknown(request_id, turn)
        stopped = getattr(error, "stopped_effects", None)
        if type(stopped) is bool:
            return 409, _terminal_effects("stopped", request_id, turn, stopped)
        preserved = getattr(error, "interrupted_effects", None)
        if type(preserved) is bool:
            return 409, _terminal_effects("interrupted", request_id, turn, preserved)
        if 400 <= error.status < 500:
            return 409, {"status": "rejected", **_coordinates(request_id, turn)}
        return _unknown(request_id, turn)
    except (OSError, HTTPException, RuntimeError, ValueError, TypeError, KeyError):
        return _unknown(request_id, turn)
    if not isinstance(receipt, dict) or receipt.get("throughTurn") != turn:
        return _unknown(request_id, turn)
    return _projection(conversation, request_id, turn, expected_message=message)


def create_service_handler(scopes, access, provider, *, live_progress=False, agent_scopes=False):
    if not scopes or provider not in {"demo", "live"}:
        raise ValueError("Service execution requires configured scopes and a model mode.")
    if live_progress and provider != "live":
        raise ValueError("Live progress requires a configured live model provider.")
    for conversation in scopes.values():
        if (conversation.checkpoint_runtime is None or conversation.admission is None
                or conversation.mixed_checkpoints is not None):
            raise ValueError("Service execution requires admission and one fixed completed-native runtime per scope.")
        if conversation.recovery_mode is not None and (
            not agent_scopes or provider != "live" or conversation.checkpoint_runtime != "nanobot"
            or getattr(conversation, "inflight_checkpoint", None) is None
        ):
            raise ValueError("Service tool recovery requires a fixed live nanobot owner-agent scope.")
        if provider == "live" and (conversation.provider is None or conversation.checkpoint_runtime == "browser-use"):
            raise ValueError("Each service scope must support the configured model mode.")

    if live_progress and any(conversation.checkpoint_runtime != "zeroclaw" for conversation in scopes.values()):
        raise ValueError("Live progress requires fixed ZeroClaw execution for every scope.")
    routes = OWNER_ROUTE if agent_scopes else ROUTE
    streams = BoundedSemaphore(MAX_PROGRESS_STREAMS)
    viewers_lock = Lock()
    viewers = {}

    def stop_progress(scope, body):
        if body.get("status") != "stopped":
            return
        key = (scope, body["requestId"], body["turn"])
        with viewers_lock:
            for stopped in viewers.get(key, ()):
                stopped.set()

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

        def send_stream(self, events, stopped):
            try:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("X-Accel-Buffering", "no")
                self.send_header("Connection", "close")
                self.end_headers()
                while True:
                    try:
                        event, body = events.get(timeout=10)
                    except Empty:
                        self.wfile.write(b": keepalive\n\n")
                        continue
                    if stopped.is_set() and event != "result":
                        continue
                    data = json.dumps(body, ensure_ascii=True, separators=(",", ":"))
                    self.wfile.write(f"event: {event}\ndata: {data}\n\n".encode("ascii"))
                    if event == "result":
                        return
            except OSError:
                # Execution and commit stay on the request thread.
                return

        def stream_execution(self, scope, conversation, request):
            if not streams.acquire(blocking=False):
                return self.respond(503, {"status": "not_sent"})
            self.close_connection = True
            events = Queue(maxsize=MAX_PROGRESS_EVENTS + 1)
            event_count = 0
            remaining = MAX_PROGRESS_CHARACTERS
            preview_closed = False
            stopped = Event()

            def progress(event):
                nonlocal event_count, remaining, preview_closed
                if preview_closed or stopped.is_set():
                    return
                kind = event.get("type")
                size = 0
                if kind == "text.delta":
                    text = event.get("text")
                    if not isinstance(text, str) or not text:
                        return
                    frame = ("text_delta", {"text": text})
                    size = len(text)
                elif kind == "tool.finished":
                    name, call_id, success = (event.get(field) for field in ("name", "id", "success"))
                    if (name != TOOL_NAME or not isinstance(call_id, str)
                            or not _CALL_ID.fullmatch(call_id) or type(success) is not bool):
                        return
                    frame = ("tool_finished", {"name": name, "id": call_id, "success": success})
                else:
                    return
                if event_count == MAX_PROGRESS_EVENTS or size > remaining:
                    preview_closed = True
                    return
                event_count += 1
                remaining -= size
                events.put_nowait(frame)

            writer = Thread(target=self.send_stream, args=(events, stopped))
            request_id, turn = request["requestId"], request["throughTurn"] + 1
            key = (scope, request_id, turn)
            with viewers_lock:
                viewers.setdefault(key, set()).add(stopped)
            try:
                writer.start()
                status, body = _unknown(request_id, turn)
                try:
                    status, body = _execute(conversation, provider, request, progress=progress)
                finally:
                    stop_progress(scope, body)
                    events.put_nowait(("result", {**body, "httpStatus": status}))
                    writer.join()
            finally:
                with viewers_lock:
                    viewers[key].remove(stopped)
                    if not viewers[key]:
                        del viewers[key]
                streams.release()

        def read_json(self, maximum):
            if self.headers.get_content_type() != "application/json" or self.headers.get_all("Transfer-Encoding"):
                raise ValueError
            lengths = self.headers.get_all("Content-Length", [])
            if len(lengths) != 1 or not re.fullmatch(r"[1-9][0-9]{0,8}", lengths[0]):
                raise ValueError
            length = int(lengths[0])
            if length > maximum:
                raise OverflowError
            self.connection.settimeout(10)
            data = self.rfile.read(length)
            if len(data) != length:
                raise ValueError
            return json.loads(data.decode("utf-8"), object_pairs_hook=unique_fields)

        def workspace(self, repository, query):
            if self.command not in ("GET", "PUT"):
                return self.respond(405, {"status": "not_sent"})
            if query or len(self.headers.get_all("Content-Type", [])) > 1:
                return self.respond(400, {"status": "not_sent"})
            replacement = None
            if self.command == "PUT":
                try:
                    replacement = decode_workspace(self.read_json(MAX_WORKSPACE_REQUEST))
                except OverflowError:
                    return self.respond(413, {"status": "not_sent"})
                except (OSError, ValueError, RecursionError):
                    return self.respond(400, {"status": "not_sent"})
            elif (self.headers.get_all("Transfer-Encoding")
                  or self.headers.get_all("Content-Length", []) not in ([], ["0"])):
                return self.respond(400, {"status": "not_sent"})
            try:
                if replacement is None:
                    snapshot = repository.read_workspace()
                else:
                    revision, files = replacement
                    snapshot = repository.replace_workspace({"revision": revision, "files": files})
                saved_revision, saved_files = decode_workspace(snapshot)
                if replacement is not None and (saved_revision != revision + 1 or saved_files != files):
                    raise ValueError
            except RepositoryError as error:
                if (replacement is not None and error.status == 409 and not error.delivery_uncertain):
                    return self.respond(409, {"status": "conflict"})
                return self.respond(503, {"status": "unknown"})
            except (OSError, HTTPException, RuntimeError, ValueError, TypeError, KeyError):
                return self.respond(503, {"status": "unknown"})
            return self.respond(200, {"revision": saved_revision, "files": saved_files})

        def memories(self, conversation, query):
            if self.command not in ("GET", "POST", "DELETE"):
                return self.respond(405, {"status": "not_sent"})
            if len(self.headers.get_all("Content-Type", [])) > 1:
                return self.respond(400, {"status": "not_sent"})
            try:
                if self.command == "GET":
                    if (self.headers.get_all("Transfer-Encoding")
                            or self.headers.get_all("Content-Length", []) not in ([], ["0"])):
                        raise ValueError
                    parameters = service_memory.recall_parameters(query)
                else:
                    if query:
                        raise ValueError
                    fields = service_memory.write_fields(
                        self.command, self.read_json(service_memory.MAX_MEMORY_REQUEST),
                    )
            except OverflowError:
                return self.respond(413, {"status": "not_sent"})
            except (OSError, ValueError, RecursionError):
                return self.respond(400, {"status": "not_sent"})

            repository = conversation.repository
            scope = {"runtime": conversation.checkpoint_runtime}
            try:
                if self.command == "GET":
                    value = service_memory.recall_response(repository.recall_memory(scope | parameters), parameters)
                elif self.command == "POST":
                    value = service_memory.entry(repository.store_memory(fields, scope))
                    if any(value[key] != field for key, field in fields.items()):
                        raise ValueError
                else:
                    value = repository.forget_memory(scope | fields)
                    if not isinstance(value, dict) or value.keys() != {"removed"} or type(value["removed"]) is not bool:
                        raise ValueError
            except HTTPError as error:
                error.close()
                return self.memory_error(error.code)
            except RepositoryError as error:
                return self.memory_error(error.status if not error.delivery_uncertain else 503)
            except (OSError, HTTPException, RuntimeError, ValueError, TypeError, KeyError):
                return self.respond(503, {"status": "unknown"})
            return self.respond(200, value)

        def memory_error(self, status):
            if status == 409:
                return self.respond(409, {"status": "conflict"})
            if status in (400, 413):
                return self.respond(status, {"status": "not_sent"})
            return self.respond(503, {"status": "unknown"})

        def approval_result(self, conversation, action, query):
            if (provider != "live" or conversation.checkpoint_runtime != "zeroclaw"
                    or getattr(conversation, "calendar_proposal_callback", None) is None):
                return self.respond(404, {"status": "not_found"})
            if self.command != "POST":
                return self.respond(405, {"status": "not_sent"})
            if query or len(self.headers.get_all("Content-Type", [])) > 1:
                return self.respond(400, {"status": "not_sent"})
            try:
                outcome = self.read_json(MAX_REQUEST_BYTES)
                identity = service_approval.approval_request(outcome)
            except OverflowError:
                return self.respond(413, {"status": "not_sent"})
            except (OSError, ValueError, RecursionError):
                return self.respond(400, {"status": "not_sent"})
            request_id, through = outcome["requestId"], outcome["throughTurn"]
            source, _ = _projection(
                conversation, outcome["originRequestId"], outcome["originTurn"],
                verify_state=lambda state, messages: service_approval.matches_proposal(
                    state, messages, outcome["approvalId"],
                ),
            )
            if source in (404, 409):
                return self.respond(409, {"status": "rejected", **_coordinates(request_id, through + 1)})
            if source != 200:
                return self.respond(*_unknown(request_id, through + 1))
            request = {"requestId": request_id, "throughTurn": through,
                       "message": (f"Calendar approval outcome for the proposal at turn {outcome['originTurn']}: "
                                   f"{outcome['outcome']}.")}
            operation = _stop if action == "stop-approval-result" else _execute
            return self.respond(*operation(conversation, provider, request, approval_identity=identity))

        def dispatch(self):
            try:
                url = urlsplit(self.path)
                route = routes.fullmatch(url.path) if not (url.scheme or url.netloc or url.fragment) else None
            except ValueError:
                route = None
            if route is None:
                return self.respond(404, {"status": "not_found"})
            action, request_id = route.group("action", "request_id")
            if agent_scopes:
                scope = "/".join(route.group("owner", "agent"))
            else:
                scope = route["scope"]
            headers = self.headers.get_all("Authorization", [])
            if not access.authorizes(scope, headers):
                return self.respond(401, {"status": "unauthorized"})
            conversation = scopes[scope]
            if action == "workspace":
                return self.workspace(conversation.repository, url.query)
            if action == "memories":
                return self.memories(conversation, url.query)
            if action in ("approval-result", "stop-approval-result"):
                return self.approval_result(conversation, action, url.query)
            if self.command == "GET" and request_id is not None:
                match = re.fullmatch(r"turn=([1-9][0-9]{0,18})(?P<admission>&admission=1)?", url.query)
                if match is None or int(match[1]) > MAX_CURSOR:
                    return self.respond(400, {"status": "not_sent"})
                include_admission = match["admission"] is not None
                if include_admission:
                    if (self.headers.get_all("Content-Length", []) not in ([], ["0"])
                            or self.headers.get_all("Transfer-Encoding", [])):
                        return self.respond(400, {"status": "not_sent"})
                    if self.headers.get_all("Accept", []) == ["text/event-stream"]:
                        return self.respond(406, {"status": "not_sent"})
                status, body = _lookup_receipt(conversation, request_id, int(match[1]),
                                               include_admission=include_admission)
                stop_progress(scope, body)
                return self.respond(status, body)
            if self.command != "POST" or action not in ("execute", "execute-if-unseen", "resume-checkpoint",
                                                        "reconcile", "stop"):
                return self.respond(405, {"status": "not_sent"})
            if url.query:
                return self.respond(400, {"status": "not_sent"})
            if action in ("reconcile", "resume-checkpoint") and len(self.headers.get_all("Content-Type", [])) > 1:
                return self.respond(400, {"status": "not_sent"})
            try:
                request = self.read_json(MAX_REQUEST_BYTES)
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
            except OverflowError:
                return self.respond(413, {"status": "not_sent"})
            except (OSError, ValueError, RecursionError):
                return self.respond(400, {"status": "not_sent"})
            if action == "stop":
                status, body = _stop(conversation, provider, request)
                stop_progress(scope, body)
                return self.respond(status, body)
            if action in ("reconcile", "resume-checkpoint"):
                if self.headers.get_all("Accept", []) == ["text/event-stream"]:
                    return self.respond(406, {"status": "not_sent"})
                if action == "reconcile":
                    return self.respond(*_reconcile(conversation, provider, request))
                if conversation.recovery_mode is None:
                    return self.respond(*_unknown(request_id, through + 1))
                return self.respond(*_execute(conversation, provider, request, resume_checkpoint=True))
            if_unseen = action == "execute-if-unseen"
            if self.headers.get_all("Accept", []) == ["text/event-stream"]:
                if if_unseen or not live_progress:
                    return self.respond(406, {"status": "not_sent"})
                return self.stream_execution(scope, conversation, request)
            return self.respond(*_execute(conversation, provider, request, if_unseen=if_unseen))

        do_GET = dispatch
        do_POST = dispatch

        if agent_scopes:
            do_PUT = dispatch
            do_DELETE = dispatch

    return Handler

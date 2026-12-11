"""Host-only transport for a member's Actionbase turn admission."""

from hashlib import sha256
from http.client import HTTPException
import json
import os
import re
from threading import Event, Lock, Thread
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from runtime_workspace import MAX_WORKSPACE_REQUEST
from nanobot_checkpoint import CheckpointError, TOKEN_ENV as SESSION_TOKEN_ENV, checkpoint_attachment
from tenant_auth import unique_fields


TOKEN_ENV = "ACTIONBASE_AGENT_STORE_ADMISSION_TOKEN"
MAX_RECEIPT_BYTES = 4096
EVENT_ID = re.compile(r"[a-zA-Z0-9._:-]{1,128}")
OWNER_TOKEN = re.compile(r"[a-zA-Z0-9._:-]{1,128}")
LEASE_FIELDS = {"leaseDurationMs", "renewAfterMs"}


class AdmissionError(RuntimeError):
    def __init__(self, status, message, *, delivery_uncertain=False, reason=None):
        super().__init__(message)
        self.status = status
        self.delivery_uncertain = delivery_uncertain
        self.reason = reason


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        return None


def request_fingerprint(message, runtime, provider):
    encoded = json.dumps({"message": message, "runtime": runtime, "provider": provider},
                         sort_keys=True, separators=(",", ":")).encode("ascii")
    return sha256(encoded).hexdigest()


def recovery_fingerprint_mode(provider, recovery_mode):
    return f"live:recover-{recovery_mode}" if recovery_mode in ("write", "chain") else provider


def _failure(status, path, message):
    if status == 409:
        if path in {"claim", "recover"} and message == "Turn attempt is already running":
            return AdmissionError(503, "This turn is still running. Reload history or retry this request.",
                                  delivery_uncertain=True)
        if path == "recover" and message == "Another turn attempt is unresolved":
            return AdmissionError(503, "This turn remains pending. Reload history or retry this request.",
                                  delivery_uncertain=True)
        if (path in {"claim", "recover", "stop", "receipt", "settle", "resume-checkpoint"}
                and message == "Turn admission changed concurrently"):
            return AdmissionError(503, "Actionbase could not confirm the turn. Reload history or retry this request.",
                                  delivery_uncertain=True)
        if path == "workspace" and message != "Workspace revision changed":
            return AdmissionError(412, "This turn no longer authorizes the managed workspace edit.")
        if path == "renew" and message == "Turn admission changed concurrently":
            return AdmissionError(503, "Actionbase could not confirm ownership renewal.", delivery_uncertain=True)
        if path == "release" and message == "Turn attempt cannot be safely released":
            return AdmissionError(409, "The admitted turn cannot be safely released.", reason="effects")
        if message in ("Turn attempt lease expired", "Turn attempt was interrupted", "Turn attempt was stopped"):
            return AdmissionError(409, "The turn no longer has its execution grant.", reason="lease-ended")
        if path in {"start", "complete"} and message in (
            "No active turn attempt", "Turn attempt owner changed", "Turn request identity does not match",
        ):
            return AdmissionError(409, "The turn no longer has its execution grant.", reason="lease-ended")
        return AdmissionError(409, "Chat changed or another request owns this turn. Reload history and try again.")
    if status == 413:
        return AdmissionError(413, "The admitted turn exceeds the allowed size.")
    if status in {401, 403, 404}:
        return AdmissionError(503, "The turn admission service could not authorize this host.")
    if 400 <= status < 500:
        return AdmissionError(status, "Actionbase declined the turn admission request.")
    return AdmissionError(503, "Actionbase could not confirm the turn admission operation.", delivery_uncertain=True)


class TurnAdmission:
    def __init__(self, base_url, member_id, token, *, timeout=10, session_token=None):
        endpoint = urlsplit(base_url)
        if (endpoint.scheme not in {"http", "https"} or not endpoint.hostname
                or endpoint.username is not None or endpoint.query or endpoint.fragment):
            raise ValueError("Configure a valid Actionbase server URL for turn admission.")
        if type(member_id) is not int or not 1 <= member_id < 2**63:
            raise ValueError("Configure a valid member ID for turn admission.")
        if not isinstance(token, str) or not token or any(not 33 <= ord(char) <= 126 for char in token):
            raise ValueError("Configure a valid bearer credential for turn admission.")
        self._url = f"{base_url.rstrip('/')}/agent-store/internal/v1/admission/{member_id}"
        self._token = token
        self._session_token = session_token
        self._timeout = timeout

    @classmethod
    def from_environment(cls, base_url, member_id):
        token = os.getenv(TOKEN_ENV)
        return cls(base_url, member_id, token, session_token=os.getenv(SESSION_TOKEN_ENV)) if token is not None else None

    def _request(self, method, path, *, body=None, owner=None, limit=MAX_RECEIPT_BYTES, timeout=None):
        headers = {"Authorization": f"Bearer {self._token}"}
        if path == "resume-checkpoint":
            token = self._session_token
            if not isinstance(token, str) or not token or any(not 33 <= ord(char) <= 126 for char in token):
                raise AdmissionError(503, "Actionbase could not authorize native checkpoint recovery.")
            headers["X-Actionbase-Session"] = f"Bearer {token}"
        if owner is not None:
            headers["X-Actionbase-Owner"] = owner
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            try:
                data = json.dumps(body, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
            except (TypeError, ValueError, RecursionError):
                raise AdmissionError(502, "Invalid admitted turn request data.") from None
        try:
            request = Request(f"{self._url}/{path}", data=data, headers=headers, method=method)
            with build_opener(_NoRedirect()).open(request, timeout=self._timeout if timeout is None else timeout) as response:
                status, data = response.status, response.read(limit + 1)
        except HTTPError as error:
            with error:
                try:
                    value = json.loads(error.read(MAX_RECEIPT_BYTES))
                except (OSError, HTTPException, ValueError, RecursionError):
                    value = None
            message = value.get("message") if isinstance(value, dict) else None
            raise _failure(error.code, path, message) from None
        except (OSError, HTTPException, ValueError):
            raise AdmissionError(503, "Actionbase could not confirm the turn admission operation.",
                                 delivery_uncertain=True) from None
        try:
            if len(data) > limit:
                raise ValueError
            if (path in ("settle", "resume-checkpoint")
                    or (path == "receipt" and body is not None and body.get("includeAdmission") is True)):
                value = json.loads(data, object_pairs_hook=unique_fields)
            else:
                value = json.loads(data)
            if not isinstance(value, dict):
                raise ValueError
        except (ValueError, RecursionError):
            raise AdmissionError(502, "Actionbase returned an invalid turn admission response.",
                                 delivery_uncertain=True) from None
        return status, value

    def claim(self, identity, through_turn, *, if_unseen=False):
        body = {**identity, "throughTurn": through_turn}
        if if_unseen:
            body["ifUnseen"] = True
        status, result = self._request("POST", "claim", body=body)
        return self._claim_result(status, result, through_turn, allow_terminal=not if_unseen)

    def resume_checkpoint(self, identity, through_turn, format_name):
        status, result = self._request("POST", "resume-checkpoint", body={
            **identity, "throughTurn": through_turn, "format": format_name,
        })
        return self._claim_result(status, result, through_turn, allow_terminal=True)

    def _claim_result(self, status, result, through_turn, *, allow_terminal):
        if status == 200:
            if allow_terminal and result.get("status") in ("completed", "interrupted", "stopped"):
                return self._terminal(result, through_turn)
            if (result.keys() == {"status", "ownerToken", "eventId", "turnNumber"} | LEASE_FIELDS
                    and result["status"] == "ready" and self._matches_turn(result, through_turn)
                    and isinstance(result["ownerToken"], str) and OWNER_TOKEN.fullmatch(result["ownerToken"])):
                self._renewal_interval(result)
                return result
        raise AdmissionError(502, "Actionbase returned an invalid turn admission grant.", delivery_uncertain=True)

    def recover(self, identity, through_turn):
        status, result = self._request("POST", "recover", body={**identity, "throughTurn": through_turn})
        if status != 200:
            raise AdmissionError(502, "Actionbase did not confirm the prior turn outcome.", delivery_uncertain=True)
        return self._terminal(result, through_turn)

    def stop(self, identity, through_turn):
        return self._terminal_request("stop", identity, through_turn)

    def settle(self, identity, through_turn):
        return self._terminal_request("settle", identity, through_turn)

    def receipt(self, request_id, through_turn, *, include_admission=False):
        return self._terminal_request("receipt", {"requestId": request_id}, through_turn,
                                      include_admission=include_admission)

    def _terminal_request(self, action, identity, through_turn, *, include_admission=False):
        body = {**identity, "throughTurn": through_turn}
        if include_admission:
            body["includeAdmission"] = True
        status, result = self._request("POST", action, body=body)
        if status != 200:
            raise AdmissionError(502, "Actionbase did not confirm the turn outcome.", delivery_uncertain=True)
        if (include_admission and result.keys() == {"status", "turnNumber"}
                and result["status"] in ("unseen", "recorded")
                and type(result["turnNumber"]) is int and result["turnNumber"] == through_turn + 1):
            return result
        return self._terminal(result, through_turn)

    def _terminal(self, result, through_turn):
        if result.get("status") == "completed":
            return self._completed(result, through_turn)
        if (result.keys() == {"status", "turnNumber", "hasEffects"} and result["status"] in ("interrupted", "stopped")
                and type(result["turnNumber"]) is int and result["turnNumber"] == through_turn + 1
                and type(result["hasEffects"]) is bool):
            return result
        raise AdmissionError(502, "Actionbase returned an invalid prior turn outcome.", delivery_uncertain=True)

    def start(self, identity, owner):
        status, receipt = self._request("POST", "start", body={**identity, "ownerToken": owner})
        if status != 200 or receipt.keys() != {"status"} | LEASE_FIELDS or receipt["status"] != "running":
            raise AdmissionError(502, "Actionbase did not confirm the turn execution grant.", delivery_uncertain=True)
        return self._renewal_interval(receipt)

    def renew(self, identity, owner, *, timeout):
        status, receipt = self._request("POST", "renew", body={**identity, "ownerToken": owner},
                                        timeout=min(timeout, self._timeout, 5))
        if status != 200 or receipt.keys() != {"status"} | LEASE_FIELDS or receipt["status"] != "running":
            raise AdmissionError(502, "Actionbase did not confirm turn renewal.", delivery_uncertain=True)
        return self._renewal_interval(receipt)

    @staticmethod
    def _renewal_interval(receipt):
        duration, interval = receipt["leaseDurationMs"], receipt["renewAfterMs"]
        if type(duration) is not int or type(interval) is not int or not 0 < interval < duration:
            raise AdmissionError(502, "Actionbase returned an invalid renewal schedule.", delivery_uncertain=True)
        return interval / 1000

    def release(self, identity, owner):
        status, receipt = self._request("POST", "release",
                                        body={**identity, "ownerToken": owner, "noEffects": True})
        if status != 200 or receipt != {"status": "released"}:
            raise AdmissionError(502, "Actionbase did not confirm the turn release.", delivery_uncertain=True)

    def complete(self, identity, owner, through_turn, event, checkpoint, workspace_revision=None):
        if checkpoint is not None:
            try:
                attachment = checkpoint_attachment(event["payload"]["runtime"], checkpoint)
            except CheckpointError as error:
                raise AdmissionError(error.status, str(error)) from None
            event = {**event, "checkpoint": attachment}
        body = {**identity, "ownerToken": owner, "event": event}
        if workspace_revision is not None:
            body["workspaceRevision"] = workspace_revision
        status, result = self._request("POST", "complete", body=body)
        receipt = self._completed(result, through_turn)
        if (status != 200 or receipt["eventId"] != event["eventId"]
                or receipt.get("workspaceRevision") != workspace_revision):
            raise AdmissionError(502, "Actionbase did not confirm the admitted turn.", delivery_uncertain=True)
        return receipt

    @staticmethod
    def _matches_turn(result, through_turn):
        return (isinstance(result.get("eventId"), str) and EVENT_ID.fullmatch(result["eventId"])
                and type(result.get("turnNumber")) is int and result["turnNumber"] == through_turn + 1)

    def _completed(self, result, through_turn):
        fields = {"status", "eventId", "turnNumber", "cached"}
        if (result.keys() - {"workspaceRevision"} != fields or result.get("status") != "completed"
                or not self._matches_turn(result, through_turn) or type(result["cached"]) is not bool
                or ("workspaceRevision" in result
                    and (type(result["workspaceRevision"]) is not int or result["workspaceRevision"] < 0))):
            raise AdmissionError(502, "Actionbase returned an invalid admitted turn receipt.", delivery_uncertain=True)
        return result

    def replace_workspace(self, owner, snapshot):
        status, result = self._request("PUT", "workspace", body=snapshot, owner=owner, limit=MAX_WORKSPACE_REQUEST)
        if status != 200:
            raise AdmissionError(502, "Actionbase did not confirm the managed workspace edit.")
        return result

    def write_memory(self, owner, method, *, fields, query):
        status, result = self._request(method, f"memory?{urlencode(query)}", body=fields, owner=owner,
                                       limit=MAX_WORKSPACE_REQUEST)
        if status != 200:
            raise AdmissionError(502, "Actionbase did not confirm the managed memory operation.")
        return result


class ManagedTurnWrites:
    """Close host mutation callbacks before deciding whether release is safe."""

    def __init__(self, admission, owner):
        self.admission = admission
        self.owner = owner
        self.lock = Lock()
        self.closed = False

    def _begin(self):
        with self.lock:
            if self.closed:
                raise AdmissionError(409, "This turn no longer accepts managed state changes.")

    def workspace(self, snapshot):
        self._begin()
        return self.admission.replace_workspace(self.owner, snapshot)

    def memory(self, method, *, fields, query):
        self._begin()
        return self.admission.write_memory(self.owner, method, fields=fields, query=query)

    def close(self):
        with self.lock:
            self.closed = True


class TurnHeartbeat:
    """Renew an executing owner and stop before the host finalizes the turn."""

    def __init__(self, admission, identity, owner, interval, writes):
        self.admission = admission
        self.identity = identity
        self.owner = owner
        self.interval = interval
        self.writes = writes
        self.finished = Event()
        self.fenced = Event()
        self.thread = Thread(target=self._renew, name="agent-store-turn-renewal", daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def _renew(self):
        while not self.finished.wait(self.interval):
            try:
                self.interval = self.admission.renew(self.identity, self.owner, timeout=self.interval)
            except AdmissionError as error:
                if error.status == 409:
                    self.writes.close()
                    self.fenced.set()
                    return

    def __exit__(self, *_error):
        self.finished.set()
        self.thread.join()

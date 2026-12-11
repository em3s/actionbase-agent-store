"""One confirmed application calendar call per native ZeroClaw turn."""

import json
from threading import Lock

from zeroclaw_snapshot import (
    CALENDAR_PROPOSAL_TOOL_NAME, CALENDAR_TOOL_NAME, calendar_arguments, calendar_proposal_arguments,
    calendar_proposal_result, calendar_result, unique_fields,
)


LOCAL_NAME = "calendar_list"
DESCRIPTION = "List calendar events for the current agent from date_from through date_to, inclusive."
PARAMETERS = {
    "type": "object",
    "properties": {
        "date_from": {"type": "string", "format": "date"},
        "date_to": {"type": "string", "format": "date"},
    },
    "required": ["date_from", "date_to"],
    "additionalProperties": False,
}
TOOLS = ({"name": LOCAL_NAME, "description": DESCRIPTION, "inputSchema": PARAMETERS,
          "annotations": {"readOnlyHint": True}},)


class _CalendarTool:

    def __init__(self, invoke, *, protected):
        self._invoke = invoke
        self._protected = tuple(filter(None, protected))
        self._lock = Lock()
        self._approved = None
        self._result = None
        self._failed = False

    def authorize(self, identity, name, arguments):
        self.validate_arguments(arguments)
        if any(secret in value for secret in self._protected for value in arguments.values()):
            raise ValueError("The calendar arguments contain protected text.")
        with self._lock:
            if name != self.native_name or self._approved is not None:
                raise ValueError("The calendar tool is outside the current turn.")
            self._approved = identity, arguments.copy()

    def dispatch(self, name, arguments):
        self.validate_arguments(arguments)
        with self._lock:
            if name != self.local_name or self._approved is None or self._approved[1] != arguments or self._failed:
                raise ValueError("The calendar tool is outside the current turn.")
            if self._result is not None:
                return self._result
            try:
                result = self.validate_result(self._invoke(self._approved[0], arguments), arguments)
                if any(secret in json.dumps(result, ensure_ascii=False) for secret in self._protected):
                    raise ValueError("The calendar tool returned protected text.")
                self._result = result
            except (OSError, RuntimeError, ValueError, TypeError):
                self._failed = True
                raise ValueError("The calendar tool could not be confirmed.") from None
            return self._result

    def accept(self, identity, text):
        try:
            actual = json.loads(text, object_pairs_hook=unique_fields)
            with self._lock:
                if self._approved is not None and self._approved[0] == identity and self._result is not None:
                    if self.validate_result(actual, self._approved[1]) == self._result:
                        return self._result
        except (ValueError, RecursionError):
            pass
        raise ValueError("The runtime did not return the confirmed calendar result.")


class CalendarRead(_CalendarTool):
    local_name = LOCAL_NAME
    native_name = CALENDAR_TOOL_NAME
    native_names = {native_name: native_name}
    specs = ({"name": native_name, "description": DESCRIPTION, "parameters": PARAMETERS},)
    mcp_tools = TOOLS
    validate_arguments = staticmethod(calendar_arguments)
    validate_result = staticmethod(calendar_result)


class CalendarProposal(_CalendarTool):
    local_name = "calendar_propose"
    native_name = CALENDAR_PROPOSAL_TOOL_NAME
    native_names = {native_name: native_name}
    description = "Ask the user to approve a calendar event before it is created."
    prompt = ("A calendar proposal requests human approval. If approval is required, say the proposed event "
              "is awaiting approval. Do not claim the event was created or repeat the opaque approval ID.")
    parameters = {
        "type": "object",
        "properties": {
            "title": {"type": "string", "minLength": 1, "maxLength": 256},
            "start": {"type": "string", "format": "date-time"},
            "end": {"type": "string", "format": "date-time"},
        },
        "required": ["title", "start", "end"],
        "additionalProperties": False,
    }
    specs = ({"name": native_name, "description": description, "parameters": parameters},)
    mcp_tools = ({"name": local_name, "description": description, "inputSchema": parameters,
                  "annotations": {"readOnlyHint": False, "destructiveHint": False}},)
    validate_arguments = staticmethod(calendar_proposal_arguments)

    @staticmethod
    def validate_result(result, _arguments):
        return calendar_proposal_result(result)


class ScopedTools:
    """Route provider authorization and native result proof to configured MCP tools."""

    def __init__(self, reads):
        self.prompt = next((read.prompt for read in reads if getattr(read, "prompt", None)), None)
        self._reads = {name: read for read in reads for name in read.native_names}
        self.native_names = {name: name for name in self._reads}
        self.specs = tuple(spec for read in reads for spec in read.specs)
        self._approved = {}

    def authorize(self, identity, name, arguments):
        read = self._reads[name]
        read.authorize(identity, name, arguments)
        self._approved[identity] = read

    def accept(self, identity, text):
        if identity not in self._approved:
            raise ValueError("The runtime returned an unapproved tool call.")
        return self._approved[identity].accept(identity, text)

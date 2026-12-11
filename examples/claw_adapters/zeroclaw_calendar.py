"""One confirmed read-only application calendar call per native ZeroClaw turn."""

import json
from threading import Lock

from zeroclaw_snapshot import CALENDAR_TOOL_NAME, calendar_arguments, calendar_result, unique_fields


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


class CalendarRead:
    specs = ({"name": CALENDAR_TOOL_NAME, "description": DESCRIPTION, "parameters": PARAMETERS},)
    native_names = {CALENDAR_TOOL_NAME: CALENDAR_TOOL_NAME}
    prompt = None

    def __init__(self, read, *, protected):
        self._read = read
        self._protected = tuple(filter(None, protected))
        self._lock = Lock()
        self._approved = None
        self._result = None
        self._failed = False

    def authorize(self, identity, name, arguments):
        calendar_arguments(arguments)
        with self._lock:
            if name != CALENDAR_TOOL_NAME or self._approved is not None:
                raise ValueError("The calendar read is outside the current turn.")
            self._approved = identity, arguments.copy()

    def dispatch(self, name, arguments):
        calendar_arguments(arguments)
        with self._lock:
            if name != LOCAL_NAME or self._approved is None or self._approved[1] != arguments or self._failed:
                raise ValueError("The calendar read is outside the current turn.")
            if self._result is not None:
                return self._result
            try:
                result = calendar_result(self._read(self._approved[0], arguments), arguments)
                if any(secret in json.dumps(result, ensure_ascii=False) for secret in self._protected):
                    raise ValueError("The calendar read returned protected text.")
                self._result = result
            except (OSError, RuntimeError, ValueError, TypeError):
                self._failed = True
                raise ValueError("The calendar read could not be confirmed.") from None
            return self._result

    def accept(self, identity, text):
        try:
            actual = json.loads(text, object_pairs_hook=unique_fields)
            with self._lock:
                if self._approved is not None and self._approved[0] == identity and self._result is not None:
                    if calendar_result(actual, self._approved[1]) == self._result:
                        return self._result
        except (ValueError, RecursionError):
            pass
        raise ValueError("The runtime did not return the confirmed calendar result.")


class ScopedReads:
    """Route provider authorization and native result proof to configured MCP tools."""
    prompt = None

    def __init__(self, reads):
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

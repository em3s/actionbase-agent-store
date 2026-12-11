"""One authorized, member-bound keyed memory read for a native ZeroClaw turn."""

import json
import re
from threading import Lock

from repository import RepositoryError
from zeroclaw_snapshot import MEMORY_TOOL_NAME, memory_key, unique_fields


LOCAL_NAME = "memory_get"
DESCRIPTION = "Read one saved memory by its exact key in the current agent."
PARAMETERS = {
    "type": "object",
    "properties": {"key": {"type": "string", "minLength": 1, "maxLength": 256}},
    "required": ["key"],
    "additionalProperties": False,
}
SPEC = {"name": MEMORY_TOOL_NAME, "description": DESCRIPTION, "parameters": PARAMETERS}
TOOLS = ({"name": LOCAL_NAME, "description": DESCRIPTION, "inputSchema": PARAMETERS,
          "annotations": {"readOnlyHint": True}},)


def _key(arguments):
    if not isinstance(arguments, dict) or arguments.keys() != {"key"}:
        raise ValueError("The memory read accepts one key.")
    return memory_key(arguments["key"])


def result_text(result):
    # The native provider treats bare bracket markers as media; escaping them
    # inside the tool's JSON retains the exact decoded text.
    encoded = json.dumps(result, ensure_ascii=False, separators=(",", ":"))
    return re.sub(r'"(?:[^"\\]|\\.)*"', lambda item: item[0].replace("[", "\\u005b"), encoded)


class KeyedMemoryRead:
    specs = (SPEC,)
    native_names = {MEMORY_TOOL_NAME: MEMORY_TOOL_NAME}
    prompt = None

    def __init__(self, recall, *, protected=()):
        self._recall = recall
        self._protected = tuple(value for value in protected if value)
        self._lock = Lock()
        self._approved = None
        self._result = None
        self._failed = False

    def authorize(self, identity, name, arguments):
        key = _key(arguments)
        with self._lock:
            if name != MEMORY_TOOL_NAME or self._approved is not None or any(value in key for value in self._protected):
                raise ValueError("The memory read is outside the current turn.")
            self._approved = (identity, key)

    def dispatch(self, name, arguments):
        key = _key(arguments)
        with self._lock:
            if name != LOCAL_NAME or self._approved is None or self._approved[1] != key or self._failed:
                raise ValueError("The memory read is outside the current turn.")
            if self._result is not None:
                return self._result
            try:
                response = self._recall({"runtime": "zeroclaw", "key": key})
                self._result = self._project(response, key)
            except (OSError, RepositoryError, RuntimeError, ValueError, TypeError):
                self._failed = True
                raise ValueError("The scoped memory read could not be confirmed.") from None
            return self._result

    def _project(self, response, key):
        if not isinstance(response, dict) or response.keys() != {"memories"} or not isinstance(response["memories"], list):
            raise ValueError("The scoped memory read returned an invalid result.")
        rows = response["memories"]
        if not rows:
            return {"key": key, "missing": True}
        if len(rows) != 1 or not isinstance(rows[0], dict) or rows[0].get("key") != key:
            raise ValueError("The scoped memory read returned an invalid result.")
        content, category = rows[0].get("content"), rows[0].get("category")
        for value, limit in ((content, 16 * 1024), (category, 256)):
            if (not isinstance(value, str) or len(value.encode("utf-8")) > limit
                    or any(secret in value for secret in self._protected)):
                raise ValueError("The scoped memory read returned an invalid result.")
        return {"key": key, "content": content, "category": category}

    def accept(self, identity, text):
        try:
            actual = json.loads(text, object_pairs_hook=unique_fields)
        except (ValueError, RecursionError):
            raise ValueError("The runtime returned an invalid memory result.") from None
        with self._lock:
            if (self._approved is None or self._approved[0] != identity or self._failed
                    or self._result is None or actual != self._result):
                raise ValueError("The runtime did not return the scoped memory result.")
            return self._result

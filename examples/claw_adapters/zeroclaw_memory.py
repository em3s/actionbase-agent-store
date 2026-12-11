"""Expose ZeroClaw's keyed memory tools over MCP using member-scoped Actionbase state."""

from contextlib import contextmanager
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import re
from secrets import token_urlsafe
from threading import Lock, Thread
from time import monotonic
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


SERVER_NAME = "agent_store"
MEMORY_NAMES = ("memory_store", "memory_recall", "memory_forget")
NATIVE_NAMES = {name: f"{SERVER_NAME}__{name}" for name in MEMORY_NAMES}
POLICY = (
    "Use memory_store for durable facts or preferences the user asks you to retain. "
    "Use memory_recall when the user asks what you remember, and memory_forget to remove the requested key. "
    "A memory only changes after the tool reports success."
)
_DESCRIPTION = {
    "memory_store": "Store a fact, preference, or note in long-term memory. Use category 'core' for permanent facts, "
                    "'daily' for session notes, 'conversation' for chat context, or a custom category name.",
    "memory_recall": "Search long-term memory for relevant facts, preferences, or context. Returns scored results ranked "
                     "by relevance. Supports keyword search, recent recall with omitted query or bare '*', time-only "
                     "query (since/until), or both.",
    "memory_forget": "Remove a memory by key. Use to delete outdated facts or sensitive data. Returns whether the "
                     "memory was found and removed.",
}
_PARAMETERS = {
    "memory_store": {"type": "object", "properties": {
        "key": {"type": "string", "description": "Unique key for this memory (e.g. 'user_lang', 'project_stack')"},
        "content": {"type": "string", "description": "The information to remember"},
        "category": {"type": "string", "description": "Memory category: 'core' (permanent), 'daily' (session), "
                                                   "'conversation' (chat), or a custom category name. Defaults to 'core'."},
    }, "required": ["key", "content"]},
    "memory_recall": {"type": "object", "properties": {
        "query": {"type": "string", "description": "Keywords or phrase to search for in memory. Omit or pass bare '*' "
                                                  "to return recent memories; non-bare wildcard terms remain keyword searches."},
        "limit": {"type": "integer", "description": "Max results to return (default: 5)"},
        "since": {"type": "string", "description": "Filter memories created at or after this time (RFC 3339, "
                                                  "e.g. 2025-03-01T00:00:00Z)"},
        "until": {"type": "string", "description": "Filter memories created at or before this time (RFC 3339)"},
        "search_mode": {"type": "string", "enum": ["bm25", "embedding", "hybrid"],
                        "description": "Search strategy: bm25 (keyword), embedding (semantic), or hybrid (both). "
                                       "Defaults to config value."},
    }},
    "memory_forget": {"type": "object", "properties": {
        "key": {"type": "string", "description": "The key of the memory to forget"},
    }, "required": ["key"]},
}
TOOL_SPECS = [
    {"name": name, "description": _DESCRIPTION[name], "parameters": _PARAMETERS[name]}
    for name in MEMORY_NAMES
]
_RFC3339 = re.compile(r"\d{4}-\d\d-\d\d[Tt]\d\d:\d\d:\d\d(?:\.\d+)?(?:[Zz]|[+-]\d\d:\d\d)")


class ZeroClawMemoryError(RuntimeError):
    """ZeroClaw memory could not be confirmed by Actionbase."""


def _date(arguments, name):
    value = arguments.get(name)
    if value is None:
        return None
    try:
        if not _RFC3339.fullmatch(value):
            raise ValueError
        return datetime.fromisoformat(value.upper().replace("Z", "+00:00"))
    except ValueError:
        suffix = ", e.g. 2025-03-01T00:00:00Z" if name == "since" else ""
        raise ZeroClawMemoryError(f"Invalid '{name}' date: {value}. Expected RFC 3339 format{suffix}") from None


def _validate(name, arguments):
    properties = _PARAMETERS[name]["properties"]
    if not isinstance(arguments, dict) or arguments.keys() - properties.keys():
        raise ZeroClawMemoryError("Invalid memory tool arguments.")
    for field in _PARAMETERS[name].get("required", []):
        if field not in arguments:
            raise ZeroClawMemoryError(f"Missing '{field}' parameter")
    for field, value in arguments.items():
        schema = properties[field]
        expected = str if schema["type"] == "string" else int
        if type(value) is not expected or value not in schema.get("enum", [value]):
            raise ZeroClawMemoryError("Invalid memory tool arguments.")
    try:
        too_large = any(len(value.encode()) > 64 * 1024 for value in arguments.values() if isinstance(value, str))
    except UnicodeError:
        raise ZeroClawMemoryError("Memory arguments must use valid UTF-8.") from None
    if too_large:
        raise ZeroClawMemoryError("Memory tool arguments exceed the allowed size.")


class ActionbaseMemory:
    def __init__(self, url, *, write_memory=None):
        self.url = url
        self.write_memory = write_memory

    def _request(self, method, *, fields=None, query=None):
        parameters = {"runtime": "zeroclaw", **(query or {})}
        if method != "GET" and self.write_memory is not None:
            try:
                return self.write_memory(method, fields=fields, query=parameters)
            except RuntimeError:
                raise ZeroClawMemoryError("Actionbase did not confirm the memory operation.") from None
        url = f"{self.url}?{urlencode(parameters)}"
        request = Request(url, data=json.dumps(fields).encode() if fields is not None else None,
                          headers={"Content-Type": "application/json"}, method=method)
        try:
            with urlopen(request, timeout=5) as response:
                return json.load(response)
        except (OSError, UnicodeError, ValueError) as error:
            if isinstance(error, HTTPError):
                error.close()
            raise ZeroClawMemoryError("Actionbase did not confirm the memory operation.") from None

    def execute(self, name, arguments):
        _validate(name, arguments)
        if name == "memory_store":
            entry = {
                "key": arguments["key"], "content": arguments["content"],
                "category": arguments.get("category", "core"),
            }
            result = self._request("POST", fields=entry)
            if not isinstance(result, dict) or any(result.get(key) != value for key, value in entry.items()):
                raise ZeroClawMemoryError("Actionbase returned an invalid memory acknowledgment.")
            return f"Stored memory: {entry['key']}"
        if name == "memory_forget":
            key = arguments["key"]
            result = self._request("DELETE", query={"key": key})
            if not isinstance(result, dict) or type(result.get("removed")) is not bool:
                raise ZeroClawMemoryError("Actionbase returned an invalid memory acknowledgment.")
            return f"Forgot memory: {key}" if result["removed"] else f"No memory found with key: {key}"

        since, until = (_date(arguments, name) for name in ("since", "until"))
        if since is not None and until is not None and since >= until:
            raise ZeroClawMemoryError("'since' must be before 'until'")
        query = {key: arguments[key] for key in ("query", "limit", "since", "until") if key in arguments}
        if query.get("limit", 5) < 0:
            query.pop("limit")
        body = self._request("GET", query=query)
        entries = body.get("memories") if isinstance(body, dict) else None
        if not isinstance(entries, list):
            raise ZeroClawMemoryError("Actionbase returned invalid memories.")
        result = []
        for entry in entries:
            if not isinstance(entry, dict) or not all(isinstance(entry.get(key), str)
                                                     for key in ("category", "key", "content")):
                raise ZeroClawMemoryError("Actionbase returned invalid memories.")
            score = entry.get("score")
            relevance = f" [{score:.0%}]" if isinstance(score, (float, int)) and 0 <= score <= 1 else ""
            result.append(f"- [{entry['category']}] {entry['key']}: {entry['content']}{relevance}\n")
        return f"Found {len(result)} memories:\n" + "".join(result) if result else "No memories found."


class MemoryToolBridge:
    """Bind one selected wire call to one matching in-process MCP result."""

    specs = TOOL_SPECS
    native_names = NATIVE_NAMES
    prompt = POLICY

    def __init__(self, memory, trace):
        self.memory = memory
        self.trace = trace
        self.lock = Lock()
        self.call = None
        self.result = None
        self.failed = False

    def authorize(self, identity, name, arguments):
        _validate(name, arguments)
        with self.lock:
            if self.call is not None:
                raise ZeroClawMemoryError("ZeroClaw already selected a memory operation.")
            self.call = (identity, name, arguments)

    def execute(self, name, arguments):
        started = monotonic()
        with self.lock:
            if self.call is None or self.call[1:] != (name, arguments):
                raise ZeroClawMemoryError("ZeroClaw requested a memory operation outside this turn.")
            if self.result is not None:
                return self.result, self.failed
            details = {"name": name, "nativeName": NATIVE_NAMES[name], "callId": self.call[0]}
            if self.trace is not None:
                self.trace("Tool", "tool.call", details)
            try:
                self.result = self.memory.execute(name, arguments)
            except ZeroClawMemoryError as error:
                self.result = f"Error: {error}"
                self.failed = True
            if self.trace is not None:
                self.trace("Tool", "tool.result", {
                    **details, "status": "error" if self.failed else "success",
                    "durationMs": round((monotonic() - started) * 1000),
                })
            return self.result, self.failed

    def accept(self, identity, text):
        with self.lock:
            if self.call is None or self.call[0] != identity or self.result is None:
                raise ZeroClawMemoryError("ZeroClaw did not execute the selected memory operation.")
            actual = text.strip()
            if self.failed:
                # ZeroClaw adds this wrapper to MCP isError tool results.
                operation = self.call[1]
                actual = actual.removeprefix(f"Error: MCP `{operation}` (server `{SERVER_NAME}`) returned isError: ")
            if actual != self.result.strip():
                raise ZeroClawMemoryError("ZeroClaw returned a mismatching memory result.")
            return self.result


@contextmanager
def memory_tool_server(bridge):
    """Expose only the three named memory functions to a request-scoped ZeroClaw CLI."""
    route = f"/{token_urlsafe(24)}"

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_GET(self):
            self.send_error(405)

        def do_POST(self):
            if self.path != route:
                self.send_error(404)
                return
            self.connection.settimeout(5)
            try:
                length = int(self.headers["Content-Length"])
                if not 0 < length <= 512 * 1024:
                    raise ValueError
                request = json.loads(self.rfile.read(length))
                if not isinstance(request, dict):
                    raise ValueError
            except (TypeError, ValueError, TimeoutError):
                self.send_error(400)
                return
            if "id" not in request:
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            method = request.get("method")
            params = request.get("params", {})
            envelope = {"jsonrpc": "2.0", "id": request["id"]}
            if method == "initialize" and isinstance(params, dict):
                result = {
                    "protocolVersion": params.get("protocolVersion", "2025-03-26"),
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": SERVER_NAME, "version": "1"},
                }
            elif method == "tools/list":
                result = {"tools": [
                    {"name": spec["name"], "description": spec["description"], "inputSchema": spec["parameters"]}
                    for spec in TOOL_SPECS
                ]}
            elif method == "tools/call" and isinstance(params, dict) and params.get("name") in MEMORY_NAMES:
                try:
                    text, failed = bridge.execute(params["name"], params.get("arguments", {}))
                except ZeroClawMemoryError as error:
                    text, failed = f"Error: {error}", True
                result = {"content": [{"type": "text", "text": text}], "isError": failed}
            elif method == "ping":
                result = {}
            else:
                envelope["error"] = {"code": -32601, "message": "Unknown memory tool method."}
                result = None
            if result is not None:
                envelope["result"] = result
            body = json.dumps(envelope).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}{route}"
        finally:
            server.shutdown()
            thread.join()

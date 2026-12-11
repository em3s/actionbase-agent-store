"""Read-only conversation statistics over turns loaded from Agent Store."""

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from secrets import token_urlsafe
from threading import Thread
from time import monotonic

NAME = "conversation_stats"
DESCRIPTION = "Count persisted user and assistant messages in recent turns, before the current turn."
PARAMETERS = {
    "type": "object",
    "properties": {"last_n": {"type": "integer", "minimum": 1, "maximum": 20}},
    "additionalProperties": False,
}
TOOL_NAMES = frozenset({NAME, f"demo__{NAME}", f"mcp_demo_{NAME}", f"mcp__demo__{NAME}"})


def conversation_stats(turns, arguments):
    if not isinstance(arguments, dict) or arguments.keys() - {"last_n"}:
        raise ValueError("conversation_stats accepts only last_n.")
    last_n = arguments.get("last_n", 20)
    if type(last_n) is not int or not 1 <= last_n <= 20:
        raise ValueError("last_n must be an integer between 1 and 20.")
    visible = turns[-last_n:]
    roles = [item["role"] for turn in visible for item in turn["payload"]["messages"]]
    return {
        "turns": len(visible),
        "userMessages": roles.count("user"),
        "assistantMessages": roles.count("assistant"),
    }


@contextmanager
def demo_tool_server(turns, trace=None, *, native_name=NAME, workspace_tools=(), workspace_dispatch=None,
                     include_stats=True, workspace_result_text=json.dumps):
    """Expose conversation stats and optional scoped workspace tools via loopback MCP."""
    workspace_names = {tool["name"] for tool in workspace_tools}
    if workspace_names and (workspace_dispatch is None or NAME in workspace_names):
        raise ValueError("Invalid workspace tool registration.")
    max_request = 6 * 64 * 1024 + 8192 if workspace_names else 8192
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
                if not 0 < length <= max_request:
                    raise ValueError
                request = json.loads(self.rfile.read(length))
                if not isinstance(request, dict):
                    raise ValueError
            except (KeyError, ValueError, TypeError, TimeoutError):
                self.send_error(400)
                return
            if "id" not in request:
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            method = request.get("method")
            params = request.get("params") or {}
            response = {"jsonrpc": "2.0", "id": request["id"]}
            if method == "initialize" and isinstance(params, dict):
                result = {
                    "protocolVersion": params.get("protocolVersion", "2025-03-26"),
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": "agent-store-demo", "version": "1"},
                }
            elif method == "tools/list":
                stats = [{
                    "name": NAME, "description": DESCRIPTION, "inputSchema": PARAMETERS,
                    "annotations": {"readOnlyHint": True},
                }] if include_stats else []
                result = {"tools": [*stats, *workspace_tools]}
            elif include_stats and method == "tools/call" and isinstance(params, dict) and params.get("name") == NAME:
                arguments = params.get("arguments", {})
                started = monotonic()
                try:
                    stats = conversation_stats(turns, arguments)
                except ValueError:
                    result = {"isError": True, "content": [{"type": "text", "text": "Invalid tool arguments."}]}
                else:
                    if trace is not None:
                        detail = {"name": NAME, "nativeName": native_name, "callId": str(request["id"])}
                        trace("Tool", "tool.call", {**detail, "arguments": arguments})
                        trace("Tool", "tool.result", {
                            **detail, "status": "success", "result": stats,
                            "durationMs": round((monotonic() - started) * 1000),
                        })
                    result = {"content": [{"type": "text", "text": json.dumps(stats)}]}
            elif (method == "tools/call" and isinstance(params, dict)
                    and isinstance(params.get("name"), str) and params["name"] in workspace_names):
                try:
                    value = workspace_dispatch(params["name"], params.get("arguments", {}))
                except (UnicodeError, ValueError):
                    result = {"isError": True, "content": [{"type": "text", "text": "Invalid workspace tool arguments."}]}
                else:
                    result = {"content": [{"type": "text", "text": workspace_result_text(value)}]}
            elif method == "ping":
                result = {}
            else:
                result = None
                response["error"] = {"code": -32601, "message": "Unknown demo tool method."}
            if result is not None:
                response["result"] = result
            body = json.dumps(response).encode()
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

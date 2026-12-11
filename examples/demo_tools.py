"""Conversation statistics and native tool observations for the nanobot demo."""

import json
from time import monotonic

from nanobot.agent.hook import AgentHook
from nanobot.agent.tools.base import Tool


WINDOW_SIZE = 20
WORKSPACE_TOOL_NAMES = frozenset({"read_file", "apply_patch", "write_file"})
WORKSPACE_WRITE_NAMES = frozenset({"apply_patch", "write_file"})


def workspace_tool_trace(trace):
    if trace is None:
        return None
    call_ids = set()
    omitted = "[Actionbase workspace file data omitted]"

    def redact(value):
        if isinstance(value, list):
            return [redact(item) for item in value]
        if not isinstance(value, dict):
            return value
        function = value.get("function")
        if isinstance(function, dict) and function.get("name") in WORKSPACE_TOOL_NAMES and "arguments" in function:
            if isinstance(value.get("id"), str):
                call_ids.add(value["id"])
            return value | {"function": function | {"arguments": omitted}}
        if value.get("role") == "tool" and value.get("tool_call_id") in call_ids:
            return value | {"content": omitted}
        return {key: redact(item) for key, item in value.items()}

    def observe(component, action, detail):
        if component == "Model":
            detail = redact(detail)
        elif component == "Tool" and detail.get("name") in WORKSPACE_TOOL_NAMES:
            if isinstance(detail.get("callId"), str):
                call_ids.add(detail["callId"])
            detail = {key: omitted if key in {"arguments", "result"} else value for key, value in detail.items()}
        trace(component, action, detail)

    return observe


class ConversationStats(Tool):
    name = "conversation_stats"
    description = "Count persisted user and assistant messages in the recent conversation, before the current turn."
    read_only = True
    parameters = {
        "type": "object",
        "properties": {
            "last_n": {
                "type": "integer", "minimum": 1, "maximum": WINDOW_SIZE,
                "description": "Count this many recent persisted turns, up to the available window.",
            },
        },
        "additionalProperties": False,
    }

    def __init__(self, turns):
        self.turns = turns

    async def execute(self, last_n=WINDOW_SIZE):
        visible = self.turns[-last_n:]
        roles = [message["role"] for turn in visible for message in turn["payload"]["messages"]]
        return json.dumps({
            "turns": len(visible),
            "userMessages": roles.count("user"),
            "assistantMessages": roles.count("assistant"),
        })


class ToolTrace(AgentHook):
    def __init__(self, trace, workspace_tools=None):
        super().__init__()
        self.trace = trace
        self.workspace_tools = workspace_tools
        self.started = {}

    async def on_tool_execution_event(self, context):
        call = context.tool_calls[0]
        identity = {"name": call.name, "callId": call.id}
        if not context.tool_events:
            self.started[call.id] = monotonic()
            if self.trace:
                self.trace("Tool", "tool.call", {**identity, "arguments": call.arguments})
            return
        started = self.started.pop(call.id, None)
        status = context.tool_events[0]["status"]
        if self.workspace_tools and call.name in WORKSPACE_WRITE_NAMES and status != "ok":
            self.workspace_tools.failure = self.workspace_tools.failure or "The workspace edit did not complete."
        if not self.trace:
            return
        result = context.tool_results[0]
        try:
            result = json.loads(result)
        except (TypeError, ValueError):
            pass
        self.trace("Tool", "tool.result", {
            **identity,
            "status": status,
            "result": result,
            **({"durationMs": round((monotonic() - started) * 1000)} if started is not None else {}),
        })

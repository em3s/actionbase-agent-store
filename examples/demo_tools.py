"""The read-only tool and execution hook exposed by the nanobot demo."""

import json
from time import monotonic

from nanobot.agent.hook import AgentHook
from nanobot.agent.tools.base import Tool


WINDOW_SIZE = 20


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
    def __init__(self, trace):
        super().__init__()
        self.trace = trace
        self.started = {}

    async def on_tool_execution_event(self, context):
        call = context.tool_calls[0]
        identity = {"name": call.name, "callId": call.id}
        if not context.tool_events:
            self.started[call.id] = monotonic()
            self.trace("Tool", "tool.call", {**identity, "arguments": call.arguments})
            return
        started = self.started.pop(call.id, None)
        result = context.tool_results[0]
        try:
            result = json.loads(result)
        except (TypeError, ValueError):
            pass
        self.trace("Tool", "tool.result", {
            **identity,
            "status": context.tool_events[0]["status"],
            "result": result,
            **({"durationMs": round((monotonic() - started) * 1000)} if started is not None else {}),
        })

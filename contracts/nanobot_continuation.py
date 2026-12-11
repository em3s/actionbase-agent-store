#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0"]
# ///
"""Compare stock nanobot continuation with its private Actionbase wire representation."""

import asyncio
from copy import deepcopy
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from loguru import logger
from nanobot import Nanobot
from nanobot.agent.context import ContextBuilder
from nanobot.agent.loop import AgentLoop
from nanobot.agent.tools.registry import ToolRegistry
from nanobot.config.schema import Config
from nanobot.providers.base import LLMProvider, LLMResponse, ProviderConversationState, ToolCallRequest
from nanobot.session.manager import SessionManager

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))

from nanobot_session import export_completed_turn, memory_sessions, restore_completed_session


KEY = "cli:continuation-fixture"
FACT = "violet-meteor-7240"
FIRST = "Read the fixture token and leave a single receipt."
FINAL = "The fixture was processed."
NEXT = "What token did the tool return previously?"


class Replay(LLMProvider):
    def __init__(self, manager, phase):
        super().__init__(provider_name="fixture")
        self.manager = manager
        self.phase = phase
        self.checkpoints = []
        self.seen = 0

    def get_default_model(self):
        return "fixture-model"

    async def chat(self, messages, **options):
        self.seen += 1
        results = {item.get("tool_call_id"): item.get("content") for item in messages if item.get("role") == "tool"}
        if self.phase == "flat":
            assert not results and FACT not in json.dumps(messages)
            return LLMResponse(content="The flattened transcript has no tool token.")
        if self.phase == "continue":
            assert len(results) == 2 and FACT in str(results["fixture_read"])
            assert "Patch applied" in str(results["fixture_write"])
            native_assistant = [item for item in messages if item.get("role") == "assistant" and item.get("tool_calls")]
            assert [call["id"] for item in native_assistant for call in item["tool_calls"]] == [
                "fixture_read", "fixture_write",
            ]
            return LLMResponse(content=f"The previous tool token was {FACT}.")
        if results:
            view = await self.manager.state.read(KEY)
            checkpoint = view.metadata.get("runtime_checkpoint")
            assert checkpoint and checkpoint["phase"] == "tools_completed", view.metadata.keys()
            self.checkpoints.append(checkpoint["phase"])
        if "fixture_write" in results:
            assert "Patch applied" in str(results["fixture_write"])
            return LLMResponse(content=FINAL)
        if "fixture_read" in results:
            assert FACT in str(results["fixture_read"])
            return LLMResponse(content=None, finish_reason="tool_calls", tool_calls=[ToolCallRequest(
                "fixture_write", "apply_patch",
                {"edits": [{"path": "receipt.txt", "action": "add", "new_text": "recorded once\n"}]},
            )])
        advertised = {item["function"]["name"] for item in options["tools"]}
        assert {"read_file", "apply_patch"} <= advertised
        return LLMResponse(content=None, finish_reason="tool_calls", tool_calls=[ToolCallRequest(
            "fixture_read", "read_file", {"path": "fact.txt"},
        )])


async def execute(workspace, manager, phase, *, previous=(), export=False):
    config = Config()
    config.agents.defaults.workspace = str(workspace)
    config.agents.defaults.model = "fixture-model"
    config.agents.defaults.langfuse_enabled = False
    model = Replay(manager, phase)
    loop = AgentLoop.from_config(config, context_builder=ContextBuilder(workspace),
                                 tool_registry=ToolRegistry(), provider=model, session_manager=manager)
    async with Nanobot(loop) as bot:
        if phase == "first":
            await manager.state.open_with_metadata(KEY, {"continuationFixture": "native marker"})
        elif phase == "flat":
            await manager.state.import_messages(KEY, [{"role": "user", "content": FIRST},
                                                      {"role": "assistant", "content": FINAL}])
        else:
            prior = await manager.state.read(KEY)
            assert prior.metadata["continuationFixture"] == "native marker"
        result = await bot.run(FIRST if phase == "first" else NEXT, session_key=KEY)
        assert not result.error, result.error
        committed = await manager.state.read(KEY)
        assert not {"pending_user_turn", "runtime_checkpoint"} & committed.metadata.keys()
        delta = await export_completed_turn(manager, KEY, previous_messages=previous) if export else None
        if phase == "first":
            assert result.content == FINAL and model.checkpoints == ["tools_completed", "tools_completed"]
            flat = [item["content"] for item in committed.messages
                    if item["role"] in {"user", "assistant"} and isinstance(item["content"], str)]
            assert FACT not in "".join(flat) and (workspace / "receipt.txt").read_text() == "recorded once\n"
        elif phase == "continue":
            assert result.content == f"The previous tool token was {FACT}." and model.seen == 1
            assert (workspace / "receipt.txt").read_text() == "recorded once\n"
        else:
            assert result.content == "The flattened transcript has no tool token."
    return delta


def fixture(root):
    root.mkdir()
    (root / "fact.txt").write_text(FACT + "\n", encoding="utf-8")
    return root


async def verify_summary_and_provider_header(workspace):
    provider = ProviderConversationState(
        kind="fixture", provider="fixture", model="fixture-model", version=1,
        payload={"continuation": "opaque fixture"}, pending_messages=[{"role": "user", "content": "pending provider row"}],
    )
    with memory_sessions(workspace) as manager:
        source = await manager.state.import_messages(KEY, [
            {"role": "user", "content": "Old subject"},
            {"role": "assistant", "content": "Old response"},
        ])
        await manager.state.commit_summary(source, "Verified native summary", archive_end=2)
        summarized = await manager.state.read(KEY)
        assert summarized.last_archived == 2 and len(summarized.messages) == 3
        # The private sidecar format is stock. The fixture is purely
        # structural and does not claim provider-side continuation support.
        summarized.provider_state = provider
        await manager.state.restore_interruption(summarized)
        checkpoint = await export_completed_turn(manager, KEY)
        await manager.state.aclose()
    checkpoint = json.loads(json.dumps(checkpoint))
    assert checkpoint["state"]["lastArchived"] == 2
    assert checkpoint["state"]["metadata"]["_last_summary"]["text"] == "Verified native summary"
    assert checkpoint["state"]["providerState"] == provider.to_private_record()
    with memory_sessions(workspace) as manager:
        restored = restore_completed_session(manager, KEY, [checkpoint])
        observed = await manager.state.read(KEY)
        assert observed.last_archived == 2 and observed.messages == list(restored)
        assert observed.metadata["_last_summary"]["text"] == "Verified native summary"
        assert observed.provider_state.to_private_record() == provider.to_private_record()
        await manager.state.aclose()


async def run(root):
    stock = fixture(root / "stock")
    await execute(stock, SessionManager(stock, sessions_root=root / "stock-state"), "first")
    await execute(stock, SessionManager(stock, sessions_root=root / "stock-state"), "continue")

    application = fixture(root / "application")
    with memory_sessions(application) as manager:
        first = await execute(application, manager, "first", export=True)
    wire = json.loads(json.dumps(first))
    assert wire["start"] == 0
    assert wire["state"]["metadata"]["continuationFixture"] == "native marker"
    assert wire["state"]["providerState"] is None
    assert not {"runtime_checkpoint", "pending_user_turn"} & wire["state"]["metadata"].keys()
    assert len(wire["messages"]) == 6

    with memory_sessions(application) as manager:
        previous = restore_completed_session(manager, KEY, [wire])
        second = await execute(application, manager, "continue", previous=previous, export=True)
    assert second["start"] == len(first["messages"])
    assert second["state"]["generation"] == first["state"]["generation"]
    assert [item["role"] for item in second["messages"]] == ["user", "assistant"]
    assert not list(application.rglob("*.sqlite3"))
    assert not list(application.rglob("*.db"))

    with memory_sessions(application) as manager:
        active = deepcopy(wire)
        active["state"]["metadata"]["runtime_checkpoint"] = {"phase": "tools_completed"}
        image = deepcopy(wire)
        image["messages"][0]["content"] = [{"type": "image_url", "image_url": {"url": "file:///discarded"}}]
        oversized = deepcopy(wire)
        oversized["messages"][0]["content"] = "x" * (128 * 1024)
        other = deepcopy(second)
        other["state"]["generation"] = "f" * 32
        for invalid in ([active], [image], [oversized], [wire, other], [second]):
            try:
                restore_completed_session(manager, KEY, invalid)
            except ValueError:
                pass
            else:
                raise AssertionError("An invalid completed continuation was accepted.")
        restore_completed_session(manager, KEY, [wire, second])
    with memory_sessions(application) as manager:
        await execute(application, manager, "flat")
    await verify_summary_and_provider_header(application)


if __name__ == "__main__":
    logger.disable("nanobot")
    with TemporaryDirectory(prefix="nanobot-continuation-contract-") as directory:
        asyncio.run(run(Path(directory)))
    print("Stock and RAM nanobot continuation preserved native tool results and metadata without repeating writes.")

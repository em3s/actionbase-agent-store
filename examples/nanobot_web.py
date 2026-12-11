#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["markdown-it-py==4.3.0", "nanobot-ai==0.5.0"]
# ///
"""Run a localhost chat demo using configured agent runtimes and Agent Store."""

import argparse
import asyncio
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime
from http.client import HTTPException
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import import_module
import json
import os
from pathlib import Path
import re
from shutil import which
from subprocess import SubprocessError
from threading import Lock
from time import monotonic
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode
from uuid import uuid4

from loguru import logger
from nanobot import Nanobot
from nanobot.agent.context import ContextBuilder
from nanobot.agent.loop import AgentLoop
from nanobot.agent.tools.apply_patch import ApplyPatchTool
from nanobot.agent.tools.filesystem import ReadFileTool, WriteFileTool
from nanobot.agent.tools.registry import ToolRegistry
from nanobot.agent.tools.runtime_control import AgentRuntimeControl
from nanobot.config.schema import Config
from nanobot.providers.base import LLMResponse, ToolCallRequest, parse_tool_arguments
from nanobot.session.summary import is_empty_summary
from nanobot.webui.session_identity import webui_session_key

from browser_use_checkpoint import BrowserUseCheckpointTransport, run_snapshot_turn as run_browser_use_turn, validate_prompt
from demo_markdown import format_history
from hermes_checkpoint import HermesCheckpointTransport
from mixed_checkpoint import FORMATS as MIXED_NATIVE_FORMATS, MixedCheckpointTransport
from nanobot_checkpoint import CheckpointError, NanobotCheckpointTransport, PicoClawCheckpointTransport, TOKEN_ENV
from nanobot_inflight import (
    CHAIN_FORMAT, RECOVERY_FORMATS, SAFE_PATHS, NanobotInflightTransport, ReadBoundaryError,
    capture_chain, capture_read, capture_write, continue_saved_read, hydrate_read, managed_write_fields, resume_projection,
    run_admitted_read_input,
)
from nanobot_turn import DemoModel
from demo_trace import DemoTrace
from demo_tools import ConversationStats, ToolTrace, WINDOW_SIZE, workspace_tool_trace
from nanobot_session import export_completed_turn, memory_sessions, restore_completed_session
from openclaw_checkpoint import OpenClawCheckpointTransport
from repository import ActionbaseRepository, MemberRepository, RepositoryError, RepositoryMemory, history_page_end
from runtime_adapter import RuntimeTurn, StorageProfile, WorkspaceAccess, bind_completed_adapter, require_storage
from runtime_workspace import MAX_FILE_BYTES, MAX_WORKSPACE_REQUEST, WORKSPACE_FILES, decode_workspace, runtime_workspace
from tenant_auth import BASIC_CHALLENGE, TenantAccess
from turn_admission import (AdmissionError, ManagedTurnWrites, TurnAdmission, TurnHeartbeat,
                            recovery_fingerprint_mode, request_fingerprint)
from turn_admission import TOKEN_ENV as ADMISSION_TOKEN_ENV
from workspace_file_tools import StagedWorkspaceWrite, WorkspaceFileTools, WorkspaceWriteError
from zeroclaw_checkpoint import ZeroClawCheckpointTransport
from claw_adapters import hermes, openclaw, openclaw_memory, picoclaw, zeroclaw
from claw_adapters.demo_tool import conversation_stats
from claw_adapters.picoclaw_memory import ResidentMemory
from claw_adapters.provider import LiveProvider, ModelError
from claw_adapters.zeroclaw_memory import NATIVE_NAMES as ZERO_MEMORY_NAMES, TOOL_SPECS as ZERO_MEMORY_SPECS


ASSETS = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/demo.css": ("demo.css", "text/css; charset=utf-8"),
    "/demo.js": ("demo.js", "text/javascript; charset=utf-8"),
    "/favicon.png": ("favicon.png", "image/png"),
}
MAX_MESSAGE = 2000
MAX_REQUEST = 16_384
SESSION_KEY = "web:demo"
RECOVERY_CHAT_ID = "demo"
MAX_TOOL_ROUNDS = 4
MAX_CALLS_PER_ROUND = 8
TENANT_NAME = re.compile(r"[a-z][a-z0-9-]{0,31}")
REQUEST_ID = re.compile(r"[0-9a-f]{32}")
EXPLORER_PAGE_SIZE = 20
EXPLORER_CURSOR = re.compile(r"[A-Za-z0-9_-]{1,2048}")
EXPLORER_MEMORY_RUNTIMES = ("zeroclaw",)
MAX_EXPLORER_MEMORY_BODY = 128 * 1024
EXPLORER_OPERATIONS = {
    "workspace": ("read", "create", "update", "delete"),
    "conversation_turns": ("read",),
    "memory_entries": ("read", "create", "update", "delete"),
}
RUNTIME_NAMES = {
    "nanobot": "nanobot",
    "openclaw": "OpenClaw",
    "zeroclaw": "ZeroClaw",
    "picoclaw": "PicoClaw",
    "hermes": "Hermes Agent",
    "nanoclaw": "NanoClaw",
    "browser-use": "Browser Use",
}
CHECKPOINT_TRANSPORTS = {
    "nanobot": NanobotCheckpointTransport, "picoclaw": PicoClawCheckpointTransport,
    "openclaw": OpenClawCheckpointTransport, "browser-use": BrowserUseCheckpointTransport,
    "hermes": HermesCheckpointTransport, "zeroclaw": ZeroClawCheckpointTransport,
}
RUNTIME_TOOL_CAPABILITIES = {
    "nanobot": ("conversation_stats", ("live",)),
    "openclaw": ("demo__conversation_stats", ("demo", "live")),
    "zeroclaw": ("demo__conversation_stats", ("demo", "live")),
    "picoclaw": ("mcp_demo_conversation_stats", ("demo", "live")),
    "hermes": ("conversation_stats", ("demo", "live")),
    "nanoclaw": ("mcp__demo__conversation_stats", ("demo", "live")),
    "browser-use": ("", ()),
}
WORKSPACE_RUNTIME_ADAPTERS = {"hermes": hermes, "openclaw": openclaw, "picoclaw": picoclaw}
FILE_TOOL_POLICY = (
    "The managed workspace is stored in Actionbase. Read AGENTS.md, SOUL.md, IDENTITY.md, USER.md, and "
    "memory/MEMORY.md with read_file. When the user asks you to remember personal information, use the native "
    "file tools to update USER.md. Use memory/MEMORY.md for other persistent notes. Read first and preserve "
    "existing entries with apply_patch. Use write_file for a missing file. Work only on these paths. "
    "Confirm a change only after the file tool reports success."
)
FILE_TOOL_INVENTORY = [
    {**tool().to_schema()["function"], "providers": ["live"]}
    for tool in (ReadFileTool, ApplyPatchTool, WriteFileTool)
]
RECOVERY_POLICIES = {
    "read": ("You may call read_file once, with only the path argument. Choose USER.md or memory/MEMORY.md. "
             "Use the result to answer. This turn cannot change workspace files."),
    "write": ("You may call write_file once, with only path and content. Choose USER.md or memory/MEMORY.md. "
              "Content replaces the entire file. Confirm a change only when the tool reports success."),
    "chain": ("You may read one managed file and then replace one managed file in the same turn. "
              "Use read_file before write_file. Allowed paths are USER.md and memory/MEMORY.md. "
              "write_file replaces the entire file. Confirm a change only when the tool reports success."),
}
RECOVERY_TOOL_INDEX = {"read": (0,), "write": (2,), "chain": (0, 2)}


def chat_messages(messages, current=None):
    """Project the runtime transcript onto the demo's public chat protocol."""
    conversation = []
    for message in messages:
        role = message["role"]
        if role in {"user", "assistant", "tool"}:
            row = {"role": role, "content": message.get("content")}
            if role == "assistant" and message.get("tool_calls"):
                row["tool_calls"] = message["tool_calls"]
            if role == "tool":
                row["tool_call_id"] = message["tool_call_id"]
            conversation.append(row)
    for row in reversed(conversation):
        if row["role"] == "user":
            if current is not None:
                row["content"] = current
            return conversation
    raise ModelError("nanobot did not pass the current user message.")


def model_tool_calls(calls):
    try:
        parsed = [
            ToolCallRequest(row["id"], row["function"]["name"],
                            parse_tool_arguments(row["function"]["arguments"]))
            for row in calls if row["type"] == "function"
        ]
    except (KeyError, TypeError, ValueError):
        raise ModelError("The model API returned an invalid tool call.") from None
    if (len(parsed) != len(calls) or len(parsed) > MAX_CALLS_PER_ROUND
            or any(not call.has_valid_name() or not isinstance(call.id, str) or not call.id for call in parsed)
            or len({call.id for call in parsed}) != len(parsed)):
        raise ModelError("The model API returned invalid tool calls.")
    return parsed


class WebDemoModel(DemoModel):
    def __init__(self, message, provider, trace, workspace, *, recovery_mode=None, resuming=False,
                 saved_tool=None, portable_context=None, confirm_archive_owner=None):
        super().__init__(provider_name="demo")
        self.message = message
        self.provider = provider
        self.trace = trace
        self.workspace = workspace
        self.failure = None
        self.tool_rounds = 0
        self.tool_ids = set()
        self.recovery_mode = recovery_mode
        self.resuming = resuming
        self.portable_context = portable_context
        self.confirm_archive_owner = confirm_archive_owner
        self._archive_entered = False
        self._archive_failed = False
        self._archive = ContextVar("nanobot_archive", default=False)
        if recovery_mode == "chain" and saved_tool is not None:
            checkpoint = saved_tool["state"]["runtimeCheckpoint"]
            self.tool_rounds = checkpoint["iteration"] + 1
            pairs = [*checkpoint["preceding_messages"], checkpoint["assistant_message"]]
            self.tool_ids = {call["id"] for row in pairs for call in row.get("tool_calls", ())}

    def portable_summary(self, summarize):
        async def archive(*args, **kwargs):
            self._archive_entered = True
            token = self._archive.set(True)
            try:
                if self._archive_failed or self.provider is None or kwargs.get("provider_state") is not None:
                    raise ModelError("Portable nanobot compaction requires an independent live model request.")
                return await summarize(*args, **{**kwargs, "persist": False})
            except Exception:
                self._archive_failed = True
                raise
            finally:
                self._archive.reset(token)

        return archive

    def _portable_messages(self, original, conversation):
        # Only the leading system frame assembled by WorkspaceContextBuilder is
        # trusted. Other system rows in the restored transcript stay private.
        if original and original[0].get("role") == "system":
            content = original[0].get("content")
            if self.portable_context.trusts_system_prompt(content):
                self._reject_private_archive_data(content)
                return [{"role": "system", "content": content}, *conversation]
        return conversation

    def _trace_portable_model(self, component, action, detail):
        if self.trace is not None:
            self.trace(component, action, self.portable_context.redact_archive_trace(detail))

    def _reject_private_archive_data(self, value):
        encoded = json.dumps(value, ensure_ascii=False)
        protected = (self.provider.api_key, str(self.workspace.root), str(self.workspace.root.resolve()))
        if any(secret and json.dumps(secret, ensure_ascii=False)[1:-1] in encoded for secret in protected):
            raise ModelError("The native context contains private host data.")

    async def _archive_chat(self, messages):
        if self._archive_failed:
            raise ModelError("The native context archive did not complete.")
        conversation = self._portable_messages(messages, chat_messages(messages))
        self._reject_private_archive_data(conversation)
        if self.confirm_archive_owner is not None:
            await asyncio.to_thread(self.confirm_archive_owner)
        response = await asyncio.to_thread(self.provider.chat, conversation, tools=[], trace=None)
        answer = response["content"]
        if (response["toolCalls"] or response["finishReason"] != "stop"
                or not isinstance(answer, str) or not answer.strip()):
            raise ModelError("The model did not complete a text-only context archive.")
        self._reject_private_archive_data(answer)
        if self.confirm_archive_owner is not None:
            await asyncio.to_thread(self.confirm_archive_owner)
        return LLMResponse(content=answer, finish_reason="stop")

    async def chat(self, messages, **kwargs):
        try:
            if self._archive.get():
                return await self._archive_chat(messages)
            conversation = (resume_projection(messages, chat_messages) if self.resuming
                            else chat_messages(messages, self.message))
            if self.portable_context is not None and self.provider is not None:
                conversation = self._portable_messages(messages, conversation)
            elif self.recovery_mode is None:
                conversation = self.workspace.model_messages(conversation)
            if self.provider:
                policy = RECOVERY_POLICIES.get(self.recovery_mode, FILE_TOOL_POLICY)
                conversation = [{"role": "system", "content": policy}, *conversation]
                if self.recovery_mode == "chain":
                    allowed = ("read_file", "write_file")[self.tool_rounds] if self.tool_rounds < 2 else None
                    tools = [tool for tool in kwargs.get("tools", []) if tool["function"]["name"] == allowed]
                else:
                    round_limit = 1 if self.recovery_mode else MAX_TOOL_ROUNDS
                    tools = kwargs.get("tools", []) if not self.resuming and self.tool_rounds < round_limit else []
                if self._archive_entered:
                    if self.confirm_archive_owner is not None:
                        await asyncio.to_thread(self.confirm_archive_owner)
                    if self._archive_failed:
                        raise ModelError("The native context archive did not complete.")
                model_trace = self._trace_portable_model if self.portable_context is not None else self.trace
                response = await asyncio.to_thread(self.provider.chat, conversation, tools=tools, trace=model_trace)
                calls = model_tool_calls(response["toolCalls"])
                if calls:
                    offered = {item["function"]["name"] for item in tools}
                    if any(call.name not in offered for call in calls):
                        raise ModelError("The model requested an unavailable tool.")
                    if self.recovery_mode:
                        arguments = calls[0].arguments
                        fields = {"path", "content"} if calls[0].name == "write_file" else {"path"}
                        if (len(calls) != 1 or arguments.keys() != fields
                                or not all(isinstance(arguments[field], str) for field in fields)
                                or arguments["path"] not in SAFE_PATHS):
                            raise ModelError(f"The model requested an unsupported managed {self.recovery_mode}.")
                    for call in calls:
                        if call.name != ConversationStats.name:
                            continue
                        try:
                            conversation_stats((), call.arguments)
                        except ValueError:
                            raise ModelError("The model supplied invalid tool arguments.") from None
                    call_ids = {call.id for call in calls}
                    if self.tool_ids & call_ids:
                        raise ModelError("The model API reused a tool call ID.")
                    if any(self.provider.api_key in json.dumps(call.arguments, ensure_ascii=False) for call in calls):
                        raise ModelError("The model API returned a tool call containing the credential.")
                    self.tool_ids.update(call_ids)
                    self.tool_rounds += 1
                return LLMResponse(content=response["content"], tool_calls=calls,
                                   finish_reason=response["finishReason"])
        except ModelError as error:
            if self._archive.get():
                self._archive_failed = True
            self.failure = error
            raise

        started = monotonic()
        observation = {"mode": "demo", "model": "demo-model", "requestId": uuid4().hex}
        if self.trace:
            self.trace("Model", "Request completion", {
                **observation, "payload": {"model": "demo-model", "messages": conversation},
            })
        prompts = [row["content"] for row in conversation if row["role"] == "user"]
        reply = f"You said: {self.message}"
        if len(prompts) > 1:
            reply += f"\n\nPrevious message: {prompts[-2]}"
        if self.trace:
            self.trace("Model", "Completion received", {
                **observation, "payload": {"content": reply, "toolCalls": []},
                "durationMs": round((monotonic() - started) * 1000),
            })
        return LLMResponse(content=reply)


class WorkspaceContextBuilder(ContextBuilder):
    def __init__(self, workspace, snapshot, *, portable_compaction=False):
        super().__init__(workspace)
        self.skills.shared_skills = workspace / "skills"
        self.profile = snapshot.context_message
        self.portable_compaction = portable_compaction
        self._system_prompts = {}
        self._summaries = set()

    def build_system_prompt(self, *, session_summary=None, **_):
        # The workspace supplies the demo profile without loading local skill
        # aliases, bootstrap files, or memory from the nanobot instance home.
        profile = self.profile["content"] if self.profile else ""
        trace_prompt = profile
        if self.portable_compaction and session_summary is not None:
            summary = session_summary["text"]
            if not is_empty_summary(summary):
                last_active = session_summary["last_active"]
                datetime.fromisoformat(last_active)
                archived = ("[Archived Context Summary]\n\n"
                            f"Previous conversation summary (last active {last_active}):\n{summary}")
                trace_prompt = "\n\n---\n\n".join(
                    filter(None, (profile, "[Archived context omitted]")),
                )
                self._summaries.add(summary)
                profile = "\n\n---\n\n".join(filter(None, (profile, archived)))
        if self.portable_compaction and profile:
            self._system_prompts[profile] = trace_prompt
        return profile

    def trusts_system_prompt(self, content):
        return isinstance(content, str) and content in self._system_prompts

    def redact_archive_trace(self, detail):
        if not self._summaries:
            return detail

        def redact(value):
            if isinstance(value, str):
                value = self._system_prompts.get(value, value)
                for summary in self._summaries:
                    value = value.replace(summary, "[Archived context omitted]")
            elif isinstance(value, dict):
                return {key: redact(item) for key, item in value.items()}
            elif isinstance(value, list):
                return [redact(item) for item in value]
            return value

        return redact(detail)


async def run_nanobot(message, turns, provider, trace, runtime_workspace, read_workspace, replace_workspace,
                      *, native_chain=None, native_gap=(), inflight=None, recovery_mode=None,
                      require_checkpoint=False, portable_compaction=False, confirm_archive_owner=None):
    if portable_compaction and (native_chain is None or native_gap or inflight is not None or recovery_mode is not None):
        raise ValueError("Portable compaction requires a fixed completed nanobot session.")
    root = runtime_workspace.root
    workspace = root / "workspace"
    workspace.mkdir()
    config = Config()
    config.agents.defaults.workspace = str(workspace)
    config.agents.defaults.model = provider.model if provider else "demo-model"
    config.agents.defaults.max_tool_iterations = MAX_TOOL_ROUNDS + 1
    config.agents.defaults.langfuse_enabled = False
    file_tools = None
    if provider:
        snapshot = {"revision": runtime_workspace.revision, "files": dict(runtime_workspace.files)}
        if recovery_mode != "write":
            file_tools = WorkspaceFileTools(snapshot, read_workspace, replace_workspace, root=workspace)
        trace = workspace_tool_trace(trace)
    saved_tool = None
    workspace_receipt = None
    session_key = SESSION_KEY
    if inflight is not None:
        escaped_key = json.dumps(provider.api_key, ensure_ascii=False)[1:-1]

        def check_checkpoint_credential(state):
            if escaped_key in json.dumps(state, ensure_ascii=False):
                raise ModelError("A native tool checkpoint cannot include the server API key.")

        if recovery_mode in ("read", "chain") and any(provider.api_key in runtime_workspace.files.get(name, "")
                                                      for name in SAFE_PATHS):
            raise ModelError("A managed read cannot include the server API key.")
        transport, attempt = inflight
        event_id = attempt.grant["eventId"]
        session_key = webui_session_key(RECOVERY_CHAT_ID)
        saved_tool = await asyncio.to_thread(transport.read, attempt.identity, attempt.owner, event_id,
                                            message, provider.model)
        if saved_tool is not None:
            check_checkpoint_credential(saved_tool["state"])
            if "workspaceRevision" in saved_tool:
                path = managed_write_fields(saved_tool["state"])["path"]
                workspace_receipt = {"revision": saved_tool["workspaceRevision"], "files": [path]}
        if trace:
            trace("Runtime", f"Check native {recovery_mode} checkpoint", {"restored": saved_tool is not None})
    if require_checkpoint and saved_tool is None:
        raise ReadBoundaryError("The saved native checkpoint is unavailable.", status=503, preserve_attempt=True)
    context = WorkspaceContextBuilder(workspace, runtime_workspace, portable_compaction=portable_compaction)
    model = WebDemoModel(message, provider, trace, runtime_workspace, recovery_mode=recovery_mode,
                         resuming=saved_tool is not None, saved_tool=saved_tool,
                         portable_context=context if portable_compaction else None,
                         confirm_archive_owner=confirm_archive_owner)
    tools = ToolRegistry()
    completed_turn = None
    with memory_sessions(workspace) as sessions:
        if native_chain is not None:
            try:
                previous = restore_completed_session(
                    sessions, session_key, native_chain, allow_summary=portable_compaction,
                )
            except ValueError:
                raise RequestError(HTTPStatus.CONFLICT, "The native nanobot checkpoint chain is invalid.") from None
        if saved_tool is not None:
            format_name = RECOVERY_FORMATS[recovery_mode]
            hydrate_read(sessions, session_key, saved_tool, event_id=event_id, original_text=message,
                         model=provider.model, format_name=format_name)
        loop = AgentLoop.from_config(
            config, context_builder=context, provider=model, tool_registry=tools,
            session_manager=sessions, hooks=[ToolTrace(trace, file_tools)] if trace or file_tools else None,
        )
        if portable_compaction:
            loop.consolidator.summarize_transcript = model.portable_summary(loop.consolidator.summarize_transcript)
        if native_chain is not None:
            # Native file tools address the virtual workspace. Do not persist
            # the stock local workspace annotation in cross-process history.
            loop._runtime_context_providers[:] = [
                context for context in loop._runtime_context_providers
                if getattr(context, "__func__", None) is not AgentRuntimeControl.workspace_context
            ]
        # Replace native filesystem tools with the same schemas on Actionbase.
        for name in list(tools.tool_names):
            tools.unregister(name)
        if recovery_mode == "chain":
            if saved_tool is None:
                tools.register(file_tools.tools[0])
            if saved_tool is None or "workspaceRevision" not in saved_tool:
                tools.register(StagedWorkspaceWrite(snapshot, root=workspace))
        elif recovery_mode == "write":
            if saved_tool is None:
                tools.register(StagedWorkspaceWrite(snapshot, root=workspace))
        elif recovery_mode == "read":
            tools.register(file_tools.tools[0])
        elif provider:
            tools.register(ConversationStats(turns))
            for tool in file_tools.tools:
                tools.register(tool)
        async with Nanobot(loop) as bot:
            if native_chain is None:
                await sessions.state.register_transient(SESSION_KEY)
                history = [item for turn in turns for item in turn["payload"]["messages"]]
                if history:
                    await sessions.state.import_messages(SESSION_KEY, history, require_empty=True)
            elif native_gap:
                await sessions.state.import_messages(SESSION_KEY, native_gap)
            if inflight is None:
                result = await bot.run(message, session_key=session_key, ephemeral=native_chain is None)
            elif recovery_mode == "chain" and (saved_tool is None or "workspaceRevision" not in saved_tool):
                async def save_chain(format_name, state, *, workspace_revision=None):
                    nonlocal workspace_receipt
                    check_checkpoint_credential(state)
                    revision = await transport.save(attempt.identity, attempt.owner, event_id, message, provider.model,
                                                    format_name, state, workspace_revision=workspace_revision)
                    stage = "read"
                    if workspace_revision is not None:
                        stage = "write"
                        workspace_receipt = {"revision": revision, "files": [managed_write_fields(state)["path"]]}
                    if trace:
                        trace("Runtime", f"Save native chain {stage} checkpoint", {
                            "status": "saved", **({"revision": revision} if revision is not None else {}),
                        })
                    return revision

                saved_read = saved_tool["state"] if saved_tool is not None else None
                with capture_chain(sessions, session_key, tools, event_id=event_id, original_text=message,
                                   model=provider.model, save=save_chain, saved_read=saved_read,
                                   reject_secrets=(provider.api_key,)):
                    if saved_read is None:
                        result = await run_admitted_read_input(loop, RECOVERY_CHAT_ID, event_id, message)
                    else:
                        result = await continue_saved_read(loop, sessions, tools, RECOVERY_CHAT_ID,
                                                           remaining_tools=("write_file",))
            elif saved_tool is not None:
                result = await continue_saved_read(loop, sessions, tools, RECOVERY_CHAT_ID)
            elif recovery_mode == "write":
                async def save_write(format_name, state, *, workspace_revision):
                    nonlocal workspace_receipt
                    check_checkpoint_credential(state)
                    path = managed_write_fields(state)["path"]
                    revision = await transport.save(attempt.identity, attempt.owner, event_id, message, provider.model,
                                                    format_name, state, workspace_revision=workspace_revision)
                    workspace_receipt = {"revision": revision, "files": [path]}
                    if trace:
                        trace("Runtime", "Save native write checkpoint", {"status": "saved", "revision": revision})
                    return revision

                with capture_write(sessions, session_key, tools, event_id=event_id, original_text=message,
                                   model=provider.model, save=save_write, reject_secrets=(provider.api_key,)):
                    result = await run_admitted_read_input(loop, RECOVERY_CHAT_ID, event_id, message)
            else:
                async def save_read(format_name, state):
                    check_checkpoint_credential(state)
                    await transport.save(attempt.identity, attempt.owner, event_id, message, provider.model,
                                         format_name, state)
                    if trace:
                        trace("Runtime", "Save native read checkpoint", {"status": "saved"})

                with capture_read(sessions, session_key, tools, event_id=event_id, original_text=message,
                                  model=provider.model, save=save_read):
                    result = await run_admitted_read_input(loop, RECOVERY_CHAT_ID, event_id, message)
            if file_tools and file_tools.failure:
                raise WorkspaceWriteError(file_tools.failure)
            if model.failure is not None:
                raise model.failure from None
            if getattr(result, "error", None) or not isinstance(result.content, str) or not result.content.strip():
                raise RuntimeError("nanobot did not produce a complete reply")
            if native_chain is not None:
                try:
                    completed_turn = await export_completed_turn(
                        sessions, session_key, previous_messages=previous, allow_summary=portable_compaction,
                    )
                except ValueError:
                    raise RequestError(HTTPStatus.BAD_GATEWAY,
                                       "The completed nanobot turn could not be checkpointed.") from None

    receipt = workspace_receipt if workspace_receipt is not None else (file_tools.receipt if file_tools else None)
    if receipt and trace:
        trace("Runtime", "Commit Actionbase workspace", receipt)
    return f"nanobot:{uuid4()}", {"messages": [
        {"role": "user", "content": message}, {"role": "assistant", "content": result.content},
    ]}, receipt, completed_turn


class RequestError(RepositoryError):
    def __init__(self, status, message, *, delivery_uncertain=False, interrupted_effects=None, stopped_effects=None):
        super().__init__(status, message, delivery_uncertain=delivery_uncertain)
        self.interrupted_effects = interrupted_effects
        self.stopped_effects = stopped_effects


@dataclass(repr=False)
class LocalAdmission:
    identity: dict
    through_turn: int
    grant: dict
    runtime: str
    phase: str = "ready"
    failure: Exception | None = None
    result: tuple | None = None

    @property
    def owner(self):
        return self.grant["ownerToken"]


def explorer_parameters(query):
    try:
        if len(query) > 6200:
            raise ValueError("Explorer query is too long")
        params = parse_qs(query, keep_blank_values=True, strict_parsing=True, max_num_fields=2)
        if any(len(values) != 1 for values in params.values()):
            raise ValueError("Repeated explorer parameter")
        return {key: values[0] for key, values in params.items()}
    except ValueError:
        raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid explorer parameters.") from None


def history_parameters(query):
    if len(query) > 64:
        raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid conversation history cursor.")
    params = {}
    for item in query.split("&"):
        name, separator, value = item.partition("=")
        if (name not in {"throughTurn", "beforeTurn"} or name in params or not separator
                or not re.fullmatch(r"0|[1-9][0-9]{0,18}", value)):
            raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid conversation history cursor.")
        params[name] = int(value)
    if "throughTurn" not in params:
        raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid conversation history cursor.")
    through, before = params["throughTurn"], params.get("beforeTurn")
    history_page_end(through, before)
    return through, before


class Conversation:
    def __init__(self, repository: MemberRepository, external_runtimes=None, provider=None, *,
                 inflight_checkpoint=None, recovery_mode=None, service_keyed_memory=False, calendar_callback=None,
                 calendar_proposal_callback=None, service_openclaw_memory=False):
        self.repository = repository
        self.member_id = repository.member_id
        self.backend = repository.backend
        self.storage_name = "Actionbase" if self.backend == "actionbase" else "PostgreSQL"
        self.storage_component = f"Demo → {self.storage_name}"
        self.graph_enabled = callable(getattr(repository, "graph_get", None))
        self.through_turn = None
        self.pending = None
        self.lock = Lock()
        self.external_runtimes = external_runtimes or {}
        self.provider = provider
        self.checkpoints = getattr(repository, "checkpoints", None)
        self.checkpoint_runtime = self.checkpoints.runtime if self.checkpoints is not None else None
        self.service_keyed_memory = service_keyed_memory
        if service_keyed_memory:
            if (not isinstance(self.checkpoints, ZeroClawCheckpointTransport)
                    or not callable(getattr(repository, "recall_memory", None))):
                raise ValueError("Keyed memory requires fixed ZeroClaw and scoped memory reads.")
            self.checkpoints.keyed_memory = True
        self.admission = getattr(repository, "admission", None)
        self.service_openclaw_memory = service_openclaw_memory
        if service_openclaw_memory and (
            self.checkpoint_runtime != "openclaw" or provider is None or self.admission is None
        ):
            raise ValueError("Resident memory requires fixed live OpenClaw and admitted workspace access.")
        self.calendar_callback = calendar_callback
        self.calendar_proposal_callback = calendar_proposal_callback
        if calendar_callback is not None or calendar_proposal_callback is not None:
            if not isinstance(self.checkpoints, ZeroClawCheckpointTransport) or self.admission is None:
                raise ValueError("Calendar requires admitted fixed ZeroClaw execution.")
            self.checkpoints.calendar = calendar_callback is not None
            self.checkpoints.calendar_proposal = calendar_proposal_callback is not None
        self.mixed_checkpoints = getattr(repository, "mixed_checkpoints", None)
        if self.mixed_checkpoints is not None and (self.admission is None or self.checkpoints is not None):
            raise ValueError("Mixed native mode requires turn admission and its own checkpoint transport.")
        self.native_mode = self.checkpoints is not None or self.mixed_checkpoints is not None
        self.inflight_checkpoint = inflight_checkpoint
        self.recovery_mode = recovery_mode
        self.portable_nanobot_compaction = (self.checkpoint_runtime == "nanobot" and self.mixed_checkpoints is None
                                           and inflight_checkpoint is None and recovery_mode is None)
        if recovery_mode is not None or inflight_checkpoint is not None:
            if (recovery_mode not in RECOVERY_POLICIES or inflight_checkpoint is None or self.admission is None
                    or self.checkpoint_runtime != "nanobot" or self.mixed_checkpoints is not None or provider is None):
                raise ValueError("Recoverable nanobot tools require turn admission, native nanobot and a live model.")
        completed_runtimes = {"picoclaw"} if self.mixed_checkpoints is not None else {self.checkpoint_runtime}
        self.completed_adapters = {
            name: bind_completed_adapter(name, executable, openclaw_memory=service_openclaw_memory)
            for name, (_, executable) in self.external_runtimes.items() if name in completed_runtimes
        }

        profiles = {StorageProfile.CONVERSATION, StorageProfile.WORKSPACE}
        for adapter in self.completed_adapters.values():
            profiles.update(adapter.requirements)
        if self.native_mode:
            profiles.add(StorageProfile.NATIVE_SESSION)
        if self.mixed_checkpoints is not None:
            profiles.add(StorageProfile.MIXED_NATIVE_SESSION)
        if self.admission is not None:
            profiles.add(StorageProfile.TURN_ADMISSION)
            managed_runtime = (not self.native_mode or self.checkpoint_runtime == "nanobot"
                               or any(StorageProfile.WORKSPACE in adapter.requirements
                                      for adapter in self.completed_adapters.values()))
            if managed_runtime:
                profiles.add(StorageProfile.ADMITTED_WORKSPACE)
        if provider is not None and not self.native_mode and "zeroclaw" in self.external_runtimes:
            profiles.add(StorageProfile.KEYED_MEMORY)
            if self.admission is not None:
                profiles.add(StorageProfile.ADMITTED_MEMORY)
        if recovery_mode == "read":
            profiles.add(StorageProfile.RECOVERABLE_READ)
        elif recovery_mode == "write":
            profiles.add(StorageProfile.RECOVERABLE_WRITE)
        require_storage(repository, profiles, inflight_checkpoint=inflight_checkpoint)
        self.local_admission = None
        self.trace = DemoTrace(self.member_id, os.getenv("ACTIONBASE_AGENT_STORE_TRACE_FILE"))

    def read_workspace(self):
        snapshot = self.repository.read_workspace()
        decode_workspace(snapshot)
        return snapshot

    def explore(self, query):
        self.require_graph()
        if not query:
            database = self.repository.graph_get()
            descriptors = self.repository.graph_get("/tables")
            if not isinstance(database, dict) or database.get("database") != "agent_store" or not isinstance(descriptors, list):
                raise RequestError(HTTPStatus.BAD_GATEWAY, "Actionbase returned invalid explorer metadata.")
            tables = [descriptor for name in EXPLORER_OPERATIONS for descriptor in descriptors
                      if isinstance(descriptor, dict) and descriptor.get("table") == name]
            operations = {descriptor["table"]: EXPLORER_OPERATIONS[descriptor["table"]] for descriptor in tables}
            return {"database": database, "tables": tables, "operations": operations,
                    "memoryRuntimes": EXPLORER_MEMORY_RUNTIMES if "memory_entries" in operations else []}

        params = explorer_parameters(query)
        table = params.get("table")
        if table == "memory_entries" and set(params) == {"table", "runtime"}:
            return self.explore_memories(params["runtime"])
        cursor = params.get("cursor")
        if (table not in {"workspace", "conversation_turns"} or params.keys() - {"table", "cursor"}
                or (cursor is not None and (table != "conversation_turns" or not EXPLORER_CURSOR.fullmatch(cursor)))):
            raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid explorer table or cursor.")

        table_url = f"/tables/{table}/edges"
        if table == "workspace":
            path = "get"
            upstream = {"source": self.member_id, "target": "workspace"}
        else:
            path = "scan/by_turn"
            upstream = {"start": self.member_id, "direction": "OUT", "limit": EXPLORER_PAGE_SIZE}
            if cursor is not None:
                upstream["offset"] = cursor
        try:
            payload = self.repository.graph_get(f"{table_url}/{path}?{urlencode(upstream)}")
        except HTTPError as error:
            error.close()
            if cursor is not None and error.code == HTTPStatus.BAD_REQUEST:
                raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid explorer cursor.") from None
            raise

        return self.explorer_page(table, payload, {"workspace"} if table == "workspace" else None)

    def require_graph(self):
        if not self.graph_enabled:
            raise RequestError(HTTPStatus.NOT_IMPLEMENTED, "The Database Explorer is unavailable for this backend.")

    def explorer_page(self, table, payload, targets=None):
        member = str(self.member_id)
        rows = payload.get("edges") if isinstance(payload, dict) else None
        maximum = 1 if table == "workspace" else EXPLORER_PAGE_SIZE
        if not isinstance(rows, list) or len(rows) > maximum or any(
            not isinstance(row, dict) or str(row.get("source")) != member for row in rows
        ):
            raise RequestError(HTTPStatus.BAD_GATEWAY, "Actionbase returned invalid explorer rows.")
        if targets is not None and any(not isinstance(row.get("target"), str) or row["target"] not in targets for row in rows):
            raise RequestError(HTTPStatus.BAD_GATEWAY, "Actionbase returned unexpected explorer targets.")
        next_cursor = payload.get("offset") if table == "conversation_turns" else None
        if next_cursor is not None and (not isinstance(next_cursor, str) or not EXPLORER_CURSOR.fullmatch(next_cursor)):
            raise RequestError(HTTPStatus.BAD_GATEWAY, "Actionbase returned an invalid explorer cursor.")
        return {"table": table, "rows": [row | {"source": member} for row in rows], "nextCursor": next_cursor}

    def explore_memories(self, runtime):
        if runtime not in EXPLORER_MEMORY_RUNTIMES:
            raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid explorer memory runtime.")
        recalled = self.repository.recall_memory({"runtime": runtime, "limit": EXPLORER_PAGE_SIZE})
        entries = recalled.get("memories") if isinstance(recalled, dict) else None
        if not isinstance(entries, list) or len(entries) > EXPLORER_PAGE_SIZE or any(
            not isinstance(entry, dict) or not isinstance(entry.get("key"), str) for entry in entries
        ):
            raise RequestError(HTTPStatus.BAD_GATEWAY, "Actionbase returned an invalid memory list.")
        targets = [f"{runtime}:{entry['key']}" for entry in entries]
        if not targets:
            return {"table": "memory_entries", "rows": [], "nextCursor": None}
        query = urlencode({"source": self.member_id} | {f"target[{i}]": target for i, target in enumerate(targets)})
        payload = self.repository.graph_get(f"/tables/memory_entries/edges/get?{query}")
        return self.explorer_page("memory_entries", payload, set(targets))

    def edit_explorer_memory(self, method, runtime, body):
        if runtime not in EXPLORER_MEMORY_RUNTIMES:
            raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid explorer memory runtime.")
        fields = set(body) if isinstance(body, dict) else set()
        if ((method == "DELETE" and fields != {"key"}) or
                (method == "POST" and fields not in ({"key", "content"}, {"key", "content", "category"})) or
                not fields or not all(isinstance(value, str) for value in body.values())):
            raise RequestError(HTTPStatus.BAD_REQUEST, "Specify a memory key and text fields.")
        params = {"runtime": runtime}
        if method == "DELETE":
            params["key"] = body["key"]
        try:
            if method == "DELETE":
                return self.repository.forget_memory(params)
            return self.repository.store_memory(body, params)
        except HTTPError as error:
            error.close()
            if error.code == HTTPStatus.BAD_REQUEST:
                raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid memory key, content, or category.") from None
            raise

    def edit_workspace_file(self, method, body):
        keys = {"revision", "file"} if method == "DELETE" else {"revision", "file", "content"}
        if not isinstance(body, dict) or set(body) != keys or body.get("file") not in WORKSPACE_FILES:
            raise RequestError(HTTPStatus.BAD_REQUEST, "Specify a managed workspace file and revision.")
        name = body["file"]
        revision = body["revision"]
        proposed = {} if method == "DELETE" else {name: body["content"]}
        try:
            decode_workspace({"revision": revision, "files": proposed})
        except (UnicodeError, ValueError):
            raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid workspace file content or revision.") from None

        current = self.read_workspace()
        if current["revision"] != revision:
            raise RequestError(HTTPStatus.CONFLICT, "Workspace changed. Reload and try again.")
        files = dict(current["files"])
        if (method == "POST") == (name in files):
            raise RequestError(HTTPStatus.CONFLICT, "The workspace file already exists." if method == "POST"
                               else "The workspace file does not exist.")
        if method == "DELETE":
            del files[name]
        else:
            files.update(proposed)
        return self.replace_workspace({"revision": revision, "files": files})

    def replace_workspace(self, snapshot):
        try:
            decode_workspace(snapshot)
        except (UnicodeError, ValueError) as error:
            raise RequestError(HTTPStatus.BAD_REQUEST, str(error)) from None
        return self.repository.replace_workspace(snapshot)

    def ensure_cursor(self):
        if self.through_turn is not None and self.admission is None and self.backend == "actionbase":
            return
        cursor = self.repository.head()
        if type(cursor) is not int or not 0 <= cursor < 2**63:
            raise RuntimeError("Agent Store returned an invalid conversation head")
        self.through_turn = cursor
        if self.pending is not None and cursor >= self.pending[1]["turnNumber"]:
            self.pending = None

    def read_window(self, turn_number=None):
        if self.through_turn == 0:
            return []
        action = "Read turn window"
        detail = {}
        if self.backend == "actionbase":
            action = "GET turn window"
            detail = {"method": "GET", "path": self.repository.turn_window_path(self.through_turn, WINDOW_SIZE)}
        with self.trace.step(self.storage_component, action, turnNumber=turn_number, **detail) as observed:
            status, body = self.repository.read_window(self.through_turn, WINDOW_SIZE, trace_turn=turn_number)
            observed["status"] = status
            if not self.native_mode:
                observed["response"] = body
            else:
                observed["turns"] = len(body["turns"])
        return body["turns"]

    def state(self):
        with self.lock:
            self.ensure_cursor()
            turns = self.read_window()
            oldest = turns[0]["turn"] if turns else 0
            live_enabled = self.provider is not None and self.checkpoint_runtime != "browser-use"
            result = {
                "memberId": str(self.member_id),
                "throughTurn": self.through_turn,
                "turns": format_history(turns),
                "historyThroughTurn": str(oldest - 1) if oldest > 1 else None,
                "defaultProvider": "live" if live_enabled else "demo",
                "providerModes": [
                    {"id": "live", "label": "OpenAI", "enabled": live_enabled},
                    {"id": "demo", "label": "Local stub", "enabled": self.recovery_mode is None},
                ],
                "runtimes": [
                    self.runtime_option(name, label) for name, label in RUNTIME_NAMES.items()
                    if name != "browser-use" or self.checkpoint_runtime == "browser-use"
                ],
            }
            if self.backend != "actionbase":
                result.update(backend=self.backend, capabilities={"graph": self.graph_enabled})
            if self.checkpoint_runtime == "zeroclaw":
                result["literalInput"] = True
            return result

    def history(self, query):
        through, before = history_parameters(query)
        page = self.repository.read_history(through, before)
        display = []
        for turn in page["turns"]:
            payload = turn["payload"]
            source = payload.get("messages")
            messages = [
                {"role": row["role"], "content": row["content"]}
                for row in source
                if isinstance(row, dict) and row.get("role") in ("user", "assistant")
                and isinstance(row.get("content"), str)
            ] if isinstance(source, list) else []
            visible = {"messages": messages}
            runtime = payload.get("runtime")
            if isinstance(runtime, str) and runtime in RUNTIME_NAMES:
                visible["runtime"] = runtime
            display.append({"turn": turn["turn"], "eventId": turn["eventId"], "payload": visible})
        return {"throughTurn": str(page["throughTurn"]),
                "beforeTurn": str(page["beforeTurn"]) if page["beforeTurn"] is not None else None,
                "turns": format_history(display)}

    def runtime_option(self, name, label):
        if self.mixed_checkpoints is not None:
            enabled = name in MIXED_NATIVE_FORMATS
        else:
            enabled = (name == self.checkpoint_runtime if self.checkpoint_runtime is not None
                       else name == "nanobot" or name in self.external_runtimes)
        live_enabled = enabled and self.provider is not None and name != "browser-use"
        native_name, modes = RUNTIME_TOOL_CAPABILITIES[name]
        providers = [mode for mode in modes if enabled and (mode == "demo" or live_enabled)]
        tools = [{
            "name": ConversationStats.name,
            "nativeName": native_name,
            "description": ConversationStats.description,
            "parameters": ConversationStats.parameters,
            "providers": providers,
        }] if providers else []
        if live_enabled:
            if name == "nanobot":
                tools = ([FILE_TOOL_INVENTORY[index] for index in RECOVERY_TOOL_INDEX[self.recovery_mode]]
                         if self.recovery_mode else tools + FILE_TOOL_INVENTORY)
            elif name == "hermes" and self.checkpoint_runtime != "hermes":
                tools.append({**hermes.MEMORY_TOOL_SPEC, "providers": ["live"]})
            elif name == "openclaw" and (self.checkpoint_runtime != "openclaw" or self.service_openclaw_memory):
                tools.extend({**spec, "nativeName": openclaw_memory.NATIVE_NAMES[spec["name"]], "providers": ["live"]}
                             for spec in openclaw_memory.SPECS)
            elif name == "picoclaw":
                tools.extend({**spec, "nativeName": ResidentMemory.native_names[spec["name"]], "providers": ["live"]}
                             for spec in ResidentMemory.specs)
            elif name == "zeroclaw" and self.checkpoint_runtime != "zeroclaw":
                tools.extend({**spec, "nativeName": ZERO_MEMORY_NAMES[spec["name"]], "providers": ["live"]}
                             for spec in ZERO_MEMORY_SPECS)
        return {
            "id": name, "label": label, "enabled": enabled, "liveEnabled": live_enabled,
            "models": {
                "demo": (None if self.recovery_mode is not None
                         else "claude-sonnet-4-6" if name == "nanoclaw" else "demo-model"),
                "live": self.provider.model if live_enabled else None,
            },
            "tools": tools,
        }

    def append(self, message, through_turn, runtime=None, provider_mode="demo", request_id=None, *,
               progress=None, if_unseen=False, resume_checkpoint=False):
        if if_unseen and (self.admission is None or request_id is None):
            raise RequestError(HTTPStatus.BAD_REQUEST, "An unseen-only turn requires admission and a request ID.")
        if runtime is None:
            runtime = self.checkpoint_runtime or "nanobot"
        if resume_checkpoint and (if_unseen or self.admission is None or request_id is None
                                  or self.inflight_checkpoint is None or self.recovery_mode not in RECOVERY_FORMATS
                                  or runtime != "nanobot" or provider_mode != "live"):
            raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE, "The native checkpoint is unconfirmed.",
                               delivery_uncertain=True)
        if self.mixed_checkpoints is not None and runtime not in MIXED_NATIVE_FORMATS:
            raise RequestError(HTTPStatus.CONFLICT, "Mixed native mode only supports nanobot and PicoClaw.")
        if self.checkpoint_runtime is not None and runtime != self.checkpoint_runtime:
            label = RUNTIME_NAMES[self.checkpoint_runtime]
            raise RequestError(HTTPStatus.CONFLICT, f"Native checkpoint mode only supports {label}.")
        if self.recovery_mode is not None:
            if provider_mode != "live":
                raise RequestError(HTTPStatus.BAD_REQUEST, f"Recoverable nanobot {self.recovery_mode}s require the live model.")
            if request_id is None:
                raise RequestError(HTTPStatus.BAD_REQUEST, "A recoverable turn requires a stable chat request ID.")
        if runtime == "browser-use":
            if self.checkpoint_runtime != "browser-use":
                raise RequestError(HTTPStatus.BAD_REQUEST, "Select a configured runtime.")
            if provider_mode != "demo":
                raise RequestError(HTTPStatus.BAD_REQUEST, "Select Local stub for the Browser Use fixture.")
            try:
                validate_prompt(message, through_turn)
            except ValueError as error:
                raise RequestError(HTTPStatus.BAD_REQUEST, str(error)) from None
        if not self.lock.acquire(blocking=not (if_unseen or resume_checkpoint)):
            raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE, "Turn outcome is not confirmed.",
                               delivery_uncertain=True)
        try:
            if self.admission is None:
                self.ensure_cursor()
                if through_turn != self.through_turn:
                    raise RequestError(HTTPStatus.CONFLICT, "Chat changed. Reload history and try again.")
            elif request_id is None:
                request_id = uuid4().hex
            if runtime != "nanobot" and runtime not in self.external_runtimes:
                raise RequestError(HTTPStatus.BAD_REQUEST, "Select a configured runtime.")
            if provider_mode not in {"demo", "live"}:
                raise RequestError(HTTPStatus.BAD_REQUEST, "Select a configured model.")
            provider = self.provider if provider_mode == "live" else None
            if provider_mode == "live" and provider is None:
                raise RequestError(HTTPStatus.BAD_REQUEST, "OpenAI is unavailable. Select Local stub.")
            if self.provider and self.provider.api_key in message:
                raise RequestError(HTTPStatus.BAD_REQUEST, "A message cannot contain the server API key.")
            turn_number = through_turn + 1
            action = ("POST resume-checkpoint" if resume_checkpoint else
                      "POST execute-if-unseen" if if_unseen else "POST /api/turns")
            with self.trace.step("Browser → Demo", action,
                                 runtime=runtime, turnNumber=turn_number) as observed:
                if self.admission is None:
                    result = self._append_turn(message, turn_number, runtime, provider_mode, provider, request_id)
                else:
                    result = self._append_admitted(message, through_turn, runtime, provider_mode, provider, request_id,
                                                   progress=progress, if_unseen=if_unseen,
                                                   resume_checkpoint=resume_checkpoint)
                observed["status"] = 202
                return result
        finally:
            self.lock.release()

    def append_approval_result(self, message, through_turn, request_id, *, identity_message):
        if (self.checkpoint_runtime != "zeroclaw" or self.calendar_proposal_callback is None
                or self.admission is None or self.provider is None):
            raise RequestError(HTTPStatus.CONFLICT, "Approval results require admitted live ZeroClaw execution.")
        with self.lock:
            return self._append_admitted(
                message, through_turn, "zeroclaw", "live", self.provider, request_id,
                approval_identity=identity_message,
            )

    def prepare_turn(self, turn_number, runtime, attempt=None):
        native_state = None
        native_gap = ()
        if self.native_mode:
            if self.checkpoints is not None and turn_number > self.checkpoints.max_turns:
                label = RUNTIME_NAMES[runtime]
                raise RequestError(HTTPStatus.CONFLICT, f"This native {label} history is outside the supported window.")
            try:
                mode = "completed-native" if self.mixed_checkpoints is None else "mixed-native"
                with self.trace.step(self.storage_component, f"Restore native {runtime} session", runtime=runtime,
                                     mode=mode, turnNumber=turn_number) as restored:
                    if self.mixed_checkpoints is not None:
                        plan = self.mixed_checkpoints.load_mixed(runtime, turn_number - 1, attempt.identity, attempt.owner)
                        native_state, native_gap = plan.native_state, plan.gap_messages
                        restored["checkpointTurn"] = plan.checkpoint_turn
                        if runtime == "nanobot":
                            restored["gapMessages"] = len(native_gap)
                    elif runtime in self.completed_adapters:
                        native_state = self.checkpoints.load_snapshot(turn_number - 1)
                    else:
                        native_state = self.checkpoints.load_chain(
                            turn_number - 1, allow_summary=self.portable_nanobot_compaction,
                        )
                    if runtime == "picoclaw":
                        restored["restoredMessages"] = len(native_state["messages"]) if native_state is not None else 0
                        restored["hasSummary"] = native_state is not None and bool(native_state["summary"])
                    elif runtime == "openclaw":
                        restored["restoredEntries"] = len(native_state["entries"]) if native_state is not None else 0
                    elif runtime == "hermes":
                        restored["restoredMessages"] = len(native_state["messages"]) if native_state is not None else 0
                    elif runtime == "zeroclaw":
                        restored["restoredMessages"] = len(native_state["history"]) if native_state is not None else 0
                    elif runtime == "browser-use":
                        restored["stage"] = native_state["task"]["stage"] if native_state is not None else "new"
                    else:
                        restored["restoredTurns"] = len(native_state)
            except CheckpointError as error:
                raise RequestError(error.status, str(error)) from None
        history = self.read_window(turn_number)
        workspace_state = self.read_workspace()
        return native_state, history, workspace_state, native_gap

    def execute_turn(self, message, turn_number, runtime, provider_mode, provider, request_id,
                     prepared, write_workspace, *, write_memory=None, admitted_attempt=None, progress=None,
                     approval_result=False, require_checkpoint=False):
        native_state, history, workspace_state, native_gap = prepared
        workspace_receipt = None
        completed_turn = None
        def admitted_calendar_tool(invoke):
            if admitted_attempt is None:
                raise ValueError("Calendar requires an admitted turn.")

            def run(tool_call_id, arguments):
                def confirm_lease():
                    self.admission.renew(admitted_attempt.identity, admitted_attempt.owner, timeout=2)

                try:
                    confirm_lease()
                    result = invoke(
                        admitted_attempt.identity["requestId"], admitted_attempt.through_turn, tool_call_id, arguments,
                    )
                    confirm_lease()
                    return result
                except AdmissionError:
                    raise ValueError("The calendar turn no longer has confirmed execution permission.") from None

            return run

        read_calendar = (admitted_calendar_tool(self.calendar_callback.read)
                         if self.calendar_callback is not None and not approval_result else None)
        propose_calendar = (admitted_calendar_tool(self.calendar_proposal_callback.propose)
                            if self.calendar_proposal_callback is not None and not approval_result else None)

        def model_trace(component, action, detail):
            if self.backend != "actionbase" and component == "Runtime" and action == "Commit Actionbase workspace":
                action = f"Commit {self.storage_name} workspace"
            if self.native_mode and component in {"Model", "Tool"}:
                fields = {"callId", "durationMs", "mode", "model", "name", "nativeName", "requestId", "status"}
                safe = {key: detail[key] for key in detail.keys() & fields}
                if component == "Tool" and detail.get("path") in ("USER.md", "MEMORY.md", "memory/MEMORY.md"):
                    safe["path"] = detail["path"]
                detail = safe
            self.trace.record(component, action, **(detail | {"turnNumber": turn_number}))

        try:
            with (
                self.trace.step(runtime, "Run turn", provider=provider_mode,
                                turnNumber=turn_number, contextTurns=len(history)) as observed,
                runtime_workspace(workspace_state) as workspace,
            ):
                model_trace("Runtime", f"Restore {self.storage_name} workspace", {
                    "source": self.storage_name, "revision": workspace.revision,
                    "files": sorted(workspace.files), "freshScratch": not any(workspace.root.iterdir()),
                })
                runtime_trace = workspace.trace_callback(model_trace)
                if runtime == "nanobot":
                    inflight = ((self.inflight_checkpoint, admitted_attempt)
                                if self.inflight_checkpoint is not None else None)

                    def confirm_archive_owner():
                        try:
                            self.admission.renew(admitted_attempt.identity, admitted_attempt.owner, timeout=2)
                        except AdmissionError:
                            raise ModelError("The context archive no longer has confirmed turn ownership.") from None

                    event_id, payload, workspace_receipt, completed_turn = asyncio.run(run_nanobot(
                        message, history, provider, runtime_trace, workspace,
                        self.read_workspace, write_workspace, native_chain=native_state, native_gap=native_gap,
                        inflight=inflight, recovery_mode=self.recovery_mode, require_checkpoint=require_checkpoint,
                        portable_compaction=self.portable_nanobot_compaction,
                        confirm_archive_owner=(confirm_archive_owner
                                               if self.portable_nanobot_compaction and admitted_attempt else None),
                    ))
                elif runtime in self.completed_adapters:
                    adapter = self.completed_adapters[runtime]
                    access = (WorkspaceAccess(self.read_workspace, write_workspace)
                              if StorageProfile.WORKSPACE in adapter.requirements else None)
                    result = adapter.run(RuntimeTurn(
                        message, history, native_state, provider, runtime_trace, workspace,
                        workspace_access=access, progress=progress,
                        recall_memory=(self.repository.recall_memory if self.service_keyed_memory and not approval_result
                                       else None),
                        read_calendar=read_calendar, propose_calendar=propose_calendar, approval_result=approval_result,
                    ))
                    event_id, payload = result.event_id, result.payload
                    workspace_receipt, completed_turn = result.workspace_receipt, result.checkpoint
                elif runtime in WORKSPACE_RUNTIME_ADAPTERS and provider is not None:
                    _, executable = self.external_runtimes[runtime]
                    event_id, payload, workspace_receipt = WORKSPACE_RUNTIME_ADAPTERS[runtime].run_workspace_turn(
                        message, history, executable, provider=provider, trace=runtime_trace, workspace=workspace,
                        read_workspace=self.read_workspace, replace_workspace=write_workspace,
                    )
                elif runtime == "zeroclaw" and provider is not None:
                    _, executable = self.external_runtimes[runtime]
                    event_id, payload = zeroclaw.run_turn(
                        message, history, executable, provider=provider, trace=runtime_trace, workspace=workspace,
                        memory=RepositoryMemory(self.repository, write_memory),
                    )
                else:
                    run_turn, executable = self.external_runtimes[runtime]
                    event_id, payload = run_turn(message, history, executable,
                                                 provider=provider, trace=runtime_trace, workspace=workspace)
                messages = payload["messages"]
                if self.provider and any(self.provider.api_key in row["content"] for row in messages):
                    raise ModelError("The model API returned a response containing the credential.")
                if admitted_attempt is not None:
                    event_id = admitted_attempt.grant["eventId"]
                observed["eventId"] = event_id
                if not self.native_mode:
                    observed["messages"] = messages
        except WorkspaceWriteError as error:
            raise RequestError(HTTPStatus.BAD_GATEWAY, "The workspace edit did not complete in Actionbase.") from error
        except (OSError, RuntimeError, SubprocessError, ValueError) as error:
            if self.service_openclaw_memory and (
                isinstance(error, openclaw_memory.ResidentCommitUnconfirmed)
                or isinstance(error, AdmissionError) and error.delivery_uncertain
            ):
                raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE, "The resident memory update is unconfirmed.",
                                   delivery_uncertain=True) from None
            label = RUNTIME_NAMES[runtime]
            raise RequestError(HTTPStatus.BAD_GATEWAY, f"{label} could not complete the turn.") from error
        event_payload = {**payload, "runtime": runtime}
        if request_id is not None:
            event_payload["requestId"] = request_id
        return {
            "eventId": event_id,
            "turnNumber": turn_number,
            "payload": event_payload,
        }, workspace_receipt, completed_turn

    def _append_admitted(self, message, through_turn, runtime, provider_mode, provider, request_id, *,
                         progress=None, approval_identity=None, if_unseen=False, resume_checkpoint=False):
        # Keep existing fingerprints for ordinary and read recovery requests.
        mode = recovery_fingerprint_mode(provider_mode, self.recovery_mode)
        if approval_identity is not None:
            mode = "live:approval-result-v1"
        identity = {"requestId": request_id, "inputHash": request_fingerprint(
            message if approval_identity is None else approval_identity, runtime, mode,
        )}
        attempt = self.local_admission
        if if_unseen and attempt is not None and attempt.identity["requestId"] == request_id:
            if attempt.identity != identity or attempt.through_turn != through_turn:
                raise RequestError(HTTPStatus.CONFLICT, "Turn request identity does not match.")
            # A cached owner belongs to an earlier delivery. Only an atomic
            # first claim may execute an unseen-only turn.
            raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE, "Turn outcome is not confirmed.",
                               delivery_uncertain=True)
        if resume_checkpoint or attempt is None or attempt.identity != identity or attempt.through_turn != through_turn:
            try:
                action = "Regrant native checkpoint" if resume_checkpoint else "Claim turn"
                with self.trace.step(self.storage_component, action, mode="admitted",
                                     turnNumber=through_turn + 1) as observed:
                    if resume_checkpoint:
                        format_name = RECOVERY_FORMATS[self.recovery_mode]
                        grant = self.admission.resume_checkpoint(identity, through_turn, format_name)
                    elif if_unseen:
                        grant = self.admission.claim(identity, through_turn, if_unseen=True)
                    else:
                        grant = self.admission.claim(identity, through_turn)
                    observed["status"] = grant["status"]
                    if "eventId" in grant:
                        observed["eventId"] = grant["eventId"]
            except AdmissionError as error:
                if (if_unseen or resume_checkpoint) and error.status != HTTPStatus.CONFLICT:
                    raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE, "Turn outcome is not confirmed.",
                                       delivery_uncertain=True) from None
                raise RequestError(error.status, str(error), delivery_uncertain=error.delivery_uncertain) from None
            if if_unseen and grant["status"] != "ready":
                raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE, "Turn outcome is not confirmed.",
                                   delivery_uncertain=True)
            if grant["status"] == "completed":
                if resume_checkpoint:
                    self.local_admission = None
                return self._admission_result(grant, runtime)
            if resume_checkpoint and grant["status"] == "interrupted":
                self.local_admission = None
                self._interrupt_admission(grant["hasEffects"])
            self._check_recovered_interruption(grant)
            attempt = LocalAdmission(identity, through_turn, grant, runtime)
            self.local_admission = attempt

        if attempt.phase in {"held", "fenced"}:
            return self._recover_fenced(attempt)
        if attempt.phase == "release":
            return self._release_admission(attempt)
        if attempt.phase == "ready":
            self.through_turn = through_turn
            turn_number = attempt.grant["turnNumber"]
            try:
                interval = self.admission.start(identity, attempt.owner)
            except AdmissionError as error:
                if error.reason == "lease-ended":
                    if resume_checkpoint:
                        self._retry_native_tool()
                    return self._recover_fenced(attempt)
                if error.status == 409:
                    self.local_admission = None
                raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE,
                                   f"{self.storage_name} did not confirm execution permission. Retry this request.",
                                   delivery_uncertain=True) from None

            writes = ManagedTurnWrites(self.admission, attempt.owner)
            failure = None
            with TurnHeartbeat(self.admission, identity, attempt.owner, interval, writes) as heartbeat:
                def authorized_progress(event):
                    if not heartbeat.fenced.is_set():
                        progress(event)

                try:
                    prepared = self.prepare_turn(turn_number, runtime, attempt)
                    if not heartbeat.fenced.is_set():
                        attempt.result = self.execute_turn(
                            message, turn_number, runtime, provider_mode, provider, request_id, prepared,
                            writes.workspace if self.recovery_mode not in ("write", "chain") else None,
                            write_memory=writes.memory if self.recovery_mode not in ("write", "chain") else None,
                            admitted_attempt=attempt, progress=authorized_progress if progress is not None else None,
                            approval_result=approval_identity is not None, require_checkpoint=resume_checkpoint,
                        )
                except Exception as error:
                    failure = error
                finally:
                    writes.close()
            if heartbeat.fenced.is_set():
                if resume_checkpoint:
                    self._retry_native_tool()
                return self._recover_fenced(attempt)
            if failure is not None:
                return self._fail_admission(attempt, failure)
            attempt.phase = "completed-run"
        return self._complete_admission(attempt, runtime, resume_checkpoint=resume_checkpoint)

    @staticmethod
    def _interrupt_admission(has_effects):
        message = ("The turn was interrupted. Workspace and memory changes already saved are preserved. "
                   "Send a new message to continue." if has_effects else
                   "The turn was interrupted. Send a new message to continue.")
        raise RequestError(HTTPStatus.CONFLICT, message, interrupted_effects=has_effects)

    def _check_recovered_interruption(self, receipt):
        if receipt["status"] == "stopped":
            self.local_admission = None
            raise RequestError(HTTPStatus.CONFLICT, "The turn was stopped.", stopped_effects=receipt["hasEffects"])
        if receipt["status"] == "interrupted":
            self.local_admission = None
            if self.inflight_checkpoint is not None and not receipt["hasEffects"]:
                self._retry_native_tool()
            self._interrupt_admission(receipt["hasEffects"])

    def _retry_native_tool(self):
        # A saved tool result may survive its owner. Let the next explicit request
        # reconsult turn admission using the same identity after the lease expires.
        self.local_admission = None
        raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE,
                           "The recoverable turn is unconfirmed. Retry the same request.",
                           delivery_uncertain=True)

    def _recover_fenced(self, attempt):
        attempt.phase = "fenced"
        attempt.result = None
        try:
            receipt = self.admission.recover(attempt.identity, attempt.through_turn)
        except AdmissionError as error:
            if self.inflight_checkpoint is not None:
                self._retry_native_tool()
            raise RequestError(error.status, str(error), delivery_uncertain=error.delivery_uncertain) from None
        self._check_recovered_interruption(receipt)
        if receipt["eventId"] != attempt.grant["eventId"]:
            raise RequestError(HTTPStatus.BAD_GATEWAY, f"{self.storage_name} returned a receipt for a different admitted turn.",
                               delivery_uncertain=True)
        self.local_admission = None
        return self._admission_result(receipt, attempt.runtime)

    def _fail_admission(self, attempt, error):
        if self.inflight_checkpoint is not None:
            self._retry_native_tool()
        if self.service_openclaw_memory and isinstance(error, RequestError) and error.delivery_uncertain:
            attempt.phase = "held"
            raise error
        attempt.phase = "release"
        attempt.failure = error
        return self._release_admission(attempt)

    def _release_admission(self, attempt):
        try:
            self.admission.release(attempt.identity, attempt.owner)
        except AdmissionError as error:
            if error.reason == "lease-ended":
                return self._recover_fenced(attempt)
            if error.reason == "effects":
                attempt.phase = "held"
                raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE,
                                   "A managed write may have happened. The turn remains reserved.",
                                   delivery_uncertain=True) from None
            if error.status != 409:
                raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE,
                                   f"{self.storage_name} did not confirm turn release. Retry this request.",
                                   delivery_uncertain=True) from None
        self.local_admission = None
        raise attempt.failure

    def _complete_admission(self, attempt, runtime, *, resume_checkpoint=False):
        event, workspace_receipt, checkpoint = attempt.result
        workspace_revision = workspace_receipt["revision"] if workspace_receipt is not None else None
        try:
            action = "POST turn" if self.backend == "actionbase" else "Append turn"
            detail = {"method": "POST"} if self.backend == "actionbase" else {}
            with self.trace.step(self.storage_component, action, mode="admitted", **detail,
                                 turnNumber=event["turnNumber"], eventId=event["eventId"]) as observed:
                try:
                    receipt = self.admission.complete(attempt.identity, attempt.owner, attempt.through_turn,
                                                      event, checkpoint, workspace_revision)
                except AdmissionError as error:
                    if error.status != 409:
                        raise
                    if resume_checkpoint:
                        self._retry_native_tool()
                    if error.reason == "lease-ended":
                        if self.inflight_checkpoint is not None:
                            return self._recover_fenced(attempt)
                        attempt.phase = "fenced"
                        attempt.result = None
                    receipt = self.admission.recover(attempt.identity, attempt.through_turn)
                    self._check_recovered_interruption(receipt)
                if receipt["eventId"] != event["eventId"]:
                    raise AdmissionError(502, f"{self.storage_name} returned a receipt for a different admitted turn.")
                observed.update(status=202, cached=receipt["cached"])
        except AdmissionError:
            raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE,
                               f"{self.storage_name} did not confirm the admitted turn. Reload history or retry this request.",
                               delivery_uncertain=True) from None
        self.local_admission = None
        return self._admission_result(receipt, runtime)

    @staticmethod
    def _admission_result(receipt, runtime):
        result = {"throughTurn": receipt["turnNumber"], "runtime": runtime}
        if "workspaceRevision" in receipt:
            result["workspaceRevision"] = receipt["workspaceRevision"]
        return result

    def _append_turn(self, message, turn_number, runtime, provider_mode, provider, request_id):
        turn_request = (turn_number, message, runtime, provider_mode, request_id)
        if self.pending:
            if turn_request != self.pending[0]:
                raise RequestError(HTTPStatus.CONFLICT,
                                   "A previous delivery is unconfirmed. Reload history or retry the original request.")
        else:
            prepared = self.prepare_turn(turn_number, runtime)
            result = self.execute_turn(message, turn_number, runtime, provider_mode, provider, request_id,
                                       prepared, self.replace_workspace)
            self.pending = (turn_request, *result)
        _, event, workspace_receipt, completed_turn = self.pending
        trace_request = {"request": event} if self.checkpoints is None else {"mode": "completed-native"}
        action = "POST turn" if self.backend == "actionbase" else "Append turn"
        if self.backend == "actionbase":
            trace_request["method"] = "POST"
        try:
            with self.trace.step(self.storage_component, action,
                                 turnNumber=turn_number, eventId=event["eventId"], **trace_request) as observed:
                try:
                    status, ack = self.repository.append(event, completed_turn)
                except ValueError:
                    raise RequestError(HTTPStatus.BAD_GATEWAY, "Agent Store returned an invalid acknowledgment.",
                                       delivery_uncertain=True) from None
                if status != 202 or not isinstance(ack, dict) or ack.get("eventId") != event["eventId"]:
                    raise RequestError(HTTPStatus.BAD_GATEWAY, "Agent Store returned an invalid acknowledgment.",
                                       delivery_uncertain=True)
                observed.update(status=status, response=ack)
        except CheckpointError as error:
            if error.delivery_uncertain:
                self.through_turn = None
            else:
                self.pending = None
            raise RequestError(error.status, str(error), delivery_uncertain=error.delivery_uncertain) from None
        except RepositoryError as error:
            self.through_turn = None
            if not error.delivery_uncertain:
                self.pending = None
            raise
        except (OSError, HTTPException) as error:
            # The Kafka append may have succeeded before the response failed.
            self.through_turn = None
            raise RequestError(HTTPStatus.SERVICE_UNAVAILABLE,
                               "Turn acknowledgment unavailable. Reload history before sending another message.",
                               delivery_uncertain=True) from error
        self.through_turn = event["turnNumber"]
        self.pending = None
        result = {"throughTurn": self.through_turn, "runtime": runtime}
        if workspace_receipt is not None:
            result["workspaceRevision"] = workspace_receipt["revision"]
        return result


def create_handler(conversation=None, *, tenants=None, tenant_access=None):
    tenants = tenants or {}

    class Handler(BaseHTTPRequestHandler):
        def respond(self, status, data, content_type):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if tenant_access is not None and status == HTTPStatus.UNAUTHORIZED:
                self.send_header("WWW-Authenticate", BASIC_CHALLENGE)
            self.end_headers()
            self.wfile.write(data)

        def json_reply(self, status, payload):
            self.respond(status, json.dumps(payload).encode(), "application/json; charset=utf-8")

        def check_origin(self):
            host = f"127.0.0.1:{self.server.server_port}"
            origin = self.headers.get("Origin")
            if self.headers.get("Host") != host or (origin and origin != f"http://{host}"):
                raise RequestError(HTTPStatus.FORBIDDEN, "Open the demo at its printed localhost URL.")

        def guard(self, action):
            try:
                self.check_origin()
                action()
            except RepositoryError as error:
                body = {"error": str(error)}
                if error.delivery_uncertain:
                    body["deliveryUncertain"] = True
                interrupted_effects = getattr(error, "interrupted_effects", None)
                if interrupted_effects is not None:
                    body.update(interrupted=True, managedChangesPreserved=interrupted_effects)
                self.json_reply(error.status, body)
            except (URLError, TimeoutError):
                self.json_reply(HTTPStatus.SERVICE_UNAVAILABLE, {
                    "error": "Agent Store is unavailable. Check the server and retry.",
                })
            except (KeyError, RuntimeError, ValueError):
                self.json_reply(HTTPStatus.BAD_GATEWAY, {"error": "Could not complete the demo turn."})

        def authorized_route(self, scoped, path):
            if tenant_access is not None:
                member = tenant_access.authenticated_member(self.headers.get_all("Authorization", []))
                if member is None:
                    raise RequestError(HTTPStatus.UNAUTHORIZED, "Tenant credentials are required.")
                if member != scoped.member_id:
                    raise RequestError(HTTPStatus.FORBIDDEN, "These credentials do not have access to this tenant.")
            return scoped, path

        def route(self):
            if self.path.startswith("/tenants/"):
                path, query_separator, query = self.path.partition("?")
                name, separator, resource = path.removeprefix("/tenants/").partition("/")
                tenant = tenants.get(name)
                if tenant is not None and separator:
                    return self.authorized_route(tenant, f"/{resource}{query_separator}{query}")
                if tenant is not None and self.command == "GET" and not query_separator:
                    self.send_response(HTTPStatus.PERMANENT_REDIRECT)
                    self.send_header("Location", f"/tenants/{name}/")
                    self.send_header("Content-Length", "0")
                    self.send_header("Cache-Control", "no-store")
                    self.end_headers()
                    return None, None
            elif conversation is not None:
                return self.authorized_route(conversation, self.path)
            raise RequestError(HTTPStatus.NOT_FOUND, "Page not found.")

        def do_GET(self):
            def get():
                scoped, path = self.route()
                if scoped is None:
                    return
                if path == "/api/state":
                    self.json_reply(HTTPStatus.OK, scoped.state())
                elif path.partition("?")[0] == "/api/history":
                    self.json_reply(HTTPStatus.OK, scoped.history(path.partition("?")[2]))
                elif path == "/api/workspace":
                    self.json_reply(HTTPStatus.OK, scoped.read_workspace())
                elif path.partition("?")[0] == "/api/explorer":
                    self.json_reply(HTTPStatus.OK, scoped.explore(path.partition("?")[2]))
                elif path.partition("?")[0] == "/api/trace":
                    _, separator, query = path.partition("?")
                    scope = None
                    if separator:
                        value = query.removeprefix("turn=")
                        if value == query:
                            raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid trace turn.")
                        if value in {"latest", "history"}:
                            scope = value
                        elif len(value) <= 19 and value.isascii() and value.isdecimal() and int(value) > 0:
                            scope = int(value)
                        else:
                            raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid trace turn.")
                    self.json_reply(HTTPStatus.OK, scoped.trace.snapshot(scope))
                elif path in ASSETS:
                    name, content_type = ASSETS[path]
                    page = Path(__file__).with_name("nanobot_web") / name
                    self.respond(HTTPStatus.OK, page.read_bytes(), content_type)
                else:
                    raise RequestError(HTTPStatus.NOT_FOUND, "Page not found.")
            self.guard(get)

        def workspace_body(self, limit=MAX_WORKSPACE_REQUEST):
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length > limit:
                    raise RequestError(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, "Workspace update is too large.")
                if length <= 0 or self.headers.get_content_type() != "application/json":
                    raise ValueError("invalid workspace update")
                return json.loads(self.rfile.read(length))
            except (UnicodeError, ValueError):
                raise RequestError(HTTPStatus.BAD_REQUEST, "Send a workspace revision and files as JSON.") from None

        def edit_explorer(self, scoped, path):
            resource, _, query = path.partition("?")
            if resource != "/api/explorer":
                raise RequestError(HTTPStatus.NOT_FOUND, "Page not found.")
            scoped.require_graph()
            params = explorer_parameters(query)
            if params == {"table": "conversation_turns"}:
                raise RequestError(HTTPStatus.METHOD_NOT_ALLOWED, "Conversation turns are read-only.")
            if params == {"table": "workspace"}:
                body = self.workspace_body(MAX_FILE_BYTES * 6 + 1024)
                result = scoped.edit_workspace_file(self.command, body)
            elif set(params) == {"table", "runtime"} and params["table"] == "memory_entries":
                if self.command not in {"POST", "DELETE"}:
                    raise RequestError(HTTPStatus.METHOD_NOT_ALLOWED, "Use POST to store a memory.")
                body = self.workspace_body(MAX_EXPLORER_MEMORY_BODY)
                result = scoped.edit_explorer_memory(self.command, params["runtime"], body)
            else:
                raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid explorer write scope.")
            self.json_reply(HTTPStatus.OK, result)

        def do_PUT(self):
            def put():
                scoped, path = self.route()
                if path == "/api/workspace":
                    self.json_reply(HTTPStatus.OK, scoped.replace_workspace(self.workspace_body()))
                else:
                    self.edit_explorer(scoped, path)
            self.guard(put)

        def do_DELETE(self):
            self.guard(lambda: self.edit_explorer(*self.route()))

        def do_POST(self):
            def post():
                scoped, path = self.route()
                if path.partition("?")[0] == "/api/explorer":
                    self.edit_explorer(scoped, path)
                    return
                if path != "/api/turns":
                    raise RequestError(HTTPStatus.NOT_FOUND, "Page not found.")
                try:
                    length = int(self.headers.get("Content-Length", "0"))
                    if not 0 < length <= MAX_REQUEST or self.headers.get_content_type() != "application/json":
                        raise ValueError("invalid request")
                    payload = json.loads(self.rfile.read(length))
                    if not isinstance(payload, dict):
                        raise ValueError("invalid request")
                    message = payload.get("message")
                    through_turn = payload.get("throughTurn")
                    runtime = payload.get("runtime", scoped.checkpoint_runtime or "nanobot")
                    provider_mode = payload.get("provider", "demo")
                    request_id = payload.get("requestId")
                    literal_input = scoped.checkpoint_runtime == "zeroclaw"
                    if not isinstance(message, str) or not message.strip():
                        raise ValueError("invalid message")
                    if not literal_input:
                        message = message.strip()
                    if len(message) > MAX_MESSAGE:
                        raise ValueError("invalid message")
                    if type(through_turn) is not int or through_turn < 0:
                        raise ValueError("invalid turn number")
                except (ValueError, UnicodeError):
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Send a message of 1–2,000 characters.") from None
                if not isinstance(runtime, str) or runtime not in RUNTIME_NAMES:
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Select a configured runtime.")
                if not isinstance(provider_mode, str) or provider_mode not in {"demo", "live"}:
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Select a configured model.")
                if not literal_input and message.startswith("/"):
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Send a chat message without a slash command.")
                if payload.keys() - {"message", "throughTurn", "runtime", "provider", "requestId"}:
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Unexpected chat request fields.")
                if "requestId" in payload and (not isinstance(request_id, str) or not REQUEST_ID.fullmatch(request_id)):
                    raise RequestError(HTTPStatus.BAD_REQUEST, "Invalid chat request ID.")
                result = scoped.append(message, through_turn, runtime, provider_mode, request_id)
                self.json_reply(HTTPStatus.ACCEPTED, result)
            self.guard(post)

    return Handler


def configure_runtimes(parser, settings):
    runtimes = {}
    for setting in settings:
        name, separator, command = setting.partition("=")
        if name == "browser-use":
            parser.error("Browser Use requires --browser-use-python with a native Browser Use scope.")
        if not separator or name == "nanobot" or name not in RUNTIME_NAMES or name in runtimes:
            parser.error("use --runtime NAME=EXECUTABLE once per external runtime")
        executable = which(str(Path(command).expanduser())) if command else None
        if not executable:
            parser.error(f"{name} requires an executable file")
        try:
            adapter = import_module(f"claw_adapters.{name}")
        except ImportError:
            parser.error(f"could not load the {name} adapter")
        run_turn = getattr(adapter, "run_turn", None)
        if not callable(run_turn):
            parser.error(f"the {name} adapter has no run_turn entry point")
        runtimes[name] = (run_turn, str(Path(executable).absolute()))
    return runtimes


def configure_tenants(parser, settings):
    tenants = {}
    members = set()
    for setting in settings:
        name, separator, value = setting.partition("=")
        if (not separator or not TENANT_NAME.fullmatch(name) or name in tenants
                or not value.isascii() or not value.isdecimal() or len(value) > 19):
            parser.error("use --tenant NAME=MEMBER_ID with a unique lowercase route name")
        member = int(value)
        if not 1 <= member < 2**63 or member in members:
            parser.error("tenant member IDs must be unique positive signed 64-bit integers")
        tenants[name] = member
        members.add(member)
    return tenants


def configure_tenant_native_runtimes(parser, settings, tenants):
    if settings and not tenants:
        parser.error("--tenant-native-runtime requires --tenant")
    bindings = {}
    for setting in settings:
        name, separator, runtime = setting.partition("=")
        if not separator or name not in tenants or name in bindings or runtime not in CHECKPOINT_TRANSPORTS:
            parser.error("use --tenant-native-runtime NAME=RUNTIME once per configured tenant")
        bindings[name] = runtime
    return bindings


def configure_service_agents(parser, settings):
    from agent_execution import AGENT_SCOPE

    scopes, bindings, members = {}, {}, set()
    for setting in settings:
        scope, _, binding = setting.partition("=")
        raw_member, _, runtime = binding.partition(":")
        if (not AGENT_SCOPE.fullmatch(scope) or scope in scopes
                or not re.fullmatch(r"[1-9][0-9]{0,18}", raw_member)
                or runtime not in CHECKPOINT_TRANSPORTS):
            parser.error("use --service-agent OWNER/AGENT=MEMBER_ID:RUNTIME with a unique scope and fixed runtime")
        member = int(raw_member)
        if member >= 2**63 or member in members:
            parser.error("service agent member IDs must be unique positive signed 64-bit integers")
        scopes[scope] = member
        bindings[scope] = runtime
        members.add(member)
    return scopes, bindings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("actionbase", "postgres"), default="actionbase",
                        help="Select the demo repository. PostgreSQL uses ACTIONBASE_DEMO_POSTGRES_DSN.")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--port", type=int, default=8090)
    routing = parser.add_mutually_exclusive_group()
    routing.add_argument("--member-id", type=int, help="Reopen this member at the default URL.")
    routing.add_argument("--tenant", action="append", default=[], metavar="NAME=MEMBER_ID",
                         help="Enable /tenants/NAME/. Repeat to serve several members on one port.")
    parser.add_argument("--tenant-auth-file", type=Path, metavar="FILE",
                        help="Require Basic credentials from a private JSON file for the configured members.")
    parser.add_argument("--service-auth-file", type=Path, metavar="FILE",
                        help="Serve only member-scoped Agent execution using bearer credentials from a private JSON file.")
    parser.add_argument("--service-agent", action="append", default=[], metavar="OWNER/AGENT=MEMBER_ID:RUNTIME",
                        help="Bind one explicitly provisioned member and runtime to an owner and agent service route.")
    parser.add_argument("--service-recover-nanobot", action="append", default=[], metavar="OWNER/AGENT=read|write|chain",
                        help="Allow one recoverable managed nanobot tool on a fixed live service scope.")
    parser.add_argument("--service-keyed-memory", action="store_true",
                        help="Allow one exact keyed memory read in fixed ZeroClaw owner and agent service turns.")
    parser.add_argument("--service-openclaw-memory", action="append", default=[], metavar="OWNER/AGENT",
                        help="Allow one resident memory tool in a fixed live OpenClaw service turn.")
    parser.add_argument("--service-calendar-file", type=Path, metavar="FILE",
                        help="Enable scoped read-only calendar callbacks for fixed ZeroClaw service agents.")
    parser.add_argument("--service-calendar-proposal-file", type=Path, metavar="FILE",
                        help="Enable scoped calendar approval requests for fixed ZeroClaw service agents.")
    parser.add_argument("--service-live-progress", action="store_true",
                        help="Allow opt-in SSE text previews for the fixed ZeroClaw service.")
    parser.add_argument("--service-provider", choices=("demo", "live"),
                        help="Model mode for the service-only Agent execution listener (default: demo).")
    parser.add_argument("--runtime", action="append", default=[], metavar="NAME=EXECUTABLE",
                        help="Enable an external runtime. Repeat for each executable.")
    parser.add_argument("--native-runtime", choices=CHECKPOINT_TRANSPORTS,
                        help="Select the default checkpoint runtime. The session token alone defaults to nanobot.")
    parser.add_argument("--tenant-native-runtime", action="append", default=[], metavar="NAME=RUNTIME",
                        help="Select a native checkpoint runtime for a configured tenant. Repeat for additional tenants.")
    parser.add_argument("--mixed-native", action="store_true",
                        help="Allow admitted Nanobot and PicoClaw native turns for the same member.")
    recovery = parser.add_mutually_exclusive_group()
    recovery.add_argument("--recover-nanobot-read", dest="recovery_mode", action="store_const", const="read",
                          help="Recover one checkpointed nanobot file read after an interrupted admitted turn.")
    recovery.add_argument("--recover-nanobot-write", dest="recovery_mode", action="store_const", const="write",
                          help="Recover one checkpointed nanobot file write after an interrupted admitted turn.")
    parser.add_argument("--browser-use-python", type=Path, metavar="PATH",
                        help="Use an interpreter with the pinned Browser Use and Playwright packages.")
    args = parser.parse_args()
    if args.member_id is not None and not 1 <= args.member_id < 2**63:
        parser.error("member ID must be within the positive signed 64-bit range")
    if not 0 <= args.port <= 65535:
        parser.error("port must be between 0 and 65535")
    # Nanobot's tokenizer otherwise creates an instance-home vocabulary cache.
    os.environ["TIKTOKEN_CACHE_DIR"] = ""
    logger.disable("nanobot")
    try:
        provider = LiveProvider.from_environment()
    except (ModelError, ValueError) as error:
        parser.error(str(error))
    runtimes = configure_runtimes(parser, args.runtime)
    tenant_ids = configure_tenants(parser, args.tenant)
    bindings = configure_tenant_native_runtimes(parser, args.tenant_native_runtime, tenant_ids)
    if args.service_agent:
        if (args.service_auth_file is None or args.tenant or args.member_id is not None
                or args.native_runtime is not None or args.tenant_native_runtime):
            parser.error("--service-agent requires --service-auth-file and exclusive member and native runtime bindings")
        tenant_ids, bindings = configure_service_agents(parser, args.service_agent)
    service_recovery = {}
    for setting in args.service_recover_nanobot:
        scope, _, mode = setting.partition("=")
        if (not args.service_agent or bindings.get(scope) != "nanobot" or scope in service_recovery
                or mode not in RECOVERY_FORMATS or args.service_provider != "live"):
            parser.error("use --service-recover-nanobot OWNER/AGENT=read|write|chain once per fixed live nanobot service agent")
        service_recovery[scope] = mode
    if service_recovery:
        if provider is None or len(provider.model) > 128:
            parser.error("--service-recover-nanobot requires a configured live model name of at most 128 characters")
        if args.backend == "actionbase" and not (os.getenv(TOKEN_ENV) and os.getenv(ADMISSION_TOKEN_ENV)):
            parser.error(f"--service-recover-nanobot requires {TOKEN_ENV} and {ADMISSION_TOKEN_ENV}")
    openclaw_memory_scopes = set(args.service_openclaw_memory)
    if (openclaw_memory_scopes and (args.service_provider != "live"
                                  or len(openclaw_memory_scopes) != len(args.service_openclaw_memory)
                                  or any(bindings.get(scope) != "openclaw" for scope in openclaw_memory_scopes))):
        parser.error("use --service-openclaw-memory OWNER/AGENT once per fixed live OpenClaw service agent")
    if args.service_keyed_memory and (not args.service_agent or set(bindings.values()) != {"zeroclaw"}):
        parser.error("--service-keyed-memory requires fixed ZeroClaw --service-agent bindings")
    for option, path in (("--service-calendar-file", args.service_calendar_file),
                         ("--service-calendar-proposal-file", args.service_calendar_proposal_file)):
        if path is not None and (not args.service_agent or args.service_provider != "live"
                                 or "zeroclaw" not in bindings.values()):
            parser.error(f"{option} requires fixed ZeroClaw --service-agent bindings and --service-provider live")
    native_requested = bool(args.native_runtime or bindings)
    if args.service_provider is not None and args.service_auth_file is None:
        parser.error("--service-provider requires --service-auth-file")
    if args.service_live_progress and (args.service_auth_file is None or args.service_provider != "live"):
        parser.error("--service-live-progress requires --service-auth-file and --service-provider live")
    if args.service_auth_file is not None:
        if args.tenant_auth_file is not None or args.mixed_native or args.recovery_mode is not None:
            parser.error("--service-auth-file requires fixed completed-native execution without browser authentication")
        if not tenant_ids and args.member_id is None:
            parser.error("--service-auth-file requires --member-id or --tenant")
        if args.native_runtime is None and (not tenant_ids or bindings.keys() != tenant_ids.keys()):
            parser.error("--service-auth-file requires a fixed native runtime for every configured member")
    if args.mixed_native:
        if native_requested:
            parser.error("--mixed-native cannot be combined with --native-runtime or --tenant-native-runtime")
        if args.backend == "actionbase" and not (os.getenv(TOKEN_ENV) and os.getenv(ADMISSION_TOKEN_ENV)):
            parser.error(f"--mixed-native requires {TOKEN_ENV} and {ADMISSION_TOKEN_ENV}")
    if args.backend == "actionbase" and native_requested and os.getenv(TOKEN_ENV) is None:
        option = "--native-runtime"
        if args.service_agent:
            option = "--service-agent"
        elif bindings:
            option = "--tenant-native-runtime"
        parser.error(f"{option} requires {TOKEN_ENV}")
    fallback_runtime = args.native_runtime or "nanobot"
    tenant_runtimes = {name: bindings.get(name, fallback_runtime) for name in tenant_ids}
    selected_runtimes = tenant_runtimes.values() if tenant_ids else (fallback_runtime,)
    if args.recovery_mode:
        flag = f"--recover-nanobot-{args.recovery_mode}"
        if args.mixed_native or runtimes or set(selected_runtimes) != {"nanobot"}:
            parser.error(f"{flag} requires fixed native nanobot")
        if args.backend == "actionbase" and not (os.getenv(TOKEN_ENV) and os.getenv(ADMISSION_TOKEN_ENV)):
            parser.error(f"{flag} requires {TOKEN_ENV} and {ADMISSION_TOKEN_ENV}")
        if provider is None or len(provider.model) > 128:
            parser.error(f"{flag} requires a configured live model name of at most 128 characters")
    if (args.mixed_native or "picoclaw" in selected_runtimes) and "picoclaw" not in runtimes:
        parser.error("Native PicoClaw requires --runtime picoclaw=EXECUTABLE with the pinned session runner")
    if "openclaw" in selected_runtimes and "openclaw" not in runtimes:
        parser.error("Native OpenClaw requires --runtime openclaw=EXECUTABLE with the pinned session runner")
    if "hermes" in selected_runtimes and "hermes" not in runtimes:
        parser.error("Native Hermes requires --runtime hermes=EXECUTABLE with the pinned session runner")
    if "zeroclaw" in selected_runtimes and "zeroclaw" not in runtimes:
        parser.error("Native ZeroClaw requires --runtime zeroclaw=EXECUTABLE with the pinned session runner")
    if "browser-use" in selected_runtimes:
        executable = which(str(args.browser_use_python.expanduser())) if args.browser_use_python is not None else None
        if not executable:
            parser.error("Native Browser Use requires an executable --browser-use-python PATH")
        runtimes["browser-use"] = (run_browser_use_turn, str(Path(executable).absolute()))
    elif args.browser_use_python is not None:
        parser.error("--browser-use-python requires a native Browser Use scope")
    tenant_access = None
    if args.tenant_auth_file is not None:
        if not tenant_ids and args.member_id is None:
            parser.error("--tenant-auth-file requires --member-id or --tenant")
        try:
            members = tenant_ids.values() if tenant_ids else [args.member_id]
            tenant_access = TenantAccess.from_file(args.tenant_auth_file, members)
        except ValueError as error:
            parser.error(str(error))

    if args.backend == "postgres":
        from postgres_repository import PostgresRepository

        dsn = os.getenv("ACTIONBASE_DEMO_POSTGRES_DSN")

        def scoped_repository(member, native_runtime, recovery_mode):
            checkpoints_runtime = native_runtime if native_requested or recovery_mode else None
            return PostgresRepository(dsn, member, checkpoints_runtime=checkpoints_runtime, admission=True,
                                      mixed_native=args.mixed_native, recover_nanobot_read=recovery_mode == "read",
                                      recover_nanobot_write=recovery_mode == "write",
                                      recover_nanobot_chain=recovery_mode == "chain")
    else:
        def scoped_repository(member, native_runtime, recovery_mode):
            admission = TurnAdmission.from_environment(args.base_url, member)
            if args.mixed_native:
                mixed = MixedCheckpointTransport(args.base_url, member, os.environ[TOKEN_ENV],
                                                 os.environ[ADMISSION_TOKEN_ENV])
                return ActionbaseRepository(args.base_url, member, admission=admission, mixed_checkpoints=mixed)
            transport = CHECKPOINT_TRANSPORTS[native_runtime]
            checkpoints = transport.from_environment(args.base_url, member)
            return ActionbaseRepository(args.base_url, member, checkpoints=checkpoints, admission=admission)

    access, calendar_callbacks, proposal_callbacks = None, {}, {}
    if args.service_auth_file is not None:
        from agent_execution import ServiceAccess, create_service_handler

        reserved = (os.getenv(TOKEN_ENV), os.getenv(ADMISSION_TOKEN_ENV), provider.api_key if provider else None)
        try:
            access = ServiceAccess.from_file(args.service_auth_file, tenant_ids or {"default"}, reserved_tokens=reserved)
            calendar_scopes = {scope for scope, runtime in bindings.items() if runtime == "zeroclaw"}
            if args.service_calendar_file is not None:
                from service_calendar import CalendarCallbacks

                calendar_callbacks = CalendarCallbacks.from_file(
                    args.service_calendar_file, calendar_scopes,
                    reserved_tokens=reserved, reserved_digests=access._digests.values(),
                )
            if args.service_calendar_proposal_file is not None:
                from service_calendar import CalendarProposalCallbacks

                proposal_callbacks = CalendarProposalCallbacks.from_file(
                    args.service_calendar_proposal_file, calendar_scopes,
                    reserved_tokens=reserved, reserved_digests=(
                        *access._digests.values(), *(callback.token_digest for callback in calendar_callbacks.values()),
                    ),
                )
        except ValueError as error:
            parser.error(str(error))

    def scoped_conversation(member, native_runtime, scope=None):
        recovery_mode = service_recovery.get(scope, args.recovery_mode)
        repository = scoped_repository(member, native_runtime, recovery_mode)
        inflight = None
        if recovery_mode is not None:
            if args.backend == "postgres":
                inflight = repository.inflight_checkpoint
            else:
                format_name = RECOVERY_FORMATS[recovery_mode]
                inflight = NanobotInflightTransport(args.base_url, member, os.environ[TOKEN_ENV],
                                                    os.environ[ADMISSION_TOKEN_ENV], format_name=format_name)
        return Conversation(repository, runtimes, provider, inflight_checkpoint=inflight,
                            recovery_mode=recovery_mode, service_keyed_memory=args.service_keyed_memory,
                            service_openclaw_memory=scope in openclaw_memory_scopes,
                            calendar_callback=calendar_callbacks.get(scope),
                            calendar_proposal_callback=proposal_callbacks.get(scope))

    conversation = None
    try:
        tenants = {name: scoped_conversation(member, tenant_runtimes[name], name)
                   for name, member in tenant_ids.items()}
        if not tenants:
            member = args.member_id if args.member_id is not None else (uuid4().int % (2**63 - 1)) + 1
            conversation = scoped_conversation(member, fallback_runtime)
    except (ValueError, RepositoryError, CheckpointError) as error:
        parser.error(str(error))
    if access is not None:
        scopes = tenants if tenants else {"default": conversation}
        try:
            handler = create_service_handler(scopes, access, args.service_provider or "demo",
                                             live_progress=args.service_live_progress, agent_scopes=bool(args.service_agent))
        except ValueError as error:
            parser.error(str(error))
    else:
        handler = create_handler(conversation, tenants=tenants, tenant_access=tenant_access)
    with ThreadingHTTPServer(("127.0.0.1", args.port), handler) as server:
        url = f"http://127.0.0.1:{server.server_port}"
        if args.service_auth_file is not None:
            print(f"Agent execution listening at {url}", flush=True)
        else:
            if conversation is not None:
                print(f"Open {url} (member {conversation.member_id})", flush=True)
            for name, tenant in tenants.items():
                print(f"Open {url}/tenants/{name}/ (member {tenant.member_id})", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()

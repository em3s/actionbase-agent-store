"""Run and restore a completed native ZeroClaw turn with the pinned launcher."""

from contextlib import ExitStack
import json
import os
from pathlib import Path
from shutil import which
from stat import S_ISREG
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from uuid import uuid4

from claw_adapters.demo_tool import demo_tool_server
from claw_adapters.stub_model import openai_stub
from claw_adapters.zeroclaw_calendar import CalendarProposal, CalendarRead, ScopedTools
from claw_adapters.zeroclaw_keyed_memory import KeyedMemoryRead, TOOLS as KEYED_MEMORY_TOOLS, result_text
from nanobot_checkpoint import (
    CheckpointError, MAX_CHAIN_SECONDS, SessionCheckpointTransport, _encode, checkpoint_attachment,
)
from zeroclaw_snapshot import (
    CALENDAR_APPROVAL_FORMAT, CALENDAR_FORMAT, FORMAT, MEMORY_FORMAT, MEMORY_TOOL_NAME,
    MAX_HISTORY, MAX_STATE_BYTES, TOOL_NAME, _CALL_ID, unique_fields, validate_snapshot,
)


MAX_NATIVE_FILE_BYTES = 256 * 1024
MAX_PROGRESS_BYTES = 256 * 1024
NATIVE_TIMEOUT = 30


class ZeroClawCheckpointTransport(SessionCheckpointTransport):
    runtime = "zeroclaw"
    format = FORMAT
    state_bytes = MAX_STATE_BYTES

    keyed_memory = False
    calendar = False
    calendar_proposal = False

    def read_accepted_state(self, turn, event_id, deadline):
        formats = []
        if self.calendar_proposal:
            formats.append(CALENDAR_APPROVAL_FORMAT)
        if self.calendar or self.calendar_proposal:
            formats.append(CALENDAR_FORMAT)
        if self.keyed_memory or self.calendar or self.calendar_proposal:
            formats.append(MEMORY_FORMAT)
        for format_name in (*formats, FORMAT):
            try:
                options = {"format_name": format_name} if format_name != FORMAT else {}
                state = self._read_state(turn, event_id, deadline, **options)
            except CheckpointError as error:
                if format_name == FORMAT or error.status != 409 or error.reason not in ("absent", "unsupported"):
                    raise
                continue
            if not isinstance(state, dict) or state.get("format") != format_name:
                raise CheckpointError(409, "stale", "The native checkpoint format does not match.")
            return state

    def load_snapshot(self, through_turn):
        if type(through_turn) is not int or not 0 <= through_turn <= self.max_turns:
            raise CheckpointError(409, "unsupported", "This native ZeroClaw history is outside the supported window.")
        if through_turn == 0:
            return None
        deadline = monotonic() + MAX_CHAIN_SECONDS
        history = self._public_window(through_turn, 1, deadline)
        if not isinstance(history, list) or len(history) != 1:
            raise CheckpointError(409, "stale", "The accepted ZeroClaw turn is unavailable for native restore.")
        event_id = self._display_event(history[0], through_turn)
        state = self.read_accepted_state(through_turn, event_id, deadline)
        checkpoint_attachment(self.runtime, state)
        return state


def _completed(path, prior, message, *, format_name=FORMAT, approval_result=False):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), "rb") as snapshot:
        if not S_ISREG(os.fstat(snapshot.fileno()).st_mode):
            raise ValueError("Invalid ZeroClaw native session file.")
        data = snapshot.read(MAX_NATIVE_FILE_BYTES + 1)
    if len(data) > MAX_NATIVE_FILE_BYTES:
        raise ValueError("ZeroClaw native file exceeds its size limit.")
    state = json.loads(data.decode("utf-8"), object_pairs_hook=unique_fields)
    if (not isinstance(state, dict) or state.keys() != {"version", "history", "history_has_trim_breadcrumb"}
            or not isinstance(state["history"], list) or not state["history"]
            or not isinstance(state["history"][0], dict) or state["history"][0].get("role") != "system"):
        raise ValueError("Invalid ZeroClaw native session file.")
    state = state | {"format": format_name, "history": state["history"][1:]}
    frames = validate_snapshot(state)
    previous = prior["history"] if prior is not None else []
    if state["history"][:len(previous)] != previous:
        raise ValueError("ZeroClaw rewrote a prior native session frame.")
    current = frames[len(previous):]
    if (not current or [row["content"] for row in current if row["role"] == "user"] != [message]
            or current[0] != {"role": "user", "content": message} or current[-1]["role"] != "assistant"):
        raise ValueError("ZeroClaw did not complete the requested turn.")
    if approval_result and len(current) != 2:
        raise ValueError("A calendar approval result requires a text-only native turn.")
    return current[-1]["content"], state


class _NativeProgress:
    def __init__(self, callback, protected):
        self.callback = callback
        self.protected = tuple(dict.fromkeys(value for value in protected if value))
        self.records = b""
        self.text_tail = ""
        self.calls = set()
        self.pending = set()

    def read(self, data):
        self.records += data
        lines = self.records.split(b"\n")
        self.records = lines.pop()
        for line in lines:
            self.emit(json.loads(line.decode("utf-8"), object_pairs_hook=unique_fields))

    def emit(self, event):
        if not isinstance(event, dict):
            raise ValueError("Invalid ZeroClaw progress event.")
        kind = event.get("type")
        if kind == "text.delta":
            self.text(event)
            return
        name, identity = event.get("name"), event.get("id")
        if name != TOOL_NAME or not isinstance(identity, str) or _CALL_ID.fullmatch(identity) is None:
            raise ValueError("Invalid ZeroClaw progress tool.")
        if any(value in identity for value in self.protected):
            raise ValueError("Invalid ZeroClaw progress tool.")
        if kind == "tool.started" and event.keys() == {"type", "name", "id"} and identity not in self.calls:
            self.calls.add(identity)
            self.pending.add(identity)
        elif (kind == "tool.finished" and event.keys() == {"type", "name", "id", "success"}
              and type(event["success"]) is bool and identity in self.pending):
            self.pending.remove(identity)
        else:
            raise ValueError("Invalid ZeroClaw progress tool sequence.")
        self.callback(event)

    def text(self, event):
        text = event.get("text")
        if event.keys() != {"type", "text"} or not isinstance(text, str) or not text:
            raise ValueError("Invalid ZeroClaw progress text.")
        text.encode("utf-8")
        visible = self.text_tail + text
        hold = 0
        for value in self.protected:
            if value in visible:
                raise ValueError("Invalid ZeroClaw progress text.")
            for count in range(min(len(value) - 1, len(visible)), hold, -1):
                if visible.endswith(value[:count]):
                    hold = count
                    break
        self.text_tail = visible[-hold:] if hold else ""
        if len(visible) > hold:
            self.callback({"type": "text.delta", "text": visible[:-hold] if hold else visible})


def _run_with_progress(argv, *, cwd, env, path, progress, protected):
    events = _NativeProgress(progress, protected)
    deadline = monotonic() + NATIVE_TIMEOUT
    with ExitStack() as resources:
        child = subprocess.Popen(
            argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            cwd=cwd, env={**env, "ZEROCLAW_NATIVE_PROGRESS": "1"},
        )
        stream, consumed = None, 0
        try:
            while True:
                if monotonic() >= deadline:
                    raise subprocess.TimeoutExpired(argv, NATIVE_TIMEOUT)
                status = child.poll()
                if stream is None:
                    try:
                        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                    except FileNotFoundError:
                        pass
                    else:
                        resources.callback(os.close, descriptor)
                        if not S_ISREG(os.fstat(descriptor).st_mode):
                            raise ValueError("Invalid ZeroClaw progress file.")
                        stream = descriptor
                if stream is not None:
                    data = os.read(stream, min(65536, MAX_PROGRESS_BYTES - consumed + 1))
                    if data:
                        consumed += len(data)
                        if consumed > MAX_PROGRESS_BYTES:
                            raise ValueError("ZeroClaw progress exceeds its size limit.")
                        events.read(data)
                        continue
                if status is not None:
                    if status:
                        raise subprocess.CalledProcessError(status, argv)
                    if stream is None or events.records or events.pending:
                        raise ValueError("Invalid ZeroClaw progress file.")
                    return
                sleep(0.02)
        finally:
            if child.poll() is None:
                child.kill()
            child.wait()


def run_snapshot_turn(message, turns, executable, *, prior=None, provider=None, trace=None, workspace=None,
                      progress=None, recall_memory=None, read_calendar=None, propose_calendar=None, approval_result=False):
    """Run a completed turn, optionally observing provisional native progress."""
    if not isinstance(message, str) or not message.strip():
        raise ValueError("ZeroClaw requires a nonempty user message.")
    if progress is not None and not callable(progress):
        raise ValueError("ZeroClaw progress requires a callback.")
    if recall_memory is not None and not callable(recall_memory):
        raise ValueError("ZeroClaw keyed memory requires a scoped read callback.")
    if read_calendar is not None and not callable(read_calendar):
        raise ValueError("ZeroClaw calendar requires a scoped read callback.")
    if propose_calendar is not None and not callable(propose_calendar):
        raise ValueError("ZeroClaw calendar approval requires a scoped proposal callback.")
    if approval_result and (provider is None or prior is None or prior.get("format") != CALENDAR_APPROVAL_FORMAT
                            or any(callback is not None for callback in (recall_memory, read_calendar, propose_calendar))):
        raise ValueError("Approval results require prior native approval history and tool-free live execution.")
    if prior is not None:
        validate_snapshot(prior)
        if prior["format"] == CALENDAR_APPROVAL_FORMAT and propose_calendar is None and not approval_result:
            raise ValueError("A calendar approval checkpoint requires its scoped proposal profile.")
        if prior["format"] == CALENDAR_FORMAT and read_calendar is None and propose_calendar is None:
            raise ValueError("A calendar checkpoint requires its scoped read profile.")
        if prior["format"] == MEMORY_FORMAT and recall_memory is None and read_calendar is None and propose_calendar is None:
            raise ValueError("A keyed-memory checkpoint requires its scoped read profile.")
    command = which(executable)
    if command is None:
        raise RuntimeError("ZeroClaw checkpoint launcher not found.")
    with TemporaryDirectory(prefix="agent-store-native-zeroclaw-", dir=workspace.root if workspace else None) as directory:
        root = Path(directory)
        config, home, scratch, temporary = (root / name for name in ("config", "home", "workspace", "tmp"))
        for child in (config, home, scratch, temporary):
            child.mkdir()
        path = root / "session.json"
        if prior is not None:
            path.write_bytes(_encode({key: value for key, value in prior.items() if key != "format"}))
        env = {
            "PATH": os.defpath,
            "HOME": str(home),
            "TMPDIR": str(temporary),
            "XDG_CONFIG_HOME": str(home / ".config"),
            "XDG_DATA_HOME": str(home / ".local" / "share"),
            "XDG_CACHE_HOME": str(home / ".cache"),
        }
        live_options = {"native_live_progress": True} if progress is not None else {}
        protected = (str(root), str(root.resolve()), provider.api_key if provider is not None else "")
        groups = {}
        if recall_memory is not None:
            memory = KeyedMemoryRead(recall_memory, protected=protected)
            groups["agent_store"] = [(KEYED_MEMORY_TOOLS[0], memory)]
        calendar_tools = [
            cls(callback, protected=protected)
            for cls, callback in ((CalendarRead, read_calendar), (CalendarProposal, propose_calendar))
            if callback is not None
        ]
        if calendar_tools:
            groups["app"] = [(tool.mcp_tools[0], tool) for tool in calendar_tools]
        if propose_calendar is not None or approval_result:
            format_name = CALENDAR_APPROVAL_FORMAT
        elif read_calendar is not None:
            format_name = CALENDAR_FORMAT
        elif recall_memory is not None:
            format_name = MEMORY_FORMAT
        else:
            format_name = FORMAT
        configured_tools = [tool for group in groups.values() for _, tool in group]
        bridge = ScopedTools(configured_tools) if configured_tools else None
        try:
            with ExitStack() as stack:
                model_url = stack.enter_context(openai_stub(
                    message, turns, provider=provider, trace=trace, workspace=workspace, tools_enabled=not approval_result,
                    native_zeroclaw=True, native_snapshot=prior, **live_options,
                    tool_bridge=bridge, native_approval_result=approval_result,
                ))
                tools, servers, app_config = [], [], ""
                if not approval_result:
                    tool_url = stack.enter_context(demo_tool_server(turns, trace, native_name=TOOL_NAME))
                    tools.append(TOOL_NAME)
                    servers.append("demo")
                    app_config = f'''
[[mcp.servers]]
name = "demo"
transport = "http"
url = "{tool_url}"
'''
                for namespace, group in groups.items():
                    by_name = {spec["name"]: tool for spec, tool in group}

                    def dispatch(name, arguments, *, handlers=by_name):
                        if name not in handlers:
                            raise ValueError("The tool is outside the configured namespace.")
                        return handlers[name].dispatch(name, arguments)

                    url = stack.enter_context(demo_tool_server(
                        [], workspace_tools=[spec for spec, _ in group], workspace_dispatch=dispatch,
                        include_stats=False, workspace_result_text=result_text,
                    ))
                    tools.extend(name for _, tool in group for name in tool.native_names)
                    servers.append(namespace)
                    app_config += f'''
[[mcp.servers]]
name = "{namespace}"
transport = "http"
url = "{url}"
'''
                bundle_config = f"[mcp_bundles.demo]\nservers = {json.dumps(servers)}\n" if servers else ""
                bundle_names = ["demo"] if servers else []
                (config / "config.toml").write_text(f'''schema_version = 4

[channels]
session_persistence = false
session_backend = "jsonl"

[providers.models.custom.demo]
uri = "{model_url}"
model = "demo-model"
api_key = "fixture-only"
native_tools = true

[runtime_profiles.demo]
agentic = true
max_tool_iterations = 3
# Each completed turn occupies at least two checkpoint frames.
keep_tool_context_turns = {MAX_HISTORY // 2}

[risk_profiles.demo]
deny_all_tools = {json.dumps(approval_result)}
allowed_tools = {json.dumps(tools)}
auto_approve = {json.dumps(tools)}

{app_config}{bundle_config}

[agents.demo]
model_provider = "custom.demo"
runtime_profile = "demo"
risk_profile = "demo"
mcp_bundles = {json.dumps(bundle_names)}

[agents.demo.memory]
backend = "none"
''', encoding="utf-8")
                argv = [str(Path(command).resolve()), "--config-dir", str(config), "agent", "--agent", "demo",
                        "--session-state-file", str(path), "--message=" + message]
                if progress is None:
                    subprocess.run(
                        argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                        cwd=scratch, env=env, timeout=NATIVE_TIMEOUT, check=True,
                    )
                else:
                    _run_with_progress(
                        argv, cwd=scratch, env=env, path=path.with_suffix(".events.jsonl"),
                        progress=progress, protected=protected,
                    )
                reply, state = _completed(path, prior, message, format_name=format_name, approval_result=approval_result)
                exported = _encode(state)
                if str(root).encode() in exported or (
                        provider is not None and provider.api_key and provider.api_key.encode() in exported):
                    raise ValueError("ZeroClaw returned host metadata in its native session.")
        except (OSError, subprocess.SubprocessError, UnicodeError, ValueError, RecursionError, OverflowError):
            raise RuntimeError("The native ZeroClaw turn did not return a valid completed session.") from None
    payload = {"messages": [{"role": "user", "content": message}, {"role": "assistant", "content": reply}]}
    return f"zeroclaw:{uuid4()}", payload, None, state

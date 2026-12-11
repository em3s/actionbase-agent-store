"""Resident OpenClaw documents over the Actionbase workspace snapshot."""

import json
from pathlib import Path
import shutil
import subprocess
from threading import Lock


PATHS = {"MEMORY.md", "USER.md"}
FILE_TOOL_MODULE = "tools-Cq-39ugy.mjs"  # OpenClaw 2026.12.7 distribution
NATIVE_NAMES = {name: f"demo__{name}" for name in ("memory_get", "write", "edit")}
PATH = {"type": "string", "enum": sorted(PATHS)}
STRING = {"type": "string"}
POSITIVE_INT = {"type": "integer", "minimum": 1}
EDITS = {"type": "array", "minItems": 1, "items": {
    "type": "object", "additionalProperties": False, "required": ["oldText", "newText"],
    "properties": {"oldText": STRING, "newText": STRING},
}}


def specification(name, description, required, **properties):
    return {"name": name, "description": description, "parameters": {
        "type": "object", "additionalProperties": False, "required": ["path", *required],
        "properties": {"path": PATH, **properties},
    }}


SPECS = (
    specification("memory_get", "Read a bounded line excerpt from a resident memory document.", (),
                  **{"from": POSITIVE_INT, "lines": POSITIVE_INT, "corpus": {"type": "string", "enum": ["memory"]}}),
    specification("write", "Write or overwrite a resident memory document.", ("content",), content=STRING),
    specification("edit", "Apply exact, non-overlapping replacements against the original resident document.",
                  ("edits",), edits=EDITS),
)
TOOLS = tuple({"name": item["name"], "description": item["description"], "inputSchema": item["parameters"]}
              for item in SPECS)
SCHEMAS = {item["name"]: item["parameters"] for item in SPECS}


def _pinned_tools(executable):
    command = shutil.which(executable)
    if command is None:
        raise RuntimeError("OpenClaw executable not found.")
    command = Path(command).resolve()
    nested = command.parent / "runtime" / "node_modules" / "openclaw" / "dist"
    candidates = (nested, command.parent / "dist", command.parent / "node_modules" / "openclaw" / "dist")
    for directory in candidates:
        package = directory.parent / "package.json"
        tools = directory / FILE_TOOL_MODULE
        if tools.is_file() and json.loads(package.read_text(encoding="utf-8")).get("version") == "2026.12.7":
            if directory == nested:
                node = Path((command.parent / "node-path").read_text(encoding="utf-8").strip())
                if not node.is_absolute() or shutil.which(str(node)) is None:
                    raise RuntimeError("OpenClaw resident memory requires the native runner's Node.js executable.")
                return tools, str(node)
            node = shutil.which("node")
            if node is None:
                raise RuntimeError("OpenClaw resident memory requires Node.js.")
            return tools, node
    raise RuntimeError("OpenClaw resident memory requires the full pinned 2026.12.7 package.")


class ResidentCommitUnconfirmed(RuntimeError):
    """No definite acknowledgment was available for the admitted replacement."""


def commit_resident_memory(memory, workspace, provider, trace, read_workspace, replace_workspace):
    if not memory.changed:
        return None
    if any(provider.api_key in memory.documents[path] for path in memory.changed):
        raise RuntimeError("OpenClaw could not save the resident document.")
    initial = {"revision": workspace.revision, "files": dict(workspace.files)}
    if read_workspace() != initial:
        raise RuntimeError("The Actionbase workspace changed during the OpenClaw turn.")
    updated = replace_workspace({"revision": workspace.revision, "files": memory.documents})
    revision = workspace.revision + 1
    if updated != {"revision": revision, "files": memory.documents}:
        raise ResidentCommitUnconfirmed("Storage did not confirm the OpenClaw workspace update.")
    receipt = {"revision": revision, "files": sorted(memory.changed)}
    if trace is not None:
        trace("Runtime", "Commit Actionbase workspace", receipt)
    return receipt


def _excerpt(path, content, arguments):
    if content is None:
        return {"success": False, "status": "not_found", "path": path, "text": ""}
    lines = content.split("\n")
    if lines[-1] == "":
        lines.pop()
    first = arguments.get("from", 1)
    selected = lines[first - 1:first - 1 + arguments.get("lines", 120)]
    excerpt = []
    used = 0
    for line in selected:
        size = len(line.encode("utf-16-le")) // 2 + bool(excerpt)
        if excerpt and used + size > 12000:
            break
        excerpt.append(line)
        used += size
    hard_cut = used > 12000
    text = "\n".join(excerpt)
    result = {"success": True, "status": "ok", "path": path, "from": first, "lines": len(excerpt)}
    if hard_cut:
        result["truncated"] = True
        text = text.encode("utf-16-le")[:24000].decode("utf-16-le", errors="ignore")
        text += "\n\n[More content available. The excerpt reached the character limit.]"
    elif len(excerpt) < len(selected) or first - 1 + len(excerpt) < len(lines):
        following = first + len(excerpt)
        result.update(truncated=True, nextFrom=following)
        text += f"\n\n[More content available. Use from={following} to continue.]"
    return result | {"text": text}


class ResidentMemory:
    native_names = NATIVE_NAMES
    specs = SPECS
    prompt = (
        "OpenClaw resident memory uses MEMORY.md for durable notes and USER.md for user preferences. "
        "Use memory_get for an exact excerpt, edit for targeted corrections, and write to create or replace "
        "either document. Only these two documents are supported."
    )

    def __init__(self, files, executable, trace=None):
        self.documents = dict(files)
        self.changed = set()
        self.trace = trace
        self.module, self.node = _pinned_tools(executable)
        self.environment = None
        self._lock = Lock()
        self._approved = self._result = None
        self._confirmed = False

    def authorize(self, call_id, name, arguments):
        schema = SCHEMAS.get(name)
        if (schema is None or not isinstance(arguments, dict)
                or not set(schema["required"]) <= arguments.keys() <= schema["properties"].keys()
                or not isinstance(arguments["path"], str) or arguments["path"] not in PATHS):
            raise ValueError("OpenClaw only supports resident memory documents.")
        if name == "memory_get":
            if (arguments.get("corpus", "memory") != "memory"
                    or any(type(arguments.get(key, 1)) is not int or arguments.get(key, 1) < 1 for key in ("from", "lines"))):
                raise ValueError("Invalid OpenClaw resident excerpt.")
        elif name == "write":
            if not isinstance(arguments["content"], str) or len(arguments["content"].encode()) > 65536:
                raise ValueError("Invalid OpenClaw resident document.")
        elif (not isinstance(arguments["edits"], list) or not arguments["edits"]
              or any(not isinstance(edit, dict) or set(edit) != {"oldText", "newText"}
                     or not isinstance(edit["oldText"], str) or not edit["oldText"]
                     or not isinstance(edit["newText"], str) for edit in arguments["edits"])):
            raise ValueError("Invalid OpenClaw resident edits.")
        with self._lock:
            if self._approved is not None:
                raise ValueError("The OpenClaw turn already authorized a memory tool.")
            self._approved = call_id, name, dict(arguments)

    def dispatch(self, name, arguments):
        with self._lock:
            if self._approved is None or self._approved[1:] != (name, arguments):
                raise ValueError("The OpenClaw memory request was not authorized.")
            if self._result is not None:
                return self._result
            path = arguments["path"]
            original = self.documents.get(path)
            if name == "memory_get":
                self._result = _excerpt(path, original, arguments)
            else:
                try:
                    result = subprocess.run(
                        [self.node, str(Path(__file__).with_name("openclaw_file_tools.mjs")), str(self.module)],
                        input=json.dumps({"name": name, "args": arguments, "original": original}),
                        env=self.environment, cwd=self.environment["HOME"], text=True, capture_output=True,
                        check=True, timeout=8,
                    )
                    native = json.loads(result.stdout)
                    text, success, content = native["text"], native["success"], native["content"]
                    if (not isinstance(text, str) or type(success) is not bool
                            or (success and not isinstance(content, str))):
                        raise ValueError("Invalid stock tool response")
                except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
                    raise ValueError("The OpenClaw resident operation failed.") from error
                if success and content != original:
                    self.documents[path] = content
                    self.changed.add(path)
                self._result = {"success": success, "text": text}
            return self._result

    def accept(self, call_id, text):
        result = json.loads(text)
        if isinstance(result, dict) and isinstance(result.get("content"), list):
            result = result["content"]
        if isinstance(result, list) and len(result) == 1:
            item = result[0]
            if not isinstance(item, dict) or item.get("type") != "text" or not isinstance(item.get("text"), str):
                raise ValueError("Invalid OpenClaw resident result.")
            result = json.loads(item["text"])
        with self._lock:
            if self._approved is None or self._approved[0] != call_id or self._result != result:
                raise ValueError("The OpenClaw resident result was not confirmed.")
            if not self._confirmed and self.trace is not None:
                _, name, arguments = self._approved
                detail = {"name": name, "nativeName": NATIVE_NAMES[name], "callId": call_id, "path": arguments["path"]}
                self.trace("Tool", "tool.call", detail)
                self.trace("Tool", "tool.result", {**detail, "status": "success" if result["success"] else "error"})
            self._confirmed = True
            return result

    def verify_completion(self, messages):
        aliases = NATIVE_NAMES.values()
        calls = [block for message in messages if message["role"] == "assistant"
                 for block in message["content"] if block["type"] == "toolCall" and block["name"] in aliases]
        results = [message for message in messages if message["role"] == "toolResult"
                   and message["toolName"] in aliases]
        if self._approved is None and not calls and not results:
            return
        if self._approved is None or not self._confirmed or len(calls) != 1 or len(results) != 1:
            raise ValueError("OpenClaw did not persist the confirmed resident operation.")
        identity, name, arguments = self._approved
        alias = NATIVE_NAMES[name]
        call, result = calls[0], results[0]
        if ((call["id"], call["name"], call["arguments"]) != (identity, alias, arguments)
                or (result["toolCallId"], result["toolName"]) != (identity, alias)
                or result["isError"] is not False):
            raise ValueError("OpenClaw resident checkpoint does not match its confirmed operation.")
        self.accept(identity, "\n".join(block["text"] for block in result["content"]))

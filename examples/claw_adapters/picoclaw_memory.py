"""PicoClaw's resident text files, backed by a turn's Actionbase workspace snapshot."""

import json
from pathlib import PurePosixPath
from threading import Lock
from typing import Mapping

PATHS = {"memory/MEMORY.md": "MEMORY.md", "USER.md": "USER.md"}
MAX_FILE_BYTES = 64 * 1024
NATIVE_NAMES = {
    "read_file": "mcp_demo_read_file",
    "write_file": "mcp_demo_write_file",
    "append_file": "mcp_demo_append_file",
    "edit_file": "mcp_demo_edit_file",
}

PATH = {"type": "string", "enum": list(PATHS)}
CONTENT = {"type": "string"}
SCHEMAS = {
    "read_file": {
        "description": "Read a PicoClaw resident workspace file by UTF-8 byte range.",
        "inputSchema": {"properties": {
            "path": PATH, "offset": {"type": "integer", "minimum": 0},
            "length": {"type": "integer", "minimum": 1},
        }, "required": ["path"]},
    },
    "write_file": {
        "description": "Create a PicoClaw resident workspace file, or replace it with overwrite=true.",
        "inputSchema": {"properties": {
            "path": PATH, "content": CONTENT, "overwrite": {"type": "boolean"},
        }, "required": ["path", "content"]},
    },
    "edit_file": {
        "description": "Replace an exact, unique string in a PicoClaw resident workspace file.",
        "inputSchema": {"properties": {
            "path": PATH, "old_text": CONTENT, "new_text": CONTENT,
        }, "required": ["path", "old_text", "new_text"]},
    },
    "append_file": {
        "description": "Append text to a PicoClaw resident workspace file, creating it if needed.",
        "inputSchema": {"properties": {
            "path": PATH, "content": CONTENT,
        }, "required": ["path", "content"]},
    },
}

TOOLS = [{
    "name": name,
    "description": schema["description"],
    "inputSchema": {"type": "object", "additionalProperties": False, **schema["inputSchema"]},
} for name, schema in SCHEMAS.items()]


class ResidentMemory:
    native_names = NATIVE_NAMES
    specs = tuple({
        "name": tool["name"], "description": tool["description"], "parameters": tool["inputSchema"],
    } for tool in TOOLS)

    def __init__(self, documents: Mapping[str, str], trace=None):
        self.documents = dict(documents)
        self.trace = trace
        self.changed = set()
        self._lock = Lock()
        self._approved = None
        self._result = None
        self._confirmed = False

    def authorize(self, call_id, name, arguments):
        self.validate(name, arguments)
        with self._lock:
            if self._approved is not None:
                raise ValueError("The turn already authorized a PicoClaw memory call.")
            self._approved = call_id, name, dict(arguments)

    def dispatch(self, name, arguments):
        with self._lock:
            if self._approved is None or self._approved[1:] != (name, arguments):
                raise ValueError("The PicoClaw memory call was not authorized.")
            if self._result is None:
                self._result = self.call(name, arguments)
            return self._result

    def accept(self, call_id, text):
        result = json.loads(text)
        if isinstance(result, dict) and "content" in result:
            result = result["content"]
        if isinstance(result, list) and len(result) == 1:
            item = result[0]
            if isinstance(item, dict) and item.get("type") == "text" and isinstance(item.get("text"), str):
                result = json.loads(item["text"])
        with self._lock:
            if self._approved is None or self._approved[0] != call_id or self._result != result:
                raise ValueError("The PicoClaw memory result was not confirmed.")
            if not isinstance(result, dict):
                raise ValueError("The PicoClaw memory result is malformed.")
            if not self._confirmed and self.trace is not None:
                _, name, arguments = self._approved
                detail = {"name": name, "nativeName": self.native_names[name], "callId": call_id,
                          "path": arguments["path"]}
                self.trace("Tool", "tool.call", detail)
                self.trace("Tool", "tool.result", {
                    **detail, "status": "success" if result["success"] else "error",
                })
            self._confirmed = True
            return result

    def require_completed(self):
        with self._lock:
            if self._approved is not None and not self._confirmed:
                raise RuntimeError("PicoClaw did not complete its resident memory operation.")

    @property

    def prompt(self):
        sections = [
            "PicoClaw resident workspace. Use read_file, write_file, and append_file tools "
            "when a fact must be read or remembered, and edit_file for exact corrections. Use memory/MEMORY.md for durable notes "
            "and USER.md for personal preferences. Preserve existing content unless asked to replace it.",
        ]
        if long_term := self.documents.get("MEMORY.md"):
            sections.append("## Long-term Memory\n\n" + long_term)
        if user := self.documents.get("USER.md"):
            sections.append("## USER.md\n\n" + user)
        return "\n\n".join(sections)

    @staticmethod
    def validate(name, arguments):
        schema = SCHEMAS.get(name)
        if schema is None or not isinstance(arguments, dict):
            raise ValueError("Invalid PicoClaw memory tool request.")
        properties = schema["inputSchema"]["properties"]
        if arguments.keys() - properties.keys() or not set(schema["inputSchema"]["required"]) <= arguments.keys():
            raise ValueError("Invalid PicoClaw memory tool arguments.")
        for key, value in arguments.items():
            expected = {"string": str, "boolean": bool, "integer": int}[properties[key]["type"]]
            if type(value) is not expected or ("minimum" in properties[key] and value < properties[key]["minimum"]):
                raise ValueError("Invalid PicoClaw memory tool arguments.")
        if arguments["path"] not in PATHS:
            raise ValueError("Only PicoClaw resident workspace documents can be accessed.")

    def call(self, name, arguments):
        self.validate(name, arguments)
        path = arguments["path"]
        document = PATHS[path]
        if name == "read_file":
            if document not in self.documents:
                return {"success": False, "text": f"File not found: {path}"}
            raw = self.documents[document].encode()
            start = arguments.get("offset", 0)
            end = min(start + min(arguments.get("length", MAX_FILE_BYTES), MAX_FILE_BYTES), len(raw))
            if start >= len(raw):
                return {"success": True, "text": "[END OF FILE - no content at this offset]"}
            status = "[END OF FILE - no further content.]" if end == len(raw) else (
                f"[TRUNCATED - file has more content. Call read_file again with offset={end} to continue.]"
            )
            text = raw[start:end].decode(errors="replace")
            return {"success": True, "text": (
                f"[file: {PurePosixPath(path).name} | total: {len(raw)} bytes | read: bytes {start}-{end - 1}]"
                f"\n{status}\n\n{text}"
            )}
        if name == "write_file" and document in self.documents and not arguments.get("overwrite", False):
            return {"success": False, "text": f"file: {path} already exists. Set overwrite=true to replace."}
        original = self.documents.get(document, "")
        summary = {"append_file": "Appended to", "edit_file": "File edited:", "write_file": "File written:"}[name]
        if name == "edit_file":
            if document not in self.documents:
                return {"success": False, "text": f"File not found: {path}"}
            target = arguments["old_text"]
            count = original.count(target)
            if count == 0:
                return {"success": False, "text": "old_text not found in file. Make sure it matches exactly"}
            if count != 1:
                return {"success": False, "text": (
                    f"old_text appears {count} times. Please provide more context to make it unique"
                )}
            updated = original.replace(target, arguments["new_text"], 1)
            if updated == original:
                summary += f" {path}\n(no content change)"
                return {"success": True, "text": summary}
        else:
            updated = (original if name == "append_file" else "") + arguments["content"]
        if len(updated.encode()) > MAX_FILE_BYTES:
            raise ValueError("PicoClaw workspace files are limited to 64 KiB.")
        if self.documents.get(document) != updated:
            self.documents[document] = updated
            self.changed.add(document)
        return {"success": True, "text": f"{summary} {path}"}

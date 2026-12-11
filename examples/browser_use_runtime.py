# /// script
# requires-python = ">=3.11"
# dependencies = ["browser-use==1.0.12", "playwright==1.65.2"]
# ///
"""Run the private Browser Use synthetic catalog workflow in a fresh Chrome."""

import asyncio
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
from pathlib import Path
import re
from secrets import token_hex
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from time import monotonic


FORMAT = "browser-use-1.0.12-completed-v1"
MAX_PAYLOAD_BYTES = 8192
ITEM_PATTERN = re.compile(r"[0-9a-f]{16}")
STORAGE_KEY = "actionbase-demo-selected-item"
CATALOG_TEXT = "Catalog — Atlas field guide"
DETAILS_TEXT = "Details — Atlas field guide, edition 3"


class CheckpointError(ValueError):
    """The transport did not receive the expected bounded workflow state."""


def _encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def _read_json(stream):
    data = stream.read(MAX_PAYLOAD_BYTES + 1)
    if len(data) > MAX_PAYLOAD_BYTES:
        raise CheckpointError("Browser Use packet exceeds its size limit.")

    def object_pairs(pairs):
        out = dict(pairs)
        if len(out) != len(pairs):
            raise CheckpointError("Browser Use packet contains duplicate fields.")
        return out

    try:
        return json.loads(data.decode("utf-8"), object_pairs_hook=object_pairs)
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError):
        raise CheckpointError("Browser Use packet is invalid JSON.") from None


def validate_snapshot(checkpoint):
    """Validate one or both completed states without launching Chrome."""
    if (
        not isinstance(checkpoint, dict)
        or checkpoint.keys() != {"format", "task", "storage"}
        or checkpoint["format"] != FORMAT
        or not isinstance(checkpoint["task"], dict)
        or checkpoint["task"].keys() != {"stage", "selectedItem"}
        or checkpoint["task"]["stage"] not in ("catalog", "details")
        or not isinstance(checkpoint["storage"], dict)
        or checkpoint["storage"].keys() != {"selectedItem"}
    ):
        raise CheckpointError("Browser Use checkpoint format is invalid.")
    item = checkpoint["task"]["selectedItem"]
    if not isinstance(item, str) or not ITEM_PATTERN.fullmatch(item) or checkpoint["storage"]["selectedItem"] != item:
        raise CheckpointError("Browser Use checkpoint selection is invalid.")
    if len(_encode(checkpoint)) > MAX_PAYLOAD_BYTES:
        raise OverflowError("Browser Use checkpoint exceeds its size limit.")


def _selected_item(checkpoint):
    if checkpoint is None:
        return None
    validate_snapshot(checkpoint)
    if checkpoint["task"]["stage"] != "catalog":
        raise CheckpointError("Browser Use requires a catalog checkpoint.")
    return checkpoint["task"]["selectedItem"]


@contextmanager
def _fixture(stage, item, trace):
    path = "/catalog" if stage == "catalog" else "/items/" + item
    text = CATALOG_TEXT if stage == "catalog" else DETAILS_TEXT
    html = f'<!doctype html><meta charset="utf-8"><h1 data-item="{item}">{text}</h1>'.encode()

    class Fixture(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            if self.path != path:
                self.send_error(404)
                return
            trace("Fixture", "page.read", {"stage": stage, "status": 200})
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Security-Policy", "default-src 'none'")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)

    with ThreadingHTTPServer(("127.0.0.1", 0), Fixture) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": .05}, daemon=True)
        thread.start()
        try:
            origin = f"http://127.0.0.1:{server.server_port}"
            yield origin, origin + path
        finally:
            server.shutdown()
            thread.join()


def _agent_cell(stage):
    if stage == "catalog":
        read = (
            '(() => { const h = document.querySelector("h1");'
            f' localStorage.setItem("{STORAGE_KEY}", h.dataset.item);'
            ' return {item:h.dataset.item, text:h.textContent}; })()'
        )
        validate = ""
    else:
        read = (
            '(() => { const h = document.querySelector("h1");'
            f' return {{item:h.dataset.item, text:h.textContent, selected:localStorage.getItem("{STORAGE_KEY}")}}; }})()'
        )
        validate = (
            'prior = json.loads(Path("task.json").read_text())\n'
            'assert prior["stage"] == "catalog" and prior["selectedItem"] == page["selected"] == page["item"]\n'
        )
    return (
        'import json\nfrom pathlib import Path\n'
        f'page = cdp("Runtime.evaluate", expression={read!r}, returnByValue=True)["result"]["value"]\n'
        + validate
        + f'checkpoint("task.json", {{"stage":{stage!r}, "selectedItem":page["item"]}}, partial=True)\n'
        + 'result_text = page["text"]\nprint(result_text)'
    )


async def _browser_task(checkpoint, root):
    from browser_use import Agent, Browser
    from playwright.async_api import async_playwright
    from pydantic_ai.messages import ModelResponse, ToolCallPart, ToolReturnPart
    from pydantic_ai.models.function import FunctionModel

    restored_item = _selected_item(checkpoint)
    stage = "details" if restored_item is not None else "catalog"
    item = restored_item or token_hex(8)
    expected = DETAILS_TEXT if restored_item is not None else CATALOG_TEXT
    workspace = root / "workspace"
    profile = root / "chrome"
    workspace.mkdir()
    task_path = workspace / "task.json"
    if restored_item is not None:
        task_path.write_bytes(_encode(checkpoint["task"]))

    trace_events = []

    def trace(component, operation, detail):
        trace_events.append({"component": component, "operation": operation, "detail": detail})

    def model(messages, _info):
        python_result = next((
            part for message in reversed(messages) for part in message.parts
            if isinstance(part, ToolReturnPart) and part.tool_call_id == "read-page"
        ), None)
        if python_result is None:
            call = ToolCallPart("python", {"code": _agent_cell(stage)}, tool_call_id="read-page")
        else:
            call = ToolCallPart("finish_from_repl", {"expression": "result_text", "success": True},
                                tool_call_id="finish-task")
        return ModelResponse(parts=[call])

    with _fixture(stage, item, trace) as (origin, url):
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch_persistent_context(
                profile, channel="chrome", headless=True, chromium_sandbox=True, accept_downloads=False,
                args=["--remote-debugging-port=0",
                      "--host-resolver-rules=MAP * ~NOTFOUND,EXCLUDE localhost,EXCLUDE 127.0.0.1"],
                proxy={"server": "http://127.0.0.1:9", "bypass": "127.0.0.1,localhost"},
            )
            try:
                if restored_item is not None:
                    await browser.add_init_script(
                        f'if (location.origin === {json.dumps(origin)}) '
                        f'localStorage.setItem({json.dumps(STORAGE_KEY)}, {json.dumps(restored_item)});'
                    )
                page = browser.pages[0]
                await page.goto(url, wait_until="domcontentloaded", timeout=5000)
                port = int((profile / "DevToolsActivePort").read_text(encoding="ascii").splitlines()[0])
                agent = Agent(
                    "Read the current synthetic catalog page and complete its checkpoint.",
                    llm=FunctionModel(model),
                    browser=Browser(cdp_url=f"http://127.0.0.1:{port}", allowed_domains=["127.0.0.1"],
                                    keep_alive=True),
                    workspace=workspace, judge=False, use_vision=False, web_search=False, highlight_actions=False,
                )
                started = monotonic()
                async with agent:
                    run = await agent.run(max_steps=3, timeout=12)
                elapsed_ms = round((monotonic() - started) * 1000)
                storage = await browser.storage_state()
            finally:
                await browser.close()

    if not run.is_done() or run.is_successful() is not True or run.final_result() != expected:
        raise RuntimeError("Browser Use failed to read the synthetic page.")
    with task_path.open("rb") as task_file:
        task = _read_json(task_file)
    expected_task = {"stage": stage, "selectedItem": item}
    expected_storage = {"cookies": [], "origins": [{"origin": origin, "localStorage": [
        {"name": STORAGE_KEY, "value": item},
    ]}]}
    if task != expected_task or storage != expected_storage:
        raise RuntimeError("Browser Use produced an unexpected completed checkpoint.")

    observed = [
        part for message in run.messages for part in message.parts
        if isinstance(part, (ToolCallPart, ToolReturnPart))
        and part.tool_call_id in {"read-page", "finish-task"}
    ]
    for part in observed:
        operation = "tool.call" if isinstance(part, ToolCallPart) else "tool.result"
        detail = {"name": part.tool_name, "callId": part.tool_call_id}
        if operation == "tool.result":
            detail["status"] = "success"
        trace("Tool", operation, detail)
    if not any(event["operation"] == "tool.result" and event["detail"]["callId"] == "read-page"
               for event in trace_events):
        raise RuntimeError("Browser Use did not report an observed tool result.")
    trace("Browser Use", "checkpoint.complete", {"stage": stage, "restored": restored_item is not None,
                                                "durationMs": elapsed_ms})
    return {
        "result": {"stage": stage, "text": run.final_result()},
        "checkpoint": {"format": FORMAT, "task": task, "storage": {"selectedItem": item}},
        "trace": trace_events,
    }


def _private_environment(root):
    path = os.environ.get("PATH", os.defpath)
    os.environ.clear()
    os.environ.update({
        "PATH": path,
        "HOME": str(root),
        "TMPDIR": str(root),
        "XDG_CONFIG_HOME": str(root / "config"),
        "XDG_CACHE_HOME": str(root / "cache"),
        "XDG_DATA_HOME": str(root / "data"),
        "ANONYMIZED_TELEMETRY": "false",
        "BH_TELEMETRY": "0",
        "BH_RUNTIME_DIR": str(root / "bh"),
        "PYTHON_DOTENV_DISABLED": "1",
    })


def _run():
    request = _read_json(sys.stdin.buffer)
    if not isinstance(request, dict) or request.keys() != {"checkpoint"}:
        raise CheckpointError("Browser Use requires a checkpoint field.")
    checkpoint = request["checkpoint"]
    _selected_item(checkpoint)
    with TemporaryDirectory(prefix="ab-bu-", dir="/tmp" if Path("/tmp").is_dir() else None) as directory:
        root = Path(directory)
        _private_environment(root)
        result = asyncio.run(_browser_task(checkpoint, root))
    packet = _encode(result)
    if len(packet) + 1 > MAX_PAYLOAD_BYTES:
        raise RuntimeError("Browser Use result exceeds its size limit.")
    return packet


def main():
    output = os.dup(sys.stdout.fileno())
    error = os.dup(sys.stderr.fileno())
    try:
        with open(os.devnull, "wb") as quiet:
            os.dup2(quiet.fileno(), sys.stdout.fileno())
            os.dup2(quiet.fileno(), sys.stderr.fileno())
            logging.disable(logging.CRITICAL)
            try:
                packet = _run()
            except CheckpointError as exc:
                os.write(error, (str(exc) + "\n").encode())
                return 2
            except Exception:
                os.write(error, b"Browser Use synthetic task failed.\n")
                return 1
        with os.fdopen(os.dup(output), "wb") as stream:
            stream.write(packet + b"\n")
        return 0
    finally:
        os.close(output)
        os.close(error)


if __name__ == "__main__":
    raise SystemExit(main())

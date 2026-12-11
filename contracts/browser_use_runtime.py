#!/usr/bin/env python3
"""Verify completed Browser Use checkpoint transfer across fresh local processes."""

import argparse
import json
from pathlib import Path
import subprocess


RUNNER = Path(__file__).resolve().parents[1] / "examples/browser_use_runtime.py"
FORMAT = "browser-use-1.0.12-completed-v1"


def invoke(command, request):
    return subprocess.run(command, input=request, capture_output=True, timeout=30)


def complete(command, checkpoint):
    result = invoke(command, json.dumps({"checkpoint": checkpoint}).encode())
    assert result.returncode == 0, result.stderr
    assert not result.stderr and result.stdout.count(b"\n") == 1
    return json.loads(result.stdout)


def check_trace(events, stage, restored):
    assert [event["detail"]["stage"] for event in events if event["operation"] == "page.read"] == [stage]
    assert [(event["operation"], event["detail"]["name"]) for event in events if event["component"] == "Tool"] == [
        ("tool.call", "python"), ("tool.result", "python"),
        ("tool.call", "finish_from_repl"), ("tool.result", "finish_from_repl"),
    ]
    receipt = events[-1]
    assert receipt["component"] == "Browser Use" and receipt["operation"] == "checkpoint.complete"
    assert receipt["detail"]["stage"] == stage and receipt["detail"]["restored"] is restored
    assert receipt["detail"]["durationMs"] >= 0


def reject(command, payload):
    result = invoke(command, payload)
    assert result.returncode == 2 and not result.stdout
    assert b"private-checkpoint-probe" not in result.stderr


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python", help="Use a Python interpreter with the pinned runner dependencies installed.")
    options = parser.parse_args()
    command = [options.python, str(RUNNER)] if options.python else ["uv", "run", "--script", str(RUNNER)]

    first = complete(command, None)
    assert first["result"] == {"stage": "catalog", "text": "Catalog — Atlas field guide"}
    check_trace(first["trace"], "catalog", False)
    checkpoint = first["checkpoint"]
    assert checkpoint["format"] == FORMAT and checkpoint["task"]["stage"] == "catalog"
    item = checkpoint["task"]["selectedItem"]
    assert len(item) == 16 and checkpoint["storage"] == {"selectedItem": item}

    second = complete(command, json.loads(json.dumps(checkpoint)))
    assert second["result"] == {"stage": "details", "text": "Details — Atlas field guide, edition 3"}
    check_trace(second["trace"], "details", True)
    assert second["checkpoint"] == {**checkpoint, "task": {"stage": "details", "selectedItem": item}}

    reject(command, json.dumps({"checkpoint": {**checkpoint, "storage": {"selectedItem": "private-checkpoint-probe"}}}).encode())
    reject(command, json.dumps({"checkpoint": {**checkpoint, "format": "future"}}).encode())
    reject(command, json.dumps({"checkpoint": second["checkpoint"]}).encode())
    reject(command, b'{"checkpoint":null,"checkpoint":null}')
    reject(command, b'{"checkpoint":"' + b"x" * 8192 + b'"}')
    print("Browser Use completed catalog and details across fresh processes and rejected invalid checkpoints.")


if __name__ == "__main__":
    main()

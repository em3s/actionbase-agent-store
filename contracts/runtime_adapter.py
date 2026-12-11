#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["nanobot-ai==0.5.0"]
# ///
"""Exercise the runtime boundary and reject storage profiles with missing operations."""

from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
import zeroclaw_checkpoint
from nanobot_inflight import FORMAT as READ_FORMAT, WRITE_FORMAT
from runtime_adapter import RuntimeResult, RuntimeTurn, StorageProfile, bind_completed_adapter, require_storage


def operations(*names):
    def unexpected(*_args, **_kwargs):
        raise AssertionError("binding must not invoke a storage operation")

    return SimpleNamespace(**dict.fromkeys(names, unexpected))


def expect_missing(repository, profile, *, transport=None):
    try:
        require_storage(repository, {profile}, inflight_checkpoint=transport)
    except ValueError as error:
        assert profile.value in str(error), "the failure must identify the missing profile"
    else:
        raise AssertionError(f"storage accepted an unmet {profile.name} profile")


def check_profiles():
    serial = operations("head", "read_window", "append")
    require_storage(serial, {StorageProfile.CONVERSATION})
    expect_missing(serial, StorageProfile.WORKSPACE)
    expect_missing(serial, StorageProfile.KEYED_MEMORY)
    expect_missing(serial, StorageProfile.TURN_ADMISSION)
    expect_missing(serial, StorageProfile.ADMITTED_WORKSPACE)
    expect_missing(serial, StorageProfile.ADMITTED_MEMORY)
    expect_missing(serial, StorageProfile.NATIVE_SESSION)
    expect_missing(serial, StorageProfile.MIXED_NATIVE_SESSION)
    expect_missing(serial, StorageProfile.RECOVERABLE_READ)
    expect_missing(serial, StorageProfile.RECOVERABLE_WRITE)

    serial.checkpoints = operations("load_snapshot")
    serial.checkpoints.runtime = "zeroclaw"
    append = serial.append
    serial.append = lambda event: event
    expect_missing(serial, StorageProfile.CONVERSATION)
    expect_missing(serial, StorageProfile.NATIVE_SESSION)
    serial.append = append
    require_storage(serial, {StorageProfile.CONVERSATION, StorageProfile.NATIVE_SESSION})
    serial.checkpoints.runtime = "nanobot"
    expect_missing(serial, StorageProfile.NATIVE_SESSION)
    serial.checkpoints = operations("load_chain")
    serial.checkpoints.runtime = "zeroclaw"
    expect_missing(serial, StorageProfile.NATIVE_SESSION)
    serial.checkpoints.runtime = "nanobot"
    require_storage(serial, {StorageProfile.NATIVE_SESSION})
    # Snapshot support does not supply the atomic publication operation for
    # an admitted shared writer, even when the serial append exists.
    serial.admission = operations("claim", "start", "renew", "recover", "release")
    expect_missing(serial, StorageProfile.NATIVE_SESSION)
    expect_missing(serial, StorageProfile.TURN_ADMISSION)
    serial.admission.complete = operations("complete").complete
    require_storage(serial, {StorageProfile.NATIVE_SESSION, StorageProfile.TURN_ADMISSION})
    expect_missing(serial, StorageProfile.MIXED_NATIVE_SESSION)
    serial.mixed_checkpoints = operations("load_mixed")
    expect_missing(serial, StorageProfile.MIXED_NATIVE_SESSION)
    serial.checkpoints = None
    require_storage(serial, {StorageProfile.MIXED_NATIVE_SESSION})

    expect_missing(serial, StorageProfile.RECOVERABLE_READ, transport=operations("save"))
    expect_missing(serial, StorageProfile.RECOVERABLE_WRITE, transport=operations("read"))

    def save(_identity, _owner, _event, _message, _model, _format, _state, *, workspace_revision=None):
        raise AssertionError("profile binding should check the signature without writing")

    read_transport = operations("read")
    read_transport.format_name = READ_FORMAT
    read_transport.save = save
    write_transport = operations("read")
    write_transport.format_name = WRITE_FORMAT
    write_transport.save = save
    require_storage(serial, {StorageProfile.RECOVERABLE_READ}, inflight_checkpoint=read_transport)
    require_storage(serial, {StorageProfile.RECOVERABLE_WRITE}, inflight_checkpoint=write_transport)
    expect_missing(serial, StorageProfile.RECOVERABLE_WRITE, transport=read_transport)
    expect_missing(serial, StorageProfile.RECOVERABLE_READ, transport=write_transport)

    def save_without_revision(_identity, _owner, _event, _message, _model, _format, _state):
        raise AssertionError("binding must not call save")

    write_transport.save = save_without_revision
    expect_missing(serial, StorageProfile.RECOVERABLE_WRITE, transport=write_transport)


def check_same_adapter():
    observed = []

    def run_native(message, history, executable, *, prior, provider, trace, workspace):
        observed.append((message, history, executable, prior, provider, trace, workspace))
        return "synthetic-event", {"messages": [{"role": "assistant", "content": "Done."}]}, None, {"typed": prior}

    with patch.object(zeroclaw_checkpoint, "run_snapshot_turn", run_native):
        adapter = bind_completed_adapter("zeroclaw", "synthetic-native-launcher")
        first = operations("head", "read_window", "append")
        first.checkpoints = operations("load_snapshot")
        first.checkpoints.runtime = "zeroclaw"
        second = operations("head", "read_window", "append")
        second.checkpoints = operations("load_snapshot")
        second.checkpoints.runtime = "zeroclaw"
        second.admission = operations("complete")

        def trace(*_args):
            pass

        for member, repository in enumerate((first, second), start=1):
            require_storage(repository, adapter.requirements)
            history = [{"turn": 1, "payload": {"member": member}}]
            prior = {"member": member}
            provider = object()
            workspace = object()
            raw = f"  /status\nMember {member}.  \n"
            result = adapter.run(RuntimeTurn(raw, history, prior, provider, trace, workspace))
            assert isinstance(result, RuntimeResult)
            assert result.event_id == "synthetic-event"
            assert result.payload["messages"][0]["content"] == "Done."
            assert result.checkpoint == {"typed": prior}
            assert result.workspace_receipt is None
            assert observed[-1] == (raw, history, "synthetic-native-launcher", prior, provider, trace, workspace)
        assert len(observed) == 2

    with patch.object(zeroclaw_checkpoint, "run_snapshot_turn", return_value=("synthetic-event", {}, None, None)):
        adapter = bind_completed_adapter("zeroclaw", "synthetic-native-launcher")
        try:
            adapter.run(RuntimeTurn("fixture", [], None, None, trace, workspace))
        except ValueError as error:
            assert "completed native checkpoint" in str(error)
        else:
            raise AssertionError("native adapter accepted a response missing its private checkpoint")


if __name__ == "__main__":
    check_profiles()
    check_same_adapter()
    print("Runtime adapter boundary and storage-profile rejection passed.")

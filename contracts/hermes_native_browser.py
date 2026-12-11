#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Verify Hermes Agent tool continuation in actual fresh hosts and browsers."""

from openclaw_native_browser import NativeStatsBrowser, run_matrix


class HermesBrowser(NativeStatsBrowser):
    runtime_name = "hermes"
    checkpoint_format = "hermes-1.0.0-snapshot-v1"
    tool_name = "conversation_stats"
    runtime_label = "Hermes Agent"

    @staticmethod
    def native_results(state):
        for message in state["messages"]:
            if message["role"] == "tool":
                yield message["tool_call_id"], message["content"]


if __name__ == "__main__":
    run_matrix(HermesBrowser)

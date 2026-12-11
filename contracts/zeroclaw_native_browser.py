#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2", "psycopg[binary]==3.3.10"]
# ///
"""Verify ZeroClaw native statistics and literal input framing after a cold restart."""

import json
import re

from openclaw_native_browser import NativeStatsBrowser, run_matrix


class ZeroClawBrowser(NativeStatsBrowser):
    runtime_name = "zeroclaw"
    checkpoint_format = "zeroclaw-0.9.0-snapshot-v1"
    tool_name = "demo__conversation_stats"
    runtime_label = "ZeroClaw"
    native_call_id = None

    @staticmethod
    def initial_prompt(alias):
        return f"  /status\nUse the native stats tool for {alias}.\nPreserve this literal line: [synthetic input].  \n"

    @staticmethod
    def native_results(state):
        assert state["version"] == 2 and state["history_has_trim_breadcrumb"] is False
        history = state["history"]
        assert history[0]["role"] == "user"
        assert history[0]["content"] in {ZeroClawBrowser.initial_prompt(alias) for alias in ("alpha", "beta")}
        for row in history:
            if row["role"] == "tool":
                result = json.loads(row["content"])
                identity = result["tool_call_id"]
                assert re.fullmatch(r"call[0-9a-f]{32}", identity)
                yield identity, result["content"]


if __name__ == "__main__":
    run_matrix(ZeroClawBrowser)

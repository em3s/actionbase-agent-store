#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2"]
# ///
"""Check an agent runtime in the browser against external-worker Agent Store."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
from urllib.error import URLError
from urllib.request import urlopen
from unittest.mock import patch

from playwright.sync_api import Error as PlaywrightError, expect as browser_expect, sync_playwright

from external_worker import ExternalWorkerContract
from immutable_edge import expect
from kafka_relay import eventually

REPO = Path(__file__).resolve().parents[1]
FIRST = ("Green comet", "You said: Green comet")
SECOND = ("What did I say?", "You said: What did I say?\n\nPrevious message: Green comet")
THIRD = (
    "Can you recall my last question?",
    "You said: Can you recall my last question?\n\nPrevious message: What did I say?",
)
RUNTIME_LABELS = {
    "nanobot": "Nanobot",
    "openclaw": "OpenClaw",
    "zeroclaw": "ZeroClaw",
    "picoclaw": "PicoClaw",
    "hermes": "Hermes Agent",
    "nanoclaw": "NanoClaw",
}


class NanobotBrowserContract(ExternalWorkerContract):
    def __init__(self, server, kafka_bin, bootstrap, store_port, demo_port, browser_channel,
                 runtime, runtime_paths, logs, expire_cache=False):
        super().__init__(server, kafka_bin, bootstrap, store_port, logs)
        self.demo_port = demo_port
        self.demo_url = f"http://127.0.0.1:{demo_port}"
        self.member = int(self.run_id, 16) + 1
        self.browser_channel = browser_channel
        self.runtime = runtime
        self.runtime_paths = runtime_paths
        self.expire_cache = expire_cache
        if expire_cache:
            self.external["ACTIONBASE_AGENT_STORE_CONVERSATION_CACHE_TTL_SECONDS"] = "10"

    @contextmanager
    def demo(self, through_turn):
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", self.demo_port))
        path = self.logs / f"{self.runtime}-through-{through_turn}.log"
        runtime_args = [
            argument
            for name, executable in self.runtime_paths.items()
            for argument in ("--runtime", f"{name}={executable}")
        ]
        with path.open("wb") as log:
            process = subprocess.Popen(
                [
                    "uv", "run", "examples/nanobot_web.py", "--base-url", self.base_url,
                    "--port", str(self.demo_port), "--member-id", str(self.member),
                    "--through-turn", str(through_turn), *runtime_args,
                ],
                cwd=REPO, stdout=log, stderr=log, start_new_session=True,
            )
            try:
                def ready():
                    if process.poll() is not None:
                        raise AssertionError(f"web demo exited before startup; see {path}")
                    try:
                        with urlopen(self.demo_url, timeout=2) as response:
                            return response.status == 200
                    except (URLError, TimeoutError):
                        return False

                eventually("agent web demo readiness", ready)
                yield
            finally:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()

    def wait_offset(self, offset, worker):
        def committed():
            if worker.poll() is not None:
                raise AssertionError("external worker exited during browser test")
            return self.committed(self.initial_group) == offset

        eventually(f"Kafka next offset {offset}", committed)
        expect(self.end_offset(), offset, "worker does not re-publish chat turns")

    def transcript(self, page, messages):
        browser_expect(page.locator("#member")).to_have_text(f"Member {self.member}", timeout=45_000)
        if messages:
            browser_expect(page.locator(".message-body")).to_have_text(list(messages), timeout=45_000)
        else:
            browser_expect(page.locator(".message-body")).to_have_count(0)

    def trace(self, turn=None):
        scope = f"?turn={turn}" if turn is not None else ""
        with urlopen(f"{self.demo_url}/api/trace{scope}", timeout=2) as response:
            return json.load(response)

    def verify_trace(self, page, pairs, *, requests_from=1):
        expected = {
            ("Kafka", "publish.ack"), ("Kafka", "offset.commit"),
            ("Redis", "cache.append"), ("SlateDB", "persist"),
            ("Streaming worker", "apply.http"),
        }

        def observed():
            snapshot = self.trace()
            if [turn["turnNumber"] for turn in snapshot["turns"]] != list(range(1, len(pairs) + 1)):
                return False
            for turn, pair in zip(snapshot["turns"], pairs, strict=True):
                events = turn["events"]
                actors = {(event["component"], event["action"]) for event in events}
                if not expected <= actors:
                    return False
                if turn["turnNumber"] >= requests_from:
                    request = next((event for event in events
                                    if event["component"] == "Demo → Actionbase"
                                    and event["action"] == "POST turn completed"), None)
                    if request is None or pair[0] not in json.dumps(request):
                        return False
            return True

        eventually("each turn has its own pipeline trace and submitted payload", observed)
        current = page.get_by_role("tab", name=f"Turn {len(pairs)}", exact=True)
        browser_expect(current).to_have_attribute("aria-selected", "true")
        browser_expect(page.get_by_text("Client → Server", exact=True).first).to_be_visible()
        browser_expect(page.get_by_text("Server → Actionbase", exact=True).first).to_be_visible()
        browser_expect(page.get_by_text("publish.ack", exact=True).first).to_be_visible()
        scoped = self.trace(1)
        expect([turn["turnNumber"] for turn in scoped["turns"] if turn["events"]], [1],
               "the selected turn is the only turn with event details")

    def verify_demo_expiry(self, page, transcript):
        def has_source(redis_rows, slate_rows=None):
            snapshot = self.trace()
            events = snapshot["events"] + [event for turn in snapshot["turns"] for event in turn["events"]]
            return any(event["action"] == "merge"
                       and event["detail"].get("throughTurn") == 2
                       and event["detail"].get("servedFromRedis") == redis_rows
                       and (slate_rows is None or event["detail"].get("servedFromSlateDB") == slate_rows)
                       for event in events)

        eventually("the warm read uses Redis", lambda: has_source(2))
        eventually("the demo Redis stream expires",
                   lambda: self.cache("inspect", member=self.member)["ttl"] == -2, timeout=20)
        page.locator("#reload").click()
        self.transcript(page, transcript)
        browser_expect(page.get_by_role("tab", name="History", exact=True)).to_have_attribute("aria-selected", "true")
        eventually("the refreshed history comes from SlateDB", lambda: has_source(0, 2))

    def submit(self, page, pair, previous=()):
        page.locator("#runtime").select_option(self.runtime)
        page.locator("#provider").select_option("demo")
        page.locator("#message").fill(pair[0])
        page.locator("#message").press("Enter")
        self.transcript(page, (*previous, *pair))
        browser_expect(page.locator(".message-author").last).to_have_text(RUNTIME_LABELS[self.runtime])

    def run(self):
        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with self.worker(self.token, self.runtime, batch_size=16) as (worker, _):
            with sync_playwright() as playwright:
                browser = playwright.chromium.launch(channel=self.browser_channel)
                try:
                    page = browser.new_page()
                    page.set_default_timeout(45_000)
                    errors = []
                    page.on("pageerror", lambda error: errors.append(str(error)))

                    with self.process("browser-store-initial", self.initial_group, extra_env=self.external):
                        with self.demo(0):
                            page.goto(self.demo_url, wait_until="domcontentloaded")
                            self.transcript(page, ())
                            browser_expect(page.locator("#provider")).to_have_value("live")
                            self.submit(page, FIRST)
                            self.submit(page, SECOND, FIRST)
                            self.wait_offset(2, worker)
                            self.verify_trace(page, (FIRST, SECOND))

                            cache = self.cache("inspect", member=self.member)
                            expect([entry["id"] for entry in cache["entries"]], ["1-1", "2-1"],
                                   "the browser turns were cached before removal")
                            if self.expire_cache:
                                self.verify_demo_expiry(page, (*FIRST, *SECOND))
                            else:
                                expect(self.cache("clear", member=self.member), 1, "only this member's test stream removed")
                            expect(self.cache("inspect", member=self.member), {"ttl": -2, "entries": []},
                                   "Redis has no cached turns before restart")

                    with self.process("browser-store-restart", self.initial_group, extra_env=self.external):
                        with self.demo(2):
                            page.reload(wait_until="domcontentloaded")
                            self.transcript(page, (*FIRST, *SECOND))
                            expect(self.cache("inspect", member=self.member), {"ttl": -2, "entries": []},
                                   "browser rehydration did not use a warm Redis stream")
                            self.submit(page, THIRD, (*FIRST, *SECOND))
                            self.wait_offset(3, worker)
                            self.verify_trace(page, (FIRST, SECOND, THIRD), requests_from=3)
                            expect(errors, [], "browser runtime errors")
                finally:
                    browser.close()

        print(
            f"{RUNTIME_LABELS[self.runtime]} browser contract passed for {self.topic}: "
            "two turns after Redis removal and restart, "
            "then a third context-aware reply"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bin", required=True, type=Path, help="Kafka distribution bin directory")
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=18910)
    parser.add_argument("--demo-port", type=int, default=18911)
    parser.add_argument("--browser-channel", help="Optional installed Chromium channel, such as chrome")
    parser.add_argument("--runtime", action="append", default=[], metavar="NAME=EXECUTABLE",
                        help="Add a real runtime to the browser test. Repeat to test multiple runtimes.")
    parser.add_argument("--only", choices=tuple(RUNTIME_LABELS), help="Test only this configured runtime.")
    parser.add_argument("--expire-cache", action="store_true",
                        help="Use a ten-second cache TTL and verify live refresh after natural expiry.")
    parser.add_argument(
        "--server", type=Path,
        default=REPO / "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store",
    )
    args = parser.parse_args()
    if not 1 <= args.store_port <= 65535 or not 1 <= args.demo_port <= 65535 or args.store_port == args.demo_port:
        parser.error("choose two distinct ports between 1 and 65535")
    if not os.access(args.server, os.X_OK):
        parser.error(f"server launcher is not executable: {args.server}")
    for setting in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(setting):
            parser.error(f"set {setting} to the associated test service")
    runtime_paths = {}
    for item in args.runtime:
        name, separator, executable = item.partition("=")
        if not separator or name == "nanobot" or name not in RUNTIME_LABELS or name in runtime_paths:
            parser.error(f"invalid external runtime mapping: {item}")
        command = shutil.which(os.path.expanduser(executable))
        if command is None:
            parser.error(f"runtime launcher is not executable: {executable}")
        runtime_paths[name] = Path(command).absolute()
    if args.only and args.only != "nanobot" and args.only not in runtime_paths:
        parser.error(f"configure {args.only} with --runtime before selecting it")
    targets = [args.only] if args.only else ["nanobot", *runtime_paths]
    for target in targets:
        logs = Path(tempfile.mkdtemp(prefix=f"agent-store-{target}-browser-contract-"))
        contract = NanobotBrowserContract(
            args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap,
            args.store_port, args.demo_port, args.browser_channel, target, runtime_paths, logs, args.expire_cache,
        )
        try:
            with patch.dict(os.environ, {"ACTIONBASE_AGENT_STORE_TRACE_FILE": str(logs / "trace.jsonl")}):
                contract.run()
        except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError, PlaywrightError) as error:
            print(f"{RUNTIME_LABELS[target]} browser contract failed: {error}\n"
                  f"Topic: {contract.topic}\nLogs: {logs}", file=sys.stderr)
            return 1
        print(f"Logs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

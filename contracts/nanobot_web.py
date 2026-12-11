#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2"]
# ///
"""Check an agent runtime in the browser against external-worker Agent Store."""

import argparse
from contextlib import contextmanager, nullcontext
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
from threading import Thread
from urllib.error import URLError
from urllib.request import urlopen
from unittest.mock import patch

from playwright.sync_api import Error as PlaywrightError, expect as browser_expect, sync_playwright

from external_worker import ExternalWorkerContract
from immutable_edge import expect
from kafka_relay import eventually

REPO = Path(__file__).resolve().parents[1]
FIXTURE_PROVIDER_KEY = "actionbase-browser-contract-key"
PROVIDER_ENV = {"ACTIONBASE_DEMO_API_KEY", "ACTIONBASE_DEMO_API_BASE", "ACTIONBASE_DEMO_MODEL"}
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


@contextmanager
def fixture_openai():
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/v1/chat/completions" or self.headers.get("Authorization") != f"Bearer {FIXTURE_PROVIDER_KEY}":
                self.send_error(400)
                return
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append(request)
            response = json.dumps({"choices": [{"message": {"content": THIRD[1]}}]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(response)))
            self.end_headers()
            self.wfile.write(response)

        def log_message(self, _format, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield {
                "ACTIONBASE_DEMO_API_BASE": f"http://127.0.0.1:{server.server_port}/v1",
                "ACTIONBASE_DEMO_API_KEY": FIXTURE_PROVIDER_KEY,
            }, requests
        finally:
            server.shutdown()
            thread.join()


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
    def demo(self, phase, provider_env=None, *, tenants=None):
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", self.demo_port))
        path = self.logs / f"{self.runtime}-{phase}.log"
        runtime_args = [
            argument
            for name, executable in self.runtime_paths.items()
            for argument in ("--runtime", f"{name}={executable}")
        ]
        member_args = ["--member-id", str(self.member)] if tenants is None else [
            argument for name, member in tenants.items() for argument in ("--tenant", f"{name}={member}")
        ]
        ready_url = self.demo_url if tenants is None else f"{self.demo_url}/tenants/{next(iter(tenants))}/"
        env = {key: os.environ[key] for key in os.environ if key not in PROVIDER_ENV}
        env.update(provider_env or {})
        with path.open("wb") as log:
            process = subprocess.Popen(
                [
                    "uv", "run", "--no-env-file", "examples/nanobot_web.py", "--base-url", self.base_url,
                    "--port", str(self.demo_port), *member_args, *runtime_args,
                ],
                cwd=REPO, env=env, stdout=log, stderr=log, start_new_session=True,
            )
            try:
                def ready():
                    if process.poll() is not None:
                        raise AssertionError(f"web demo exited before startup; see {path}")
                    try:
                        with urlopen(ready_url, timeout=2) as response:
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
            browser_expect(page.locator(".message-body")).to_have_text(list(messages), timeout=45_000, use_inner_text=True)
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

    def submit(self, page, pair, previous=(), *, provider="demo", runtime=None):
        runtime = runtime or self.runtime
        page.locator("#runtime").select_option(runtime)
        page.locator("#provider").select_option(provider)
        page.locator("#message").fill(pair[0])
        page.locator("#message").press("Enter")
        self.transcript(page, (*previous, *pair))
        browser_expect(page.locator(".message-author").last).to_have_text(RUNTIME_LABELS[runtime])

    def run_switching(self):
        runtimes = tuple(RUNTIME_LABELS)
        prompts = (
            "Remember the green comet.",
            "What did I ask you to remember?",
            "What was my last question?",
            "Read back my latest question.",
            "Can you recall the previous prompt?",
            "Name the prompt I just sent.",
        )
        pairs = []
        for index, prompt in enumerate(prompts):
            reply = f"You said: {prompt}"
            if index:
                reply += f"\n\nPrevious message: {prompts[index - 1]}"
            pairs.append((prompt, reply))

        def messages_through(count):
            return tuple(message for pair in pairs[:count] for message in pair)

        def send_turns(page, start, stop, worker):
            for index in range(start, stop):
                self.submit(page, pairs[index], messages_through(index), runtime=runtimes[index])
                self.wait_offset(index + 1, worker)

        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with self.worker(self.token, "runtime-switching", batch_size=16) as (worker, _):
            with sync_playwright() as playwright:
                browser = playwright.chromium.launch(channel=self.browser_channel)
                try:
                    page = browser.new_page()
                    page.set_default_timeout(45_000)
                    errors = []
                    page.on("pageerror", lambda error: errors.append(str(error)))
                    with self.process("switching-store-initial", self.initial_group, extra_env=self.external), self.demo(0):
                        page.goto(self.demo_url, wait_until="domcontentloaded")
                        self.transcript(page, ())
                        for runtime in runtimes:
                            browser_expect(page.locator(f'#runtime option[value="{runtime}"]')).to_be_enabled()
                        send_turns(page, 0, 3, worker)
                        expect(self.cache("clear", member=self.member), 1, "remove the test member's Redis stream")

                    with self.process("switching-store-restart", self.initial_group, extra_env=self.external), self.demo(3):
                        page.reload(wait_until="domcontentloaded")
                        self.transcript(page, messages_through(3))
                        expect(self.cache("inspect", member=self.member), {"ttl": -2, "entries": []},
                               "restored browser history came from SlateDB with an empty Redis cache")
                        send_turns(page, 3, len(runtimes), worker)
                        with urlopen(f"{self.demo_url}/api/state", timeout=5) as response:
                            state = json.load(response)
                        expect(state["memberId"], str(self.member), "all runtimes use the same member")
                        expect(state["throughTurn"], len(runtimes), "one conversation cursor")
                        expect([turn["turn"] for turn in state["turns"]], list(range(1, len(runtimes) + 1)),
                               "all runtime turns are contiguous")
                        expect([turn["payload"]["runtime"] for turn in state["turns"]], list(runtimes),
                               "the persisted turns identify each selected runtime")
                        expect(errors, [], "browser runtime errors")
                finally:
                    browser.close()
        print(f"Six runtimes preserved one conversation across cold restart ({self.topic})")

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
                            browser_expect(page.locator("#provider")).to_have_value("demo")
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

                    live = self.runtime == "nanobot"
                    model_service = fixture_openai() if live else nullcontext(({}, []))
                    with self.process("browser-store-restart", self.initial_group, extra_env=self.external):
                        with model_service as (provider_env, model_requests), self.demo(2, provider_env):
                            page.reload(wait_until="domcontentloaded")
                            self.transcript(page, (*FIRST, *SECOND))
                            expect(self.cache("inspect", member=self.member), {"ttl": -2, "entries": []},
                                   "browser rehydration did not use a warm Redis stream")
                            mode = "live" if live else "demo"
                            browser_expect(page.locator("#provider")).to_have_value(mode)
                            if live:
                                response = page.request.post(f"{self.demo_url}/api/turns", data={
                                    "message": THIRD[0], "throughTurn": 2, "provider": "live",
                                    "openai": {"apiBase": "https://invalid.example", "apiKey": "unused"},
                                })
                                expect(response.status, 400, "chat rejects browser model settings")
                                expect(model_requests, [], "invalid request did not invoke the model")
                            self.submit(page, THIRD, (*FIRST, *SECOND), provider=mode)
                            self.wait_offset(3, worker)
                            self.verify_trace(page, (FIRST, SECOND, THIRD), requests_from=3)
                            if live:
                                expect(len(model_requests), 1, "one OpenAI completion request")
                                request = dict(model_requests[0])
                                tools = request.pop("tools")
                                expect({(tool["type"], tool["function"]["name"]) for tool in tools},
                                       {("function", name) for name in
                                        ("conversation_stats", "read_file", "apply_patch", "write_file")},
                                       "exactly the managed nanobot tools are advertised")
                                stats = next(tool["function"] for tool in tools if tool["function"]["name"] == "conversation_stats")
                                parameters = stats["parameters"]
                                policy = request["messages"].pop(0)
                                expect(policy["role"], "system", "file-tool policy is a system message")
                                expect("Actionbase" in policy["content"], True, "file-tool policy directs storage to Actionbase")
                                expect((parameters["type"], parameters["additionalProperties"]),
                                       ("object", False), "closed input schema for the read-only tool")
                                expect(request, {
                                    "model": "gpt-5.4-mini",
                                    "messages": [
                                        {"role": "user", "content": FIRST[0]},
                                        {"role": "assistant", "content": FIRST[1]},
                                        {"role": "user", "content": SECOND[0]},
                                        {"role": "assistant", "content": SECOND[1]},
                                        {"role": "user", "content": THIRD[0]},
                                    ],
                                    "stream": False,
                                }, "OpenAI receives the server-configured model and restored context")
                                expect(FIXTURE_PROVIDER_KEY in json.dumps(self.trace()), False,
                                       "trace excludes the server API key")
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
    parser.add_argument("--switch-runtimes", action="store_true",
                        help="Switch through all six runtimes in one conversation, restarting midway.")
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
    if args.switch_runtimes:
        if args.only or args.expire_cache:
            parser.error("--switch-runtimes is a separate scenario from --only and --expire-cache")
        missing = set(RUNTIME_LABELS) - {"nanobot", *runtime_paths}
        if missing:
            parser.error(f"--switch-runtimes requires a launcher for {', '.join(sorted(missing))}")
    if args.only:
        targets = [args.only]
    elif args.switch_runtimes:
        targets = ["nanobot"]
    else:
        targets = ["nanobot", *runtime_paths]
    for target in targets:
        scenario = "runtime-switching" if args.switch_runtimes else target
        logs = Path(tempfile.mkdtemp(prefix=f"agent-store-{scenario}-browser-contract-"))
        contract = NanobotBrowserContract(
            args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap,
            args.store_port, args.demo_port, args.browser_channel, target, runtime_paths, logs, args.expire_cache,
        )
        try:
            with patch.dict(os.environ, {"ACTIONBASE_AGENT_STORE_TRACE_FILE": str(logs / "trace.jsonl")}):
                if args.switch_runtimes:
                    contract.run_switching()
                else:
                    contract.run()
        except (AssertionError, KeyError, OSError, ValueError, subprocess.SubprocessError, PlaywrightError) as error:
            label = "Runtime switching" if args.switch_runtimes else RUNTIME_LABELS[target]
            print(f"{label} browser contract failed: {error}\n"
                  f"Topic: {contract.topic}\nLogs: {logs}", file=sys.stderr)
            return 1
        print(f"Logs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

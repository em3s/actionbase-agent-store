#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2"]
# ///
"""Compare stale and uncertain sends from two tabs of the same member."""

import argparse
from contextlib import ExitStack
from copy import copy
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Event
from uuid import UUID

from playwright.sync_api import Error as PlaywrightError, expect as browser_expect, sync_playwright

from immutable_edge import expect
from nanobot_web import NanobotBrowserContract, REPO
from stateless_workspace import actionbase_json, model_fixture


SAME = "Please repeat this identical fixture message."
LOST = "The network will lose this acknowledgment."
EDITED = "A new draft written before the original delivery was resolved."
PEER = "An isolated member's message."
REPLIES = {SAME: "The fixture repeated the request.", LOST: "The fixture saved the request.", PEER: "The other member received a reply."}


class SameMemberBrowserContract(NanobotBrowserContract):
    def __init__(self, args, log_dir):
        super().__init__(args.server.resolve(), args.kafka_bin.resolve(), args.bootstrap, args.store_port,
                         args.demo_port, args.browser_channel, "nanobot", {}, log_dir)
        self.peer = copy(self)
        self.peer.member += 1
        self.peer.demo_port = args.peer_port
        self.peer.demo_url = f"http://127.0.0.1:{args.peer_port}"
        self.peer.logs = log_dir / "peer"
        self.peer.logs.mkdir()

    def demo_scope(self, stack, shared, phase, env):
        primary = copy(self)
        peer = copy(self.peer)
        if shared:
            stack.enter_context(self.demo(phase, env, tenants={"alpha": self.member, "beta": peer.member}))
            primary.demo_url += "/tenants/alpha"
            peer.demo_url = self.demo_url + "/tenants/beta"
        else:
            stack.enter_context(self.demo(phase, env))
            stack.enter_context(self.peer.demo(phase, env))
        return primary, peer

    def run_layout(self, *, shared):
        started = Event()
        release = Event()
        first = True
        browser_snapshot = []

        def reply(request):
            nonlocal first
            text = next(row["content"] for row in reversed(request["messages"]) if row["role"] == "user")
            if text == SAME and first:
                first = False
                started.set()
                if not release.wait(20):
                    return None
            return {"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": REPLIES[text]}}

        def open_page(page, client):
            page.goto(client.demo_url + "/", wait_until="domcontentloaded")
            browser_expect(page.locator("#member")).to_have_text(f"Member {client.member}")

        def compose(page, text):
            page.locator("#provider").select_option("live")
            page.locator("#message").fill(text)

        def submit(page, client, text):
            compose(page, text)
            with page.expect_response(f"{client.demo_url}/api/turns") as response:
                page.locator("#message").press("Enter")
            result = response.value
            expect(result.status, 202, "accepted browser send")
            return result.request.post_data_json

        def durable_rows(client, ids):
            if not ids:
                self.expect_graph_turns(client.member, [])
                return []
            path = f"/agent-store/v1/conversations/{client.member}/turns?limit={len(ids)}&throughTurn={len(ids)}"
            rows = actionbase_json(self.base_url, path)["turns"]
            expect([row["payload"]["requestId"] for row in rows], ids, "durable turns retain original send identity")
            self.expect_graph_turns(client.member, [{**row, "turnNumber": row["turn"]} for row in rows])
            return [row["payload"]["messages"] for row in rows]

        self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        with self.worker(self.token, "browser-send", batch_size=16) as (worker, _), model_fixture(reply) as (env, requests):
            with sync_playwright() as playwright:
                browser = playwright.chromium.launch(channel=self.browser_channel)
                try:
                    a, b, other = [browser.new_context().new_page() for _ in range(3)]
                    with self.process("before-restart", self.initial_group, extra_env=self.external), ExitStack() as demos:
                        primary, peer = self.demo_scope(demos, shared, "before-restart", env)
                        for page, client in ((a, primary), (b, primary), (other, peer)):
                            open_page(page, client)
                        peer_post = submit(other, peer, PEER)
                        self.wait_offset(1, worker)
                        compose(a, SAME)
                        compose(b, SAME)
                        endpoint = f"{primary.demo_url}/api/turns"
                        with a.expect_response(endpoint) as accepted, b.expect_response(endpoint) as conflicted:
                            a.locator("#message").press("Enter")
                            try:
                                expect(started.wait(10), True, "first send is still running when the other tab submits")
                                with b.expect_request(endpoint) as second:
                                    b.locator("#message").press("Enter")
                                expect(second.value.post_data_json["throughTurn"], 0, "both tabs start at the same cursor")
                            finally:
                                release.set()
                        expect([accepted.value.status, conflicted.value.status], [202, 409], "one send wins and the second conflicts")
                        self.wait_offset(2, worker)
                        expect(len(requests), 2, "only the peer and winning submission reach the model")
                        primary.transcript(a, (SAME, REPLIES[SAME]))
                        browser_expect(b.locator("[data-delivery=failed]")).to_contain_text("Send failed")
                        browser_expect(b.locator("#message")).to_have_value(SAME)
                        conflict_status = b.locator("#status").inner_text()
                        b.locator("#reload").click()
                        browser_expect(b.locator("#status")).to_have_text("1 turn from Agent Store.")
                        browser_expect(b.locator("#message")).to_have_value(SAME)
                        browser_snapshot.append(conflict_status)
                        expect(len(requests), 2, "reloading after definite conflict does not call the model")
                        expect(self.end_offset(), 2, "reloading after definite conflict never adds a turn")
                        retried = submit(b, primary, SAME)
                        expect(retried["throughTurn"], 1, "explicit retry uses the refreshed cursor")
                        self.wait_offset(3, worker)
                        primary.transcript(b, (SAME, REPLIES[SAME], SAME, REPLIES[SAME]))
                        expect(len(requests), 3, "explicit retry is a single new model call")
                        first_id = accepted.value.request.post_data_json["requestId"]
                        conflict_id = conflicted.value.request.post_data_json["requestId"]
                        expect(first_id == conflict_id, False, "independent sends with identical bodies have distinct identities")
                        expect(retried["requestId"] == conflict_id, False, "explicit retry after definite rejection is a fresh send")

                        lost = {}

                        def lose_acknowledgment(route):
                            lost["body"] = route.request.post_data_json
                            response = route.fetch(max_retries=0)
                            lost["status"] = response.status
                            route.abort("failed")

                        a.locator("#reload").click()
                        primary.transcript(a, (SAME, REPLIES[SAME], SAME, REPLIES[SAME]))
                        a.route(endpoint, lose_acknowledgment, times=1)
                        compose(a, LOST)
                        a.locator("#message").press("Enter")
                        browser_expect(a.locator("[data-delivery=failed]")).to_contain_text("Send failed")
                        browser_expect(a.locator("#message")).to_have_value(LOST)
                        expect(lost["status"], 202, "only the browser acknowledgment is lost after a real successful post")
                        self.wait_offset(4, worker)
                        expect(len(requests), 4, "the uncertain send executes once before the browser disconnects")
                        browser_snapshot.append(a.locator("#status").inner_text())
                        a.locator("#message").fill(EDITED)
                        a.locator("#message").press("Enter")
                        notice = a.locator("#status")
                        browser_expect(notice).to_contain_text("Previous delivery is unconfirmed.")
                        browser_expect(a.locator("#message")).to_have_value(EDITED)
                        browser_snapshot.append(notice.inner_text())
                        expect(len(requests), 4, "the edited draft does not replace the uncertain send")
                        expect(self.end_offset(), 4, "the edited draft never publishes before reconciliation")
                        a.locator("#reload").click()
                        transcript = (SAME, REPLIES[SAME], SAME, REPLIES[SAME], LOST, REPLIES[LOST])
                        primary.transcript(a, transcript)
                        browser_expect(a.locator("#message")).to_have_value(EDITED)
                        browser_expect(a.locator("[data-delivery=failed]")).to_have_count(0)
                        browser_snapshot.append(a.locator("#message").input_value())
                        expect(len(requests), 4, "recovering the same send never reruns the model")
                        expect(self.end_offset(), 4, "recovering the same send never appends a duplicate")
                        a_ids = [first_id, retried["requestId"], lost["body"]["requestId"]]
                        peer_ids = [peer_post["requestId"]]
                        raw_ids = [*a_ids, *peer_ids]
                        expect([UUID(value).hex for value in raw_ids], raw_ids, "browser sends lowercase hexadecimal IDs")
                        expect(len(set(raw_ids)), 4, "persisted sends have distinct identities")
                        own_turns = durable_rows(primary, a_ids)
                        peer_turns = durable_rows(peer, peer_ids)
                        peer.transcript(other, (PEER, REPLIES[PEER]))
                        for client in (primary, peer):
                            expect(self.cache("clear", member=client.member), 1, "remove just this member's hot cache")

                    with self.process("after-restart", self.initial_group, extra_env=self.external), ExitStack() as demos:
                        primary, peer = self.demo_scope(demos, shared, "after-restart", env)
                        open_page(a, primary)
                        open_page(b, primary)
                        open_page(other, peer)
                        primary.transcript(a, transcript)
                        primary.transcript(b, transcript)
                        peer.transcript(other, (PEER, REPLIES[PEER]))
                        expect(durable_rows(primary, a_ids), own_turns, "both tabs reopen the exact cold conversation")
                        expect(durable_rows(peer, peer_ids), peer_turns, "the other member remains isolated after restart")
                        expect(len(requests), 4, "cold reconstruction does not call the model")
                        expect(self.end_offset(), 4, "cold reconstruction does not publish messages")
                        browser_snapshot.extend([own_turns, peer_turns])
                finally:
                    release.set()
                    browser.close()
        return browser_snapshot


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=REPO / "agent-store-server/build/install/actionbase-agent-store/bin/actionbase-agent-store")
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=18912)
    parser.add_argument("--demo-port", type=int, default=18913)
    parser.add_argument("--peer-port", type=int, default=18914)
    parser.add_argument("--browser-channel")
    args = parser.parse_args()
    ports = {args.store_port, args.demo_port, args.peer_port}
    if len(ports) != 3 or any(port < 1 or port > 65535 for port in ports):
        parser.error("choose three distinct ports between 1 and 65535")
    if not os.access(args.server, os.X_OK):
        parser.error("build or supply an executable Agent Store distribution")
    for key in ("ACTIONBASE_AGENT_STORE_SLATE_URL", "ACTIONBASE_AGENT_STORE_CONVERSATION_REDIS_URI"):
        if not os.getenv(key):
            parser.error(f"set {key} to the associated test service")
    logs = Path(tempfile.mkdtemp(prefix="agent-store-same-member-browser-"))
    try:
        snapshots = []
        for layout in ("standalone", "shared"):
            folder = logs / layout
            folder.mkdir()
            snapshots.append(SameMemberBrowserContract(args, folder).run_layout(shared=layout == "shared"))
        expect(snapshots[1], snapshots[0], "the same-member browser experience matches in both layouts")
    except (AssertionError, KeyError, OSError, PlaywrightError, ValueError, subprocess.SubprocessError) as error:
        print(f"Same-member browser contract failed: {error}\nLogs: {logs}", file=sys.stderr)
        return 1
    print(f"Same-member conflict and lost-acknowledgment browser parity passed\nLogs: {logs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

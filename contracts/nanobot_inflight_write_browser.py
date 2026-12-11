#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.65.2", "psycopg[binary]==3.3.10", "nanobot-ai==0.5.0"]
# ///
"""Kill the Nanobot host after a durable workspace write, then retry in the same tab."""

import argparse
from contextlib import nullcontext
from hashlib import sha256
import json
import os
import sys
from pathlib import Path
from secrets import token_hex
from tempfile import mkdtemp
from threading import Event

import psycopg
from playwright.sync_api import expect as browser_expect, sync_playwright

from admission_crash_lease import LEASE_ENV
from backend_parity_browser import DSN_ENV, unused_actionbase
from cross_process_admission import ADMISSION_ENV, request_json
from immutable_edge import expect
from kafka_relay import eventually
from nanobot_inflight_browser import InflightBrowser, observe_checkpoint
from nanobot_web import REPO
from native_nanobot_browser import TOKEN_ENV, completion, tool_call, wire
from stateless_workspace import actionbase_json, model_fixture

PREFIX = "Establish a completed native prefix."
PREFIX_REPLY = "The prefix is complete."
PEER = "Create an independent peer turn."
PEER_REPLY = "The peer turn is complete."
PENDING = "Write the managed memory file once, then finish this request."
FINAL = "The original managed write was recovered."
TOOL_ID = "nanobot-inflight-write-fixture"
PATH = "memory/MEMORY.md"
WRITE_ACTION = "tool-checkpoint-save"
WRITE_FORMAT = "nanobot-0.5.0-write-checkpoint-v1"


class ManagedWriteBrowser(InflightBrowser):
    recovery_flag = "--recover-nanobot-write"

    def workspace(self, endpoint, *, files=None, revision=0):
        if files is None:
            return actionbase_json(endpoint, "/api/workspace")
        return actionbase_json(endpoint, "/api/workspace", method="PUT", body={"revision": revision, "files": files})

    def sql_write(self, request_id, contents):
        row = self.sql_read_checkpoint(request_id)
        expect((row[0], row[2], row[3], row[6], row[7], row[8]), ("running", True, True, row[4], 1, WRITE_FORMAT),
               "live SQL owner and its typed private write receipt share the event")
        expect(sha256(row[9]).digest() == row[5], True, "durable SQL checkpoint matches its integrity digest")
        saved = json.loads(row[9])["runtimeCheckpoint"]["assistant_message"]["tool_calls"][0]
        expect(json.loads(saved["function"]["arguments"]) == {"path": PATH, "content": contents}, True,
               "checkpoint binds the real write arguments")
        return row

    def reject_expired_sql_owner(self, request_id, checkpoint):
        sys.path.insert(0, str(REPO / "examples"))
        try:
            from postgres_admission import PostgresAdmission
            from postgres_repository import PostgresRepository
            from turn_admission import AdmissionError
        finally:
            sys.path.pop(0)
        repository = PostgresRepository(os.environ[DSN_ENV], self.member)
        admission = PostgresAdmission(repository, lease_seconds=4)
        with psycopg.connect(os.environ[DSN_ENV]) as database:
            input_hash, = database.execute(
                "SELECT input_hash FROM agent_demo.turn_attempts WHERE member_id=%s AND request_id=%s",
                (self.member, request_id),
            ).fetchone()
        try:
            admission.renew({"requestId": request_id, "inputHash": input_hash}, checkpoint[1], timeout=5)
        except AdmissionError as error:
            expect(error.status, 409, "expired SQL owner cannot renew or acquire a new grant")
        else:
            raise AssertionError("expired SQL owner unexpectedly renewed")

    def run_write(self):
        content = f"synthetic managed 한글 🚀 {token_hex(12)}\n"
        peer_content = f"isolated peer marker {token_hex(12)}"
        preserved_file = {"SOUL.md": "Keep the other file intact."}
        saved_workspace = {"revision": 2, "files": {**preserved_file, "MEMORY.md": content}}
        peer_workspace = {"revision": 1, "files": {"MEMORY.md": peer_content}}
        arguments = {"path": PATH, "content": content}
        before_final, abandon_final, resumed_final = Event(), Event(), Event()
        results = []

        def respond(request):
            messages = request["messages"]
            user = next(row["content"] for row in reversed(messages) if row["role"] == "user")
            if user == PREFIX:
                expect(peer_content in wire(messages), False, "peer workspace is absent from the completed prefix")
                return completion(PREFIX_REPLY)
            if user == PEER:
                expect(content in wire(messages) or PREFIX in wire(messages), False, "peer has independent model context")
                return completion(PEER_REPLY)
            expect(PREFIX_REPLY in wire(messages), True, "original completed native prefix is retained")
            expect(peer_content in wire(messages), False, "the interrupted owner never receives peer data")
            resuming = user.startswith("Continue the interrupted request from the saved")
            if resuming:
                expect(sum(row["role"] == "user" and row["content"] == PENDING for row in messages),
                       1, "there is one exact original pending user frame")
                expect(request.get("tools") or [], [], "recovery model cannot dispatch a new tool")
            else:
                expect(user, PENDING, "original model receives the exact browser input")
            tools = [row for row in messages if row["role"] == "tool"]
            if not tools:
                expect(before_final.is_set(), False, "a successor may not regenerate the write")
                return tool_call(TOOL_ID, "write_file", arguments)
            calls = [call for row in messages if row["role"] == "assistant" for call in row.get("tool_calls") or ()]
            expect([(call["id"], call["function"]["name"], json.loads(call["function"]["arguments"])) for call in calls],
                   [(TOOL_ID, "write_file", arguments)], "original assistant call and exact write arguments")
            expect([row["tool_call_id"] for row in tools], [TOOL_ID], "exactly one original result frame")
            text = tools[0]["content"]
            expect(text, f"Successfully wrote {len(content)} characters to {PATH}", "exact native success response and logical path")
            results.append(text)
            if len(results) == 1:
                expect(resuming, False, "this is the first host's blocked final model request")
                before_final.set()
                abandon_final.wait(30)
                return None
            expect(resuming and len(results) == 2 and results[0] == text, True,
                   "the successor receives the byte-identical original write response")
            resumed_final.set()
            return completion(FINAL)

        def head(endpoint):
            return actionbase_json(endpoint, "/api/state")

        def no_turn():
            if self.actionbase:
                endpoint = f"/agent-store/v1/conversations/{self.member}/head"
                expect(actionbase_json(self.base_url, endpoint), {"throughTurn": 1},
                       "the privately committed effect does not advance public head")
                expect(self.end_offset(), 2, "only the completed prefix and peer are in Kafka")
            else:
                self.sql_expect_heads(1)

        def send(page, endpoint, message):
            page.locator("#provider").select_option("live")
            page.locator("#message").fill(message)
            with page.expect_response(endpoint + "/api/turns", timeout=45_000) as result:
                page.locator("#message").press("Enter")
            expect(result.value.status, 202, "completed seed turn accepted")

        if self.actionbase:
            self.kafka("topics", "--create", "--topic", self.topic, "--partitions", "1", "--replication-factor", "1")
        observer = observe_checkpoint(self.base_url, (WRITE_ACTION,)) if self.actionbase else nullcontext((None, None))
        work = self.worker(self.token, "write", batch_size=16) if self.actionbase else nullcontext((None, None))
        with (work as (worker, _), observer as (proxy, observed), unused_actionbase() as (unused, calls),
              model_fixture(respond) as (provider, requests), sync_playwright() as playwright):
            env = {key: value for key, value in os.environ.items()
                   if not key.startswith("ACTIONBASE_DEMO_") and key not in (TOKEN_ENV, ADMISSION_ENV)}
            env.update({**provider, LEASE_ENV: self.external[LEASE_ENV]})
            if self.actionbase:
                env.update({TOKEN_ENV: self.session_token, ADMISSION_ENV: self.admission_token})
            else:
                env[DSN_ENV] = os.environ[DSN_ENV]
            upstream = proxy if self.actionbase else unused
            browser = playwright.chromium.launch(channel=self.browser_channel)
            try:
                browser_context = browser.new_context()
                main, peer = browser_context.new_page(), browser_context.new_page()
                server = self.process("before-write-crash", self.initial_group, extra_env=self.external) if self.actionbase else nullcontext()
                with server, self.host(upstream, env, "before") as owner:
                    main.goto(self.main_url + "/", wait_until="domcontentloaded")
                    self.workspace(self.main_url, files=preserved_file)
                    send(main, self.main_url, PREFIX)
                    if self.actionbase:
                        self.wait_offset(1, worker)
                    peer.goto(self.peer_url + "/", wait_until="domcontentloaded")
                    self.workspace(self.peer_url, files=peer_workspace["files"])
                    send(peer, self.peer_url, PEER)
                    if self.actionbase:
                        self.wait_offset(2, worker)
                    expect(self.workspace(self.main_url), {"revision": 1, "files": preserved_file},
                           "no workspace effect occurs before the actual tool dispatch")
                    main.locator("#message").fill(PENDING)
                    with main.expect_request(self.main_url + "/api/turns") as original:
                        main.locator("#message").press("Enter")
                    request = original.value.post_data_json
                    request_id = request["requestId"]
                    expect(request["throughTurn"], 1, "request is after the durable completed prefix")
                    expect(before_final.wait(20), True, "the held final model gate arrives only after the write tool result")
                    if self.actionbase:
                        writes = observed(request_id, WRITE_ACTION)
                        expect(len(writes), 1, "exactly one guarded workspace-and-checkpoint commit")
                        committed, receipt = writes[0]
                        expect((committed["format"], committed["workspaceRevision"], receipt.get("workspaceRevision")),
                               (WRITE_FORMAT, 1, 2), "private commit binds the operation and both revisions")
                        saved = committed["state"]["runtimeCheckpoint"]["assistant_message"]["tool_calls"][0]
                        expect(json.loads(saved["function"]["arguments"]) == arguments, True,
                               "private receipt owns the exact actual write arguments")
                        stale = {key: committed[key] for key in ("requestId", "inputHash", "ownerToken")}
                        expect(actionbase_json(self.base_url, f"/agent-store/v1/workspaces/{self.member}"), saved_workspace,
                               "workspace is already durable before releasing final provider")
                    else:
                        committed = self.sql_write(request_id, content)
                        with psycopg.connect(os.environ[DSN_ENV]) as database:
                            revision, files = database.execute(
                                "SELECT workspace_revision,workspace_files FROM agent_demo.members WHERE member_id=%s",
                                (self.member,),).fetchone()
                        expect({"revision": revision, "files": json.loads(files)}, saved_workspace,
                               "SQL checkpoint and workspace are committed before any final provider reply")
                    no_turn()
                    self.stop_owner(owner)
                    abandon_final.set()
                    browser_expect(main.locator("[data-delivery=failed]")).to_contain_text("Send failed")
                    browser_expect(main.locator("#message")).to_have_value(PENDING)
                    if self.actionbase:
                        expect(self.cache("clear", member=self.member), 1, "clear only the completed prefix hot stream")
                server = self.process("after-write-crash", self.initial_group, extra_env=self.external) if self.actionbase else nullcontext()
                with server, self.host(upstream, env, "after"):
                    no_turn()
                    expect(self.workspace(self.main_url), saved_workspace, "cold host reads exactly the once-written file")
                    if self.actionbase:
                        endpoint = f"{self.base_url}/agent-store/internal/v1/admission/{self.member}"
                        headers = {"Authorization": f"Bearer {self.admission_token}"}
                        eventually("original writer's lease is expired", lambda:
                                   request_json(endpoint + "/renew", stale, headers=headers)[0] == 409)
                        expect(request_json(endpoint + "/workspace", {"revision": 2, "files": {}}, method="PUT",
                                            headers={**headers, "X-Actionbase-Owner": stale["ownerToken"]})[0], 409,
                               "the expired owner cannot mutate the persisted workspace")
                    else:
                        self.sql_expired_checkpoint(request_id, committed)
                        self.reject_expired_sql_owner(request_id, committed)
                    with main.expect_response(self.main_url + "/api/turns", timeout=45_000) as recovered:
                        main.locator("#message").press("Enter")
                    response = recovered.value
                    expect(response.request.post_data_json, request, "same Chrome tab retries exact body, ID and cursor")
                    expect(response.status, 202, "cold successor accepts the original request")
                    completed = response.json()
                    expect(completed.get("workspaceRevision"), 2, "cold result includes the original write receipt")
                    duplicate = main.request.post(self.main_url + "/api/turns", data=request)
                    expect(duplicate.status, 202, "a second delivery returns the completed receipt")
                    expect(duplicate.json(), completed, "receipt is exact and does not execute the tool or model")
                    if self.actionbase:
                        self.wait_offset(3, worker)
                        expect(self.end_offset(), 3, "only one final event is enqueued")
                        expect(len(observed(request_id, WRITE_ACTION)), 1, "retry never dispatches the workspace write again")
                    expect(resumed_final.is_set(), True, "the replacement final model ran with stored tool evidence")
                    browser_expect(main.locator(".message-body")).to_have_text([PREFIX, PREFIX_REPLY, PENDING, FINAL])
                    state = head(self.main_url)
                    expect(state["throughTurn"], 2, "one final logical turn became public")
                    row = state["turns"][-1]
                    expect(row["payload"]["requestId"], request_id, "final turn has original identity")
                    if not self.actionbase:
                        self.sql_completed_checkpoint(request_id, row["eventId"])
                    trace = main.request.get(self.main_url + "/api/trace?turn=2").json()
                    steps = [event for turn in trace["turns"] for event in turn["events"]]
                    expect(any(event["action"] == "tool.call" for event in steps), False, "cold owner records no tool dispatch")
                    expect(any(event["action"] == "Check native write checkpoint" and event["detail"].get("restored") is True
                               for event in steps), True, "cold owner records restoration of the managed write")
                    expect(self.workspace(self.main_url), saved_workspace, "one mutation and exactly one revision increment")
                    expect(self.workspace(self.peer_url), peer_workspace, "peer workspace remains unchanged")
                    peer_state = head(self.peer_url)
                    expect(peer_state["throughTurn"], 1, "peer has no extra turn")
                    public = wire([state, peer_state, trace])
                    expect(any(value and value in public for value in (content.strip(), peer_content, self.admission_token,
                              self.session_token, os.getenv(DSN_ENV), os.getenv("PGPASSWORD"))), False,
                           "private write arguments and credentials never reach public traces or displays")
                    display = tuple(main.locator(".message-body").all_inner_texts())
                expect(len(requests), 5, "prefix, peer, one tool selection and two final model requests")
                expect(calls, [], "independent PostgreSQL host never contacts Actionbase")
            finally:
                abandon_final.set()
                browser.close()
        print(f"Managed Nanobot write recovered once after SIGKILL on {self.backend}.")
        return display


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--kafka-bin", required=True, type=Path)
    parser.add_argument("--bootstrap", default="127.0.0.1:19092")
    parser.add_argument("--store-port", type=int, default=29687)
    parser.add_argument("--demo-port", type=int, default=29688)
    parser.add_argument("--other-port", type=int, default=29689)
    parser.add_argument("--browser-channel")
    parser.add_argument("--backend", choices=("actionbase", "postgres", "both"), default="both")
    args = parser.parse_args()
    if len({args.store_port, args.demo_port, args.other_port}) != 3:
        parser.error("choose distinct test ports")
    if args.backend != "actionbase" and not os.getenv(DSN_ENV):
        parser.error(f"set {DSN_ENV} to the isolated PostgreSQL database")
    logs = Path(mkdtemp(prefix="agent-store-nanobot-inflight-write-"))
    print(f"Logs: {logs}", flush=True)
    displayed = {}
    for backend in ("actionbase", "postgres") if args.backend == "both" else (args.backend,):
        folder = logs / backend
        folder.mkdir()
        displayed[backend] = ManagedWriteBrowser(args, folder, backend).run_write()
    if args.backend == "both":
        expect(displayed["actionbase"], displayed["postgres"], "both stores show the same recovered browser dialogue")


if __name__ == "__main__":
    main()

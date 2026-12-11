import { Database } from "bun:sqlite";
import { mkdirSync, writeFileSync } from "node:fs";
import { createInterface } from "node:readline";
import { INBOUND_SCHEMA, OUTBOUND_SCHEMA } from "./mailbox-schema";

const toolName = "mcp__demo__conversation_stats";
type ToolCall = { id: string; last_n?: number };
type Stats = { turns: number; userMessages: number; assistantMessages: number };
type ModelReply = { reply?: string; call?: ToolCall };
type Message = { role: "user" | "assistant"; content: string };

// In live mode, model requests use this line protocol so the container can
// keep its isolated network and the provider key can stay on the host.
const stdin = createInterface({ input: process.stdin });
const lines = stdin[Symbol.asyncIterator]();
const input = JSON.parse((await lines.next()).value) as {
  message: string; history: Message[]; live?: boolean; windows: Stats[];
};
if (!input.live) stdin.close();

let modelQueue = Promise.resolve();
function liveCompletion(toolAvailable: boolean, result?: Stats): Promise<ModelReply> {
  const request = modelQueue.then(async () => {
    console.log(JSON.stringify({ providerRequest: true, toolAvailable, result }));
    const response = await lines.next();
    if (response.done) throw new Error("The host model bridge disconnected");
    return JSON.parse(response.value);
  });
  modelQueue = request.then(() => {}, () => {});
  return request;
}

function textContent(content: unknown): string {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return "";
  return content.flatMap(block => typeof block?.text === "string" ? [block.text] : []).join("\n");
}
const messageId = crypto.randomUUID();
const timestamp = new Date().toISOString();
mkdirSync("/workspace/agent");
const inbox = new Database("/workspace/inbound.db");
inbox.exec(INBOUND_SCHEMA);
inbox.run("INSERT INTO session_routing (id, channel_type, platform_id) VALUES (1, 'cli', 'demo')");
inbox.run(
  "INSERT INTO destinations (name, display_name, type, channel_type, platform_id) VALUES ('web', 'Web', 'channel', 'cli', 'demo')",
);
const insert = inbox.prepare(
  "INSERT INTO messages_in (id, seq, kind, timestamp, trigger, content, platform_id, channel_type) VALUES (?, ?, 'chat', ?, ?, ?, 'demo', ?)",
);
for (const [index, entry] of input.history.entries()) {
  insert.run(crypto.randomUUID(), index * 2, timestamp, 0, JSON.stringify({
    sender: "User",
    self: entry.role === "assistant",
    text: entry.content,
    echo: { surface: "dm-timeline", label: "Web" },
  }), "session-echo");
}
insert.run(messageId, input.history.length * 2, timestamp, 1, JSON.stringify({
  sender: "User", text: input.message,
}), "cli");
inbox.close();

const outbox = new Database("/workspace/outbound.db");
outbox.exec("PRAGMA busy_timeout = 5000");
outbox.exec(OUTBOUND_SCHEMA);
writeFileSync("/workspace/agent/container.json", JSON.stringify({
  provider: "claude", model: "claude-sonnet-4-6",
  mcpServers: { demo: { command: "bun", args: ["/app/stats.ts"],
    env: { AGENT_STORE_STATS: JSON.stringify(input.windows) } } },
}));

function escapeXml(text: string): string {
  return text.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

const previous = input.history.findLast(item => item.role === "user")?.content;
const modelCalls: string[] = [];
let issued: ToolCall | undefined;
let observed: Stats | undefined;
const endpoint = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  async fetch(request) {
    const pathname = new URL(request.url).pathname;
    if (pathname === "/v1/messages/count_tokens") return Response.json({ input_tokens: 32 });
    if (pathname !== "/v1/messages") return Response.json({});
    const body = await request.json() as {
      model: string; stream?: boolean; tools?: { name: string }[]; messages: { role: string; content: unknown }[];
    };
    const prompt = body.messages.filter(item => item.role === "user")
      .map(item => textContent(item.content))
      .join("\n");
    if (!prompt.includes(escapeXml(input.message)) ||
        (previous && (!prompt.includes("<dm-history") || !prompt.includes(escapeXml(previous))))) {
      return Response.json({
        type: "error", error: { type: "invalid_request_error", message: "Missing demo conversation context" },
      }, { status: 400 });
    }

    const toolsAvailable = body.tools?.some(tool => tool.name === toolName) === true;
    if (issued) {
      const toolResult = body.messages.flatMap(item =>
        Array.isArray(item.content) ? item.content : [],
      ).find(block => block.type === "tool_result" && block.tool_use_id === issued?.id);
      if (!toolResult || toolResult.is_error) {
        return Response.json({ type: "error", error: { type: "api_error", message: "Missing demo tool result" } }, { status: 502 });
      }
      const stats = input.windows[(issued.last_n ?? 20) - 1];
      if (!Array.isArray(toolResult.content) || !toolResult.content.some(
        (block: { text?: string }) => block.text?.trim() === JSON.stringify(stats),
      )) {
        return Response.json({ type: "error", error: { type: "api_error", message: "Invalid demo tool result" } }, { status: 502 });
      }
      observed = stats;
    }
    let completion: ModelReply;
    if (input.live) {
      try {
        completion = await liveCompletion(toolsAvailable && !issued, observed);
      } catch {
        return Response.json({
          type: "error", error: { type: "api_error", message: "The host model bridge failed" },
        }, { status: 502 });
      }
    } else if (observed) {
      completion = { reply: `Conversation stats: ${JSON.stringify(observed)}` };
    } else if (/conversation[_ ]stats|count.*(?:turns|messages)|(?:how many|number of).*?(?:turns|messages)/i.test(input.message)) {
      if (!toolsAvailable) throw new Error("NanoClaw did not expose the demo tool");
      completion = { call: { id: "toolu_agent_store_demo" } };
    } else {
      completion = { reply: `You said: ${input.message}${previous ? `\n\nPrevious message: ${previous}` : ""}` };
    }
    if (completion.call) {
      if (!toolsAvailable || issued) throw new Error("Unexpected demo tool call");
      issued = completion.call;
    } else if (typeof completion.reply !== "string" || !completion.reply.trim()) {
      throw new Error("Missing demo model text");
    }
    if (completion.reply && !input.live) modelCalls.push(completion.reply);
    const text = `<message to="web">${escapeXml(completion.reply ?? "")}</message>`;
    const call = completion.call;
    const args = call?.last_n === undefined ? {} : { last_n: call.last_n };
    const stopReason = call ? "tool_use" : "end_turn";
    const content = call
      ? { type: "tool_use", name: toolName, id: call.id, input: args }
      : { type: "text", text };
    const message = {
      id: "msg_agent_store_demo",
      type: "message",
      role: "assistant",
      model: body.model,
      content: [],
      stop_reason: null,
      stop_sequence: null,
      usage: { input_tokens: 32, output_tokens: 0, cache_creation_input_tokens: 0, cache_read_input_tokens: 0 },
    };
    const events: [string, object][] = [
      ["message_start", { message }],
      ["content_block_start", { index: 0, content_block: call ? { ...content, input: {} } : { type: "text", text: "" } }],
      ["content_block_delta", { index: 0, delta: call ? { type: "input_json_delta", partial_json: JSON.stringify(args) } : { type: "text_delta", text } }],
      ["content_block_stop", { index: 0 }],
      ["message_delta", { delta: { stop_reason: stopReason, stop_sequence: null }, usage: { output_tokens: 8 } }],
      ["message_stop", {}],
    ];
    if (!body.stream) return Response.json({
      ...message, content: [content], stop_reason: stopReason,
      usage: { ...message.usage, output_tokens: 8 },
    });
    return new Response(events.map(([type, data]) =>
      `event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`).join(""), {
      headers: { "content-type": "text/event-stream" },
    });
  },
});

const runner = Bun.spawn(["bun", "/app/src/index.ts"], {
  stdout: "ignore",
  stderr: "inherit",
  env: {
    HOME: "/tmp",
    PATH: process.env.PATH,
    ANTHROPIC_BASE_URL: `http://127.0.0.1:${endpoint.port}`,
    ANTHROPIC_AUTH_TOKEN: "local-placeholder",
    ENABLE_TOOL_SEARCH: "false",
    CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: "1",
  },
});

try {
  const reply = outbox.query<{ content: string; in_reply_to: string }, [string]>(`
    SELECT messages_out.content, messages_out.in_reply_to
    FROM messages_out
    JOIN processing_ack ON processing_ack.message_id = messages_out.in_reply_to
    WHERE messages_out.in_reply_to = ? AND messages_out.kind = 'chat'
      AND processing_ack.status = 'completed'
    ORDER BY messages_out.seq LIMIT 1
  `);
  const deadline = Date.now() + 25_000;
  while (runner.exitCode === null && Date.now() < deadline) {
    const row = reply.get(messageId);
    if (row) {
      const content = JSON.parse(row.content);
      if (content.failureNotice || typeof content.text !== "string") break;
      console.log(JSON.stringify({ inReplyTo: row.in_reply_to, text: content.text, modelCalls, tool: observed && { call: issued, result: observed } }));
      process.exitCode = 0;
      break;
    }
    await Bun.sleep(60);
  }
  if (process.exitCode !== 0) throw new Error("NanoClaw did not deliver the demo reply");
} finally {
  stdin.close();
  process.stdin.pause();
  runner.kill();
  await runner.exited;
  endpoint.stop(true);
  outbox.close();
}

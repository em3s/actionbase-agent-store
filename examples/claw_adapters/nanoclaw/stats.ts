import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { z } from "zod";

const windows = JSON.parse(process.env.AGENT_STORE_STATS ?? "[]");
const server = new McpServer({ name: "agent-store-demo", version: "1" });
server.registerTool("conversation_stats", {
  description: "Count persisted user and assistant messages in recent turns, before the current turn.",
  inputSchema: { last_n: z.number().int().min(1).max(20).optional() },
  annotations: { readOnlyHint: true },
}, async ({ last_n = 20 }) => ({
  content: [{ type: "text", text: JSON.stringify(windows[last_n - 1]) }],
}));
await server.connect(new StdioServerTransport());

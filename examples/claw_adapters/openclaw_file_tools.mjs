// Execute the pinned OpenClaw file tools using an in-memory resident document.
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

const [modulePath] = process.argv.slice(2);
const { o: createEditTool, t: createWriteTool } = await import(pathToFileURL(modulePath).href);
const { name, args, original } = JSON.parse(readFileSync(0, "utf8"));
const document = `/resident/${args.path}`;
let content = original;

function notFound() {
  return Object.assign(new Error("Resident document does not exist"), { code: "ENOENT" });
}

function requireScope(path) {
  if (path !== document) throw new Error("Only the selected resident document is accessible");
}

const operations = {
  async access(path) {
    requireScope(path);
    if (content === null) throw notFound();
  },
  async statFile(path) {
    await this.access(path);
    return { type: "file", size: Buffer.byteLength(content) };
  },
  async readFile(path) {
    await this.access(path);
    return Buffer.from(content);
  },
  async writeFile(path, updated) {
    requireScope(path);
    if (Buffer.byteLength(updated) > 65536) throw new Error("Resident documents are limited to 64 KiB");
    content = updated;
  },
};

try {
  const tool = name === "edit"
    ? createEditTool("/resident", { operations })
    : createWriteTool("/resident", { operations });
  const result = await tool.execute("agent-store", args);
  const text = result.content.map((item) => item.text).join("\n");
  process.stdout.write(JSON.stringify({ success: true, text, content }));
} catch (error) {
  process.stdout.write(JSON.stringify({ success: false, text: error.message, content: original }));
}

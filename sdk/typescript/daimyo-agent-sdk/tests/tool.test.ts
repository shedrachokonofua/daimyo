/**
 * The `tool` command (spec §9.6) against an in-process fake of the sidecar's
 * MCP endpoint. The fake lists tools as the sidecar advertises them: the
 * write tool's `content` accepts `{"$file"}`, the read tool offers `$out`,
 * and a third tool has no file rule. The command must send a path, never
 * the bytes, exactly where the list says a path is taken.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

type Call = { name: string; arguments: Record<string, unknown> };
type JsonRpc = { jsonrpc: "2.0"; id?: number; method?: string; params?: Record<string, unknown> };

const FILE = { type: "object", properties: { $file: { type: "string" } }, required: ["$file"], additionalProperties: false };

const TOOLS = [
  {
    name: "nextcloud-nc_webdav_write_file",
    description: "Write a file.\nMore detail.",
    inputSchema: {
      type: "object",
      properties: {
        path: { type: "string" },
        content: { anyOf: [{ type: "string" }, FILE], description: "The text — or a workspace file" },
      },
      required: ["path", "content"],
    },
  },
  {
    name: "nextcloud-nc_webdav_read_file",
    description: "Read a file.",
    inputSchema: {
      type: "object",
      properties: { path: { type: "string" }, $out: { type: "string" } },
      required: ["path"],
    },
  },
  {
    name: "nextcloud-nc_notes_create",
    description: "Create a note.",
    inputSchema: { type: "object", properties: { title: { type: "string" }, body: { type: "string" } } },
  },
];

const roots: string[] = [];
const servers: { stop(): void }[] = [];
afterEach(() => {
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
  for (const server of servers.splice(0)) server.stop();
});

/** The fake endpoint: records every `tools/call` and answers `reply(call)`. */
function fake(reply: (call: Call) => unknown = () => ({ content: [{ type: "text", text: "ok" }], isError: false }), sse = false) {
  const calls: Call[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      const message = (await req.json()) as JsonRpc;
      if (message.id === undefined) return new Response(null, { status: 202 });
      const respond = (result: unknown) => {
        const answer = { jsonrpc: "2.0", id: message.id, result };
        if (!sse) return Response.json(answer);
        return new Response(`: keep-alive\n\ndata: ${JSON.stringify(answer)}\n\n`, {
          headers: { "content-type": "text/event-stream" },
        });
      };
      if (message.method === "initialize") {
        return respond({ protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "fake", version: "0" } });
      }
      if (message.method === "tools/list") return respond({ tools: TOOLS });
      if (message.method === "tools/call") {
        const call = {
          name: String(message.params?.["name"]),
          arguments: (message.params?.["arguments"] ?? {}) as Record<string, unknown>,
        };
        calls.push(call);
        return respond(reply(call));
      }
      return Response.json({ jsonrpc: "2.0", id: message.id, error: { code: -32601, message: "no such method" } });
    },
  });
  servers.push({ stop: () => void server.stop(true) });
  return { url: `http://127.0.0.1:${server.port}/nextcloud/mcp`, calls };
}

function workspace(): string {
  // Resolved, so it is the directory the command reports as its own.
  const root = realpathSync(mkdtempSync(join(tmpdir(), "daimyo-tool-")));
  roots.push(root);
  return root;
}

/** Runs the command in `cwd` against `url`; returns its exit code and output. */
async function tool(cwd: string, url: string, args: string[], env: Record<string, string> = {}) {
  const child = Bun.spawn(["bun", resolve(import.meta.dir, "../src/tool.ts"), ...args], {
    cwd,
    env: { ...process.env, DAIMYO_MCP_SERVERS: JSON.stringify([{ name: "nextcloud", url }]), ...env },
    stdout: "pipe",
    stderr: "pipe",
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  return { code, stdout, stderr };
}

describe("tool call", () => {
  test("a file goes by absolute path where the tool takes one, and is never read", async () => {
    const cwd = workspace();
    const server = fake();
    // The file does not exist here: the sidecar is what opens it.
    const run = await tool(cwd, server.url, ["call", "nextcloud", "nc_webdav_write_file", "path=Docs/a.pdf", "content=@out/a.pdf"]);
    expect(run.stderr).toBe("");
    expect(run.code).toBe(0);
    expect(server.calls).toEqual([
      {
        name: "nextcloud-nc_webdav_write_file",
        arguments: { path: "Docs/a.pdf", content: { $file: resolve(cwd, "out/a.pdf") } },
      },
    ]);
  });

  test("an absolute path, a mount's included, is passed through unchanged", async () => {
    const server = fake();
    await tool(workspace(), server.url, ["call", "nextcloud", "nc_webdav_write_file", "path=film.mkv", "content=@/mnt/media/film.mkv"]);
    expect(server.calls[0]?.arguments["content"]).toEqual({ $file: "/mnt/media/film.mkv" });
  });

  test("a tool without a file rule gets the file's text, and b64@ its bytes", async () => {
    const cwd = workspace();
    writeFileSync(join(cwd, "note.md"), "# Title\n");
    const server = fake();
    await tool(cwd, server.url, ["call", "nextcloud", "nc_notes_create", "title=T", "body=@note.md"]);
    await tool(cwd, server.url, ["call", "nextcloud", "nc_notes_create", "body=b64@note.md"]);
    // b64@ stays inline even where a path would be taken.
    await tool(cwd, server.url, ["call", "nextcloud", "nc_webdav_write_file", "path=n.md", "content=b64@note.md"]);
    expect(server.calls.map((call) => call.arguments)).toEqual([
      { title: "T", body: "# Title\n" },
      { body: Buffer.from("# Title\n").toString("base64") },
      { path: "n.md", content: Buffer.from("# Title\n").toString("base64") },
    ]);
  });

  test("a file too large to inline is refused with what the tool does take", async () => {
    const cwd = workspace();
    writeFileSync(join(cwd, "big.bin"), Buffer.alloc(2_600_000));
    const server = fake();
    const run = await tool(cwd, server.url, ["call", "nextcloud", "nc_notes_create", "body=@big.bin"]);
    expect(run.code).toBe(1);
    expect(run.stderr).toContain("too large to pass inside a tool call");
    expect(run.stderr).toContain("no argument that takes a file by path");
    expect(server.calls).toEqual([]);
  });

  test("--to sets $out on a tool that offers it", async () => {
    const cwd = workspace();
    const server = fake((call) => ({
      content: [{ type: "text", text: JSON.stringify({ path: call.arguments["$out"], bytes: 740_000 }) }],
      isError: false,
    }));
    const run = await tool(cwd, server.url, ["call", "nextcloud", "nc_webdav_read_file", "path=Docs/a.pdf", "--to", "inputs/a.pdf"]);
    expect(run.code).toBe(0);
    expect(server.calls[0]?.arguments).toEqual({ path: "Docs/a.pdf", $out: resolve(cwd, "inputs/a.pdf") });
    expect(JSON.parse(run.stdout)).toEqual({ path: resolve(cwd, "inputs/a.pdf"), bytes: 740_000 });
  });

  test("--to on a tool without a download rule is an error, and nothing is called", async () => {
    const server = fake();
    const run = await tool(workspace(), server.url, ["call", "nextcloud", "nc_notes_create", "title=T", "--to", "x.json"]);
    expect(run.code).toBe(1);
    expect(run.stderr).toContain("cannot save its result to a file");
    expect(server.calls).toEqual([]);
  });

  test("an isError result exits 1 with the text, and plain arguments keep their types", async () => {
    const server = fake(() => ({ content: [{ type: "text", text: '{"error":"the remote file already exists"}' }], isError: true }), true);
    const run = await tool(workspace(), server.url, ["call", "nextcloud", "nc_notes_create", "title=7", "body:=[1,2]", "--args", '{"pinned":true}']);
    expect(run.code).toBe(1);
    expect(run.stdout).toContain("already exists");
    expect(server.calls[0]?.arguments).toEqual({ pinned: true, title: 7, body: [1, 2] });
  });

  test("--save writes one field of a JSON result", async () => {
    const cwd = workspace();
    const server = fake(() => ({
      content: [{ type: "text", text: JSON.stringify({ content: Buffer.from("bytes").toString("base64"), encoding: "base64" }) }],
    }));
    const run = await tool(cwd, server.url, ["call", "nextcloud", "nc_webdav_read_file", "path=a", "--save", "content=got/a.bin"]);
    expect(run.code).toBe(0);
    expect(readFileSync(join(cwd, "got/a.bin"), "utf8")).toBe("bytes");
    expect(server.calls[0]?.arguments).toEqual({ path: "a" });
  });
});

describe("tool list and describe", () => {
  test("list names the grants and the mounts", async () => {
    const server = fake();
    const bare = await tool(workspace(), server.url, ["list"]);
    expect(bare.stdout).toBe("nextcloud\n");
    const mounted = await tool(workspace(), server.url, ["list"], {
      DAIMYO_MOUNTS: JSON.stringify([
        { name: "media", path: "/mnt/media", readOnly: true },
        { name: "out", path: "/mnt/out", readOnly: false },
      ]),
    });
    expect(mounted.stdout).toContain("/mnt/media\tread-only");
    expect(mounted.stdout).toContain("/mnt/out\tread and write");
  });

  test("list GRANT marks the tools that take or save a file", async () => {
    const server = fake();
    const run = await tool(workspace(), server.url, ["list", "nextcloud"]);
    expect(run.stdout.trimEnd().split("\n")).toEqual([
      "nextcloud-nc_webdav_write_file\tWrite a file.\t[file: content=@path]",
      "nextcloud-nc_webdav_read_file\tRead a file.\t[file: --to PATH]",
      "nextcloud-nc_notes_create\tCreate a note.",
    ]);
  });

  test("describe prints the schema and how a file is passed", async () => {
    const server = fake();
    const run = await tool(workspace(), server.url, ["describe", "nextcloud", "nextcloud-nc_webdav_write_file"]);
    expect(run.stdout).toContain('"$file"');
    expect(run.stdout).toContain("Takes a file by path: content=@path");
  });

  test("an unknown grant, tool or command is refused", async () => {
    const server = fake();
    expect((await tool(workspace(), server.url, ["list", "other"])).stderr).toContain('No grant named "other"');
    expect((await tool(workspace(), server.url, ["describe", "nextcloud", "nope"])).stderr).toContain('No tool "nope"');
    const usage = await tool(workspace(), server.url, ["files", "ls"]);
    expect(usage.code).toBe(1);
    expect(usage.stderr).toContain("Usage: tool list");
  });
});

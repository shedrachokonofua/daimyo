#!/usr/bin/env bun
/**
 * `tool`: the task's MCP tools from the shell (spec §9.6).
 *
 *   tool list [GRANT]            grants, or one grant's tools with a summary line each
 *   tool describe GRANT TOOL     one tool's description and argument schema
 *   tool call GRANT TOOL [ARG]... [--args JSON] [--to PATH] [--save FIELD=PATH]...
 *                                [--out DIR] [--timeout SEC]
 *
 * ARG forms for `call`:
 *   key=value        a string (true, false, null and numbers are sent as such)
 *   key:=JSON        any JSON value
 *   key=@path        a file: by path when the tool takes one, else its text
 *   key=b64@path     the file's bytes, base64-encoded (small files only)
 *
 * It talks to the sidecar's MCP endpoints (`DAIMYO_MCP_SERVERS`), so a call
 * made here passes the same allowlist, policy, approval and audit as one the
 * harness makes.
 *
 * Files follow Daimyo's convention for tools with a file rule, which the
 * sidecar advertises in `tools/list`: an argument whose schema accepts
 * `{"$file": "<path>"}` is sent that object for `key=@path`, and the sidecar
 * streams the file itself; `--to PATH` sets `$out` on a tool that offers it,
 * and the sidecar writes the file there. Neither passes the file's bytes
 * through this process or the model. A path is a workspace path, or one
 * under a `/mnt/<name>` mount (`DAIMYO_MOUNTS`). This is not part of MCP: a
 * tool without a rule gets the file's text, as any MCP client would send it.
 */

import { mkdir, readFile, stat } from "node:fs/promises";
import { basename, dirname, extname, join, resolve } from "node:path";
import { MCP_SERVERS, mounts } from "./env.ts";

/** A tool call's JSON body may not exceed the sidecar's 4 MiB request cap. */
const INLINE_LIMIT = 2_500_000;
/** Text results longer than this are written to a file, not printed. */
const PRINT_LIMIT = 20_000;
const PROTOCOL = "2025-06-18";
/** The key of a file argument (spec §9.6). */
const FILE_KEY = "$file";
/** The argument naming where a result is saved (spec §9.6). */
const OUT_KEY = "$out";

type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
type Server = { name: string; url: string };
type Tool = { name: string; description?: string; inputSchema?: Json };
type Block = {
  type: string;
  text?: string;
  data?: string;
  mimeType?: string;
  uri?: string;
  name?: string;
  resource?: { uri?: string; mimeType?: string; text?: string; blob?: string };
};
/** A `key=@path` or `key=b64@path` argument, read once the tool is known. */
type FileArgument = { key: string; path: string; base64: boolean };

function fail(message: string): never {
  console.error(message);
  process.exit(1);
}

// ---------------------------------------------------------------- MCP client

function servers(): Server[] {
  const raw = process.env[MCP_SERVERS];
  if (!raw) fail(`${MCP_SERVERS} is not set: this is not a Daimyo agent workspace.`);
  return JSON.parse(raw) as Server[];
}

function server(grant: string): Server {
  const all = servers();
  const found = all.find((entry) => entry.name === grant);
  if (!found) {
    fail(`No grant named "${grant}". Grants: ${all.map((entry) => entry.name).join(", ")}`);
  }
  return found;
}

/** The JSON-RPC message answering `id`, from a JSON body or an SSE stream. */
async function rpcReply(res: Response, id: number): Promise<Record<string, Json>> {
  const type = res.headers.get("content-type") ?? "";
  if (!type.includes("text/event-stream")) {
    const body = await res.text();
    try {
      const parsed = JSON.parse(body) as Record<string, Json> | Record<string, Json>[];
      const list = Array.isArray(parsed) ? parsed : [parsed];
      const reply = list.find((entry) => entry["id"] === id) ?? list[0];
      if (reply) return reply;
    } catch {
      // Reported below.
    }
    fail(`The server answered ${res.status} with something that is not JSON-RPC: ${body.slice(0, 300)}`);
  }
  const decoder = new TextDecoder();
  let buffer = "";
  for await (const chunk of res.body as unknown as AsyncIterable<Uint8Array>) {
    buffer += decoder.decode(chunk, { stream: true }).replace(/\r\n/g, "\n");
    let end: number;
    while ((end = buffer.indexOf("\n\n")) !== -1) {
      const frame = buffer.slice(0, end);
      buffer = buffer.slice(end + 2);
      const data = frame
        .split("\n")
        .filter((line) => line.startsWith("data:"))
        .map((line) => line.slice(5).replace(/^ /, ""))
        .join("\n");
      if (!data) continue;
      try {
        const message = JSON.parse(data) as Record<string, Json>;
        if (message["id"] === id) return message;
      } catch {
        // Not a JSON-RPC frame (a keep-alive or a progress note): skip it.
      }
    }
  }
  fail(
    "The stream ended without an answer. The result may be too large for the gateway: ask for less, or save it with --to when the tool offers that.",
  );
}

class Mcp {
  private session: string | null = null;
  private next = 1;
  constructor(
    private readonly target: Server,
    private readonly timeoutMs: number,
  ) {}

  private async post(body: Json, id: number | null): Promise<Record<string, Json> | null> {
    const headers: Record<string, string> = {
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
      "mcp-protocol-version": PROTOCOL,
    };
    if (this.session) headers["mcp-session-id"] = this.session;
    const text = JSON.stringify(body);
    if (text.length > 4_000_000) {
      fail(
        "These arguments are over the 4 MiB limit of one tool call. A file goes by path (key=@path) on a tool that takes one; see `tool describe`.",
      );
    }
    const res = await fetch(this.target.url, {
      method: "POST",
      headers,
      body: text,
      signal: this.timeoutMs > 0 ? AbortSignal.timeout(this.timeoutMs) : undefined,
    }).catch((error: Error) => fail(`${this.target.name}: ${error.message}`));
    const session = res.headers.get("mcp-session-id");
    if (session) this.session = session;
    if (id === null) {
      await res.body?.cancel();
      return null;
    }
    if (!res.ok && !(res.headers.get("content-type") ?? "").includes("json")) {
      fail(`${this.target.name} answered ${res.status}: ${(await res.text()).slice(0, 300)}`);
    }
    return rpcReply(res, id);
  }

  async request(method: string, params: Json): Promise<Json> {
    const id = this.next++;
    const reply = await this.post({ jsonrpc: "2.0", id, method, params }, id);
    const error = reply?.["error"] as { code?: number; message?: string } | undefined;
    if (error) fail(`${this.target.name}: ${error.message ?? JSON.stringify(error)}`);
    return (reply?.["result"] ?? null) as Json;
  }

  async open(): Promise<void> {
    await this.request("initialize", {
      protocolVersion: PROTOCOL,
      capabilities: {},
      clientInfo: { name: "daimyo-tool", version: "1" },
    });
    await this.post({ jsonrpc: "2.0", method: "notifications/initialized" }, null);
  }

  async tools(): Promise<Tool[]> {
    const all: Tool[] = [];
    let cursor: string | undefined;
    do {
      const page = (await this.request("tools/list", cursor ? { cursor } : {})) as {
        tools?: Tool[];
        nextCursor?: string;
      };
      all.push(...(page.tools ?? []));
      cursor = page.nextCursor;
    } while (cursor);
    return all;
  }
}

/** How the harness spells a tool name: lowercase, anything else an underscore. */
function loose(name: string): string {
  return name.toLowerCase().replace(/[^a-z]+/g, "_");
}

/**
 * The tool `wanted` names. Gateway servers prefix their tools (`nextcloud-`),
 * so a name also matches without that prefix, and in the harness's spelling.
 */
function pick(tools: Tool[], grant: string, wanted: string): Tool {
  const exact = tools.find((tool) => tool.name === wanted);
  if (exact) return exact;
  const key = loose(wanted).replace(/^mcp_+/, "");
  const matches = tools.filter((tool) => {
    const name = loose(tool.name);
    return name === key || name.endsWith(`_${key}`) || `${loose(grant)}_${name}` === key;
  });
  const [match] = matches;
  if (match && matches.length === 1) return match;
  if (matches.length > 1) {
    fail(`"${wanted}" matches several tools: ${matches.map((tool) => tool.name).join(", ")}`);
  }
  fail(`No tool "${wanted}" in ${grant}. Run: tool list ${grant}`);
}

// ---------------------------------------------------------------- the file convention

function properties(tool: Tool): Record<string, Json> {
  const schema = tool.inputSchema;
  if (typeof schema !== "object" || schema === null || Array.isArray(schema)) return {};
  const found = schema["properties"];
  if (typeof found !== "object" || found === null || Array.isArray(found)) return {};
  return found;
}

/** Whether a schema is, or offers as one of `anyOf`, the `{"$file"}` object. */
function acceptsFile(schema: Json | undefined): boolean {
  if (typeof schema !== "object" || schema === null || Array.isArray(schema)) return false;
  const own = schema["properties"];
  if (typeof own === "object" && own !== null && !Array.isArray(own) && FILE_KEY in own) return true;
  const options = schema["anyOf"];
  return Array.isArray(options) && options.some((option) => acceptsFile(option));
}

/** The arguments of `tool` that take a file by path. */
function fileArguments(tool: Tool): string[] {
  return Object.entries(properties(tool))
    .filter(([, schema]) => acceptsFile(schema))
    .map(([key]) => key);
}

/** Whether `tool` can save its result to a path (`$out`). */
function savesToFile(tool: Tool): boolean {
  return OUT_KEY in properties(tool);
}

// ---------------------------------------------------------------- call

function scalar(value: string): Json {
  if (value === "true") return true;
  if (value === "false") return false;
  if (value === "null") return null;
  if (/^-?\d+(\.\d+)?$/.test(value)) return Number(value);
  return value;
}

/** One ARG: its key and value, or the file it names. */
function argument(raw: string): [string, Json] | FileArgument {
  const json = /^([\w.-]+):=(.*)$/s.exec(raw);
  if (json) {
    const [, key = "", text = ""] = json;
    try {
      return [key, JSON.parse(text) as Json];
    } catch {
      fail(`${key}:= needs JSON, got: ${text}`);
    }
  }
  const plain = /^([\w.-]+)=(.*)$/s.exec(raw);
  if (!plain) fail(`Arguments look like key=value, key:=JSON, key=@file or key=b64@file. Got: ${raw}`);
  const [, key = "", value = ""] = plain;
  const file = /^(b64)?@(.+)$/.exec(value);
  if (!file) return [key, scalar(value)];
  return { key, path: file[2] ?? "", base64: file[1] !== undefined };
}

/**
 * The value sent for a file argument: `{"$file": <absolute path>}` when the
 * tool takes that argument by path, else the file's text (or base64).
 */
async function fileValue(tool: Tool, file: FileArgument): Promise<Json> {
  const path = resolve(file.path);
  if (!file.base64 && acceptsFile(properties(tool)[file.key])) {
    // The sidecar opens the file; it is not read here. A path it cannot
    // reach comes back as the call's error.
    return { [FILE_KEY]: path };
  }
  const info = await stat(path).catch(() => fail(`No such file: ${file.path}`));
  if (!info.isFile()) fail(`${file.path} is not a file.`);
  if (info.size > INLINE_LIMIT) {
    const takes = fileArguments(tool);
    fail(
      `${file.path} is ${info.size} bytes, too large to pass inside a tool call (limit ${INLINE_LIMIT}). ` +
        (takes.length
          ? `${tool.name} takes a file by path as: ${takes.map((key) => `${key}=@path`).join(", ")}.`
          : `${tool.name} has no argument that takes a file by path.`),
    );
  }
  const bytes = await readFile(path);
  return file.base64 ? bytes.toString("base64") : bytes.toString("utf8");
}

const EXTENSIONS: Record<string, string> = {
  "image/png": ".png",
  "image/jpeg": ".jpg",
  "image/webp": ".webp",
  "image/gif": ".gif",
  "audio/mpeg": ".mp3",
  "audio/wav": ".wav",
  "application/pdf": ".pdf",
  "application/epub+zip": ".epub",
  "application/json": ".json",
  "text/plain": ".txt",
  "text/markdown": ".md",
};

async function write(path: string, data: Uint8Array | string): Promise<{ path: string; bytes: number }> {
  await mkdir(dirname(resolve(path)), { recursive: true });
  const bytes = await Bun.write(path, data);
  return { path, bytes };
}

/** Sets `field` (a dotted path) in a JSON value; returns the old value. */
function swap(root: Json, field: string, replacement: Json): Json | undefined {
  const parts = field.split(".");
  let node = root as Record<string, Json> | null;
  for (const part of parts.slice(0, -1)) {
    const next = node?.[part];
    if (typeof next !== "object" || next === null || Array.isArray(next)) return undefined;
    node = next;
  }
  const last = parts[parts.length - 1] ?? "";
  if (!node || !(last in node)) return undefined;
  const old = node[last];
  node[last] = replacement;
  return old;
}

async function call(args: string[]): Promise<void> {
  const [grant, wanted, ...rest] = args;
  if (!grant || !wanted) {
    fail("Usage: tool call GRANT TOOL [key=value]... [--args JSON] [--to PATH] [--save FIELD=PATH] [--out DIR] [--timeout SEC]");
  }
  let params: Record<string, Json> = {};
  const files: FileArgument[] = [];
  const saves: [string, string][] = [];
  let out = "out/tool";
  let to: string | undefined;
  let timeoutMs = 0;
  for (let i = 0; i < rest.length; i++) {
    const arg = rest[i] ?? "";
    if (arg === "--args") params = { ...params, ...(JSON.parse(rest[++i] ?? "null") as Record<string, Json>) };
    else if (arg === "--out") out = rest[++i] ?? fail("--out needs a directory");
    else if (arg === "--to") to = rest[++i] ?? fail("--to needs a path");
    else if (arg === "--timeout") timeoutMs = Number(rest[++i]) * 1000;
    else if (arg === "--save") {
      const pair = /^([\w.-]+)=(.+)$/.exec(rest[++i] ?? "");
      if (!pair) fail("--save needs FIELD=PATH");
      saves.push([pair[1] ?? "", pair[2] ?? ""]);
    } else {
      const parsed = argument(arg);
      if (Array.isArray(parsed)) params[parsed[0]] = parsed[1];
      else files.push(parsed);
    }
  }

  const mcp = new Mcp(server(grant), timeoutMs);
  await mcp.open();
  const tool = pick(await mcp.tools(), grant, wanted);
  for (const file of files) params[file.key] = await fileValue(tool, file);
  if (to !== undefined) {
    if (!savesToFile(tool)) {
      fail(
        `${tool.name} cannot save its result to a file: it has no file rule, so --to is not available. ` +
          "Call it without --to; --save FIELD=PATH writes one field of a JSON result.",
      );
    }
    params[OUT_KEY] = resolve(to);
  }
  const result = (await mcp.request("tools/call", { name: tool.name, arguments: params })) as {
    content?: Block[];
    isError?: boolean;
  };

  const saved: { path: string; bytes: number; mimeType?: string }[] = [];
  const texts: string[] = [];
  let count = 0;
  const name = (mime: string | undefined, hint?: string) =>
    join(out, hint ? basename(hint) : `${loose(tool.name)}-${++count}${EXTENSIONS[mime ?? ""] ?? ".bin"}`);
  for (const block of result.content ?? []) {
    if (block.type === "text" && block.text !== undefined) texts.push(block.text);
    else if ((block.type === "image" || block.type === "audio") && block.data) {
      saved.push({
        ...(await write(name(block.mimeType), Buffer.from(block.data, "base64"))),
        mimeType: block.mimeType,
      });
    } else if (block.type === "resource" && block.resource) {
      const { blob, text, mimeType, uri } = block.resource;
      const data = blob ? Buffer.from(blob, "base64") : (text ?? "");
      const hint = uri && extname(uri) ? uri.split("/").pop() : undefined;
      saved.push({ ...(await write(name(mimeType, hint), data)), mimeType });
    } else if (block.type === "resource_link" && block.uri) {
      texts.push(`[link] ${block.name ?? ""} ${block.uri}`.trim());
    }
  }

  // A result that is one JSON document can have a field saved as a file:
  // base64 when the document says so (`content_format`, `encoding`) and the
  // value decodes cleanly, text otherwise. The field is replaced by the path.
  let text = texts.join("\n");
  if (saves.length) {
    let doc: Json;
    try {
      doc = JSON.parse(text) as Json;
    } catch {
      fail(`--save needs a JSON result, and ${tool.name} returned text:\n${text.slice(0, 500)}`);
    }
    for (const [field, path] of saves) {
      const value = swap(doc, field, `[saved to ${path}]`);
      if (typeof value !== "string") {
        fail(`The result has no text field "${field}". Fields: ${Object.keys(doc as object).join(", ")}`);
      }
      if (value === "") {
        fail(`"${field}" came back empty, so nothing was saved. ${JSON.stringify(doc).slice(0, 600)}`);
      }
      const record = doc as Record<string, Json>;
      const flags = JSON.stringify([record["content_format"], record["encoding"]]);
      const base64 = flags.includes("base64") && /^[A-Za-z0-9+/=\s]+$/.test(value);
      saved.push(await write(path, base64 ? Buffer.from(value, "base64") : value));
    }
    text = JSON.stringify(doc, null, 2);
  }
  if (text.length > PRINT_LIMIT) {
    const spill = await write(join(out, `${loose(tool.name)}-result.txt`), text);
    text = `${text.slice(0, 2000)}\n… ${text.length} characters in all; the full result is in ${spill.path}`;
  }
  if (text) console.log(text);
  if (saved.length) console.log(JSON.stringify({ saved }, null, 2));
  if (result.isError) process.exit(1);
}

async function list(args: string[]): Promise<void> {
  const [grant] = args;
  if (!grant) {
    for (const entry of servers()) console.log(entry.name);
    const mounted = mounts() ?? [];
    if (mounted.length) {
      console.log("\nmounts (outside the workspace; a file argument or --to may name a path under one):");
      for (const mount of mounted) console.log(`${mount.path}\t${mount.readOnly ? "read-only" : "read and write"}`);
    }
    return;
  }
  const mcp = new Mcp(server(grant), 60_000);
  await mcp.open();
  for (const tool of await mcp.tools()) {
    const summary = (tool.description ?? "").trim().split("\n")[0]?.slice(0, 110) ?? "";
    const takes = fileArguments(tool).map((key) => `${key}=@path`);
    if (savesToFile(tool)) takes.push("--to PATH");
    console.log(`${tool.name}\t${summary}${takes.length ? `\t[file: ${takes.join(", ")}]` : ""}`);
  }
}

async function describe(args: string[]): Promise<void> {
  const [grant, wanted] = args;
  if (!grant || !wanted) fail("Usage: tool describe GRANT TOOL");
  const mcp = new Mcp(server(grant), 60_000);
  await mcp.open();
  const tool = pick(await mcp.tools(), grant, wanted);
  console.log(`${tool.name}\n\n${tool.description ?? ""}\n\nArguments:`);
  console.log(JSON.stringify(tool.inputSchema ?? {}, null, 2));
  const takes = fileArguments(tool);
  if (takes.length) {
    console.log(`\nTakes a file by path: ${takes.map((key) => `${key}=@path`).join(", ")} (the file is sent directly, not through this call).`);
  }
  if (savesToFile(tool)) console.log("\nSaves its result to a file with: --to PATH");
}

// ---------------------------------------------------------------- main

const [command, ...args] = process.argv.slice(2);
const commands: Record<string, (args: string[]) => Promise<void>> = { list, describe, call };
const run = commands[command ?? ""];
if (!run) {
  fail("Usage: tool list [GRANT] | tool describe GRANT TOOL | tool call GRANT TOOL [key=value]… [--to PATH]");
}
await run(args);

/** Streamable HTTP client shared by the tool CLI and the coding harnesses. */
const PROTOCOL = "2025-06-18";
export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
export type Server = { name: string; url: string };
export type Tool = { name: string; description?: string; inputSchema?: Json };

function fail(message: string): never {
  throw new Error(message);
}

/** The JSON-RPC message answering `id`, from a JSON body or an SSE stream. */
async function rpcReply(res: Response, id: number): Promise<Record<string, Json>> {
  const type = res.headers.get("content-type") ?? "";
  if (!type.includes("text/event-stream")) {
    const body = await res.text();
    try {
      const parsed = JSON.parse(body) as Record<string, Json> | Record<string, Json>[];
      const list = Array.isArray(parsed) ? parsed : [parsed];
      const reply = list.find((entry) => entry["id"] === id);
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

export class Mcp {
  private session: string | null = null;
  private next = 1;
  constructor(
    private readonly target: Server,
    private readonly timeoutMs: number,
    private readonly signal?: AbortSignal,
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
      signal: this.signal ?? (this.timeoutMs > 0 ? AbortSignal.timeout(this.timeoutMs) : undefined),
    }).catch((error: Error) => fail(`${this.target.name}: ${error.message}`));
    const session = res.headers.get("mcp-session-id");
    if (session) this.session = session;
    if (!res.ok && id === null) {
      await res.body?.cancel();
      fail(`${this.target.name} answered ${res.status}`);
    }
    if (id === null) {
      await res.body?.cancel();
      return null;
    }
    if (!res.ok && !(res.headers.get("content-type") ?? "").includes("json")) {
      fail(`${this.target.name} answered ${res.status}: ${(await res.text()).slice(0, 300)}`);
    }
    const reply = await rpcReply(res, id);
    if (!res.ok && !reply["error"]) fail(`${this.target.name} answered ${res.status}`);
    return reply;
  }

  async request(method: string, params: Json): Promise<Json> {
    const id = this.next++;
    const reply = await this.post({ jsonrpc: "2.0", id, method, params }, id);
    const error = reply?.["error"] as { code?: number; message?: string } | undefined;
    if (error) fail(`${this.target.name}: ${error.message ?? JSON.stringify(error)}`);
    return (reply?.["result"] ?? null) as Json;
  }

  async open(): Promise<void> {
    const init = await this.request("initialize", {
      protocolVersion: PROTOCOL,
      capabilities: {},
      clientInfo: { name: "daimyo-tool", version: "1" },
    });
    if (!init || typeof init !== "object" || Array.isArray(init) || typeof init["protocolVersion"] !== "string") {
      fail("Invalid MCP initialization reply");
    }
    await this.post({ jsonrpc: "2.0", method: "notifications/initialized" }, null);
  }

  async close(): Promise<void> {
    if (!this.session) return;
    const res = await fetch(this.target.url, {
      method: "DELETE",
      headers: { "mcp-session-id": this.session, "mcp-protocol-version": PROTOCOL },
      signal: AbortSignal.timeout(1_000),
    });
    await res.body?.cancel();
  }

  async tools(): Promise<Tool[]> {
    const all: Tool[] = [];
    let cursor: string | undefined;
    do {
      const page = (await this.request("tools/list", cursor ? { cursor } : {})) as {
        tools?: Tool[];
        nextCursor?: string;
      };
      if (!Array.isArray(page?.tools)) fail("Invalid MCP tools/list reply");
      all.push(...page.tools);
      cursor = page.nextCursor;
    } while (cursor);
    return all;
  }
}

/** Check the local sidecar endpoints before handing a prompt to a CLI. */
export async function checkMcpServers(servers: Server[], required: readonly string[], signal: AbortSignal): Promise<void> {
  if (!required.length) return;
  const deadline = AbortSignal.any([signal, AbortSignal.timeout(30_000)]);
  await Promise.all(required.map(async (name) => {
    const server = servers.find((s) => s.name === name);
    if (!server) throw new Error(`Required MCP server unavailable: ${name}`);
    const client = new Mcp(server, 0, deadline);
    try {
      await client.open();
      await client.tools();
    } catch (cause) {
      signal.throwIfAborted();
      throw new Error(`Required MCP server unavailable: ${name}`, { cause });
    } finally {
      await client.close().catch(() => {});
    }
  }));
}

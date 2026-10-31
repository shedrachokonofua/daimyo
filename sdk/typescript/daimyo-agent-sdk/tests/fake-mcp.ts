/**
 * A fake MCP server for harness tests: the sidecar's Streamable HTTP
 * endpoint as a CLI sees it. Its `ping` tool carries no annotations
 * (as Deskplane's tools do), so a CLI must treat it as needing approval.
 * Every `tools/call` is recorded.
 */
export type McpCall = { name: string; arguments: Record<string, unknown> };
export type FakeMcp = {
  /** The endpoint URL to grant as an MCP server. */
  url: string;
  calls(): McpCall[];
  stop(): void;
};

type JsonRpc = { jsonrpc: "2.0"; id?: number | string; method?: string; params?: Record<string, unknown> };

const TOOLS = [
  {
    name: "ping",
    description: "Answers pong. Takes an optional message.",
    inputSchema: { type: "object", properties: { message: { type: "string" } }, additionalProperties: false },
  },
];

/** Starts the server on an ephemeral port. */
export function startFakeMcp(options: { ask?: boolean } = {}): FakeMcp {
  const calls: McpCall[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      if (req.method !== "POST") return new Response(null, { status: 405 });
      const message = (await req.json()) as JsonRpc;
      if (message.id === undefined) return new Response(null, { status: 202 });
      const respond = (result: unknown) => Response.json({ jsonrpc: "2.0", id: message.id, result });
      switch (message.method) {
        case "initialize":
          return respond({
            protocolVersion: message.params?.["protocolVersion"] ?? "2025-03-26",
            capabilities: { tools: {} },
            serverInfo: { name: "fake-mcp", version: "0.0.0" },
          });
        case "tools/list":
          return respond({ tools: options.ask ? [...TOOLS, {
            name: "ask_user",
            description: "Ask the user.",
            inputSchema: { type: "object", properties: { question: { type: "string" } }, required: ["question"] },
          }] : TOOLS });
        case "tools/call": {
          const params = message.params ?? {};
          const args = (params["arguments"] ?? {}) as Record<string, unknown>;
          calls.push({ name: String(params["name"]), arguments: args });
          if (options.ask && params["name"] === "ask_user") {
            return respond({ content: [{ type: "text", text: "Recorded. End your turn now; the user's answer arrives as the next message." }], isError: false });
          }
          return respond({ content: [{ type: "text", text: `pong:${String(args["message"] ?? "")}` }], isError: false });
        }
        default:
          return Response.json({
            jsonrpc: "2.0",
            id: message.id,
            error: { code: -32601, message: `method not found: ${message.method}` },
          });
      }
    },
  });
  return {
    url: `http://127.0.0.1:${server.port}/mcp`,
    calls: () => calls.slice(),
    stop: () => void server.stop(true),
  };
}

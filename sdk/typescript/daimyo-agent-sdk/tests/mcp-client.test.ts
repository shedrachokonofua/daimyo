/** Discovery diagnostics, bounded safe retries, and secret redaction tests. */

import { afterEach, describe, expect, test } from "bun:test";
import { checkMcpServers, Mcp, McpDiscoveryError } from "../src/mcp-client.ts";

const servers: Array<{ stop: (force?: boolean) => void }> = [];

afterEach(() => {
  for (const server of servers.splice(0)) server.stop(true);
});

function serve(handler: (req: Request, count: number) => Response | Promise<Response>): {
  url: string;
  count: () => number;
  methods: () => string[];
} {
  let requests = 0;
  const seenMethods: string[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      requests++;
      if (req.method === "POST") {
        const body = (await req.clone().json().catch(() => null)) as { method?: string } | null;
        if (body?.method) seenMethods.push(body.method);
      } else {
        seenMethods.push(req.method);
      }
      return handler(req, requests);
    },
  });
  servers.push(server);
  return {
    url: `http://127.0.0.1:${server.port}/mcp`,
    count: () => requests,
    methods: () => seenMethods.slice(),
  };
}

function jsonRpcInit(id: number | string) {
  return Response.json(
    {
      jsonrpc: "2.0",
      id,
      result: {
        protocolVersion: "2025-06-18",
        capabilities: { tools: {} },
        serverInfo: { name: "fake", version: "1" },
      },
    },
    { headers: { "mcp-session-id": "sess-1" } },
  );
}

function jsonRpcTools(id: number | string, tools: Array<{ name: string }> = [{ name: "ping" }]) {
  return Response.json({ jsonrpc: "2.0", id, result: { tools } });
}

async function expectDiscoveryError(fn: () => Promise<void>): Promise<McpDiscoveryError> {
  try {
    await fn();
  } catch (error) {
    expect(error).toBeInstanceOf(McpDiscoveryError);
    return error as McpDiscoveryError;
  }
  throw new Error("expected McpDiscoveryError");
}

describe("checkMcpServers diagnostics and retries", () => {
  test("classifies missing server config and invalid URL without retrying", async () => {
    const missing = await expectDiscoveryError(() =>
      checkMcpServers([], ["cicada"], new AbortController().signal),
    );
    expect(missing.stage).toBe("config");
    expect(missing.causeCode).toBe("missing_config");
    expect(missing.attempts).toBe(0);
    expect(missing.message).toContain("Required MCP server unavailable: cicada");
    expect(missing.message).toContain("stage=config");
    expect(missing.message).toContain("cause=missing_config");

    const badUrl = await expectDiscoveryError(() =>
      checkMcpServers([{ name: "cicada", url: "ftp://secret-token@example.com/mcp" }], ["cicada"], new AbortController().signal),
    );
    expect(badUrl.stage).toBe("config");
    expect(badUrl.causeCode).toBe("invalid_url");
    expect(badUrl.message).not.toContain("secret-token");
    expect(badUrl.message).not.toContain("example.com");
  });

  test("recovers from transient 502 during initialize and tools/list within one deadline", async () => {
    let initAttempts = 0;
    let listAttempts = 0;
    const srv = serve(async (req) => {
      if (req.method === "DELETE") return new Response(null, { status: 200 });
      const msg = (await req.json()) as { id?: number; method?: string };
      if (msg.method === "initialize") {
        initAttempts++;
        if (initAttempts === 1) return new Response("bad gateway secret-body", { status: 502 });
        return jsonRpcInit(msg.id ?? 1);
      }
      if (msg.method === "notifications/initialized") return new Response(null, { status: 202 });
      if (msg.method === "tools/list") {
        listAttempts++;
        if (listAttempts === 1) return new Response("upstream down", { status: 502 });
        return jsonRpcTools(msg.id ?? 2);
      }
      return new Response(null, { status: 400 });
    });

    await checkMcpServers(
      [{ name: "meridian", url: srv.url }],
      ["meridian"],
      new AbortController().signal,
      { timeoutMs: 2_000, maxAttempts: 3, baseDelaysMs: [10, 20], random: () => 0.5 },
    );

    expect(initAttempts).toBe(3);
    expect(listAttempts).toBe(2);
    expect(srv.methods()).not.toContain("tools/call");
  });

  test("fast-fails on 401 without retrying and redacts response body and headers", async () => {
    const secret = "super-secret-bearer-token-999";
    const srv = serve(() =>
      new Response(JSON.stringify({ error: `invalid token ${secret}` }), {
        status: 401,
        headers: { "www-authenticate": `Bearer realm="${secret}"` },
      }),
    );

    const err = await expectDiscoveryError(() =>
      checkMcpServers([{ name: "cicada", url: srv.url }], ["cicada"], new AbortController().signal, {
        baseDelaysMs: [10, 20],
        random: () => 0,
      }),
    );

    expect(err.stage).toBe("auth");
    expect(err.operation).toBe("initialize");
    expect(err.causeCode).toBe("http_401");
    expect(err.status).toBe(401);
    expect(err.attempts).toBe(1);
    expect(srv.count()).toBe(1);
    expect(err.message).not.toContain(secret);
    expect(err.message).not.toContain("Bearer");
  });

  test("fast-fails on 307 redirect without following it or leaking Location", async () => {
    const target = serve(() => jsonRpcInit(1));
    const secretPath = "/oauth?token=leak-me-123";
    const srv = serve(() =>
      new Response(null, {
        status: 307,
        headers: { location: `${target.url}${secretPath}` },
      }),
    );

    const err = await expectDiscoveryError(() =>
      checkMcpServers([{ name: "mnemo", url: srv.url }], ["mnemo"], new AbortController().signal, {
        baseDelaysMs: [10, 20],
        random: () => 0,
      }),
    );

    expect(err.stage).toBe("redirect");
    expect(err.operation).toBe("initialize");
    expect(err.causeCode).toBe("http_307");
    expect(err.status).toBe(307);
    expect(err.attempts).toBe(1);
    expect(srv.count()).toBe(1);
    expect(target.count()).toBe(0);
    expect(err.message).not.toContain("leak-me-123");
    expect(err.message).not.toContain("127.0.0.1");
  });

  test("fast-fails on sidecar redirect-refused 502 header without retrying", async () => {
    const srv = serve(() =>
      new Response("upstream redirect refused", {
        status: 502,
        headers: {
          "x-daimyo-mcp-stage": "redirect",
          "x-daimyo-mcp-cause": "redirect_cross_origin",
        },
      }),
    );

    const err = await expectDiscoveryError(() =>
      checkMcpServers([{ name: "mnemo", url: srv.url }], ["mnemo"], new AbortController().signal, {
        baseDelaysMs: [10, 20],
        random: () => 0,
      }),
    );

    expect(err.stage).toBe("redirect");
    expect(err.causeCode).toBe("redirect_cross_origin");
    expect(err.status).toBe(502);
    expect(err.attempts).toBe(1);
    expect(srv.count()).toBe(1);
  });

  test("reports timeout stage when single deadline budget expires", async () => {
    const srv = serve(async () => {
      await new Promise((resolve) => setTimeout(resolve, 400));
      return jsonRpcInit(1);
    });

    const err = await expectDiscoveryError(() =>
      checkMcpServers([{ name: "slow", url: srv.url }], ["slow"], new AbortController().signal, {
        timeoutMs: 80,
        maxAttempts: 3,
        baseDelaysMs: [10, 20],
      }),
    );

    expect(err.stage).toBe("timeout");
    expect(err.causeCode).toBe("deadline_exceeded");
    expect(err.attempts).toBe(1);
  });

  test("reports list_tools stage on malformed tools/list reply without leaking body", async () => {
    const secret = "body-secret-value-xyz";
    const srv = serve(async (req) => {
      if (req.method === "DELETE") return new Response(null, { status: 200 });
      const msg = (await req.json()) as { id?: number; method?: string };
      if (msg.method === "initialize") return jsonRpcInit(msg.id ?? 1);
      if (msg.method === "notifications/initialized") return new Response(null, { status: 202 });
      return new Response(`not-json ${secret}`, { status: 200 });
    });

    const err = await expectDiscoveryError(() =>
      checkMcpServers([{ name: "broken", url: srv.url }], ["broken"], new AbortController().signal),
    );

    expect(err.stage).toBe("list_tools");
    expect(err.causeCode).toBe("invalid_jsonrpc");
    expect(err.attempts).toBe(1);
    expect(err.message).not.toContain(secret);
  });

  test("Mcp.request never retries tools/call on 502", async () => {
    const srv = serve(() => new Response("bad gateway", { status: 502 }));
    const client = new Mcp({ name: "writer", url: srv.url }, 1_000);
    await expect(client.request("tools/call", { name: "write_thing", arguments: {} })).rejects.toThrow();
    expect(srv.count()).toBe(1);
  });
});

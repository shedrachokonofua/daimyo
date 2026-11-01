/**
 * The harness runner reads each alias's context window and output cap from the
 * gateway's model list before it builds the omp driver (spec §6.3). A gateway
 * that does not answer leaves the limits unknown and never fails the pod.
 */
import { afterEach, describe, expect, spyOn, test } from "bun:test";
import { parseHarnessConfig, type HarnessKind } from "../src/harness/config.ts";
import { fetchModelLimits, resolveModelLimits } from "../src/harness/runner.ts";

let server: Bun.Server<undefined> | undefined;

afterEach(() => {
  server?.stop(true);
  server = undefined;
});

function gateway(handler: (req: Request) => Response | Promise<Response>): string {
  server = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch: handler });
  return `http://127.0.0.1:${server.port}/v1`;
}

function config(kind: HarnessKind) {
  return parseHarnessConfig({
    harness: {
      kind,
      model: "moira/strong",
      tools: { bash: false, files: false, web: false },
      operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
    },
  });
}

describe("fetchModelLimits", () => {
  test("reads max_input_tokens and max_output_tokens per alias with the placeholder key", async () => {
    let seen: { path: string; authorization: string | null } | undefined;
    const base = gateway((req) => {
      seen = { path: new URL(req.url).pathname, authorization: req.headers.get("authorization") };
      return Response.json({
        object: "list",
        data: [
          { id: "moira/strong", object: "model", max_input_tokens: 272_000, max_output_tokens: 128_000 },
          { id: "routeway/glm-5.3-flash-uncensored", object: "model", max_input_tokens: 262_144 },
        ],
      });
    });
    const limits = await fetchModelLimits(base);
    expect(seen).toEqual({ path: "/v1/models", authorization: "Bearer daimyo-sidecar" });
    expect(limits.get("moira/strong")).toEqual({ contextWindow: 272_000, maxOutputTokens: 128_000 });
    expect(limits.get("routeway/glm-5.3-flash-uncensored")).toEqual({ contextWindow: 262_144 });
  });

  test("only positive integers count; null, zero, fractions and strings stay unknown", async () => {
    const base = gateway(() => Response.json({
      data: [
        { id: "a", max_input_tokens: null, max_output_tokens: 0 },
        { id: "b", max_input_tokens: 1.5, max_output_tokens: "4096" },
        { id: "c", max_input_tokens: -1 },
        { object: "model", max_input_tokens: 1000 },
        "junk",
      ],
    }));
    const limits = await fetchModelLimits(base);
    expect([...limits]).toEqual([["a", {}], ["b", {}], ["c", {}]]);
  });

  test.each([
    ["an error status", () => new Response("denied", { status: 403 })],
    ["a body that is not JSON", () => new Response("<html>")],
    ["a body without a data array", () => Response.json({ error: "nope" })],
  ])("%s yields no limits and a warning", async (_name, respond) => {
    const warn = spyOn(console, "warn").mockImplementation(() => undefined);
    try {
      const limits = await fetchModelLimits(gateway(respond));
      expect(limits.size).toBe(0);
      expect(warn).toHaveBeenCalledTimes(1);
      expect(String(warn.mock.calls[0]?.[0])).toContain("model limits unavailable");
    } finally {
      warn.mockRestore();
    }
  });

  test("an unreachable gateway yields no limits", async () => {
    const warn = spyOn(console, "warn").mockImplementation(() => undefined);
    try {
      expect((await fetchModelLimits("http://127.0.0.1:1/v1")).size).toBe(0);
      expect(warn).toHaveBeenCalledTimes(1);
    } finally {
      warn.mockRestore();
    }
  });

  test("a gateway slower than the timeout yields no limits", async () => {
    const warn = spyOn(console, "warn").mockImplementation(() => undefined);
    try {
      // The gateway never answers; the real AbortSignal.timeout under test is what ends the wait.
      const base = gateway(() => new Promise<Response>(() => undefined));
      expect((await fetchModelLimits(base, 50)).size).toBe(0);
      expect(warn).toHaveBeenCalledTimes(1);
    } finally {
      warn.mockRestore();
    }
  });
});

describe("resolveModelLimits", () => {
  test("asks the gateway for omp", async () => {
    const base = gateway(() => Response.json({ data: [{ id: "moira/strong", max_input_tokens: 272_000 }] }));
    expect((await resolveModelLimits(config("omp"), base)).get("moira/strong")).toEqual({ contextWindow: 272_000 });
  });

  test("makes no request for Claude Code, which has no limits to write", async () => {
    let calls = 0;
    const base = gateway(() => {
      calls += 1;
      return Response.json({ data: [] });
    });
    expect((await resolveModelLimits(config("claude-code"), base)).size).toBe(0);
    expect(calls).toBe(0);
  });
});

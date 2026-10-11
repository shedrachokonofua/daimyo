/** workflow-runner tests: call polls keep the step path one segment, and a script returns an object (§11.5). */

import { describe, expect, test } from "bun:test";
import { durableCall, scriptOutput } from "../src/workflow-runner.ts";

type Seen = { method: string; path: string; body: unknown };

/** A stub Daimyo API answering each request with the next scripted outcome. */
function serveScriptCalls(outcomes: unknown[]): {
  baseUrl: string;
  seen: Seen[];
  close: () => void;
} {
  const seen: Seen[] = [];
  let next = 0;
  const server = Bun.serve({
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      seen.push({
        method: req.method,
        path: url.pathname,
        body: await req.json(),
      });
      const outcome = outcomes[Math.min(next, outcomes.length - 1)];
      next += 1;
      return Response.json(outcome);
    },
  });
  return {
    baseUrl: `http://127.0.0.1:${server.port}`,
    seen,
    close: () => server.stop(true),
  };
}

const SCOPE = { org: "seven30", project: "marrow" };
const CALLS = "/v1/orgs/seven30/projects/marrow/workflow-runs/script-calls";

describe("durableCall", () => {
  test("polls a root-phase step path as one encoded segment", async () => {
    // A past `dueAt` makes the poll immediate; the first answer is the
    // not-done outcome a real approval or timer returns.
    const stub = serveScriptCalls([
      { stepPath: "./1", done: false, approvalId: "01JAPPROVAL", dueAt: "2020-01-01T00:00:00Z" },
      { stepPath: "./1", done: true, output: { decision: "approve", values: {} } },
    ]);
    process.env.DAIMYO_API_URL = stub.baseUrl;
    try {
      const output = await durableCall(SCOPE, "01JRUN", { phase: ".", index: 1 }, {
        kind: "approval",
        title: "continue?",
        assignees: ["user:e2e"],
        decisions: ["approve", "reject"],
      });
      expect(output).toEqual({ decision: "approve", values: {} });
      expect(stub.seen.length).toBe(2);
      expect(stub.seen[0]!.path).toBe(CALLS);
      // Unencoded, "./1" reaches the wire as ".../script-calls/1" (the URL
      // parser folds "/./" away) and misses the step; encoded, it stays one
      // segment the server percent-decodes back to "./1".
      expect(stub.seen[1]!.path).toBe(`${CALLS}/.%2F1`);
    } finally {
      delete process.env.DAIMYO_API_URL;
      stub.close();
    }
  });

  test("polls a phase step path as one encoded segment", async () => {
    const stub = serveScriptCalls([
      { stepPath: "review/2", done: false, taskId: "01JTASK", dueAt: "2020-01-01T00:00:00Z" },
      { stepPath: "review/2", done: true, output: { echo: { text: "hi" } } },
    ]);
    process.env.DAIMYO_API_URL = stub.baseUrl;
    try {
      const output = await durableCall(SCOPE, "01JRUN", { phase: "review", index: 2 }, {
        kind: "agent",
        agent: "echo",
        operation: "say",
        input: { text: "hi" },
      });
      expect(output).toEqual({ echo: { text: "hi" } });
      // Unencoded, "review/2" is two path segments and matches no route.
      expect(stub.seen[1]!.path).toBe(`${CALLS}/review%2F2`);
      expect(stub.seen[1]!.body).toEqual({ workflowRunId: "01JRUN" });
    } finally {
      delete process.env.DAIMYO_API_URL;
      stub.close();
    }
  });
});

describe("scriptOutput", () => {
  test("passes a JSON object through", () => {
    expect(scriptOutput({ echo: 1 })).toEqual({ echo: 1 });
  });

  test("names the rule for any other return value", () => {
    expect(() => scriptOutput(1)).toThrow("the script must return a JSON object, not number");
    expect(() => scriptOutput(undefined)).toThrow("not undefined");
    expect(() => scriptOutput(null)).toThrow("not null");
    expect(() => scriptOutput([1])).toThrow("not an array");
  });
});

describe("rejected script calls", () => {
  test("a key reused by another call fails the run with its class and reason", async () => {
    // The key-collision answer the engine gives (§11.5): invalid-input with the
    // `script-key-reused` reason and the call's step path.
    const problem = {
      type: "https://daimyo.home.shdr.ch/errors/invalid-input",
      title: "Invalid input",
      status: 422,
      detail: "the call key was already used by a different call",
      errors: ["script-key-reused: ./1"],
    };
    const server = Bun.serve({
      port: 0,
      fetch: () =>
        new Response(JSON.stringify(problem), {
          status: 422,
          headers: { "content-type": "application/problem+json" },
        }),
    });
    process.env.DAIMYO_API_URL = `http://127.0.0.1:${server.port}`;
    try {
      await expect(
        durableCall(SCOPE, "01JRUN", { phase: ".", index: 1 }, { kind: "sleep", duration: "1s" }),
      ).rejects.toThrow(
        "invalid-input: script-key-reused: the call key was already used by a different call",
      );
    } finally {
      delete process.env.DAIMYO_API_URL;
      server.stop(true);
    }
  });
});

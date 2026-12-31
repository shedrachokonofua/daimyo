/** workflow-runner tests: call polls keep the step path one segment, a script returns an object, the script clock replays, and a run ended under the runner ends it canceled (§11.5). */

import { describe, expect, test } from "bun:test";
import { TaskCanceled } from "../src/events.ts";
import {
  ScriptCallError,
  durableCall,
  parseAgentRef,
  retryPolicy,
  runScript,
  scriptOutput,
} from "../src/workflow-runner.ts";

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

test("waitEvent reports a keyed event subscription and polls for its event", async () => {
  const event = { type: "deploy", data: { ready: true } };
  const stub = serveScriptCalls([
    { stepPath: "./deployed", done: false, dueAt: "2020-01-01T00:00:00Z" },
    { stepPath: "./deployed", done: false, dueAt: "2020-01-01T00:00:00Z" },
    { stepPath: "./deployed", done: true, output: event },
  ]);
  process.env.DAIMYO_API_URL = stub.baseUrl;
  try {
    expect(await runScript(SCOPE, {
      workflowRunId: "01JRUN", language: "typescript", concurrency: 2,
      input: {}, seed: "seed", startedAt: "2026-10-11T00:00:00Z",
      source: `return await waitEvent({type: "deploy", subject: "deploy", filter: "event.data.ready == true", timeout: "1m", key: "deployed"});`,
    })).toEqual(event);
    expect(stub.seen[0]!.body).toEqual({
      workflowRunId: "01JRUN", site: {phase: ".", index: 0, key: "deployed"},
      call: {kind: "waitEvent", type: "deploy", subject: "deploy", filter: "event.data.ready == true", timeout: "1m"},
    });
    expect(stub.seen.slice(1).map(({path, body}) => ({path, body}))).toEqual([
      {path: `${CALLS}/.%2Fdeployed`, body: {workflowRunId: "01JRUN"}},
      {path: `${CALLS}/.%2Fdeployed`, body: {workflowRunId: "01JRUN"}},
    ]);
  } finally {
    delete process.env.DAIMYO_API_URL;
    stub.close();
  }
});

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

describe("parseAgentRef and cross-project agent() calls", () => {
  test("parses same-project and cross-project agent refs and rejects malformed ones", () => {
    expect(parseAgentRef("echo/say")).toEqual({ agent: "echo", operation: "say" });
    expect(parseAgentRef("foundry/judgment/review")).toEqual({
      agent: "foundry/judgment",
      operation: "review",
    });
    for (const bad of ["", "echo", "/say", "echo/", "proj//op", "a/b/c/d"]) {
      expect(() => parseAgentRef(bad)).toThrow(
        "is not <agent>/<operation> or <project>/<agent>/<operation>",
      );
    }
  });

  test("runScript preserves the project prefix in cross-project agent('proj/agent/op') calls", async () => {
    const stub = serveScriptCalls([
      { stepPath: "./local", done: true, output: { ok: "local" } },
      { stepPath: "./remote", done: true, output: { ok: "remote" } },
    ]);
    process.env.DAIMYO_API_URL = stub.baseUrl;
    try {
      const result = await runScript(SCOPE, {
        workflowRunId: "01JRUN",
        language: "typescript",
        concurrency: 2,
        input: { item: 1 },
        seed: "seed",
        startedAt: "2026-10-11T00:00:00Z",
        source: [
          `const a = await agent("echo/say", input, { key: "local" });`,
          `const b = await agent("foundry/judgment/review", input, { key: "remote", endpoint: "stable", timeout: "5m" });`,
          `return { a, b };`,
        ].join("\n"),
      });
      expect(result).toEqual({ a: { ok: "local" }, b: { ok: "remote" } });
      expect(stub.seen).toHaveLength(2);
      expect(stub.seen[0]!.body).toEqual({
        workflowRunId: "01JRUN",
        site: { phase: ".", index: 0, key: "local" },
        call: { kind: "agent", agent: "echo", operation: "say", input: { item: 1 } },
      });
      expect(stub.seen[1]!.body).toEqual({
        workflowRunId: "01JRUN",
        site: { phase: ".", index: 1, key: "remote" },
        call: {
          kind: "agent",
          agent: "foundry/judgment",
          operation: "review",
          input: { item: 1 },
          endpoint: "stable",
          timeout: "5m",
        },
      });
    } finally {
      delete process.env.DAIMYO_API_URL;
      stub.close();
    }
  });

  test("runScript forwards per-task model and reasoningEffort in TS and Python", async () => {
    const stub = serveScriptCalls([
      { stepPath: "./f0", done: true, output: { ok: "ts" } },
      { stepPath: "./f1", done: true, output: { ok: "py" } },
    ]);
    process.env.DAIMYO_API_URL = stub.baseUrl;
    try {
      const tsResult = await runScript(SCOPE, {
        workflowRunId: "01JRUN",
        language: "typescript",
        concurrency: 4,
        input: { q: "x" },
        seed: "01JRUN",
        startedAt: "2026-10-10T00:00:00.000Z",
        source: `return await agent("foundry-forecaster/forecast", input, { key: "f0", model: "moira/frontier", reasoningEffort: "high" });`,
      });
      expect(tsResult).toEqual({ ok: "ts" });
      expect(stub.seen[0]!.body).toEqual({
        workflowRunId: "01JRUN",
        site: { phase: ".", index: 0, key: "f0" },
        call: {
          kind: "agent",
          agent: "foundry-forecaster",
          operation: "forecast",
          input: { q: "x" },
          model: "moira/frontier",
          reasoningEffort: "high",
        },
      });

      const pyResult = await runScript(SCOPE, {
        workflowRunId: "01JRUN",
        language: "python",
        concurrency: 4,
        input: { q: "y" },
        seed: "01JRUN",
        startedAt: "2026-10-10T00:00:00.000Z",
        source: `return await agent("foundry-forecaster/forecast", input, {"key": "f1", "model": "moira/balanced", "reasoning_effort": "medium"})`,
      });
      expect(pyResult).toEqual({ ok: "py" });
      expect(stub.seen[1]!.body).toEqual({
        workflowRunId: "01JRUN",
        site: { phase: ".", index: 0, key: "f1" },
        call: {
          kind: "agent",
          agent: "foundry-forecaster",
          operation: "forecast",
          input: { q: "y" },
          model: "moira/balanced",
          reasoningEffort: "medium",
        },
      });
    } finally {
      delete process.env.DAIMYO_API_URL;
      stub.close();
    }
  });

  test("runScript forwards classified retry options in TS and Python", async () => {
    const stub = serveScriptCalls([
      { stepPath: "./r0", done: true, output: { ok: "ts" } },
      { stepPath: "./r1", done: true, output: { ok: "py" } },
    ]);
    process.env.DAIMYO_API_URL = stub.baseUrl;
    try {
      const retry = {
        maxAttempts: 3,
        backoff: { initial: "2s", max: "10s" },
        retryOn: ["start", "crash", "lost"],
      };
      await runScript(SCOPE, {
        workflowRunId: "01JRUN",
        language: "typescript",
        concurrency: 2,
        input: {},
        seed: "01JRUN",
        startedAt: "2026-10-10T00:00:00.000Z",
        source: `return await agent("echo/say", {}, { key: "r0", retry: ${JSON.stringify(retry)} });`,
      });
      expect(stub.seen[0]!.body).toEqual({
        workflowRunId: "01JRUN",
        site: { phase: ".", index: 0, key: "r0" },
        call: { kind: "agent", agent: "echo", operation: "say", input: {}, retry },
      });

      await runScript(SCOPE, {
        workflowRunId: "01JRUN",
        language: "python",
        concurrency: 2,
        input: {},
        seed: "01JRUN",
        startedAt: "2026-10-10T00:00:00.000Z",
        source: `return await agent("echo/say", {}, {"key": "r1", "retry": {"maxAttempts": 3, "backoff": {"initial": "2s", "max": "10s"}, "retryOn": ["start", "crash", "lost"]}})`,
      });
      expect(stub.seen[1]!.body).toEqual({
        workflowRunId: "01JRUN",
        site: { phase: ".", index: 0, key: "r1" },
        call: { kind: "agent", agent: "echo", operation: "say", input: {}, retry },
      });
    } finally {
      delete process.env.DAIMYO_API_URL;
      stub.close();
    }
  });

  test("durableCall preserves structured failureReason and taskState on ScriptCallError", async () => {
    const server = Bun.serve({
      port: 0,
      fetch() {
        return Response.json(
          {
            type: "https://daimyo.home.shdr.ch/errors/invalid-input",
            detail: "the agent call failed",
            errors: ["agent task 01JTASK failed"],
            failureReason: "schema",
            taskState: "failed",
          },
          { status: 422 },
        );
      },
    });
    process.env.DAIMYO_API_URL = `http://127.0.0.1:${server.port}`;
    try {
      let caught: unknown;
      try {
        await durableCall(SCOPE, "01JRUN", { phase: ".", index: 0 }, {
          kind: "agent",
          agent: "echo",
          operation: "say",
          input: {},
        });
      } catch (err) {
        caught = err;
      }
      expect(caught).toBeInstanceOf(ScriptCallError);
      const err = caught as ScriptCallError;
      expect(err.status).toBe(422);
      expect(err.kind).toBe("invalid-input");
      expect(err.failureReason).toBe("schema");
      expect(err.taskState).toBe("failed");
      expect(err.message).toContain("the agent call failed");
    } finally {
      delete process.env.DAIMYO_API_URL;
      server.stop(true);
    }
  });

  test("durableCall handles object schema validation errors without throwing TypeError", async () => {
    const server = Bun.serve({
      port: 0,
      fetch() {
        return Response.json(
          {
            type: "https://daimyo.home.shdr.ch/errors/invalid-input",
            detail: "input does not match the schema",
            errors: [{ path: "/x", message: "missing required property" }],
            code: "schema-error",
          },
          { status: 422 },
        );
      },
    });
    process.env.DAIMYO_API_URL = `http://127.0.0.1:${server.port}`;
    try {
      const err = (await durableCall(SCOPE, "01JRUN", { phase: ".", index: 0 }, {
        kind: "agent",
        agent: "echo",
        operation: "say",
        input: {},
      }).catch((e: unknown) => e)) as ScriptCallError;
      expect(err).toBeInstanceOf(ScriptCallError);
      expect(err.code).toBe("schema-error");
      expect(err.message).toContain("missing required property");
    } finally {
      delete process.env.DAIMYO_API_URL;
      server.stop(true);
    }
  });

  test("non-terminal 409 (revision-not-ready) throws ScriptCallError instead of TaskCanceled", async () => {
    const server = Bun.serve({
      port: 0,
      fetch() {
        return Response.json(
          {
            type: "https://daimyo.home.shdr.ch/errors/revision-not-ready",
            status: 409,
            detail: "revision is not ready",
          },
          { status: 409 },
        );
      },
    });
    process.env.DAIMYO_API_URL = `http://127.0.0.1:${server.port}`;
    try {
      const err = await durableCall(SCOPE, "01JRUN", { phase: ".", index: 0 }, {
        kind: "agent",
        agent: "echo",
        operation: "say",
        input: {},
      }).catch((e: unknown) => e);
      expect(err).toBeInstanceOf(ScriptCallError);
      expect(err).not.toBeInstanceOf(TaskCanceled);
      expect((err as ScriptCallError).kind).toBe("revision-not-ready");
    } finally {
      delete process.env.DAIMYO_API_URL;
      server.stop(true);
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

/** A stub engine that records each call's completion and answers a repeated call from the record (§11.5). */
function serveRecordingEngine(): { baseUrl: string; close: () => void } {
  const recorded = new Map<string, Record<string, unknown>>();
  let ticks = 0;
  const server = Bun.serve({
    port: 0,
    async fetch(req) {
      const body = (await req.json()) as { site: { phase: string; index: number; key?: string } };
      const id = JSON.stringify(body.site);
      if (!recorded.has(id)) {
        ticks += 1;
        recorded.set(id, {
          stepPath: `${body.site.phase}/${body.site.key ?? body.site.index}`,
          done: true,
          output: {},
          completedAt: new Date(Date.parse(START) + ticks * 2000).toISOString(),
        });
      }
      return Response.json(recorded.get(id));
    },
  });
  return { baseUrl: `http://127.0.0.1:${server.port}`, close: () => server.stop(true) };
}

const START = "2026-10-11T00:00:00.000Z";

describe("script clock", () => {
  test("a restarted runner reads the same Date.now and Math.random for the same calls", async () => {
    const engine = serveRecordingEngine();
    process.env.DAIMYO_API_URL = engine.baseUrl;
    const hostBefore = Date.now();
    const input = {
      workflowRunId: "01JRUN",
      language: "typescript" as const,
      source: [
        "const before = Date.now();",
        "await agent('echo/say', { text: 'stamp ' + before }, { key: 'clock' });",
        "const after = Date.now();",
        "await sleep('1s');",
        "return { before, after, later: Date.now(), random: Math.random() };",
      ].join("\n"),
      concurrency: 2,
      input: {},
      seed: "01JRUN",
      startedAt: START,
    };
    try {
      const first = await runScript(SCOPE, input);
      expect(first).toEqual({
        before: Date.parse(START),
        after: Date.parse(START) + 2000,
        later: Date.parse(START) + 4000,
        random: expect.any(Number),
      });
      // The runner restarts later on the host clock. The replay must read the
      // same values, and the host clock must be back in place afterwards.
      const realNow = Date.now;
      Date.now = () => realNow() + 60_000;
      try {
        expect(await runScript(SCOPE, input)).toEqual(first);
      } finally {
        Date.now = realNow;
      }
      expect(Math.abs(Date.now() - hostBefore)).toBeLessThan(5000);
    } finally {
      delete process.env.DAIMYO_API_URL;
      engine.close();
    }
  });

  test("new Date() with no arguments reads the script clock; other forms and Date's statics are the host's", async () => {
    const engine = serveRecordingEngine();
    process.env.DAIMYO_API_URL = engine.baseUrl;
    const hostDate = Date;
    try {
      const script = [
        "const viaCtor = new Date().getTime();",
        "await agent('echo/say', { text: 'stamp' }, { key: 'clock' });",
        "return {",
        "  viaCtor,",
        "  after: new Date().toISOString(),",
        "  fixed: new Date(2020, 0, 1).getTime(),",
        "  parsed: new Date('2021-02-03T00:00:00Z').getTime(),",
        "  utc: Date.UTC(2000, 0, 1),",
        "  isDate: new Date() instanceof Date,",
        "  protoOk: Object.getPrototypeOf(new Date(0)) === Date.prototype,",
        "};",
      ].join("\n");
      const input = {
        workflowRunId: "01JRUN", language: "typescript" as const, source: script,
        concurrency: 2, input: {}, seed: "01JRUN", startedAt: START,
      };
      expect(await runScript(SCOPE, input)).toEqual({
        viaCtor: Date.parse(START),
        after: new Date(Date.parse(START) + 2000).toISOString(),
        fixed: new Date(2020, 0, 1).getTime(),
        parsed: Date.parse("2021-02-03T00:00:00Z"),
        utc: 946_684_800_000,
        isDate: true,
        protoOk: true,
      });
      // The host's Date is back in place once the script has run.
      expect(globalThis.Date).toBe(hostDate);
      expect(Math.abs(new Date().getTime() - Date.now())).toBeLessThan(5000);
    } finally {
      delete process.env.DAIMYO_API_URL;
      engine.close();
    }
  });

  test("a sleep is paced by the host clock, not the seeded script clock", async () => {
    // The run started ten seconds before this runner. A wait paced on the
    // script clock would run that lag over again (D-Q3). Real timers on
    // purpose: the pacing of the wait is the behavior under test, and a fake
    // clock would hide the lag.
    const due = new Date(Date.now() + 300).toISOString();
    const stub = serveScriptCalls([
      { stepPath: "./0", done: false, dueAt: due },
      { stepPath: "./0", done: true, output: {}, completedAt: due },
    ]);
    process.env.DAIMYO_API_URL = stub.baseUrl;
    const began = Date.now();
    try {
      await runScript(SCOPE, {
        workflowRunId: "01JRUN",
        language: "typescript",
        source: "await sleep('300ms');\nreturn {};",
        concurrency: 2,
        input: {},
        seed: "01JRUN",
        startedAt: new Date(Date.now() - 10_000).toISOString(),
      });
      const waited = Date.now() - began;
      expect(waited).toBeGreaterThanOrEqual(250);
      expect(waited).toBeLessThan(2000);
    } finally {
      delete process.env.DAIMYO_API_URL;
      stub.close();
    }
  });

  test("a run canceled under the runner ends the script canceled, not failed", async () => {
    // The engine answers 409 once the run is terminal (D-Q6).
    const problem = {
      type: "https://daimyo.home.shdr.ch/errors/conflict",
      title: "Conflict",
      status: 409,
      detail: "workflow run 01JRUN is canceled, which is terminal",
    };
    const server = Bun.serve({
      port: 0,
      fetch: () =>
        new Response(JSON.stringify(problem), {
          status: 409,
          headers: { "content-type": "application/problem+json" },
        }),
    });
    process.env.DAIMYO_API_URL = `http://127.0.0.1:${server.port}`;
    try {
      const failure = await runScript(SCOPE, {
        workflowRunId: "01JRUN",
        language: "typescript",
        source: "await sleep('1s');",
        concurrency: 2,
        input: {},
        seed: "01JRUN",
        startedAt: START,
      }).catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(TaskCanceled);
    } finally {
      delete process.env.DAIMYO_API_URL;
      server.stop(true);
    }
  });
});

describe("transient failures", () => {
  test("a script call answered 503 twice is retried until it succeeds", async () => {
    // The engine is restarting: its first two answers are 503s (K-D2-2). A retried call is the same call.
    let seen = 0;
    const server = Bun.serve({
      port: 0,
      fetch() {
        seen += 1;
        if (seen <= 2) return new Response("unavailable", { status: 503 });
        return Response.json({ stepPath: "./1", done: true, output: { ok: true } });
      },
    });
    const saved = { ...retryPolicy };
    Object.assign(retryPolicy, { baseMs: 1, capMs: 2 });
    process.env.DAIMYO_API_URL = `http://127.0.0.1:${server.port}`;
    try {
      const output = await durableCall(SCOPE, "01JRUN", { phase: ".", index: 1 }, {
        kind: "sleep",
        duration: "1s",
      });
      expect(output).toEqual({ ok: true });
      expect(seen).toBe(3);
    } finally {
      Object.assign(retryPolicy, saved);
      delete process.env.DAIMYO_API_URL;
      server.stop(true);
    }
  });
});

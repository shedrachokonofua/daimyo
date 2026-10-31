/** Contract tests for the agent app: parity with the Python SDK tests. */

import { describe, expect, test } from "bun:test";
import { Agent, loadConfig } from "../src/agent.ts";
import { parseTaskScope, parseSessionScope, type TaskContext } from "../src/context.ts";
import type { SessionHistoryEntry, SessionScope } from "../src/context.ts";
import * as env from "../src/env.ts";
import { Blocked } from "../src/events.ts";
import type { AgentEvent, FileChangeEvent } from "../src/events.ts";
import { Artifact, Checkpoint, Done, FileChange, Reasoning, Text, ToolCall, ToolResult } from "../src/events.ts";
import { artifactDataOf, errorOf, statusDataOf, statusOf, successOf, type Frame } from "./frames.ts";

const TASK = {
  id: "01J9Z8ABCDEFGHJKMNPQRSTVW",
  org: "seven30",
  project: "marrow",
  agent: "echo",
  revision: "r-1",
  configVersion: 7,
  deadline: "2026-10-06T21:15:00Z",
  trigger: { kind: "api", by: "user:shdrch" },
};

function streamRequest(input: unknown, opts: { operation?: string; requestId?: unknown } = {}) {
  return {
    jsonrpc: "2.0",
    id: opts.requestId ?? 1,
    method: "message/stream",
    params: {
      message: {
        kind: "message",
        role: "user",
        messageId: "msg-1",
        parts: [{ kind: "data", data: { operation: opts.operation ?? "say", input, task: TASK } }],
      },
    },
  };
}

function buildAgent(opts: { cancelGrace?: number; config?: unknown } = {}): Agent {
  const agent = new Agent("echo", {
    description: "Echoes its input.",
    config: opts.config ?? { voice: "plain" },
    cancelGrace: opts.cancelGrace,
  });
  agent.operation(
    "say",
    {
      inputSchema: { type: "object" },
      outputSchema: { type: "object", required: ["echo"], properties: { echo: {} } },
      description: "Echo the input.",
    },
  )(async (ctx, payload) => {
    expect(ctx.task.configVersion).toBe(7);
    expect(ctx.config).toEqual({ voice: "plain" });
    await ctx.emit(Text({ text: JSON.stringify(payload) }));
    const input = payload as { sleepMs?: unknown };
    if (typeof input?.sleepMs === "number" && input.sleepMs > 0) {
      await Bun.sleep(input.sleepMs);
      if (ctx.cancelled) return null;
    }
    return { echo: payload };
  });
  return agent;
}

function last(frames: Frame[]): Frame {
  const frame = frames[frames.length - 1];
  if (!frame) throw new Error("expected at least one frame");
  return frame;
}

/** Every `{kind: "data"}` part anywhere under `node`. */
function dataPartsOf(node: unknown): Record<string, unknown>[] {
  if (Array.isArray(node)) return node.flatMap(dataPartsOf);
  if (node === null || typeof node !== "object") return [];
  const record = node as Record<string, unknown>;
  const own = record["kind"] === "data" ? [record] : [];
  return [...own, ...Object.values(record).flatMap(dataPartsOf)];
}

async function collect(res: Response): Promise<Frame[]> {
  const text = await res.text();
  const frames: Frame[] = [];
  for (const block of text.split("\n\n")) {
    for (const line of block.split("\n")) {
      if (line.startsWith("data:")) frames.push(JSON.parse(line.slice("data:".length).trim()) as Frame);
    }
  }
  return frames;
}

async function post(agent: Agent, body: unknown): Promise<{ status: number; json: unknown }> {
  const res = await agent.fetch(
    new Request("http://agent/", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    }),
  );
  return { status: res.status, json: (await res.json().catch(() => null)) as unknown };
}

async function stream(agent: Agent, body: unknown): Promise<Frame[]> {
  const res = await agent.fetch(
    new Request("http://agent/", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    }),
  );
  expect(res.status).toBe(200);
  expect(res.headers.get("content-type")).toStartWith("text/event-stream");
  return collect(res);
}

async function withEnv(vars: Record<string, string>, fn: () => void | Promise<void>): Promise<void> {
  const saved = new Map<string, string | undefined>();
  for (const [key, value] of Object.entries(vars)) {
    saved.set(key, process.env[key]);
    process.env[key] = value;
  }
  try {
    await fn();
  } finally {
    for (const [key, previous] of saved) {
      if (previous === undefined) delete process.env[key];
      else process.env[key] = previous;
    }
  }
}

describe("card and probes", () => {
  test("card lists operations; readyz is 200", async () => {
    const agent = buildAgent();
    const card = (await (
      await agent.fetch(new Request("http://agent/.well-known/agent-card.json"))
    ).json()) as {
      protocolVersion: string;
      preferredTransport: string;
      capabilities: { streaming: boolean };
      skills: Array<{ id: string }>;
    };
    expect(card.protocolVersion).toBe("0.3.0");
    expect(card.preferredTransport).toBe("JSONRPC");
    expect(card.capabilities.streaming).toBe(true);
    expect(card.skills.map((s) => s.id)).toEqual(["say"]);
    const ready = await agent.fetch(new Request("http://agent/readyz"));
    expect(ready.status).toBe(200);
  });
});

describe("stream", () => {
  test("yields status updates then a final result", async () => {
    const agent = buildAgent();
    const frames = await stream(agent, streamRequest({ text: "hi" }));
    const kinds = frames.map((f) => f.result["kind"]);
    expect(kinds[0]).toBe("task");
    expect(kinds).toContain("status-update");
    const progress = frames.filter((f) => f.result["kind"] === "status-update" && !f.result["final"]);
    const tail = progress[progress.length - 1];
    if (!tail) throw new Error("expected a progress frame");
    expect(statusOf(tail)["state"]).toBe("working");
    expect(statusDataOf(tail)).toEqual({ type: "text", text: '{"text":"hi"}' });

    const final = last(frames);
    expect(final.result["kind"]).toBe("status-update");
    expect(final.result["final"]).toBe(true);
    expect(statusOf(final)["state"]).toBe("completed");
    expect(statusDataOf(final)).toEqual({ result: { echo: { text: "hi" } } });
    const artifact = frames.find((f) => f.result["kind"] === "artifact-update");
    if (!artifact) throw new Error("expected an artifact-update frame");
    expect(artifactDataOf(artifact)).toEqual({ result: { echo: { text: "hi" } } });
  });
});

describe("status", () => {
  test("is busy while running", async () => {
    const agent = new Agent("echo", { cancelGrace: 0.2 });
    let during = "";
    agent.operation("say")(async (ctx, payload) => {
      during = ((await (await agent.fetch(new Request("http://agent/status"))).json()) as { state: string }).state;
      await ctx.emit(Text({ text: "working" }));
      return { echo: payload };
    });
    const idle = (await (await agent.fetch(new Request("http://agent/status"))).json()) as { state: string };
    expect(idle.state).toBe("idle");
    const frames = await stream(agent, streamRequest({ text: "hi" }));
    const after = (await (await agent.fetch(new Request("http://agent/status"))).json()) as { state: string };
    expect(after.state).toBe("idle");
    expect(during).toBe("busy");
    expect(last(frames).result["final"]).toBe(true);
  });
});

describe("cancel", () => {
  test("ends with canceled", async () => {
    const agent = new Agent("echo");
    agent.operation("say")(async (ctx, _payload) => {
      const cancel = await agent.fetch(
        new Request("http://agent/", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tasks/cancel", params: { id: ctx.taskId } }),
        }),
      );
      const cancelJson = (await cancel.json()) as unknown;
      expect(cancel.status).toBe(200);
      expect("error" in (cancelJson as Record<string, unknown>)).toBe(false);
      await ctx.waitCancelled();
      return null;
    });
    const frames = await stream(agent, streamRequest({ sleepMs: 30000 }));
    const first = frames[0];
    if (!first) throw new Error("expected frames");
    const taskId = first.result["id"];
    if (typeof taskId !== "string") throw new Error("expected a task id");
    const fetched = await post(agent, { jsonrpc: "2.0", id: 3, method: "tasks/get", params: { id: taskId } });
    const final = last(frames);
    expect(final.result["final"]).toBe(true);
    expect(statusOf(final)["state"]).toBe("canceled");
    expect(statusOf({ jsonrpc: "2.0", id: 3, result: successOf(fetched.json) })["state"]).toBe("canceled");
    expect(frames.some((frame) => frame.result["kind"] === "artifact-update")).toBe(false);
  });

  test("cancel aborts ctx.signal and ends canceled at once, with no result artifact", async () => {
    const agent = new Agent("echo");
    const started = Promise.withResolvers<string>();
    let reason: unknown;
    agent.operation("say")(async (ctx, payload) => {
      started.resolve(ctx.taskId);
      // Long work that ends only when the signal aborts.
      const work = Promise.withResolvers<void>();
      ctx.signal.addEventListener("abort", () => work.reject(ctx.signal.reason), { once: true });
      try {
        await work.promise;
      } catch (err) {
        reason = err;
        expect(ctx.cancelled).toBe(true);
        throw err;
      }
      return { echo: payload };
    });
    const framesPromise = stream(agent, streamRequest({ text: "slow" }));
    const holder = await started.promise;
    const begun = performance.now();
    await post(agent, { jsonrpc: "2.0", id: 2, method: "tasks/cancel", params: { id: holder } });
    const frames = await framesPromise;
    expect(performance.now() - begun).toBeLessThan(2000);
    expect((reason as Error).name).toBe("AbortError");
    const final = last(frames);
    expect(final.result["final"]).toBe(true);
    expect(statusOf(final)["state"]).toBe("canceled");
    expect(statusOf(final)["message"]).toBeUndefined();
    expect(frames.some((frame) => frame.result["kind"] === "artifact-update")).toBe(false);
    // No data part on the canceled stream is null (campaign 2 I-D1).
    expect(frames.every((frame) => dataPartsOf(frame.result).every((part) => part["data"] !== null))).toBe(true);
  }, 5000);

  test("a handler that ignores cancel is forced after the grace period", async () => {
    // Integration: exercises the real 60 s contract clock with a short
    // grace. The handler records its task id on start; the test cancels
    // it from outside and the close path observes the flag after the
    // grace elapses.
    const agent = new Agent("echo", { cancelGrace: 0.2 });
    const started = Promise.withResolvers<string>();
    agent.operation("say")(async (ctx, payload) => {
      started.resolve(ctx.taskId);
      // Never settles: the handler ignores ctx.signal.
      await Promise.withResolvers<void>().promise;
      return { echo: payload };
    });
    const framesPromise = stream(agent, streamRequest({ text: "slow" }));
    const holder = await started.promise;
    const begun = performance.now();
    await post(agent, { jsonrpc: "2.0", id: 2, method: "tasks/cancel", params: { id: holder } });
    const frames = await framesPromise;
    expect(performance.now() - begun).toBeLessThan(2000);
    expect(statusOf(last(frames))["state"]).toBe("canceled");
    expect(frames.some((frame) => frame.result["kind"] === "artifact-update")).toBe(false);
  }, 15000);
});

describe("blocked", () => {
  test("maps to the blocked data part", async () => {
    const agent = new Agent("echo");
    agent.operation("hold")(async (ctx, _payload) => {
      await ctx.emit(Text({ text: "waiting" }));
      throw new Blocked("needs-human", { field: "approval" });
    });
    const frames = await stream(agent, streamRequest({}, { operation: "hold" }));
    const final = last(frames);
    expect(final.result["final"]).toBe(true);
    expect(statusDataOf(final)).toEqual({
      blocked: { reason: "needs-human", details: { field: "approval" } },
    });
    const artifact = frames.find((f) => f.result["kind"] === "artifact-update");
    if (!artifact) throw new Error("expected an artifact-update frame");
    expect(artifactDataOf(artifact)).toEqual({
      blocked: { reason: "needs-human", details: { field: "approval" } },
    });
  });
});

describe("resubscribe", () => {
  test("replays until terminal", async () => {
    const agent = new Agent("echo");
    let holder = "";
    agent.operation("say")(async (ctx, payload) => {
      holder = ctx.taskId;
      await ctx.emit(Text({ text: "one" }));
      return { echo: payload };
    });
    await stream(agent, streamRequest({ text: "hi" }));
    const frames = await stream(agent, {
      jsonrpc: "2.0",
      id: 9,
      method: "tasks/resubscribe",
      params: { id: holder },
    });
    const first = frames[0];
    if (!first) throw new Error("expected replayed frames");
    expect(first.result["kind"]).toBe("task");
    expect(first.result["id"]).toBe(holder);
    const final = last(frames);
    expect(final.result["final"]).toBe(true);
    expect(statusOf(final)["state"]).toBe("completed");
  });
});

describe("errors", () => {
  test("unknown task and method", async () => {
    const agent = buildAgent();
    const missing = await post(agent, { jsonrpc: "2.0", id: 4, method: "tasks/get", params: { id: "nope" } });
    expect(errorOf(missing.json)["code"]).toBe(-32001);
    const unknown = await post(agent, { jsonrpc: "2.0", id: 5, method: "tasks/foo" });
    expect(errorOf(unknown.json)["code"]).toBe(-32601);
    const res = await agent.fetch(
      new Request("http://agent/", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: "not json",
      }),
    );
    expect(errorOf(await res.json())["code"]).toBe(-32700);
  });

  test("unknown operation and bad input schema", async () => {
    const agent = buildAgent();
    const unknownOp = await post(agent, streamRequest({ text: "hi" }, { operation: "nope" }));
    expect(errorOf(unknownOp.json)["code"]).toBe(-32602);
    const badInput = await post(agent, streamRequest("not-an-object"));
    expect(errorOf(badInput.json)["code"]).toBe(-32602);
  });

  test("a job-origin turn carries the completion envelope past the input schema", async () => {
    const agent = new Agent("asker");
    agent.operation("ask", { inputSchema: { type: "object", required: ["prompt"] } })(async () => ({ ok: true }));
    const envelope = { deliveries: [{ id: "del-1" }], jobIds: ["job-1"] };
    const request = (kind: string) => ({
      jsonrpc: "2.0",
      id: 1,
      method: "message/stream",
      params: {
        message: {
          kind: "message",
          role: "user",
          messageId: `msg-${kind}`,
          parts: [{ kind: "data", data: { operation: "ask", input: envelope, task: { ...TASK, trigger: { kind, by: "session:s" } } } }],
        },
      },
    });
    const human = await post(agent, request("api"));
    expect(errorOf(human.json)["code"]).toBe(-32602);
    const completion = await stream(agent, request("job"));
    expect(statusOf(last(completion))["state"]).toBe("completed");
  });

  test("handler failure maps to failed; bad result maps to failed", async () => {
    const agent = new Agent("echo");
    agent.operation("boom")(async () => {
      throw new Error("kaput");
    });
    agent.operation("wrong", { outputSchema: { type: "object", required: ["echo"] } })(async () => ({ nope: 1 }));
    const failed = await stream(agent, streamRequest({}, { operation: "boom", requestId: 1 }));
    expect(statusOf(last(failed))["state"]).toBe("failed");
    const badResult = await stream(agent, streamRequest({}, { operation: "wrong", requestId: 2 }));
    expect(statusOf(last(badResult))["state"]).toBe("failed");
  });
});

describe("task scope", () => {
  test("uses camelCase configVersion", () => {
    expect(parseTaskScope(TASK).configVersion).toBe(7);
  });

  test("rejects done events from handlers", async () => {
    const agent = new Agent("echo");
    agent.operation("say")(async (ctx, payload) => {
      await expect(ctx.emit({ type: "done", result: 1 })).rejects.toThrow("the SDK emits done");
      return { echo: payload };
    });
    const frames = await stream(agent, streamRequest({ text: "hi" }));
    expect(statusOf(last(frames))["state"]).toBe("completed");
  });
});

describe("event vocabulary", () => {
  test("shapes carry the snake_case discriminator", () => {
    const kind: FileChangeEvent["kind"] = "create";
    const events: AgentEvent[] = [
      Text({ text: "hi" }),
      Reasoning({ text: "because" }),
      ToolCall({ id: "1", name: "echo", args: { n: 1 } }),
      ToolResult({ id: "1", ok: true, summary: "done" }),
      FileChange({ path: "a.txt", kind }),
      Artifact({ name: "out", uri: "s3://bucket/out" }),
      Checkpoint({ label: "step", state: { n: 1 } }),
      Done({ result: { ok: true } }),
    ];
    expect(events.map((e) => e.type)).toEqual([
      "text",
      "reasoning",
      "tool_call",
      "tool_result",
      "file_change",
      "artifact",
      "checkpoint",
      "done",
    ]);
  });

  test("Blocked payload", () => {
    expect(new Blocked("needs-human", { field: "approval" }).payload()).toEqual({
      reason: "needs-human",
      details: { field: "approval" },
    });
  });
});

describe("environment", () => {
  test("accessors read the process environment", async () => {
    await withEnv(
      {
        DAIMYO_TASK_ID: "01J",
        DAIMYO_MODEL_BASE_URL: "http://127.0.0.1:15001/v1",
        DAIMYO_HTTP_PLAN_ARTIFACTS_URL: "http://127.0.0.1:15004/plan-artifacts",
      },
      () => {
        expect(env.taskId()).toBe("01J");
        expect(env.modelBaseUrl()).toBe("http://127.0.0.1:15001/v1");
        expect(env.httpGrantUrl("plan-artifacts")).toBe("http://127.0.0.1:15004/plan-artifacts");
      },
    );
  });

  test("job mode hides the model base URL", async () => {
    let seen: string | undefined | "unset" = "unset";
    const agent = new Agent("job", { job: true });
    agent.operation("run")(async (ctx, _payload) => {
      seen = ctx.modelBaseUrl;
      return { ok: true };
    });
    await withEnv({ DAIMYO_MODEL_BASE_URL: "http://127.0.0.1:15001/v1" }, async () => {
      await stream(agent, streamRequest({}, { operation: "run" }));
    });
    expect(seen).toBeUndefined();
  });

  test("agent mode exposes the model base URL", async () => {
    let seen: string | undefined;
    const agent = new Agent("job");
    agent.operation("run")(async (ctx, _payload) => {
      seen = ctx.modelBaseUrl;
      return { ok: true };
    });
    await withEnv({ DAIMYO_MODEL_BASE_URL: "http://127.0.0.1:15001/v1" }, async () => {
      await stream(agent, streamRequest({}, { operation: "run" }));
    });
    expect(seen).toBe("http://127.0.0.1:15001/v1");
  });
});

describe("config", () => {
  test("loadConfig reads the bundle", async () => {
    await Bun.write("/tmp/daimyo-test-bundle.json", '{"voice": "plain"}');
    process.env["DAIMYO_CONFIG"] = "/tmp/daimyo-test-bundle.json";
    expect(loadConfig()).toEqual({ voice: "plain" });
    expect(loadConfig("/tmp/daimyo-test-bundle.json")).toEqual({ voice: "plain" });
    delete process.env["DAIMYO_CONFIG"];
    expect(loadConfig()).toBeUndefined();
  });
});

describe("task context", () => {
  test("waitCancelled resolves on cancel", async () => {
    const agent = new Agent("echo");
    let observed = false;
    agent.operation("say")(async (ctx: TaskContext, _payload) => {
      const cancel = post(agent, {
        jsonrpc: "2.0",
        id: 7,
        method: "tasks/cancel",
        params: { id: ctx.taskId },
      });
      await ctx.waitCancelled();
      observed = true;
      await cancel;
      return null;
    });
    const frames = await stream(agent, streamRequest({ text: "hi" }));
    expect(observed).toBe(true);
    expect(statusOf(last(frames))["state"]).toBe("canceled");
  });

  test("TaskContext exposes task, config, taskId", async () => {
    const agent = new Agent("echo", { config: { voice: "plain" } });
    const seen: { task?: string; taskId?: string; config?: unknown } = {};
    agent.operation("say")(async (ctx: TaskContext, payload) => {
      seen.task = ctx.task.id;
      seen.taskId = ctx.taskId;
      seen.config = ctx.config;
      return { echo: payload };
    });
    await stream(agent, streamRequest({ text: "hi" }));
    expect(seen.task).toBe(TASK.id);
    expect(typeof seen.taskId).toBe("string");
    expect(seen.config).toEqual({ voice: "plain" });
  });
});
const SESSION: SessionScope = {
  id: "01JA0EXK2CHVARG90P8QW3S7D5",
  turn: 7,
  resumed: true,
  checkpoint: { label: "plan-drafted", state: {} },
  history: [
    { turn: 6, role: "user", input: {} },
    { turn: 6, role: "agent", result: {} },
  ],
};

function sessionRequest(opts: { resumed?: boolean; session?: unknown } = {}) {
  const body = streamRequest({ text: "hi" });
  const parts = body.params.message.parts;
  const first = parts[0];
  if (typeof first !== "object" || first === null || !("data" in first)) {
    throw new Error("expected a data part");
  }
  const data = first.data;
  if (typeof data !== "object" || data === null || Array.isArray(data)) {
    throw new Error("expected a data object");
  }
  (data as Record<string, unknown>)["task"] = {
    ...TASK,
    session: opts.session === undefined ? { ...SESSION, resumed: opts.resumed ?? true } : opts.session,
  };
  return body;
}

describe("session", () => {
  test("session scope matches §11a.4 exactly", () => {
    expect(parseSessionScope(SESSION)).toEqual(SESSION);
    expect(() => parseSessionScope({ ...SESSION, turn: 0 })).toThrow("positive integer");
    expect(() => parseSessionScope({ ...SESSION, resumed: "yes" })).toThrow("boolean");
  });

  test("ctx.session is undefined for one-shot tasks", async () => {
    const agent = new Agent("echo");
    let seen: "unset" | SessionScope | undefined = "unset";
    agent.operation("say")(async (ctx: TaskContext, payload) => {
      seen = ctx.session;
      return { echo: payload };
    });
    await stream(agent, streamRequest({ text: "hi" }));
    expect(seen).toBeUndefined();
  });

  test("onResume runs only when resumed", async () => {
    const agent = new Agent("echo");
    const calls: Array<{ checkpoint: unknown; history: unknown }> = [];
    const seen: Array<SessionScope | undefined> = [];
    agent.onResume((checkpoint, history) => {
      calls.push({ checkpoint, history });
    });
    agent.operation("say")(async (ctx: TaskContext, payload) => {
      seen.push(ctx.session);
      return { echo: payload };
    });
    await stream(agent, sessionRequest({ resumed: true }));
    expect(calls).toHaveLength(1);
    expect(calls[0]?.checkpoint).toEqual({ label: "plan-drafted", state: {} });
    expect((calls[0]?.history as Array<{ role: string }>).map((e) => e.role)).toEqual(["user", "agent"]);
    expect(seen[0]?.id).toBe(SESSION.id);
    expect(seen[0]?.turn).toBe(7);
    expect(seen[0]?.resumed).toBe(true);
    await stream(agent, sessionRequest({ resumed: false }));
    expect(calls).toHaveLength(1);
    expect(seen[1]?.resumed).toBe(false);
  });

  test("history stays available without a hook", async () => {
    const agent = new Agent("echo");
    let history: SessionHistoryEntry[] | undefined;
    agent.operation("say")(async (ctx: TaskContext, payload) => {
      history = ctx.session?.history;
      return { echo: payload };
    });
    await stream(agent, sessionRequest({ resumed: true }));
    expect(history?.map((e) => e.role)).toEqual(["user", "agent"]);
  });
});

describe("event stream keepalive", () => {
  test("a quiet stream carries SSE comments and still ends with the result", async () => {
    // The harness waits minutes on a model call with nothing to emit; with no
    // bytes on the wire Bun (10s default) and other hops cut the stream and
    // the engine marks the task lost.
    const agent = new Agent("echo", { config: {}, keepaliveMs: 20 });
    agent.operation("say", { inputSchema: { type: "object" }, outputSchema: { type: "object" } })(
      async () => {
        await Bun.sleep(150);
        return { ok: true };
      },
    );
    const res = await agent.fetch(
      new Request("http://agent/", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(streamRequest({})),
      }),
    );
    const text = await res.text();
    expect(text.split(": keepalive\n\n").length - 1).toBeGreaterThanOrEqual(3);
    const frames = await collect(new Response(text));
    expect(statusOf(last(frames))["state"]).toBe("completed");
  });
});

describe("event stream cancel", () => {
  test("a client that disconnects mid-stream does not crash the agent", async () => {
    // Cancelling a session turn closes the engine's stream while the agent is
    // still waiting; keepalives and later frames must not throw into an
    // unhandled rejection (that killed the harness process on aether).
    const rejections: unknown[] = [];
    const onRejection = (reason: unknown) => rejections.push(reason);
    process.on("unhandledRejection", onRejection);
    try {
      const agent = new Agent("echo", { config: {}, keepaliveMs: 10 });
      agent.operation("say", { inputSchema: { type: "object" }, outputSchema: { type: "object" } })(
        async () => {
          await Bun.sleep(150);
          return { ok: true };
        },
      );
      const res = await agent.fetch(
        new Request("http://agent/", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(streamRequest({})),
        }),
      );
      const reader = res.body!.getReader();
      await reader.read();
      await reader.cancel();
      await Bun.sleep(250);
      expect(rejections).toEqual([]);
    } finally {
      process.off("unhandledRejection", onRejection);
    }
  });
});

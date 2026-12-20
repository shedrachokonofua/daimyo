/**
 * Durable-task tests (spec §8.7): the resume scope parsing, the journal
 * posts a running agent makes, and the harness resuming a one-shot task's
 * CLI natively with the interrupted-call notice.
 */
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Agent } from "../src/agent.ts";
import { parseResumeScope, parseTaskScope } from "../src/context.ts";
import { parseHarnessConfig, type HarnessConfig } from "../src/harness/config.ts";
import { createHarnessAgent, interruptedNotice } from "../src/harness/runner.ts";
import { resultOf, statusDataOf, statusOf, type Frame } from "./frames.ts";

const SESSION_TURN = {
  id: "01JA0EXK2CHVARG90P8QW3S7D5",
  turn: 2,
  resumed: true,
  history: [
    { turn: 1, role: "user", input: { prompt: "hi" } },
    { turn: 1, role: "agent", result: { text: "ok" } },
  ],
};
const MODEL_BASE_URL = "http://127.0.0.1:15001/v1";
const ASK_INPUT = {
  type: "object",
  required: ["prompt"],
  properties: { prompt: { type: "string", minLength: 1 }, files: { type: "array" } },
};
const TEXT_OUTPUT = { type: "object", required: ["text"], properties: { text: { type: "string" } } };
const TASK = {
  id: "01J9Z8ABCDEFGHJKMNPQRSTVW",
  org: "personal",
  project: "personal",
  agent: "researcher",
  revision: "r-1",
  configVersion: 0,
  deadline: new Date(Date.now() + 60_000).toISOString(),
  trigger: { kind: "api", by: "user:shdrch" },
};

let dir: string;
let record: string;
let binary: string;

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "daimyo-durable-"));
  record = join(dir, "record.jsonl");
  binary = join(dir, "fake-cli");
  writeFileSync(binary, `#!/bin/sh\nexec "${process.execPath}" "${import.meta.dir}/fake-cli.ts" "$@"\n`);
  chmodSync(binary, 0o755);
});

afterEach(() => {
  delete process.env["DAIMYO_JOURNAL"];
  rmSync(dir, { recursive: true, force: true });
});

function harnessConfig(kind: "claude-code" | "omp" = "claude-code"): HarnessConfig {
  return parseHarnessConfig({
    harness: {
      kind,
      model: "moira/strong",
      tools: { bash: true, files: true, web: true },
      maxTurns: 10,
      operations: [{ name: "ask", inputSchema: ASK_INPUT, outputSchema: TEXT_OUTPUT, structured: false }],
    },
  });
}

/** A runner over the fake CLI replaying `transcript` in a shared workspace. */
function agentFor(transcript: string, workspace: string, kind: "claude-code" | "omp" = "claude-code"): Agent {
  return createHarnessAgent({
    config: harnessConfig(kind),
    workspace,
    modelBaseUrl: MODEL_BASE_URL,
    binary,
    env: {
      PATH: process.env["PATH"],
      HOME: dir,
      DAIMYO_JOURNAL: process.env["DAIMYO_JOURNAL"],
      FAKE_CLI_RECORD: record,
      FAKE_CLI_TRANSCRIPT: transcript,
    },
  });
}

type Recorded = { argv: string[]; stdin: string };

function recorded(): Recorded[] {
  try {
    return readFileSync(record, "utf-8")
      .split("\n")
      .filter((line) => line.trim() !== "")
      .map((line) => JSON.parse(line) as Recorded & { boot?: boolean })
      .filter((entry) => entry.boot !== true);
  } catch {
    return [];
  }
}

/** Drives one `message/stream` against `agent` in-process and returns its frames. */
async function stream(agent: Agent, task: Record<string, unknown>, input: unknown): Promise<Frame[]> {
  const res = await agent.fetch(
    new Request("http://agent/", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "message/stream",
        params: {
          message: {
            kind: "message",
            role: "user",
            messageId: "msg-1",
            parts: [{ kind: "data", data: { operation: "ask", input, task: { ...task, deadline: new Date(Date.now() + 60_000).toISOString() } } }],
          },
        },
      }),
    }),
  );
  if (res.body === null) throw new Error("message/stream returned no body");
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  const frames: Frame[] = [];
  let buffer = "";
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });
    for (let end = buffer.indexOf("\n\n"); end !== -1; end = buffer.indexOf("\n\n")) {
      for (const line of buffer.slice(0, end).split("\n")) {
        if (line.startsWith("data:")) frames.push(JSON.parse(line.slice(5).trim()) as Frame);
      }
      buffer = buffer.slice(end + 2);
    }
  }
  return frames;
}

/** The last status frame's state. */
function finalState(frames: Frame[]): unknown {
  const updates = frames.filter((frame) => resultOf(frame)["kind"] === "status-update");
  const final = updates.at(-1);
  if (final === undefined) throw new Error("no status update");
  return statusOf(final)["state"];
}

describe("resume scope", () => {
  test("parses the §8.7 resume object with every interrupted call", () => {
    const scope = parseTaskScope({
      ...TASK,
      resume: {
        lastEvent: 42,
        journal: "tasks/p/a/2026/10/01J/journal/",
        interrupted: [
          { id: "t1", name: "shell", args: { command: "true" }, server: "tools" },
          { id: "t2", name: "deploy", args: { target: "prod" } },
        ],
      },
    });
    expect(scope.resume?.lastEvent).toBe(42);
    expect(scope.resume?.interrupted.map((call) => call.name)).toEqual(["shell", "deploy"]);
    expect(parseResumeScope({ lastEvent: 1, journal: "j/" }).interrupted).toEqual([]);
  });

  test("reads a single interrupted call from before the list as a one-element list", () => {
    const scope = parseResumeScope({
      lastEvent: 1,
      journal: "j/",
      interrupted: { id: "t1", name: "shell", args: {} },
    });
    expect(scope.interrupted.map((call) => call.id)).toEqual(["t1"]);
  });

  test("rejects a malformed resume object", () => {
    expect(() => parseResumeScope({ lastEvent: "x", journal: "j/" })).toThrow();
    expect(() => parseResumeScope({ lastEvent: 1 })).toThrow();
    expect(() => parseResumeScope({ lastEvent: 1, journal: "j/", interrupted: { id: 2 } })).toThrow();
    expect(() =>
      parseResumeScope({ lastEvent: 1, journal: "j/", interrupted: [{ id: "t1", name: "shell", args: {} }, { id: 2 }] }),
    ).toThrow();
  });

  test("the interrupted-call notice names the call and its output", () => {
    const notice = interruptedNotice([{ name: "shell", args: { command: "deploy" }, output: "partial" }]);
    expect(notice).toContain("shell");
    expect(notice).toContain("deploy");
    expect(notice).toContain("partial");
    expect(notice).toContain("NOT repeated");
  });

  test("the notice names every interrupted call, in order", () => {
    const notice = interruptedNotice([
      { name: "shell", args: { command: "deploy" } },
      { name: "publish", args: { target: "docs" }, output: "half" },
    ]);
    expect(notice).toContain('1. the tool call "shell"');
    expect(notice).toContain('2. the tool call "publish"');
    expect(notice.indexOf("shell")).toBeLessThan(notice.indexOf("publish"));
    expect(notice).toContain("2 tool calls were in flight");
    expect(notice).toContain("half");
  });
});

describe("durable harness tasks", () => {
  let sidecar: Awaited<ReturnType<typeof journalSidecar>>;
  beforeEach(async () => { sidecar = await journalSidecar(); });
  afterEach(() => sidecar.close());

  /** The fake CLI reads its stream from a file; write it per test (dir is beforeEach-scoped). */
  function writeTranscript(): string {
    const transcript = join(dir, "transcript.jsonl");
    writeFileSync(
      transcript,
      [
        JSON.stringify({ type: "system", subtype: "init", session_id: "cli-native-1" }),
        JSON.stringify({ type: "assistant", message: { content: [{ type: "text", text: "done" }] } }),
        JSON.stringify({ type: "result", subtype: "success", result: "done", session_id: "cli-native-1" }),
      ].join("\n"),
    );
    return transcript;
  }

  test.each(["claude-code", "omp"] as const)("a journalling %s one-shot task persists its CLI session and resumes it natively", async (kind) => {
    process.env["DAIMYO_JOURNAL"] = "1";
    const transcript = kind === "omp" ? join(import.meta.dir, "../fixtures/pi-omp.jsonl") : writeTranscript();
    const workspace = join(dir, "workspace");
    // RPC discovers and resumes the exact transcript path, not a JSON-mode
    // opaque session id. The fixture persists this file in its working dir.
    const native = kind === "omp" ? join(workspace, "native-session.jsonl") : "cli-native-1";

    // The first instance records the CLI's native session under the task id.
    const frames = await stream(agentFor(transcript, workspace, kind), TASK, { prompt: "work" });
    expect(finalState(frames)).toBe("completed");
    const sessions = JSON.parse(
      readFileSync(join(workspace, ".daimyo/harness/sessions.json"), "utf-8"),
    ) as Record<string, string>;
    const persisted = sessions[`task:${TASK.id}`]!;
    expect(kind === "omp" ? realpathSync(persisted) : persisted).toBe(kind === "omp" ? realpathSync(native) : native);
    if (kind === "omp") expect(existsSync(persisted)).toBe(true);

    // The relaunched instance resumes that CLI session and sees the notice.
    rmSync(record, { force: true });
    const resumed = await stream(
      agentFor(transcript, workspace, kind),
      {
        ...TASK,
        resume: {
          lastEvent: 2,
          journal: "tasks/p/a/2026/10/01J/journal/",
          interrupted: [{ id: "t1", name: "shell", args: { command: "deploy" } }],
        },
      },
      { prompt: "work" },
    );
    const runs = recorded();
    expect(finalState(resumed)).toBe("completed");
    expect(runs.length).toBe(1);
    const run = runs[0];
    if (run === undefined) throw new Error("no recorded run");
    const resumeFlag = run.argv.indexOf("--resume");
    expect(resumeFlag).toBeGreaterThan(-1);
    expect(run.argv[resumeFlag + 1]).toBe(persisted);
    expect(run.stdin).toContain("NOT repeated");
    expect(run.stdin).toContain("deploy");
  });

  test("a resumed run names every tool call that was in flight", async () => {
    process.env["DAIMYO_JOURNAL"] = "1";
    const transcript = writeTranscript();
    const workspace = join(dir, "workspace-two-calls");
    await stream(agentFor(transcript, workspace), TASK, { prompt: "work" });
    rmSync(record, { force: true });
    const resumed = await stream(
      agentFor(transcript, workspace),
      {
        ...TASK,
        resume: {
          lastEvent: 4,
          journal: "tasks/p/a/2026/10/01J/journal/",
          interrupted: [
            { id: "t1", name: "shell", args: { command: "deploy" } },
            { id: "t2", name: "publish", args: { target: "docs" }, output: "half" },
          ],
        },
      },
      { prompt: "work" },
    );
    expect(finalState(resumed)).toBe("completed");
    const run = recorded()[0];
    if (run === undefined) throw new Error("no recorded run");
    expect(run.stdin).toContain("2 tool calls were in flight");
    expect(run.stdin).toContain("deploy");
    expect(run.stdin).toContain("publish");
    expect(run.stdin).toContain("half");
  });

  test("a task that does not journal keeps no CLI session", async () => {
    const transcript = writeTranscript();
    const workspace = join(dir, "workspace2");
    await stream(agentFor(transcript, workspace), TASK, { prompt: "work" });
    // Nothing is persisted for a task that does not journal: the map file is
    // only written when a native session id is stored.
    expect(existsSync(join(workspace, ".daimyo/harness/sessions.json"))).toBe(false);
  });
});
/** A stand-in sidecar on the fixed journal port: `calls` records each request in order. */
async function journalSidecar(
  reply: (path: string) => { status: number; body?: string } = () => ({ status: 204 }),
): Promise<{ calls: string[]; close: () => void }> {
  const calls: string[] = [];
  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => chunks.push(chunk));
    request.on("end", () => {
      const path = request.url ?? "";
      const body = Buffer.concat(chunks).toString("utf-8");
      if (path === "/journal/events") {
        const entries = JSON.parse(body) as Array<{ turn?: number; event: { text?: string } }>;
        for (const entry of entries) calls.push(`event turn=${entry.turn} ${entry.event.text ?? ""}`);
      } else {
        calls.push(`${request.method} ${path} ${body}`.trim());
      }
      const answer = reply(path);
      response.writeHead(answer.status, { "content-type": "application/json" }).end(answer.body ?? "");
    });
  });
  await new Promise<void>((resolve) => server.listen(15000, "127.0.0.1", resolve));
  return { calls, close: () => server.close() };
}

describe("journal posts", () => {
  test("a model boundary fails if a preceding response block was lost", async () => {
    process.env["DAIMYO_JOURNAL"] = "1";
    let posts = 0;
    const sidecar = await journalSidecar((path) => ({
      status: path === "/journal/events" && ++posts === 1 ? 503 : 204,
    }));
    try {
      const agent = new Agent("response", { description: "model boundary" });
      agent.operation("ask", { inputSchema: ASK_INPUT, description: "asks" })(async (ctx) => {
        await ctx.emit({ type: "text", msg: "m1", block: 1, text: "answer" });
        await ctx.commitModelResponse("m1");
        return { text: "ok" };
      });
      expect(finalState(await stream(agent, TASK, { prompt: "hi" }))).toBe("failed");
      expect(posts).toBe(1);
    } finally {
      sidecar.close();
    }
  });

  test("a rejected tool intent stops an awaiting handler before dispatch", async () => {
    process.env["DAIMYO_JOURNAL"] = "1";
    const sidecar = await journalSidecar(() => ({ status: 503 }));
    try {
      let dispatched = false;
      const agent = new Agent("intent", { description: "journal boundary" });
      agent.operation("ask", { inputSchema: ASK_INPUT, description: "asks" })(async (ctx) => {
        await ctx.emit({ type: "tool_call", id: "operation", name: "write", args: {} });
        dispatched = true;
        return { text: "ok" };
      });
      expect(finalState(await stream(agent, TASK, { prompt: "hi" }))).toBe("failed");
      expect(dispatched).toBe(false);
    } finally {
      sidecar.close();
    }
  });

  test("live deltas reach subscribers but never history, replay, or the journal", async () => {
    process.env["DAIMYO_JOURNAL"] = "1";
    const sidecar = await journalSidecar();
    try {
      const agent = new Agent("live-test", { description: "live" });
      const delta = { type: "text_delta", msg: "m1", block: 0, kind: "text", offset: 0, text: "live" };
      agent.operation("ask", { inputSchema: ASK_INPUT, description: "asks" })(async (ctx) => {
        await ctx.emit(delta);
        await ctx.emit({ type: "text", msg: "m1", block: 0, text: "final" });
        return { text: "ok" };
      });
      const frames = await stream(agent, TASK, { prompt: "hi" });
      const events = frames.filter((frame) => resultOf(frame)["kind"] === "status-update" && statusOf(frame)["message"]);
      expect(events.map(statusDataOf)).toContainEqual(delta);
      await agent.journalDrained();
      expect(sidecar.calls.some((call) => call.includes("live"))).toBe(false);
      expect(sidecar.calls.some((call) => call.includes("final"))).toBe(true);
      const id = resultOf(frames[0]!)["id"];
      const rpc = async (method: string) => agent.fetch(new Request("http://agent/", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 2, method, params: { id } }),
      }));
      const snapshot = JSON.stringify(await (await rpc("tasks/get")).json());
      expect(snapshot).not.toContain("text_delta");
      const replay = await (await rpc("tasks/resubscribe")).text();
      expect(replay).not.toContain("text_delta");
      expect(replay).toContain("final");
    } finally {
      sidecar.close();
    }
  });

  test("emitted events are posted to the sidecar when the pod journals", async () => {
    process.env["DAIMYO_JOURNAL"] = "1";
    // The SDK posts to the sidecar's fixed loopback port, so the test holds
    // it for the duration. `journalDrained()` is the arrival signal: no
    // guessed delays.
    const received: unknown[] = [];
    const server = createServer((request, response) => {
      const chunks: Buffer[] = [];
      request.on("data", (chunk: Buffer) => chunks.push(chunk));
      request.on("end", () => {
        if (request.method === "POST" && request.url === "/journal/events") {
          received.push(...(JSON.parse(Buffer.concat(chunks).toString("utf-8")) as unknown[]));
          response.writeHead(204).end();
          return;
        }
        response.writeHead(404).end("not found");
      });
    });
    await new Promise<void>((resolve) => server.listen(15000, "127.0.0.1", resolve));
    try {
      const agent = new Agent("journal-test", { description: "journals" });
      agent.operation("ask", { inputSchema: ASK_INPUT, description: "asks" })(async (ctx) => {
        await ctx.emit({ type: "text", text: "hello journal" });
        return { text: "ok" };
      });
      const frames = await stream(agent, TASK, { prompt: "hi" });
      expect(finalState(frames)).toBe("completed");
      await agent.journalDrained();
      expect(received.length).toBeGreaterThanOrEqual(1);
      const entry = received[0] as { turn?: number; event: { type: string; text?: string } };
      expect(entry.event.type).toBe("text");
      expect(entry.event.text).toBe("hello journal");
      expect(entry.turn).toBeUndefined();
    } finally {
      server.close();
    }
  });

  test("a session turn starts its journal turn before its CLI runs and syncs after it", async () => {
    process.env["DAIMYO_JOURNAL"] = "1";
    const sidecar = await journalSidecar();
    try {
      const agent = new Agent("journal-test", { description: "journals" });
      agent.operation("ask", { inputSchema: ASK_INPUT, description: "asks" })(async (ctx) => {
        sidecar.calls.push("handler");
        await ctx.emit({ type: "text", text: "turn two" });
        return { text: "ok" };
      });
      const frames = await stream(agent, { ...TASK, session: SESSION_TURN }, { prompt: "hi" });
      expect(finalState(frames)).toBe("completed");
      expect(sidecar.calls).toEqual([
        'POST /journal/turn {"turn":2}',
        "handler",
        "event turn=2 turn two",
        "POST /journal/sync",
      ]);
    } finally {
      sidecar.close();
    }
  });

  test("a session turn does not run when the journal cannot start it", async () => {
    process.env["DAIMYO_JOURNAL"] = "1";
    const sidecar = await journalSidecar((path) => (path === "/journal/turn" ? { status: 502 } : { status: 204 }));
    try {
      let ran = false;
      const agent = new Agent("journal-test", { description: "journals" });
      agent.operation("ask", { inputSchema: ASK_INPUT, description: "asks" })(async () => {
        ran = true;
        return { text: "ok" };
      });
      const frames = await stream(agent, { ...TASK, session: SESSION_TURN }, { prompt: "hi" });
      expect(finalState(frames)).toBe("failed");
      expect(ran).toBe(false);
    } finally {
      sidecar.close();
    }
  });
  test("a slow journal turn start still runs the turn", async () => {
    process.env["DAIMYO_JOURNAL"] = "1";
    // The sidecar may hold the journal's lock for as long as a real archive
    // takes — after a large restore, minutes. The SDK's journal fetches
    // carry no timeout, and this pins it: an 8 s turn start must not fail
    // the turn (§8.7). The delay is itself the subject: a genuine wait on
    // a real socket through Bun's fetch, which fake timers cannot stand in
    // for — deterministic time control would not exercise the timeout path
    // at all.
    const calls: string[] = [];
    const server = createServer((request, response) => {
      const chunks: Buffer[] = [];
      request.on("data", (chunk: Buffer) => chunks.push(chunk));
      request.on("end", () => {
        const path = request.url ?? "";
        const body = Buffer.concat(chunks).toString("utf-8");
        calls.push(`${request.method} ${path} ${body}`.trim());
        if (path === "/journal/turn") {
          setTimeout(() => response.writeHead(204).end(), 8_000);
          return;
        }
        response.writeHead(204).end();
      });
    });
    await new Promise<void>((resolve) => server.listen(15000, "127.0.0.1", resolve));
    try {
      const agent = new Agent("slow-journal-test", { description: "waits for the sidecar" });
      agent.operation("ask", { inputSchema: ASK_INPUT, description: "asks" })(async () => {
        calls.push("handler");
        return { text: "ok" };
      });
      const frames = await stream(
        agent,
        { ...TASK, session: { id: SESSION_TURN.id, turn: 9, resumed: false } },
        { prompt: "hi" },
      );
      expect(finalState(frames)).toBe("completed");
      expect(calls).toEqual([
        'POST /journal/turn {"turn":9}',
        "handler",
        "POST /journal/sync",
      ]);
    } finally {
      server.close();
    }
  }, 30_000);
});

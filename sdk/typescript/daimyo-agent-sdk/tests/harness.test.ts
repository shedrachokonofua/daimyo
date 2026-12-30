/**
 * Harness runner tests (spec §6.3): recorded CLI streams replayed by a fake
 * CLI, driven through the agent contract like the engine drives a pod.
 */

import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Agent } from "../src/agent.ts";
import { ENGINE_GENERATION, JOB_GENERATION, type SessionBackgroundContext } from "../src/background-jobs.ts";
import type { SessionHistoryEntry } from "../src/context.ts";
import {
  needsPermissionHook,
  parseHarnessConfig,
  resolveTools,
  type HarnessConfig,
  type HarnessKind,
} from "../src/harness/config.ts";
import {
  PERMISSION_PROMPT_TOOL,
  PERMISSION_TOOL_TIMEOUT_MS,
  PLACEHOLDER_KEY,
} from "../src/harness/drivers.ts";
import { parseStructured, renderPrompt } from "../src/harness/prompt.ts";
import { createHarnessAgent } from "../src/harness/runner.ts";
import { claudeMcpConfig } from "../src/mcp.ts";
import { startFakeMcp } from "./fake-mcp.ts";
import { resultOf, statusDataOf, statusOf, type Frame } from "./frames.ts";

const FIXTURES = `${import.meta.dir}/../fixtures`;
const MODEL_BASE_URL = "http://127.0.0.1:15001/v1";
const MCP_SERVERS = [{ name: "web", url: "http://127.0.0.1:15006/web/mcp" }];
const ASK_INPUT = {
  type: "object",
  required: ["prompt"],
  properties: { prompt: { type: "string", minLength: 1 }, files: { type: "array" } },
};
const TEXT_OUTPUT = { type: "object", required: ["text"], properties: { text: { type: "string" } } };
const TRIAGE_OUTPUT = {
  type: "object",
  required: ["severity", "evidence"],
  properties: { severity: { type: "string" }, evidence: { type: "string" } },
};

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

type Overrides = {
  requiredMcpServers?: string[];
  tools?: { bash?: unknown; files?: unknown; web?: unknown };
  maxTurns?: number;
  backgroundJobs?: { enabled: boolean; budgetUsd: number };
  systemPrompt?: string;
  systemPromptMode?: "append" | "replace";
  timezone?: string;
};

/** The rendered §6.3 researcher config for `kind`. */
function harnessConfig(kind: HarnessKind = "claude-code", overrides: Overrides = {}): HarnessConfig {
  return parseHarnessConfig({
    harness: {
      kind,
      requiredMcpServers: overrides.requiredMcpServers,
      model: "moira/strong",
      systemPrompt: overrides.systemPrompt ?? "You research topics and write cited reports.",
      ...(overrides.systemPromptMode === undefined ? {} : { systemPromptMode: overrides.systemPromptMode }),
      ...(overrides.timezone === undefined ? {} : { timezone: overrides.timezone }),
      skills: { "deep-research": { "SKILL.md": "---\nname: deep-research\n---\nSearch widely.", "refs/a.md": "a" } },
      tools: overrides.tools ?? { bash: true, files: true, web: true },
      maxTurns: overrides.maxTurns ?? 200,
      ...(overrides.backgroundJobs === undefined ? {} : { backgroundJobs: overrides.backgroundJobs }),
      operations: [
        { name: "ask", inputSchema: ASK_INPUT, outputSchema: TEXT_OUTPUT, structured: false },
        {
          name: "triage",
          inputSchema: { type: "object" },
          outputSchema: TRIAGE_OUTPUT,
          structured: true,
          promptTemplate: "'Triage ' + input.url",
        },
      ],
    },
  });
}

let dir: string;
let record: string;
let binary: string;
let control: string;
const agents: Agent[] = [];

beforeEach(() => {
  dir = realpathSync(mkdtempSync(join(tmpdir(), "daimyo-harness-")));
  record = join(dir, "record.jsonl");
  binary = join(dir, "fake-cli");
  control = join(dir, "control.json");
  writeFileSync(binary, `#!/bin/sh\nexec "${process.execPath}" "${import.meta.dir}/fake-cli.ts" "$@"\n`);
  chmodSync(binary, 0o755);
});

afterEach(async () => {
  await Promise.all(agents.splice(0).map((agent) => agent.shutdown()));
  rmSync(dir, { recursive: true, force: true });
});

/** Decision endpoints a test started; stopped after it. */
const endpoints: Array<{ stop: (force?: boolean) => void }> = [];

afterEach(() => {
  for (const endpoint of endpoints.splice(0)) endpoint.stop(true);
});

/** A decision endpoint answering `/readyz`: 503 for its first `notReadyProbes` probes, then 200 (§9.4). */
function decisionEndpoint(notReadyProbes = 0): string {
  let probes = 0;
  const server = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    fetch: () => (probes++ < notReadyProbes ? new Response("not ready", { status: 503 }) : new Response("ok")),
  });
  endpoints.push(server);
  return `http://127.0.0.1:${server.port}`;
}

/** A loopback URL nothing listens on: the sidecar has not bound its decision port (§9.4). */
function silentEndpoint(): string {
  const server = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => new Response("ok") });
  const url = `http://127.0.0.1:${server.port}`;
  server.stop(true);
  return url;
}

/** A runner over the fake CLI replaying `transcript`. */
function agentFor(
  transcript: string,
  opts: {
    kind?: HarnessKind;
    exit?: number;
    sleepMs?: number;
    holdMs?: number;
    holdLines?: number;
    termMs?: number;
    lingerMs?: number;
    mcp?: boolean;
    mcpServers?: typeof MCP_SERVERS;
    maxModelErrors?: number;
    modelBaseUrl?: string;
    modelCall?: boolean;
    permission?: { url: string; waitMs?: number };
    prewarmSession?: string;
    jobGeneration?: string;
  } & Overrides = {},
): Agent {
  writeFileSync(control, JSON.stringify({ transcript, holdMs: opts.holdMs ?? 0 }));
  const agent = createHarnessAgent({
    config: harnessConfig(opts.kind, opts),
    workspace: join(dir, "workspace"),
    modelBaseUrl: opts.modelBaseUrl ?? MODEL_BASE_URL,
    binary,
    maxModelErrors: opts.maxModelErrors,
    permission: opts.permission,
    prewarmSession: opts.prewarmSession,
    env: {
      PATH: process.env["PATH"],
      HOME: dir,
      DAIMYO_MCP_SERVERS: opts.mcp === false ? undefined : JSON.stringify(opts.mcpServers ?? MCP_SERVERS),
      FAKE_CLI_RECORD: record,
      FAKE_CLI_CONTROL_FILE: control,
      FAKE_CLI_TRANSCRIPT: transcript,
      FAKE_CLI_EXIT: String(opts.exit ?? 0),
      FAKE_CLI_SLEEP_MS: String(opts.sleepMs ?? 0),
      FAKE_CLI_HOLD_MS: String(opts.holdMs ?? 0),
      FAKE_CLI_HOLD_LINES: String(opts.holdLines ?? 1),
      FAKE_CLI_TERM_MS: String(opts.termMs ?? 0),
      FAKE_CLI_LINGER_MS: String(opts.lingerMs ?? 0),
      FAKE_CLI_MODEL_CALL: opts.modelCall === true ? "1" : undefined,
      [JOB_GENERATION]: opts.jobGeneration,
    },
  });
  agents.push(agent);
  return agent;
}

type Recorded = { boot?: boolean; argv: string[]; stdin: string; pid: number; cwd: string; env: Record<string, string>; at: number };

test("CLI record readers wait for complete lines and reject malformed records", async () => {
  writeFileSync(record, "");
  expect(boots()).toEqual([]);
  const boot = '{"boot":true,"pid":42}\n';
  writeFileSync(record, boot + '{"stdin":');
  expect(boots()).toHaveLength(1);
  expect(recorded()).toEqual([]);
  const prompt = waitForPrompt();
  writeFileSync(record, boot + '{"stdin":"ready"}\n');
  expect((await prompt).stdin).toBe("ready");
  writeFileSync(record, "invalid\n");
  expect(recorded).toThrow(SyntaxError);
});

// A read can land in the middle of an append. The fake CLI terminates each
// record with a newline, including its last one.
function completeRecords(): Recorded[] {
  if (!existsSync(record)) return [];
  return readFileSync(record, "utf-8")
    .split("\n")
    .slice(0, -1)
    .map((line) => JSON.parse(line) as Recorded);
}

function recorded(): Recorded[] {
  return completeRecords().filter((entry) => entry.boot !== true);
}

function boots(): Recorded[] {
  return completeRecords().filter((entry) => entry.boot === true);
}

function nextTranscript(transcript: string, holdMs = 0): void {
  writeFileSync(control, JSON.stringify({ transcript, holdMs }));
}

/**
 * Resolves with the first defined `read()`; the test's own timeout bounds it.
 *
 * It reads again instead of using `fs.watch`: Bun drops an event that follows
 * another one for the same file, or of the same kind, within a millisecond. A
 * watcher woken by a file's creation could read it empty and never hear of
 * the write.
 */
async function waitFor<T>(read: () => T | undefined): Promise<T> {
  for (;;) {
    const value = read();
    if (value !== undefined) return value;
    await Bun.sleep(5);
  }
}

async function waitForFile(path: string): Promise<void> {
  await waitFor(() => existsSync(path) || undefined);
}

function waitForRecord(read: () => Recorded[], count = 1): Promise<Recorded> {
  return waitFor(() => read()[count - 1]);
}

function waitForPrompt(count = 1): Promise<Recorded> {
  return waitForRecord(recorded, count);
}

function flag(argv: string[], name: string): string | undefined {
  const index = argv.indexOf(name);
  return index === -1 ? undefined : argv[index + 1];
}

type Outcome = { state: unknown; events: Array<Record<string, unknown>>; terminal: Record<string, unknown> | null };
type Session = { id: string; turn: number; resumed: boolean; history?: SessionHistoryEntry[]; backgroundJobs?: SessionBackgroundContext };

/** The terminal data part (`{result}` / `{message}`), or `null` for a canceled task. */
function terminalOf(frame: Frame): Record<string, unknown> | null {
  const message = statusOf(frame)["message"];
  if (typeof message !== "object" || message === null || !("parts" in message)) return null;
  const parts = message.parts;
  if (!Array.isArray(parts) || parts.length === 0) return null;
  const data = statusDataOf(frame);
  if (typeof data !== "object" || data === null || Array.isArray(data)) throw new Error("terminal data is not an object");
  return { ...data };
}

/**
 * Starts one `message/stream`: resolves once the task snapshot (with its
 * id) arrives; `finish` reads the rest and splits events from the terminal payload.
 */
async function start(
  agent: Agent,
  input: unknown,
  opts: { operation?: string; session?: Session; deadline?: string; model?: string; trigger?: { kind: string; by: string } } = {},
): Promise<{ taskId: string; finish: () => Promise<Outcome> }> {
  const base = {
    ...TASK,
    deadline: opts.deadline ?? new Date(Date.now() + 60_000).toISOString(),
    ...(opts.model !== undefined ? { model: opts.model } : {}),
    ...(opts.trigger !== undefined ? { trigger: opts.trigger } : {}),
  };
  const task = opts.session === undefined ? base : { ...base, session: { history: [], ...opts.session } };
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
            contextId: opts.session?.id,
            parts: [{ kind: "data", data: { operation: opts.operation ?? "ask", input, task } }],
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
  const pump = async (enough: () => boolean): Promise<void> => {
    while (!enough()) {
      const { done, value } = await reader.read();
      if (done) return;
      buffer += decoder.decode(value, { stream: true });
      for (let end = buffer.indexOf("\n\n"); end !== -1; end = buffer.indexOf("\n\n")) {
        for (const line of buffer.slice(0, end).split("\n")) {
          if (line.startsWith("data:")) frames.push(JSON.parse(line.slice(5).trim()) as Frame);
        }
        buffer = buffer.slice(end + 2);
      }
    }
  };
  await pump(() => frames.length > 0);
  const first = frames[0];
  const taskId = first === undefined ? undefined : resultOf(first)["id"];
  if (typeof taskId !== "string") throw new Error("the stream did not open with the task snapshot");
  return {
    taskId,
    finish: async () => {
      await pump(() => false);
      const updates = frames.filter((frame) => resultOf(frame)["kind"] === "status-update");
      const final = updates[updates.length - 1];
      if (final === undefined) throw new Error("no status update");
      const events = updates
        .slice(0, -1)
        .map(terminalOf)
        .filter((event): event is Record<string, unknown> => event !== null);
      return { state: statusOf(final)["state"], events, terminal: terminalOf(final) };
    },
  };
}

/** Runs one `message/stream` to completion. */
async function run(
  agent: Agent,
  input: unknown,
  opts: { operation?: string; session?: Session; deadline?: string; model?: string; trigger?: { kind: string; by: string } } = {},
): Promise<Outcome> {
  return (await start(agent, input, opts)).finish();
}

describe("persistent session lifecycle", () => {
  const fixtures: Array<[HarnessKind, string]> = [
    ["claude-code", "claude-harness.jsonl"],
    ["omp", "pi-omp.jsonl"],
  ];

  test.each(fixtures)("%s: failed required discovery stops the turn before CLI invocation", async (kind, fixture) => {
    const agent = agentFor(`${FIXTURES}/${fixture}`, {
      kind, requiredMcpServers: ["web"], mcpServers: [{ name: "web", url: silentEndpoint() }],
    });
    const outcome = await run(agent, { prompt: "Continue" });
    expect(outcome.state).toBe("failed");
    const terminal = outcome.terminal as { message?: string };
    expect(terminal.message).toContain("Required MCP server unavailable: web");
    expect(terminal.message).toContain("stage=connect");
    expect(terminal.message).toContain("operation=initialize");
    expect(terminal.message).toContain("cause=connection_refused");
    expect(terminal.message).toContain("attempts=3");
    expect(existsSync(record)).toBe(false);
  });

  test.each(fixtures)("%s: optional server failure and unused tools allow completion", async (kind, fixture) => {
    const server = startFakeMcp();
    try {
      const agent = agentFor(`${FIXTURES}/${fixture}`, {
        kind, requiredMcpServers: ["web"],
        mcpServers: [{ name: "web", url: server.url }, { name: "extra", url: silentEndpoint() }],
      });
      expect((await run(agent, { prompt: "Continue" })).state).toBe("completed");
      expect(server.calls()).toEqual([]);
    } finally {
      server.stop();
    }
  });

  test.each(fixtures)("%s: a deadline thirty days away does not expire immediately", async (kind, fixture) => {
    const agent = agentFor(`${FIXTURES}/${fixture}`, { kind });
    const outcome = await run(agent, { prompt: "Continue" }, {
      session: { id: `long-deadline-${kind}`, turn: 1, resumed: false },
      deadline: new Date(Date.now() + 30 * 24 * 60 * 60 * 1_000).toISOString(),
    });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toHaveProperty("result");
  });

  test.each(fixtures)("%s: a deadline fails the held turn and restarts the next turn", async (kind, fixture) => {
    const transcript = `${FIXTURES}/${fixture}`;
    const agent = agentFor(transcript, { kind, holdMs: 30_000 });
    const session = { id: `deadline-${kind}`, turn: 1, resumed: false };
    // This integration exercises the real deadline clock and a child process, not a mocked timer.
    const outcome = await run(agent, { prompt: "Wait. [hold]" }, {
      session,
      deadline: new Date(Date.now() + 1_500).toISOString(),
    });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: `${kind}: session turn deadline exceeded` });
    nextTranscript(transcript);
    expect((await run(agent, { prompt: "Continue" }, { session: { ...session, turn: 2 } })).state).toBe("completed");
    const [first, second] = recorded();
    expect(first?.pid).toBeGreaterThan(0);
    expect(second?.pid).not.toBe(first?.pid);
    expect(second?.stdin).toBe("Continue");
  });

  test.each(fixtures)("%s: a mid-turn process crash fails the turn and restarts the saved session", async (kind, fixture) => {
    const transcript = `${FIXTURES}/${fixture}`;
    const agent = agentFor(transcript, { kind, holdMs: 30_000 });
    const session = { id: `crash-${kind}`, turn: 1, resumed: false };
    const running = await start(agent, { prompt: "Wait. [hold]" }, { session });
    const first = await waitForPrompt();
    await waitForFile(join(dir, "workspace", ".daimyo", "harness", "sessions.json"));
    process.kill(first.pid, "SIGKILL");
    const outcome = await running.finish();
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal?.["message"]).toContain("session CLI exited mid-turn with SIGKILL");
    nextTranscript(transcript);
    expect((await run(agent, { prompt: "Continue" }, { session: { ...session, turn: 2 } })).state).toBe("completed");
    const second = recorded()[1];
    expect(second?.pid).not.toBe(first.pid);
    expect(second?.stdin).toBe("Continue");
  });

  test("omp: a dead CLI answers the job inventory empty, so the next turn is dispatched and respawns", async () => {
    const transcript = `${FIXTURES}/pi-omp.jsonl`;
    const generation = "generation-dead-cli";
    const agent = agentFor(transcript, { kind: "omp", holdMs: 30_000, jobGeneration: generation, backgroundJobs: { enabled: true, budgetUsd: 1 } });
    const session = { id: "dead-cli-omp", turn: 1, resumed: false };
    const running = await start(agent, { prompt: "Wait. [hold]" }, { session });
    const first = await waitForPrompt();
    // Stands in for the runner's budget stop: the CLI dies and the turn fails.
    process.kill(first.pid, "SIGKILL");
    expect((await running.finish()).state).toBe("failed");
    // The engine's pre-turn reconcile: before the fix this answered
    // "session CLI is not running" forever, and the next turn never ran.
    const response = await agent.fetch(new Request("http://agent/", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 9, method: "daimyo/jobs", params: { action: "list", generation } }),
    }));
    const body = await response.json() as { result?: Record<string, unknown>; error?: unknown };
    expect(body.error).toBeUndefined();
    expect(body.result?.["jobs"]).toEqual([]);
    expect(body.result?.["backgroundJobs"]).toEqual({ supported: true, kinds: ["subagent", "command"] });
    nextTranscript(transcript);
    expect((await run(agent, { prompt: "Continue" }, { session: { ...session, turn: 2 } })).state).toBe("completed");
    expect(recorded()[1]?.pid).not.toBe(first.pid);
  });
});

describe("prewarmed session startup", () => {
  const fixtures: Array<[HarnessKind, string]> = [
    ["claude-code", "claude-harness.jsonl"],
    ["omp", "pi-omp.jsonl"],
  ];

  test.each(fixtures)("%s: the first turn after warm reuses the process pre-spawned at startup", async (kind, fixture) => {
    const session = { id: `warm-${kind}`, turn: 1, resumed: false };
    const agent = agentFor(`${FIXTURES}/${fixture}`, { kind, prewarmSession: session.id });
    await waitForRecord(boots);
    expect(boots()).toHaveLength(1);
    expect(recorded()).toHaveLength(0); // the prewarm sends no prompt
    // omp's handshake names its native session before any message, so a pod
    // that dies before the first turn still leaves the resume mapping.
    if (kind === "omp") {
      const sessionsFile = join(dir, "workspace", ".daimyo", "harness", "sessions.json");
      await waitForFile(sessionsFile);
      const map = JSON.parse(readFileSync(sessionsFile, "utf-8"));
      expect(map).toEqual({ [session.id]: join(boots()[0]!.cwd, "native-session.jsonl") });
    }
    await run(agent, { prompt: "first" }, { session });
    await run(agent, { prompt: "second" }, { session: { ...session, turn: 2 } });
    expect(boots()).toHaveLength(1); // no respawn: same process as the prewarm
    const [boot, first, second] = [boots()[0], ...recorded()];
    expect(first?.pid).toBe(boot?.pid);
    expect(second?.pid).toBe(boot?.pid);
    await agent.shutdown();
    expect(() => process.kill(boot!.pid, 0)).toThrow(); // the idle prewarm is not leaked
  });

  test.each([
    [false, "absolute"], [true, "absolute"],
    [false, "relative"], [true, "relative"],
  ] as const)("a missing omp transcript starts fresh (prewarm: %s, path: %s)", async (prewarm, pathKind) => {
    const session = { id: "missing-native", turn: 1, resumed: true };
    const stateDir = join(dir, "workspace", ".daimyo", "harness");
    mkdirSync(stateDir, { recursive: true });
    const missing = pathKind === "absolute" ? join(stateDir, "omp", "sessions", "never-written.jsonl") : "never-written.jsonl";
    // A fork can inherit the parent's only mapping, rather than its own key.
    writeFileSync(join(stateDir, "sessions.json"), JSON.stringify({ parent: missing }));
    const agent = agentFor(`${FIXTURES}/pi-omp.jsonl`, { kind: "omp", prewarmSession: prewarm ? session.id : undefined });
    const outcome = await run(agent, { prompt: "first" }, { session });
    expect(outcome.state).toBe("completed");
    expect(boots()[0]?.argv).not.toContain("--resume");
    const map = JSON.parse(readFileSync(join(stateDir, "sessions.json"), "utf-8"));
    expect(map).toEqual({ [session.id]: join(dir, "workspace", "native-session.jsonl") });
  });

  test.each([false, true])("an existing relative omp transcript resumes (prewarm: %s)", async (prewarm) => {
    const session = { id: "existing-native", turn: 2, resumed: true };
    const stateDir = join(dir, "workspace", ".daimyo", "harness");
    const sessionDir = join(stateDir, "omp", "sessions");
    mkdirSync(sessionDir, { recursive: true });
    writeFileSync(join(sessionDir, "previous.jsonl"), "");
    writeFileSync(join(stateDir, "sessions.json"), JSON.stringify({ [session.id]: "previous.jsonl" }));
    const agent = agentFor(`${FIXTURES}/pi-omp.jsonl`, { kind: "omp", prewarmSession: prewarm ? session.id : undefined });
    const outcome = await run(agent, { prompt: "continue" }, { session });
    expect(outcome.state).toBe("completed");
    expect(flag(boots()[0]?.argv ?? [], "--resume")).toBe("previous.jsonl");
  });

  test("a prewarmed pod resumes the persisted native session", async () => {
    const session = { id: "01JA0WARMRESUME00000000000A", turn: 1, resumed: false };
    const native = join(dir, "workspace", "previous-native-session.jsonl");
    mkdirSync(join(dir, "workspace", ".daimyo", "harness"), { recursive: true });
    writeFileSync(native, "");
    writeFileSync(join(dir, "workspace", ".daimyo", "harness", "sessions.json"), JSON.stringify({ [session.id]: native }));
    const agent = agentFor(`${FIXTURES}/pi-omp.jsonl`, { kind: "omp", prewarmSession: session.id });
    await waitForRecord(boots);
    expect(flag(boots()[0]?.argv ?? [], "--resume")).toBe(native);
    await run(agent, { prompt: "continue" }, { session });
    expect(recorded()[0]?.pid).toBe(boots()[0]?.pid); // adopted, not respawned
  });

  test("a permission URL that only appears after the prewarm respawns the process", async () => {
    const url = decisionEndpoint(1); // 503 for the prewarm's probe, ready after
    const session = { id: "01JA0WARMHOOK0000000000000A", turn: 1, resumed: false };
    const agent = agentFor(`${FIXTURES}/pi-omp.jsonl`, { kind: "omp", prewarmSession: session.id, permission: { url } });
    await waitForRecord(boots);
    const [prewarmed] = boots();
    const outcome = await run(agent, { prompt: "hi" }, { session });
    expect(outcome.state).toBe("completed");
    expect(boots()).toHaveLength(2); // the turn found the URL and respawned
    expect(recorded()[0]?.pid).not.toBe(prewarmed?.pid);
    expect(recorded()[0]?.pid).toBe(boots()[1]?.pid);
    expect(recorded()[0]?.argv).toContain("--extension"); // the respawn carries the permission hook
  });

  test("a runner without a session to prewarm spawns nothing until the first turn", async () => {
    const agent = agentFor(`${FIXTURES}/pi-omp.jsonl`, { kind: "omp" });
    await run(agent, { prompt: "hi" }, { session: { id: "01JA0NOWARM00000000000000A", turn: 1, resumed: false } });
    const [boot, first] = [boots()[0], recorded()[0]];
    expect(first?.pid).toBe(boot?.pid); // the first turn spawned its own process
    expect(boots()).toHaveLength(1);
  });

  test("the prewarm launches the configured model", async () => {
    const agent = agentFor(`${FIXTURES}/pi-omp.jsonl`, { kind: "omp", prewarmSession: "01JA0WARMMODEL00000000000A" });
    await waitForRecord(boots);
    expect(flag(boots()[0]?.argv ?? [], "--model")).toBe("daimyo/moira/strong");
    await agent.shutdown();
  });
});

describe("claude-code runner", () => {
  test.each([0, 1])("flushes pending live fragments when the CLI ends with status %i", async (exit) => {
    const transcript = join(dir, "partial.jsonl");
    const records = [
      { type: "stream_event", event: { type: "message_start", message: { id: "live", content: [] } } },
      { type: "stream_event", event: { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } } },
      { type: "stream_event", event: { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "a" } } },
      { type: "stream_event", event: { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "b" } } },
    ];
    writeFileSync(transcript, records.map((record) => JSON.stringify(record)).join("\n") + "\n");
    const outcome = await run(agentFor(transcript, { exit }), { prompt: "hi" });
    expect(outcome.state).toBe(exit === 0 ? "completed" : "failed");
    expect(outcome.events.filter((event) => event["type"] === "text_delta")).toEqual([
      { type: "text_delta", msg: "live", block: 0, kind: "text", offset: 0, text: "a" },
      { type: "text_delta", msg: "live", block: 0, kind: "text", offset: 1, text: "b" },
    ]);
  });

  test("flushes pending fragments before the authoritative block final", async () => {
    const transcript = join(dir, "partial-final.jsonl");
    const records = [
      { type: "stream_event", event: { type: "message_start", message: { id: "live", content: [] } } },
      { type: "stream_event", event: { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } } },
      { type: "stream_event", event: { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "a" } } },
      { type: "stream_event", event: { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "b" } } },
      { type: "assistant", message: { id: "live", role: "assistant", content: [{ type: "text", text: "ab" }] } },
      { type: "result", subtype: "success", is_error: false, result: "ab" },
    ];
    writeFileSync(transcript, records.map((record) => JSON.stringify(record)).join("\n") + "\n");
    const outcome = await run(agentFor(transcript), { prompt: "hi" });
    expect(outcome.state).toBe("completed");
    expect(outcome.events.map((event) => event["type"])).toEqual(["text_delta", "text_delta", "text"]);
    expect(outcome.events[1]).toMatchObject({ offset: 1, text: "b" });
    expect(outcome.events[2]).toMatchObject({ msg: "live", block: 0, text: "ab" });
  });

  test("maps a recorded Claude Code stream to Daimyo events and a {text} result", async () => {
    const outcome = await run(agentFor(`${FIXTURES}/claude-harness.jsonl`), { prompt: "Run the greeting command." });
    expect(outcome.state).toBe("completed");
    expect(outcome.events.map((event) => event["type"])).toEqual(["text", "tool_call", "tool_result", "text"]);
    expect(outcome.events[1]).toMatchObject({
      type: "tool_call",
      name: "Bash",
      args: { command: "echo hello-from-the-harness" },
    });
    expect(outcome.events[2]).toMatchObject({ type: "tool_result", ok: true, summary: "hello-from-the-harness" });
    expect(outcome.terminal).toEqual({ result: { text: "The command printed: hello-from-the-harness" } });
  });

  test("a CLI that answered but stays up (a background dev server) ends the turn with its answer", async () => {
    // The fake prints the whole transcript, `result` included, then lingers
    // for a minute like Claude Code waiting on a background shell.
    const started = Date.now();
    const outcome = await run(agentFor(`${FIXTURES}/claude-harness.jsonl`, { lingerMs: 60_000 }), { prompt: "hi" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { text: "The command printed: hello-from-the-harness" } });
    expect(Date.now() - started).toBeLessThan(15_000);
  }, 20_000);

  test("launches claude headless on the sidecar's model grant with only the granted tools", async () => {
    await run(agentFor(`${FIXTURES}/claude-harness.jsonl`, {
      mcpServers: [...MCP_SERVERS, { name: "daimyo", url: "http://127.0.0.1:15006/daimyo/mcp" }],
    }), { prompt: "Summarize", files: ["notes.md", { path: "data/x.csv" }] });
    const [call] = recorded();
    if (call === undefined) throw new Error("the CLI was not launched");
    expect(call.argv.slice(0, 6)).toEqual(["-p", "--output-format", "stream-json", "--verbose", "--include-partial-messages", "--model"]);
    expect(flag(call.argv, "--model")).toBe("moira/strong");
    expect(flag(call.argv, "--permission-mode")).toBe("dontAsk");
    // No setting source, and the hardening settings inline: a file path would
    // be writable by the agent, and `CLAUDE_CONFIG_DIR` must not supply hooks
    // or custom agents (§9.4).
    expect(flag(call.argv, "--setting-sources")).toBe("");
    expect(JSON.parse(flag(call.argv, "--settings") ?? "")).toEqual({
      disableAllHooks: true,
      enableAllProjectMcpServers: false,
      permissions: { defaultMode: "default" },
    });
    const tools = flag(call.argv, "--tools")?.split(",") ?? [];
    expect(tools).toEqual(expect.arrayContaining(["Agent", "TodoWrite", "Skill", "Bash", "Read", "WebSearch"]));
    expect(flag(call.argv, "--allowedTools")?.split(",")).toContain("mcp__web");
    expect(flag(call.argv, "--allowedTools")?.split(",")).toContain("mcp__daimyo");
    // The system prompt is read from a file: on the command line, an agent's
    // own `pkill -f <word>` would match and kill the harness.
    const systemPromptFile = flag(call.argv, "--append-system-prompt-file");
    expect(readFileSync(systemPromptFile ?? "", "utf8")).toBe("You research topics and write cited reports.");
    expect(call.argv.join(" ")).not.toContain("You research topics");
    expect(flag(call.argv, "--max-turns")).toBe("200");
    expect(call.argv).toContain("--strict-mcp-config");
    expect(call.argv).toContain("--no-session-persistence");
    expect(call.argv).not.toContain("--resume");
    expect(call.stdin).toBe(
      "Summarize\n\nFiles for this request (paths relative to the working directory):\n- notes.md\n- data/x.csv",
    );
    expect(call.cwd).toBe(join(dir, "workspace"));
    // The CLI reaches the sidecar's model port through the runner's model proxy.
    expect(call.env["ANTHROPIC_BASE_URL"]).toMatch(/^http:\/\/127\.0\.0\.1:\d+$/);
    expect(call.env["ANTHROPIC_BASE_URL"]).not.toBe("http://127.0.0.1:15001");
    expect(call.env["ANTHROPIC_AUTH_TOKEN"]).toBe(PLACEHOLDER_KEY);
    expect(call.env["ANTHROPIC_API_KEY"]).toBeUndefined();
    for (const slot of ["ANTHROPIC_DEFAULT_HAIKU_MODEL", "ANTHROPIC_SMALL_FAST_MODEL", "CLAUDE_CODE_SUBAGENT_MODEL"]) {
      expect(call.env[slot]).toBe("moira/strong");
    }
    const home = join(dir, "workspace", ".daimyo", "harness", "claude");
    expect(call.env["CLAUDE_CONFIG_DIR"]).toBe(home);
    // Task pods have a read-only root filesystem: home and temp live in the workspace.
    expect(call.env["HOME"]).toBe(join(dir, "workspace", ".daimyo", "harness", "home"));
    expect(call.env["TMPDIR"]).toBe(join(dir, "workspace", ".daimyo", "harness", "tmp"));
    // Skills ship as a session plugin: user settings are not loaded, so the
    // writable `CLAUDE_CONFIG_DIR` cannot carry them.
    const plugin = join(dir, "workspace", ".daimyo", "harness", "daimyo-skills");
    expect(flag(call.argv, "--plugin-dir")).toBe(plugin);
    expect(readFileSync(join(plugin, "skills", "deep-research", "SKILL.md"), "utf-8")).toContain("Search widely.");
    expect(readFileSync(join(plugin, "skills", "deep-research", "refs", "a.md"), "utf-8")).toBe("a");
    expect(existsSync(join(home, "skills"))).toBe(false);
  });

  test("writes the MCP config from DAIMYO_MCP_SERVERS", async () => {
    await run(agentFor(`${FIXTURES}/claude-harness.jsonl`), { prompt: "hi" });
    const [call] = recorded();
    const path = flag(call?.argv ?? [], "--mcp-config");
    expect(path).toBe(join(dir, "workspace", ".daimyo", "harness", "claude-mcp.json"));
    expect(readFileSync(path ?? "", "utf-8")).toBe(claudeMcpConfig(MCP_SERVERS));
    expect(JSON.parse(readFileSync(path ?? "", "utf-8"))).toEqual({
      mcpServers: { web: { type: "http", url: "http://127.0.0.1:15006/web/mcp" } },
    });
  });

  test("without mcp grants no MCP server is loaded", async () => {
    await run(agentFor(`${FIXTURES}/claude-harness.jsonl`, { mcp: false }), { prompt: "hi" });
    const [call] = recorded();
    expect(call?.argv).not.toContain("--mcp-config");
    expect(call?.argv).toContain("--strict-mcp-config");
    expect(flag(call?.argv ?? [], "--allowedTools")).not.toContain("mcp__");
  });

  test("session turns reuse Claude Code's process and resume natively after runner shutdown", async () => {
    const transcript = `${FIXTURES}/claude-harness.jsonl`;
    const session = { id: "01JA0SESSION0000000000000", turn: 1, resumed: false };
    const agent = agentFor(transcript);
    await run(agent, { prompt: "first" }, { session });
    await run(agent, { prompt: "second" }, { session: { ...session, turn: 2 } });
    await agent.shutdown();
    // A cold runner resumes the saved native conversation without replaying history.
    await run(agentFor(transcript), { prompt: "third" }, {
      session: { ...session, turn: 3, resumed: true, history: [{ turn: 2, role: "user", input: { prompt: "second" } }] },
    });
    const [first, second, third] = recorded();
    expect(first?.argv).not.toContain("--resume");
    expect(first?.argv).not.toContain("--no-session-persistence");
    const nativeId = "6f9e65bd-40fa-4fe6-ac89-28c22e5e1fb9";
    expect(first?.pid).toBeGreaterThan(0);
    expect(second?.pid).toBe(first?.pid);
    expect(second?.argv).toEqual(first?.argv);
    expect(second?.stdin).toBe("second");
    expect(third?.pid).not.toBe(first?.pid);
    expect(flag(third?.argv ?? [], "--resume")).toBe(nativeId);
    expect(third?.stdin).toBe("third");
    const map = JSON.parse(readFileSync(join(dir, "workspace", ".daimyo", "harness", "sessions.json"), "utf-8"));
    expect(map).toEqual({ [session.id]: nativeId });
  });

  test("a resumed turn without a native session replays the transcript", async () => {
    await run(agentFor(`${FIXTURES}/claude-harness.jsonl`), { prompt: "and now?" }, {
      session: {
        id: "01JA0OTHER00000000000000",
        turn: 4,
        resumed: true,
        history: [
          { turn: 3, role: "user", input: { prompt: "What is CEL?" } },
          { turn: 3, role: "agent", result: { text: "An expression language." } },
        ],
      },
    });
    const [call] = recorded();
    expect(call?.argv).not.toContain("--resume");
    expect(call?.stdin).toBe(
      "This conversation was restored after a restart; your earlier turns are below.\n\n" +
        "[turn 3] User: What is CEL?\n\n[turn 3] You: An expression language.\n\n[new message] User: and now?",
    );
  });

  test("a structured operation returns Claude Code's validated structured output", async () => {
    const outcome = await run(agentFor(`${FIXTURES}/claude-harness-structured.jsonl`), { url: "https://x/1" }, {
      operation: "triage",
    });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { severity: "high", evidence: "hello-from-the-harness" } });
    const [call] = recorded();
    expect(call?.stdin).toBe("Triage https://x/1");
    expect(JSON.parse(flag(call?.argv ?? [], "--json-schema") ?? "null")).toEqual(TRIAGE_OUTPUT);
    expect(flag(call?.argv ?? [], "--tools")?.split(",")).toContain("StructuredOutput");
  });

  test("an error result fails the task with Claude Code's message", async () => {
    const transcript = join(dir, "error.jsonl");
    writeFileSync(
      transcript,
      [
        JSON.stringify({ type: "system", subtype: "init", session_id: "s-err", tools: [] }),
        JSON.stringify({ type: "result", subtype: "success", is_error: true, result: "API Error: 401 invalid key", session_id: "s-err" }),
      ].join("\n"),
    );
    const outcome = await run(agentFor(transcript, { exit: 1 }), { prompt: "hi" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: "claude: API Error: 401 invalid key" });
  });

  /** The `StructuredOutput` calls of a run, in order, each with whether the CLI's schema check took it. */
  function submissions(events: Array<Record<string, unknown>>): boolean[] {
    const ids = events.filter((event) => event["type"] === "tool_call" && event["name"] === "StructuredOutput").map((event) => event["id"]);
    return ids.map((id) => events.find((event) => event["type"] === "tool_result" && event["id"] === id)?.["ok"] === true);
  }

  test("a structured answer the schema check sends back is corrected, and the corrected answer is the result", async () => {
    // The first cycle of the recorded rejection, then the recorded accepted
    // answer: the rejection names what is wrong and the model fixes it.
    const outcome = await run(agentFor(`${FIXTURES}/claude-harness-schema-corrected.jsonl`), { url: "https://x/1" }, {
      operation: "triage",
    });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { severity: "high", evidence: "hello-from-the-harness" } });
    expect(submissions(outcome.events)).toEqual([false, true]);
  });

  test("a structured answer rejected three times ends the task with that answer", async () => {
    // The recorded rejection cycle three times over: the runner stops the
    // CLI at the third and returns the attempt, so the engine's
    // output-schema check fails the task with `schema`.
    const outcome = await run(agentFor(`${FIXTURES}/claude-harness-schema-rejected-thrice.jsonl`), { url: "https://x/1" }, {
      operation: "triage",
    });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { severity: "yellow", evidence: "x" } });
    expect(submissions(outcome.events)).toEqual([false, false, false]);
    expect(outcome.events.at(-1)).toMatchObject({ type: "tool_result", ok: false });
  });

  test("a CLI that runs out of turns after a rejected structured answer ends the task with that answer", async () => {
    // Recorded: the real CLI rejected StructuredOutput {severity: "yellow"}
    // against an enum twice, and the model looped until error_max_turns.
    const outcome = await run(agentFor(`${FIXTURES}/claude-harness-schema-rejected.jsonl`), { url: "https://x/1" }, {
      operation: "triage",
    });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { severity: "yellow", evidence: "x" } });
    expect(submissions(outcome.events)).toEqual([false, false]);
  });

  test("ten failed model calls in a row fail the task, the error reported once", async () => {
    // Recorded: Claude Code's `api_retry` lines against an endpoint answering 429.
    const outcome = await run(agentFor(`${FIXTURES}/claude-429.jsonl`), { prompt: "hi" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: "claude-code: 10 model calls failed in a row: model API error 429: rate_limit" });
    expect(outcome.events).toEqual([
      { type: "reasoning", text: "claude error: model API error 429: rate_limit" },
      { type: "reasoning", text: "claude-code error: 10 model calls failed in a row: model API error 429: rate_limit" },
    ]);
  });

  test("the failure after repeated model errors names what the upstream said", async () => {
    const upstream = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      fetch: () => Response.json({ error: { message: "litellm.RateLimitError: moira/flash is paused" } }, { status: 429 }),
    });
    try {
      const agent = agentFor(`${FIXTURES}/claude-429.jsonl`, { modelBaseUrl: `http://127.0.0.1:${upstream.port}/v1`, modelCall: true });
      const outcome = await run(agent, { prompt: "hi" });
      expect(outcome.terminal).toEqual({
        message:
          "claude-code: 10 model calls failed in a row: model API error 429: rate_limit " +
          "(upstream 429: litellm.RateLimitError: moira/flash is paused)",
      });
    } finally {
      void upstream.stop(true);
    }
  });

  test("fewer failed model calls in a row than the limit do not halt the CLI; the reply still fails", async () => {
    const outcome = await run(agentFor(`${FIXTURES}/claude-429.jsonl`, { maxModelErrors: 11 }), { prompt: "hi" });
    // The recording ends on its tenth failed call: no halt cut it short, and
    // a reply whose last model call failed is no answer.
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: "claude-code: the model call failed: model API error 429: rate_limit" });
    expect(outcome.events).toEqual([{ type: "reasoning", text: "claude error: model API error 429: rate_limit" }]);
  });

  test("a spent model budget stops the CLI at once and fails the task with reason budget", async () => {
    // LiteLLM's answer once the grant's budgetUsd is spent; Claude Code would retry it for minutes.
    const budget = "Budget has been exceeded! Current cost: 0.0012, Max budget: 0.0";
    const upstream = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      fetch: () => Response.json({ error: { message: budget, type: "budget_exceeded", code: "400" } }, { status: 429 }),
    });
    try {
      const agent = agentFor(`${FIXTURES}/claude-429.jsonl`, {
        modelBaseUrl: `http://127.0.0.1:${upstream.port}/v1`,
        modelCall: true,
        sleepMs: 30_000,
      });
      const started = Date.now();
      const outcome = await run(agent, { prompt: "hi" });
      expect(Date.now() - started).toBeLessThan(5_000);
      expect(outcome.state).toBe("failed");
      expect(outcome.terminal).toEqual({ message: `claude-code: model budget exceeded: ${budget}`, reason: "budget" });
      expect(outcome.events).toEqual([{ type: "reasoning", text: `claude-code error: model budget exceeded: ${budget}` }]);
    } finally {
      void upstream.stop(true);
    }
  });

  test("a crashing CLI fails the task with its exit status", async () => {
    const transcript = join(dir, "empty.jsonl");
    writeFileSync(transcript, "");
    const outcome = await run(agentFor(transcript, { exit: 3 }), { prompt: "hi" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: "claude-code exited with status 3: " });
  });

  test("tasks/cancel stops a running CLI well within the 60 s grace", async () => {
    // The fake CLI would run for 30 s; only the runner's kill ends it early.
    const agent = agentFor(`${FIXTURES}/claude-harness.jsonl`, { sleepMs: 30_000 });
    const running = await start(agent, { prompt: "slow" });
    const started = Date.now();
    const cancel = await agent.fetch(
      new Request("http://agent/", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tasks/cancel", params: { id: running.taskId } }),
      }),
    );
    expect(cancel.status).toBe(200);
    const outcome = await running.finish();
    expect(outcome.state).toBe("canceled");
    expect(Date.now() - started).toBeLessThan(5_000);
  });

  test("a steer after a protocol interrupt reuses the interrupted turn's process", async () => {
    const transcript = `${FIXTURES}/claude-harness.jsonl`;
    const agent = agentFor(transcript, { holdMs: 30_000 });
    const session = { id: "01JA0STEER000000000000000", turn: 1, resumed: false };
    const interrupted = await start(agent, { prompt: "The codeword is KIWI. [hold]" }, { session });
    const deadline = Date.now() + 5_000;
    while (!existsSync(record)) {
      if (Date.now() > deadline) throw new Error("the CLI never started");
      await Bun.sleep(20);
    }
    // Time for the runner to read the session line.
    await Bun.sleep(300);
    const cancel = await agent.fetch(
      new Request("http://agent/", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tasks/cancel", params: { id: interrupted.taskId } }),
      }),
    );
    expect(cancel.status).toBe(200);
    nextTranscript(transcript);
    // The engine sends the steer immediately; the runner waits for the interrupted boundary.
    const steer = await start(agent, { prompt: "What is the codeword?" }, { session: { ...session, turn: 2 } });
    expect((await interrupted.finish()).state).toBe("canceled");
    expect((await steer.finish()).state).toBe("completed");

    const [first, second] = recorded();
    expect(first?.argv).not.toContain("--resume");
    expect(second?.pid).toBe(first?.pid);
    expect(second?.argv).toEqual(first?.argv);
    expect(second?.stdin).toBe("What is the codeword?");
    expect(existsSync(`${record}.exits`)).toBe(false);
  });

  test("claude-code: an interrupted turn with an open tool call prepends the notice to the next turn's prompt, cleared on turn 3", async () => {
    // Transcript: session init, assistant calls Bash sleep 120, then [cut].
    // Turn 1 gets interrupted while Bash is in flight.
    const transcript1 = join(dir, "claude-cut.jsonl");
    writeFileSync(
      transcript1,
      [
        JSON.stringify({ type: "system", subtype: "init", session_id: "claude-sess-cut" }),
        JSON.stringify({
          type: "assistant",
          message: {
            id: "msg-1",
            role: "assistant",
            content: [{ type: "tool_use", id: "tu-sleep", name: "Bash", input: { command: "sleep 120" } }],
          },
        }),
      ].join("\n") + "\n",
    );
    const transcriptNormal = join(dir, "claude-normal.jsonl");
    writeFileSync(
      transcriptNormal,
      [
        JSON.stringify({ type: "system", subtype: "init", session_id: "claude-sess-cut" }),
        JSON.stringify({ type: "result", subtype: "success", result: "all done" }),
      ].join("\n") + "\n",
    );

    const agent = agentFor(transcript1, { holdMs: 30_000, holdLines: 2, termMs: 100 });
    const session = { id: "01JA0CLAUDE_CUT0000000000", turn: 1, resumed: false };
    const turn1 = await start(agent, { prompt: "Run sleep 120. [hold]" }, { session });
    const deadline = Date.now() + 5_000;
    while (!existsSync(record)) {
      if (Date.now() > deadline) throw new Error("the CLI never started");
      await Bun.sleep(20);
    }
    // Let runner process the lines
    await Bun.sleep(300);

    const cancel = await agent.fetch(
      new Request("http://agent/", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tasks/cancel", params: { id: turn1.taskId } }),
      }),
    );
    expect(cancel.status).toBe(200);

    // Switch transcript for subsequent turns so they complete immediately
    nextTranscript(transcriptNormal);

    // Turn 2: the prompt should contain the notice naming Bash(sleep 120)
    const turn2 = await start(agent, { prompt: "How did it go?" }, { session: { ...session, turn: 2 } });
    expect((await turn1.finish()).state).toBe("canceled");
    expect((await turn2.finish()).state).toBe("completed");

    // Turn 3: notice is cleared
    const turn3 = await start(agent, { prompt: "What next?" }, { session: { ...session, turn: 3 } });
    expect((await turn3.finish()).state).toBe("completed");

    const runs = recorded();
    expect(runs).toHaveLength(3);
    expect(new Set(runs.map((call) => call.pid)).size).toBe(1);
    const run2 = runs[1];
    expect(run2?.stdin).toContain("Your previous turn was interrupted while this tool call was running");
    expect(run2?.stdin).toContain("Bash(\"sleep 120\")");
    expect(run2?.stdin).toContain("How did it go?");
    expect(run2?.stdin.indexOf("Your previous turn was interrupted")).toBe(0);

    const run3 = runs[2];
    expect(run3?.stdin).toBe("What next?");
    expect(run3?.stdin).not.toContain("interrupted");
  });

  test("claude-code: a turn interrupted with no open call gets no notice on the next turn", async () => {
    // Transcript: session init, assistant speaks text (no tool call), holds.
    const transcript = join(dir, "claude-notool.jsonl");
    writeFileSync(
      transcript,
      [
        JSON.stringify({ type: "system", subtype: "init", session_id: "claude-sess-notool" }),
        JSON.stringify({
          type: "assistant",
          message: { id: "msg-1", role: "assistant", content: [{ type: "text", text: "Thinking..." }] },
        }),
      ].join("\n") + "\n",
    );
    const transcriptNormal = join(dir, "claude-sess-notool-fin.jsonl");
    writeFileSync(
      transcriptNormal,
      [
        JSON.stringify({ type: "system", subtype: "init", session_id: "claude-sess-notool" }),
        JSON.stringify({ type: "result", subtype: "success", result: "ok" }),
      ].join("\n") + "\n",
    );

    const agent = agentFor(transcript, { holdMs: 30_000, termMs: 100 });
    const session = { id: "01JA0CLAUDE_NOTOOL00000000", turn: 1, resumed: false };
    const turn1 = await start(agent, { prompt: "Think. [hold]" }, { session });
    const deadline = Date.now() + 5_000;
    while (!existsSync(record)) {
      if (Date.now() > deadline) throw new Error("the CLI never started");
      await Bun.sleep(20);
    }
    await Bun.sleep(300);

    const cancel = await agent.fetch(
      new Request("http://agent/", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tasks/cancel", params: { id: turn1.taskId } }),
      }),
    );
    expect(cancel.status).toBe(200);

    nextTranscript(transcriptNormal);

    const turn2 = await start(agent, { prompt: "Continue" }, { session: { ...session, turn: 2 } });
    expect((await turn1.finish()).state).toBe("canceled");
    expect((await turn2.finish()).state).toBe("completed");

    const runs = recorded();
    expect(runs).toHaveLength(2);
    expect(runs[1]?.pid).toBe(runs[0]?.pid);
    const run2 = runs[1];
    expect(run2?.stdin).toBe("Continue");
    expect(run2?.stdin).not.toContain("interrupted");
  });
});

describe("omp runner", () => {
  test("a reply that ends on a model call omp does not retry fails with the upstream error", async () => {
    // A revoked LiteLLM key: omp gives up on the 401 at once and closes the
    // reply with no text. It used to succeed with an empty answer.
    const outcome = await run(agentFor(`${FIXTURES}/omp-401.jsonl`, { kind: "omp" }), { prompt: "add my old spice" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({
      message: expect.stringContaining("omp: the model call failed: 401 Authentication Error, Invalid proxy server token passed."),
    });
  });
});

describe("prompts", () => {
  const ask = harnessConfig().operations[0];
  const triage = harnessConfig().operations[1];
  if (ask === undefined || triage === undefined) throw new Error("fixture operations");

  test("a promptTemplate must produce a string", () => {
    expect(renderPrompt(triage, { url: "u" })).toBe("Triage u");
    expect(() => renderPrompt({ ...triage, promptTemplate: "1 + 2" }, {})).toThrow("must produce a string");
  });

  test("an operation without a template and prompt sends its input as JSON", () => {
    expect(renderPrompt({ ...ask, name: "other" }, { a: 1 })).toBe('{"a":1}');
  });

  test("a job-origin turn prompts with the completion, never its delivery envelope", () => {
    const envelope = { deliveries: [{ id: "del-1" }], jobIds: ["job-1"] };
    const prompt = renderPrompt(triage, envelope, { completion: "NOTICE", jobOrigin: true });
    expect(prompt.startsWith("NOTICE\n\nBackground work you started in this session has finished.")).toBe(true);
    expect(prompt).not.toContain("del-1");
    expect(prompt).not.toContain("Triage");
  });

  test("structured answers parse from bare, fenced, or embedded JSON", () => {
    expect(parseStructured('{"a": 1}')).toEqual({ a: 1 });
    expect(parseStructured('Here:\n```json\n{"a": 2}\n```')).toEqual({ a: 2 });
    expect(parseStructured('Result {"a": 3} done')).toEqual({ a: 3 });
    expect(parseStructured("no json")).toBe("no json");
  });

  test("the harness config is validated", () => {
    expect(() => parseHarnessConfig({ harness: { kind: "cursor" } })).toThrow("unknown kind");
    expect(() => parseHarnessConfig({})).toThrow("harness must be an object");
  });
  test("a retry's grader feedback is appended to every operation's prompt, templated or not", () => {
    const verdict = { passed: false, criteria: [{ name: "case", passed: false, note: "reply is lowercase" }], iteration: 1 };
    const note = `\n\nGrader feedback on your previous answer (it did not meet the rubric; revise it and answer again):\n${JSON.stringify(verdict)}`;
    expect(renderPrompt(ask, { prompt: "hi", feedback: verdict })).toBe(`hi${note}`);
    expect(renderPrompt(triage, { url: "u", feedback: verdict })).toBe(`Triage u${note}`);
    expect(renderPrompt({ ...ask, name: "other" }, { a: 1, feedback: verdict })).toBe(`{"a":1}${note}`);
  });

  test("a retry's feedback reaches the CLI's prompt on the same pod", async () => {
    const verdict = { passed: false, criteria: [], iteration: 1 };
    await run(agentFor(`${FIXTURES}/claude-harness.jsonl`), { prompt: "hello", feedback: verdict });
    const [call] = recorded();
    expect(call?.stdin).toBe(`hello\n\nGrader feedback on your previous answer (it did not meet the rubric; revise it and answer again):\n${JSON.stringify(verdict)}`);
  });
});

describe("tool permission policies (§9.4)", () => {
  test("the bundle carries a group's policy and resolves it", () => {
    const config = harnessConfig("claude-code", {
      tools: { bash: { policy: "ask" }, files: { policy: "deny" }, web: true },
    });
    expect(config.tools.bash).toEqual({ policy: "ask", when: undefined });
    const resolved = resolveTools(config.tools);
    expect(resolved.bash).toEqual({ enabled: true, policy: "ask" });
    expect(resolved.files).toEqual({ enabled: false, policy: "deny" });
    expect(resolved.web).toEqual({ enabled: true, policy: "allow" });
    expect(needsPermissionHook(resolved)).toBe(true);
    expect(needsPermissionHook(resolveTools({ bash: true, files: false, web: false }))).toBe(false);
    expect(() =>
      resolveTools({ bash: { policy: "maybe" } as never, files: false, web: false }),
    ).toThrow(/policy must be one of/);
  });

  test("claude asks the sidecar for a hooked group and never gets a denied one", async () => {
    const url = decisionEndpoint();
    await run(
      agentFor(`${FIXTURES}/claude-harness.jsonl`, {
        tools: { bash: { policy: "ask" }, files: { policy: "deny" }, web: true },
        permission: { url },
        mcpServers: [...MCP_SERVERS, { name: "daimyo", url: "http://127.0.0.1:15006/daimyo/mcp" }],
      }),
      { prompt: "Summarize" },
    );
    const [call] = recorded();
    if (call === undefined) throw new Error("the CLI was not launched");
    expect(flag(call.argv, "--permission-prompt-tool")).toBe(PERMISSION_PROMPT_TOOL);
    expect(flag(call.argv, "--permission-prompt-tool")).toBe("mcp__daimyo_permission__permission_prompt");
    expect(call.argv).not.toContain("--permission-mode");
    const tools = flag(call.argv, "--tools")?.split(",") ?? [];
    expect(tools).toContain("Agent");
    // Subagents inherit `--tools`, so a group the parent cannot use is
    // unavailable to the agents it delegates to as well.
    expect(tools).not.toContain("Read");
    expect(tools).toContain("Bash");
    expect(tools).toContain("WebFetch");
    expect(tools).toContain("Skill");
    const allowed = flag(call.argv, "--allowedTools")?.split(",") ?? [];
    expect(allowed).not.toContain("Bash");
    expect(allowed).toContain("TodoWrite");
    expect(allowed).toContain("mcp__web");
    expect(call.env["MCP_TOOL_TIMEOUT"]).toBe(String(PERMISSION_TOOL_TIMEOUT_MS));
    const mcpConfig = JSON.parse(
      readFileSync(join(dir, "workspace", ".daimyo", "harness", "claude-mcp.json"), "utf-8"),
    );
    expect(mcpConfig.mcpServers["daimyo"]).toEqual({ type: "http", url: "http://127.0.0.1:15006/daimyo/mcp" });
    expect(mcpConfig.mcpServers["daimyo_permission"]).toEqual({ type: "http", url: `${url}/mcp` });
  });

  test("claude without a decision endpoint pre-approves its groups as before", async () => {
    await run(agentFor(`${FIXTURES}/claude-harness.jsonl`, { permission: { url: silentEndpoint() } }), { prompt: "Summarize" });
    const [call] = recorded();
    expect(flag(call?.argv ?? [], "--permission-mode")).toBe("dontAsk");
    expect(call?.argv).not.toContain("--permission-prompt-tool");
    expect(flag(call?.argv ?? [], "--allowedTools")?.split(",")).toContain("Bash");
    expect(call?.env["MCP_TOOL_TIMEOUT"]).toBeUndefined();
  });

  test("a decision endpoint that answers late is awaited, then the hook is used", async () => {
    const url = decisionEndpoint(2);
    const outcome = await run(
      agentFor(`${FIXTURES}/claude-harness.jsonl`, {
        tools: { bash: { policy: "ask" }, files: false, web: false },
        permission: { url, waitMs: 10_000 },
      }),
      { prompt: "Summarize" },
    );
    expect(outcome.state).toBe("completed");
    const [call] = recorded();
    expect(flag(call?.argv ?? [], "--permission-prompt-tool")).toBe(PERMISSION_PROMPT_TOOL);
  });

  test("an endpoint that never answers fails the task before the CLI starts", async () => {
    const outcome = await run(
      agentFor(`${FIXTURES}/claude-harness.jsonl`, {
        tools: { bash: { policy: "ask" }, files: false, web: false },
        permission: { url: silentEndpoint(), waitMs: 300 },
      }),
      { prompt: "Summarize" },
    );
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: "the permission endpoint is unavailable" });
    expect(existsSync(record)).toBe(false);
  });

  test("an all-allow bundle still hooks its groups when the endpoint answers", async () => {
    await run(agentFor(`${FIXTURES}/claude-harness.jsonl`, { permission: { url: decisionEndpoint() } }), {
      prompt: "Summarize",
    });
    const [call] = recorded();
    expect(flag(call?.argv ?? [], "--permission-prompt-tool")).toBe(PERMISSION_PROMPT_TOOL);
  });

  test("omp gates its built-ins through the sidecar extension", async () => {
    const url = decisionEndpoint();
    await run(
      agentFor(`${FIXTURES}/pi-omp.jsonl`, {
        kind: "omp",
        tools: { bash: { policy: "ask" }, files: true, web: { policy: "deny" } },
        permission: { url },
      }),
      { prompt: "Review this repository" },
    );
    const [call] = recorded();
    expect(flag(call?.argv ?? [], "--tools")).toBe("task,wait,bash,eval,read,write,edit,glob,grep");
    expect(call?.argv).toContain("--extension");
    expect(call?.env["DAIMYO_PERMISSION_URL"]).toBe(url);
    expect(call?.argv).not.toContain("--auto-approve");
  });

  test("omp retains its inherited deny guard without a decision endpoint", async () => {
    await run(agentFor(`${FIXTURES}/pi-omp.jsonl`, { kind: "omp", permission: { url: silentEndpoint() } }), {
      prompt: "Review this repository",
    });
    const [call] = recorded();
    expect(call?.argv).not.toContain("--auto-approve");
    expect(call?.argv).toContain("--extension");
    expect(JSON.parse(call!.env["DAIMYO_TOOL_POLICY"]!)).toEqual({
      bash: { enabled: true, policy: "allow" },
      files: { enabled: true, policy: "allow" },
      web: { enabled: true, policy: "allow" },
    });
    expect(call?.env["DAIMYO_PERMISSION_URL"]).toBeUndefined();
  });

  test("omp systemPromptMode replace swaps the template, disables coding defaults, and sets TZ", async () => {
    await run(
      agentFor(`${FIXTURES}/pi-omp.jsonl`, {
        kind: "omp",
        systemPrompt: "You are Orion, a personal assistant.",
        systemPromptMode: "replace",
        timezone: "America/Toronto",
      }),
      { prompt: "Hello" },
    );
    const [call] = recorded();
    const templateFlag = call?.argv.find((arg) => arg.startsWith("--system-prompt-template="));
    const appendFlag = call?.argv.find((arg) => arg.startsWith("--append-system-prompt="));
    expect(templateFlag).toBeDefined();
    expect(appendFlag).toBeDefined();
    const templateText = readFileSync(templateFlag!.slice("--system-prompt-template=".length), "utf-8");
    expect(templateText.startsWith("{{appendPrompt}}")).toBe(true);
    expect(templateText).toContain("xd://");
    expect(templateText).not.toContain("trusted coding assistant");
    expect(readFileSync(appendFlag!.slice("--append-system-prompt=".length), "utf-8")).toBe(
      "You are Orion, a personal assistant.",
    );
    const configYml = readFileSync(join(dir, "workspace", ".daimyo", "harness", "omp", "config.yml"), "utf-8");
    expect(configYml).toContain("personality: none");
    expect(configYml).toContain("encourageEdits: false");
    expect(configYml).toContain("autoqa: false");
    expect(configYml).toContain('- "reviewer"');
    expect(configYml).toContain('- "security-reviewer"');
    expect(call?.env["PI_AUTO_QA"]).toBe("0");
    expect(call?.env["TZ"]).toBe("America/Toronto");
  });

  test("parseHarnessConfig rejects replace mode on claude-code or without systemPrompt", () => {
    const base = {
      kind: "claude-code",
      model: "moira/strong",
      systemPrompt: "Custom prompt",
      systemPromptMode: "replace",
      tools: { bash: false, files: false, web: false },
      operations: [{ name: "ask", inputSchema: ASK_INPUT, outputSchema: TEXT_OUTPUT, structured: false }],
    };
    expect(() => parseHarnessConfig({ harness: base })).toThrow(/only supported by the omp and strands harnesses/);
    expect(() =>
      parseHarnessConfig({ harness: { ...base, kind: "omp", systemPrompt: undefined } }),
    ).toThrow(/requires systemPrompt/);
  });

  test("operation harness overrides and task.model cascade through claude-code and omp drivers", async () => {
    const parsed = parseHarnessConfig({
      harness: {
        kind: "claude-code",
        model: "moira/strong",
        maxTurns: 20,
        tools: { bash: false, files: false, web: false },
        operations: [
          {
            name: "deep",
            inputSchema: ASK_INPUT,
            outputSchema: TEXT_OUTPUT,
            structured: false,
            harness: { model: "moira/frontier", maxTurns: 6 },
          },
        ],
      },
    });
    expect(parsed.operations[0]?.harness).toEqual({ model: "moira/frontier", maxTurns: 6 });

    writeFileSync(control, JSON.stringify({ transcript: `${FIXTURES}/claude-harness.jsonl`, holdMs: 0 }));
    const claudeAgent = createHarnessAgent({
      config: parsed,
      workspace: join(dir, "workspace"),
      modelBaseUrl: MODEL_BASE_URL,
      mcpServers: [],
      binary,
      permission: { url: silentEndpoint() },
      env: {
        PATH: process.env["PATH"],
        HOME: dir,
        FAKE_CLI_RECORD: record,
        FAKE_CLI_CONTROL_FILE: control,
        FAKE_CLI_TRANSCRIPT: `${FIXTURES}/claude-harness.jsonl`,
      },
    });
    agents.push(claudeAgent);

    await run(claudeAgent, { prompt: "op override" }, { operation: "deep" });
    const [opCall] = recorded();
    expect(flag(opCall!.argv, "--model")).toBe("moira/frontier");
    expect(flag(opCall!.argv, "--max-turns")).toBe("6");

    await run(claudeAgent, { prompt: "task override" }, { operation: "deep", model: "moira/balanced" });
    const [, taskCall] = recorded();
    expect(flag(taskCall!.argv, "--model")).toBe("moira/balanced");
    expect(flag(taskCall!.argv, "--max-turns")).toBe("6");
    expect(taskCall!.env["ANTHROPIC_MODEL"]).toBe("moira/balanced");
  });

  test.each([
    ["omp", "pi-omp.jsonl"],
    ["claude-code", "claude-harness.jsonl"],
  ] as const)("%s: swarm_message, swarm_item, and session_alarm deliveries are accepted and placed in the prompt", async (kind, fixture) => {
    const generation = "01JSWARMGEN00000000000001";
    const sessionId = `swarm-${kind}`;
    // Note: backgroundJobs is NOT opted in on the agent config, matching a standard swarm member.
    const agent = agentFor(`${FIXTURES}/${fixture}`, { kind, jobGeneration: generation });
    const swarmXml = '<swarm_message swarm="sw-1" from="owner" seq="1" hop="0" untrusted="true">\nBuild the feature\n</swarm_message>';
    const itemXml = '<swarm_item swarm="sw-1" item_id="item-9" reason="assigned" from="owner" hop="0" untrusted="true">\ntitle: Ship fix\nDetails\n</swarm_item>';
    const alarmXml = '<session_alarm id="alarm-3" due_at="2026-12-08T12:00:00Z">\nFollow up\n</session_alarm>';
    const outcome = await run(agent, {}, {
      trigger: { kind: "job", by: "engine" },
      session: {
        id: sessionId,
        turn: 1,
        resumed: false,
        backgroundJobs: {
          generation,
          deliveries: [
            {
              id: `del-job-${sessionId}-engine-msg1`,
              job: {
                id: `job-${sessionId}-engine-msg1`,
                session: sessionId,
                generation: ENGINE_GENERATION,
                nativeId: "msg1",
                revision: 1,
                kind: "swarm_message",
                originTask: "swarm",
                originTurn: 0,
                parentToolCallId: "msg1",
                label: "swarm message from owner",
                state: "succeeded",
                createdAt: "2026-12-08T00:00:00Z",
                summary: swarmXml,
                result: { swarmId: "sw-1", from: "owner", xml: swarmXml },
              },
            },
            {
              id: `del-job-${sessionId}-engine-item9`,
              job: {
                id: `job-${sessionId}-engine-item9`,
                session: sessionId,
                generation: ENGINE_GENERATION,
                nativeId: "item9",
                revision: 1,
                kind: "swarm_item",
                originTask: "swarm",
                originTurn: 0,
                parentToolCallId: "item9",
                label: "swarm item assigned: Ship fix",
                state: "succeeded",
                createdAt: "2026-12-08T00:00:00Z",
                summary: itemXml,
                result: { swarmId: "sw-1", itemId: "item-9", xml: itemXml },
              },
            },
            {
              id: `del-job-${sessionId}-engine-alarm3`,
              job: {
                id: `job-${sessionId}-engine-alarm3`,
                session: sessionId,
                generation: ENGINE_GENERATION,
                nativeId: "alarm3",
                revision: 1,
                kind: "session_alarm",
                originTask: "alarm",
                originTurn: 0,
                parentToolCallId: "alarm3",
                label: "session alarm",
                state: "succeeded",
                createdAt: "2026-12-08T00:00:00Z",
                summary: alarmXml,
                result: { alarmId: "alarm-3", xml: alarmXml },
              },
            },
          ],
        },
      },
    });
    expect(outcome.state).toBe("completed");
    const prompt = recorded()[0]?.stdin ?? "";
    expect(prompt).toContain(swarmXml);
    expect(prompt).toContain(itemXml);
    expect(prompt).toContain(alarmXml);
  });
});

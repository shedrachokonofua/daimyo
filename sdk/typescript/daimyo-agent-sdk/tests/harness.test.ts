/**
 * Harness runner tests (spec §6.3): recorded CLI streams replayed by a fake
 * CLI, driven through the agent contract like the engine drives a pod.
 */

import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdtempSync, readFileSync, rmSync, watch, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import type { Agent } from "../src/agent.ts";
import type { SessionHistoryEntry } from "../src/context.ts";
import {
  needsPermissionHook,
  parseHarnessConfig,
  resolveTools,
  type HarnessConfig,
  type HarnessKind,
} from "../src/harness/config.ts";
import {
  CODEX_NO_MATCH_CATALOG,
  PERMISSION_PROMPT_TOOL,
  PERMISSION_TOOL_TIMEOUT_MS,
  PLACEHOLDER_KEY,
} from "../src/harness/drivers.ts";
import { parseStructured, renderPrompt } from "../src/harness/prompt.ts";
import { createHarnessAgent } from "../src/harness/runner.ts";
import { claudeMcpConfig } from "../src/mcp.ts";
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
  tools?: { bash?: unknown; files?: unknown; web?: unknown };
  maxTurns?: number;
};

/** The rendered §6.3 researcher config for `kind`. */
function harnessConfig(kind: HarnessKind = "claude-code", overrides: Overrides = {}): HarnessConfig {
  return parseHarnessConfig({
    harness: {
      kind,
      model: "moira/strong",
      systemPrompt: "You research topics and write cited reports.",
      skills: { "deep-research": { "SKILL.md": "---\nname: deep-research\n---\nSearch widely.", "refs/a.md": "a" } },
      tools: overrides.tools ?? { bash: true, files: true, web: true },
      maxTurns: overrides.maxTurns ?? 200,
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
  dir = mkdtempSync(join(tmpdir(), "daimyo-harness-"));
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
    maxModelErrors?: number;
    modelBaseUrl?: string;
    modelCall?: boolean;
    permission?: { url: string; waitMs?: number };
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
    env: {
      PATH: process.env["PATH"],
      HOME: dir,
      DAIMYO_MCP_SERVERS: opts.mcp === false ? undefined : JSON.stringify(MCP_SERVERS),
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
    },
  });
  agents.push(agent);
  return agent;
}

type Recorded = { argv: string[]; stdin: string; pid: number; cwd: string; env: Record<string, string>; at: number };

function recorded(): Recorded[] {
  return readFileSync(record, "utf-8")
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line) as Recorded);
}

function nextTranscript(transcript: string, holdMs = 0): void {
  writeFileSync(control, JSON.stringify({ transcript, holdMs }));
}

async function waitForFile(path: string): Promise<void> {
  if (existsSync(path)) return;
  await new Promise<void>((resolve) => {
    const watcher = watch(dirname(path), () => {
      if (existsSync(path)) {
        watcher.close();
        resolve();
      }
    });
    if (existsSync(path)) {
      watcher.close();
      resolve();
    }
  });
}

function flag(argv: string[], name: string): string | undefined {
  const index = argv.indexOf(name);
  return index === -1 ? undefined : argv[index + 1];
}

type Outcome = { state: unknown; events: Array<Record<string, unknown>>; terminal: Record<string, unknown> | null };
type Session = { id: string; turn: number; resumed: boolean; history?: SessionHistoryEntry[] };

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
  opts: { operation?: string; session?: Session; deadline?: string } = {},
): Promise<{ taskId: string; finish: () => Promise<Outcome> }> {
  const base = { ...TASK, deadline: opts.deadline ?? new Date(Date.now() + 60_000).toISOString() };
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
async function run(agent: Agent, input: unknown, opts: { operation?: string; session?: Session; deadline?: string } = {}): Promise<Outcome> {
  return (await start(agent, input, opts)).finish();
}

describe("persistent session lifecycle", () => {
  const fixtures: Array<[HarnessKind, string]> = [
    ["claude-code", "claude-harness.jsonl"],
    ["codex", "codex-exec.jsonl"],
    ["omp", "pi-omp.jsonl"],
  ];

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
    await waitForFile(record);
    await waitForFile(join(dir, "workspace", ".daimyo", "harness", "sessions.json"));
    const first = recorded()[0];
    if (first === undefined) throw new Error("the CLI did not record its prompt");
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
    await run(agentFor(`${FIXTURES}/claude-harness.jsonl`), { prompt: "Summarize", files: ["notes.md", { path: "data/x.csv" }] });
    const [call] = recorded();
    if (call === undefined) throw new Error("the CLI was not launched");
    expect(call.argv.slice(0, 6)).toEqual(["-p", "--output-format", "stream-json", "--verbose", "--include-partial-messages", "--model"]);
    expect(flag(call.argv, "--model")).toBe("moira/strong");
    expect(flag(call.argv, "--permission-mode")).toBe("dontAsk");
    expect(flag(call.argv, "--setting-sources")).toBe("user");
    expect(flag(call.argv, "--tools")).toBe(
      "TodoWrite,Skill,Bash,TaskOutput,TaskStop,Read,Write,Edit,Glob,Grep,NotebookEdit,WebFetch,WebSearch",
    );
    expect(flag(call.argv, "--allowedTools")?.split(",")).toContain("mcp__web");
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
    expect(readFileSync(join(home, "skills", "deep-research", "SKILL.md"), "utf-8")).toContain("Search widely.");
    expect(readFileSync(join(home, "skills", "deep-research", "refs", "a.md"), "utf-8")).toBe("a");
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

  test("a structured answer Claude Code's schema check rejects ends the task with that answer", async () => {
    // Recorded: the real CLI rejected StructuredOutput {severity: "yellow"}
    // against an enum, then the model looped until error_max_turns. The
    // runner stops at the first rejection and returns the attempt, so the
    // engine's output-schema check fails the task with `schema`.
    const outcome = await run(agentFor(`${FIXTURES}/claude-harness-schema-rejected.jsonl`), { url: "https://x/1" }, {
      operation: "triage",
    });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { severity: "yellow", evidence: "x" } });
    expect(outcome.events.map((event) => event["type"])).toEqual(["text", "tool_call", "tool_result", "tool_call", "tool_result"]);
    expect(outcome.events[3]).toMatchObject({ name: "StructuredOutput" });
    expect(outcome.events[4]).toMatchObject({ ok: false });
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

  test("fewer failed model calls in a row than the limit leave the task running", async () => {
    const outcome = await run(agentFor(`${FIXTURES}/claude-429.jsonl`, { maxModelErrors: 11 }), { prompt: "hi" });
    // The recording ends without a result: the CLI's own exit status decides.
    expect(outcome.state).toBe("completed");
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

describe("codex and omp runners", () => {
  test("codex: recorded exec --json stream, provider on the sidecar, MCP from the grant", async () => {
    const outcome = await run(agentFor(`${FIXTURES}/codex-exec.jsonl`, { kind: "codex" }), { prompt: "Look around." });
    expect(outcome.state).toBe("completed");
    expect(outcome.events.map((event) => event["type"])).toContain("tool_call");
    expect(outcome.terminal).toEqual({ result: { text: "Repo contains docs, sdk, and examples directories." } });
    const [call] = recorded();
    expect(call?.argv.slice(0, 3)).toEqual(["exec", "--json", "--skip-git-repo-check"]);
    expect(call?.argv).toContain("--dangerously-bypass-approvals-and-sandbox");
    expect(call?.argv).toContain("--ephemeral");
    expect(call?.argv[call.argv.length - 1]).toBe("-");
    const home = join(dir, "workspace", ".daimyo", "harness", "codex");
    expect(call?.env["CODEX_HOME"]).toBe(home);
    expect(call?.env["DAIMYO_MODEL_API_KEY"]).toBe(PLACEHOLDER_KEY);
    const toml = readFileSync(join(home, "config.toml"), "utf-8");
    expect(toml).toContain('model = "moira/strong"');
    expect(toml).toMatch(/base_url = "http:\/\/127\.0\.0\.1:\d+\/v1"/);
    expect(toml).not.toContain("15001");
    expect(toml).toContain('[mcp_servers.web]\nurl = "http://127.0.0.1:15006/web/mcp"');
    expect(readFileSync(join(home, "AGENTS.md"), "utf-8")).toBe("You research topics and write cited reports.");
    expect(existsSync(join(home, "skills", "deep-research", "SKILL.md"))).toBe(true);
    // bash and files on: Codex keeps its shell and apply_patch.
    expect(toml).not.toContain("[features]");
    expect(toml).not.toContain("model_catalog_json");
  });

  test("codex: without bash and files neither its shell nor apply_patch is offered", async () => {
    const tools = { bash: false, files: false, web: false };
    await run(agentFor(`${FIXTURES}/codex-exec.jsonl`, { kind: "codex", tools }), { prompt: "Run cat /proc/version" });
    const [call] = recorded();
    expect(flag(call?.argv ?? [], "--sandbox")).toBe("read-only");
    expect(call?.argv).not.toContain("--dangerously-bypass-approvals-and-sandbox");
    const home = join(dir, "workspace", ".daimyo", "harness", "codex");
    const toml = readFileSync(join(home, "config.toml"), "utf-8");
    expect(toml).toContain("[features]\nshell_tool = false\nunified_exec = false\napply_patch_freeform = false\n");
    expect(toml).toContain("include_apply_patch_tool = false\n");
    const catalog = join(home, "daimyo-model-catalog.json");
    expect(toml).toContain(`model_catalog_json = ${JSON.stringify(catalog)}\n`);
    expect(JSON.parse(readFileSync(catalog, "utf-8"))).toEqual(CODEX_NO_MATCH_CATALOG);
    // Top-level keys precede the first table.
    expect(toml.indexOf("model_catalog_json")).toBeLessThan(toml.indexOf("["));
  });

  test("codex: bash without files keeps the shell but not apply_patch", async () => {
    const tools = { bash: true, files: false, web: false };
    await run(agentFor(`${FIXTURES}/codex-exec.jsonl`, { kind: "codex", tools }), { prompt: "hi" });
    const toml = readFileSync(join(dir, "workspace", ".daimyo", "harness", "codex", "config.toml"), "utf-8");
    expect(toml).toContain("[features]\napply_patch_freeform = false\n");
    expect(toml).not.toContain("shell_tool");
    expect(toml).toContain("include_apply_patch_tool = false\n");
  });

  test("codex: past maxTurns model calls the CLI is stopped and the task fails", async () => {
    // Recorded: real Codex running `echo step-N` once per model call, then answering.
    const outcome = await run(agentFor(`${FIXTURES}/codex-steps.jsonl`, { kind: "codex", maxTurns: 2 }), { prompt: "five steps" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: "codex: error_max_turns (maxTurns 2)" });
    expect(outcome.events.map((event) => event["type"])).toEqual(["tool_call", "tool_result", "tool_call", "tool_result", "reasoning"]);
    expect(outcome.events[4]).toEqual({ type: "reasoning", text: "codex error: error_max_turns (maxTurns 2)" });
  });

  test("codex: a task within maxTurns model calls completes", async () => {
    // Five tool calls and the answer are six model calls.
    const outcome = await run(agentFor(`${FIXTURES}/codex-steps.jsonl`, { kind: "codex", maxTurns: 6 }), { prompt: "five steps" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { text: "Ran step-1 to step-5." } });
  });

  test("codex: a structured operation passes --output-schema, spells out the schema, and parses the answer", async () => {
    // Recorded: real Codex sent the schema as the Responses `text.format`;
    // a provider that drops it leaves the prompt as the model's only guide.
    const outcome = await run(agentFor(`${FIXTURES}/codex-structured.jsonl`, { kind: "codex" }), { url: "https://x/3" }, {
      operation: "triage",
    });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { severity: "low", evidence: "none" } });
    const [call] = recorded();
    expect(call?.stdin).toBe(
      "Triage https://x/3\n\nWhen you are done, reply with only a JSON object (no prose, no code fence) matching this JSON Schema:\n" +
        JSON.stringify(TRIAGE_OUTPUT),
    );
    expect(JSON.parse(readFileSync(flag(call?.argv ?? [], "--output-schema") ?? "", "utf-8"))).toEqual(TRIAGE_OUTPUT);
  });

  test("codex: a failed model call is reported once and fails the task", async () => {
    // Recorded: real Codex against an endpoint answering 429 (`error`, then `turn.failed`).
    const outcome = await run(agentFor(`${FIXTURES}/codex-429.jsonl`, { kind: "codex", exit: 1 }), { prompt: "hi" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: "codex: exceeded retry limit, last status: 429 Too Many Requests" });
    expect(outcome.events).toEqual([{ type: "reasoning", text: "codex error: exceeded retry limit, last status: 429 Too Many Requests" }]);
  });

  test("codex: a session's next turn reuses the app-server process", async () => {
    const session = { id: "01JA0CODEX000000000000000", turn: 1, resumed: false };
    const agent = agentFor(`${FIXTURES}/codex-exec.jsonl`, { kind: "codex" });
    await run(agent, { prompt: "one" }, { session });
    await run(agent, { prompt: "two" }, { session: { ...session, turn: 2 } });
    const [first, second] = recorded();
    expect(first?.argv).toContain("app-server");
    expect(first?.pid).toBeGreaterThan(0);
    expect(second?.pid).toBe(first?.pid);
    expect(second?.argv).toEqual(first?.argv);
    expect(second?.stdin).toBe("two");
  });

  test("omp: recorded json stream, provider on the sidecar, MCP from the grant", async () => {
    const outcome = await run(agentFor(`${FIXTURES}/pi-omp.jsonl`, { kind: "omp" }), { prompt: "Review this repository" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { text: "Hello, reviewing now." } });
    const [call] = recorded();
    expect(flag(call?.argv ?? [], "--model")).toBe("daimyo/moira/strong");
    expect(flag(call?.argv ?? [], "--tools")).toBe("bash,read,write,edit,glob,grep,web_search");
    expect(call?.argv).toContain("--no-session");
    const agentDir = join(dir, "workspace", ".daimyo", "harness", "omp");
    expect(call?.env["PI_CODING_AGENT_DIR"]).toBe(agentDir);
    expect(readFileSync(join(agentDir, "models.yml"), "utf-8")).toMatch(/baseUrl: "http:\/\/127\.0\.0\.1:\d+\/v1"/);
    expect(JSON.parse(readFileSync(join(agentDir, "mcp.json"), "utf-8"))).toEqual({
      mcpServers: { web: { type: "http", url: "http://127.0.0.1:15006/web/mcp" } },
    });
  });

  test("omp: a structured operation is instructed to answer in JSON and parsed", async () => {
    const transcript = join(dir, "omp-structured.jsonl");
    writeFileSync(
      transcript,
      [
        JSON.stringify({ type: "session", version: 3, id: "omp-1" }),
        JSON.stringify({
          type: "message_end",
          message: { role: "assistant", content: [{ type: "text", text: '```json\n{"severity": "low", "evidence": "none"}\n```' }] },
        }),
        JSON.stringify({ type: "agent_settled" }),
      ].join("\n"),
    );
    const outcome = await run(agentFor(transcript, { kind: "omp" }), { url: "https://x/2" }, { operation: "triage" });
    expect(outcome.terminal).toEqual({ result: { severity: "low", evidence: "none" } });
    const [call] = recorded();
    expect(call?.stdin).toStartWith("Triage https://x/2\n\nWhen you are done, reply with only a JSON object");
  });

  test("omp: each tool call and tool result is emitted once", async () => {
    // Recorded: real omp reports a call in the assistant message and as
    // tool_execution_start, its result as tool_execution_end and a toolResult message.
    const outcome = await run(agentFor(`${FIXTURES}/omp-steps.jsonl`, { kind: "omp" }), { prompt: "five steps" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { text: "Ran step-1 to step-5." } });
    expect(outcome.events.some((event) => event["type"] === "text_delta")).toBe(true);
    const types = outcome.events.filter((event) => event["type"] !== "text_delta").map((event) => event["type"]);
    expect(types).toEqual([...Array.from({ length: 5 }, () => ["tool_call", "tool_result"]).flat(), "text"]);
    expect(outcome.events.filter((event) => event["type"] === "tool_call").map((event) => event["id"])).toEqual([
      "call_1",
      "call_2",
      "call_3",
      "call_4",
      "call_5",
    ]);
  });

  test("omp: past maxTurns model calls the CLI is stopped and the task fails", async () => {
    const outcome = await run(agentFor(`${FIXTURES}/omp-steps.jsonl`, { kind: "omp", maxTurns: 2 }), { prompt: "five steps" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: "omp: error_max_turns (maxTurns 2)" });
    expect(outcome.events.some((event) => event["type"] === "text_delta")).toBe(true);
    expect(outcome.events.filter((event) => event["type"] !== "text_delta").map((event) => event["type"])).toEqual([
      "tool_call", "tool_result", "tool_call", "tool_result", "reasoning",
    ]);
  });

  test("omp: a task within maxTurns model calls completes", async () => {
    const outcome = await run(agentFor(`${FIXTURES}/omp-steps.jsonl`, { kind: "omp", maxTurns: 6 }), { prompt: "five steps" });
    expect(outcome.state).toBe("completed");
  });

  test("omp: ten failed model calls in a row fail the task, the upstream error reported once", async () => {
    // Recorded first attempt against an endpoint answering 429; omp retries
    // it (auto_retry_start) and every retry fails the same way.
    const upstream =
      "429 litellm.RateLimitError: moira/flash is paused\nlitellm.RateLimitError: moira/flash is paused (type=rate_limit_error param=429)";
    const outcome = await run(agentFor(`${FIXTURES}/omp-429.jsonl`, { kind: "omp", maxTurns: 2 }), { prompt: "hi" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: `omp: 10 model calls failed in a row: ${upstream}` });
    expect(outcome.events).toEqual([
      { type: "reasoning", text: `omp error: ${upstream}` },
      { type: "reasoning", text: `omp error: 10 model calls failed in a row: ${upstream}` },
    ]);
  });

  test("omp: a successful model call resets the count of failed ones", async () => {
    const failed = { role: "assistant", content: [], stopReason: "error", errorMessage: "503 upstream busy" };
    const lines = [
      { type: "session", version: 3, id: "omp-r" },
      { type: "turn_start" },
      { type: "message_end", message: failed },
      { type: "turn_start" },
      { type: "message_end", message: failed },
      { type: "turn_start" },
      { type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "391" }], stopReason: "stop" } },
      { type: "turn_start" },
      { type: "message_end", message: failed },
      { type: "turn_start" },
      { type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "391" }], stopReason: "stop" } },
    ];
    const transcript = join(dir, "omp-flaky.jsonl");
    writeFileSync(transcript, lines.map((line) => JSON.stringify(line)).join("\n"));
    const outcome = await run(agentFor(transcript, { kind: "omp", maxModelErrors: 3, maxTurns: 2 }), { prompt: "hi" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { text: "391" } });
    expect(outcome.events.filter((event) => event["type"] === "reasoning")).toEqual([
      { type: "reasoning", text: "omp error: 503 upstream busy" },
    ]);
  });
  test("omp: the system prompt is appended from a file, never on the command line", async () => {
    await run(agentFor(`${FIXTURES}/pi-omp.jsonl`, { kind: "omp" }), { prompt: "hi" });
    const [call] = recorded();
    const appended = call?.argv.find((arg) => arg.startsWith("--append-system-prompt="));
    const path = appended?.slice("--append-system-prompt=".length) ?? "";
    expect(readFileSync(path, "utf8")).toBe("You research topics and write cited reports.");
    expect(call?.argv.join(" ")).not.toContain("You research topics");
  });

  test("codex: an answer past maxTurns that fails the output schema ends the task with that answer", async () => {
    // The model wrote prose, then kept reading files past maxTurns: that answer
    // fails the engine's output-schema check with `schema`, as a rejected Claude answer does.
    const transcript = join(dir, "codex-over-limit.jsonl");
    const lines = [
      { type: "thread.started", thread_id: "t-1" },
      { type: "turn.started" },
      { type: "item.completed", item: { id: "i0", type: "agent_message", text: "Let me read the schema file first." } },
      { type: "item.completed", item: { id: "i1", type: "command_execution", command: "cat schema.json", status: "completed", aggregated_output: "{}", exit_code: 0 } },
      { type: "turn.started" },
    ];
    writeFileSync(transcript, lines.map((line) => `${JSON.stringify(line)}\n`).join(""));
    const outcome = await run(agentFor(transcript, { kind: "codex", maxTurns: 2 }), { url: "https://x/1" }, { operation: "triage" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: "Let me read the schema file first." });
  });

  test("codex: a valid answer past maxTurns still fails the task with error_max_turns", async () => {
    const transcript = join(dir, "codex-valid-over-limit.jsonl");
    const lines = [
      { type: "thread.started", thread_id: "t-2" },
      { type: "turn.started" },
      { type: "item.completed", item: { id: "i0", type: "agent_message", text: '{"severity":"low","evidence":"none"}' } },
      { type: "item.completed", item: { id: "i1", type: "command_execution", command: "ls", status: "completed", aggregated_output: "", exit_code: 0 } },
      { type: "turn.started" },
    ];
    writeFileSync(transcript, lines.map((line) => `${JSON.stringify(line)}\n`).join(""));
    const outcome = await run(agentFor(transcript, { kind: "codex", maxTurns: 2 }), { url: "https://x/1" }, { operation: "triage" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: "codex: error_max_turns (maxTurns 2)" });
  });

  test("codex: an interrupted turn with an open tool call prepends the notice to the next turn, cleared on turn 3", async () => {
    // Transcript: thread started, turn started, item.started for command_execution, holds.
    const transcript1 = join(dir, "codex-cut.jsonl");
    writeFileSync(
      transcript1,
      [
        JSON.stringify({ type: "thread.started", thread_id: "codex-th-cut" }),
        JSON.stringify({ type: "turn.started" }),
        JSON.stringify({
          type: "item.started",
          item: { id: "it-sleep", type: "command_execution", command: "sleep 60", status: "in_progress" },
        }),
      ].join("\n") + "\n",
    );
    const transcriptNormal = join(dir, "codex-done.jsonl");
    writeFileSync(
      transcriptNormal,
      [
        JSON.stringify({ type: "thread.started", thread_id: "codex-th-cut" }),
        JSON.stringify({ type: "item.completed", item: { type: "agent_message", text: "Finished." } }),
      ].join("\n") + "\n",
    );

    const agent = agentFor(transcript1, { kind: "codex", holdMs: 30_000, holdLines: 3, termMs: 100 });
    const session = { id: "01JA0CODEX_CUT00000000000", turn: 1, resumed: false };
    const turn1 = await start(agent, { prompt: "Run sleep. [hold]" }, { session });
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

    const turn2 = await start(agent, { prompt: "Next step" }, { session: { ...session, turn: 2 } });
    expect((await turn1.finish()).state).toBe("canceled");
    expect((await turn2.finish()).state).toBe("completed");

    const turn3 = await start(agent, { prompt: "Final step" }, { session: { ...session, turn: 3 } });
    expect((await turn3.finish()).state).toBe("completed");

    const runs = recorded();
    expect(runs).toHaveLength(3);
    expect(new Set(runs.map((call) => call.pid)).size).toBe(1);
    const run2 = runs[1];
    expect(run2?.stdin).toContain("Your previous turn was interrupted while this tool call was running");
    expect(run2?.stdin).toContain("exec(\"sleep 60\")");
    expect(run2?.stdin).toContain("Next step");

    const run3 = runs[2];
    expect(run3?.stdin).toBe("Final step");
    expect(run3?.stdin).not.toContain("interrupted");
  });

  test("codex: an interrupted turn with no open tool call gets no notice", async () => {
    const transcript1 = join(dir, "codex-no-call.jsonl");
    writeFileSync(
      transcript1,
      [
        JSON.stringify({ type: "thread.started", thread_id: "codex-th-nocall" }),
      ].join("\n") + "\n",
    );
    const transcriptNormal = join(dir, "codex-done-nocall.jsonl");
    writeFileSync(
      transcriptNormal,
      [
        JSON.stringify({ type: "thread.started", thread_id: "codex-th-nocall" }),
        JSON.stringify({ type: "item.completed", item: { type: "agent_message", text: "Finished." } }),
      ].join("\n") + "\n",
    );

    const agent = agentFor(transcript1, { kind: "codex", holdMs: 30_000, termMs: 100 });
    const session = { id: "01JA0CODEX_NOCALL00000000", turn: 1, resumed: false };
    const turn1 = await start(agent, { prompt: "Wait. [hold]" }, { session });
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

    const turn2 = await start(agent, { prompt: "Next" }, { session: { ...session, turn: 2 } });
    expect((await turn1.finish()).state).toBe("canceled");
    expect((await turn2.finish()).state).toBe("completed");

    const runs = recorded();
    expect(runs).toHaveLength(2);
    expect(runs[1]?.pid).toBe(runs[0]?.pid);
    expect(runs[1]?.stdin).toBe("Next");
  });

  test("omp: an interrupted turn with an open tool call prepends the notice to the next turn, cleared on turn 3", async () => {
    // Transcript: session id, tool_execution_start, holds before tool_execution_end.
    const transcript1 = join(dir, "omp-cut.jsonl");
    writeFileSync(
      transcript1,
      [
        JSON.stringify({ type: "session", id: "omp-sess-cut" }),
        JSON.stringify({
          type: "tool_execution_start",
          toolCallId: "call_omp_1",
          toolName: "bash",
          args: { command: "sleep 90" },
        }),
      ].join("\n") + "\n",
    );
    const transcriptNormal = join(dir, "omp-done.jsonl");
    writeFileSync(
      transcriptNormal,
      [
        JSON.stringify({ type: "session", id: "omp-sess-cut" }),
        JSON.stringify({ type: "message_end", message: { role: "assistant", content: "Done." } }),
        JSON.stringify({ type: "agent_settled" }),
      ].join("\n") + "\n",
    );

    const agent = agentFor(transcript1, { kind: "omp", holdMs: 30_000, holdLines: 2, termMs: 100 });
    const session = { id: "01JA0OMP_CUT000000000000", turn: 1, resumed: false };
    const turn1 = await start(agent, { prompt: "Run sleep. [hold]" }, { session });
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

    const turn2 = await start(agent, { prompt: "Check status" }, { session: { ...session, turn: 2 } });
    expect((await turn1.finish()).state).toBe("canceled");
    expect((await turn2.finish()).state).toBe("completed");

    const turn3 = await start(agent, { prompt: "Continue" }, { session: { ...session, turn: 3 } });
    expect((await turn3.finish()).state).toBe("completed");

    const runs = recorded();
    expect(runs).toHaveLength(3);
    expect(new Set(runs.map((call) => call.pid)).size).toBe(1);
    const run2 = runs[1];
    expect(run2?.stdin).toContain("Your previous turn was interrupted while this tool call was running");
    expect(run2?.stdin).toContain("bash(\"sleep 90\")");
    expect(run2?.stdin).toContain("Check status");

    const run3 = runs[2];
    expect(run3?.stdin).toBe("Continue");
    expect(run3?.stdin).not.toContain("interrupted");
  });

  test("omp: an interrupted turn with no open tool call gets no notice", async () => {
    const transcript1 = join(dir, "omp-nocall.jsonl");
    writeFileSync(
      transcript1,
      [
        JSON.stringify({ type: "session", id: "omp-sess-nocall" }),
      ].join("\n") + "\n",
    );
    const transcriptNormal = join(dir, "omp-done-nocall.jsonl");
    writeFileSync(
      transcriptNormal,
      [
        JSON.stringify({ type: "session", id: "omp-sess-nocall" }),
        JSON.stringify({ type: "message_end", message: { role: "assistant", content: "Done." } }),
        JSON.stringify({ type: "agent_settled" }),
      ].join("\n") + "\n",
    );

    const agent = agentFor(transcript1, { kind: "omp", holdMs: 30_000, termMs: 100 });
    const session = { id: "01JA0OMP_NOCALL0000000000", turn: 1, resumed: false };
    const turn1 = await start(agent, { prompt: "Ponder. [hold]" }, { session });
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

    const turn2 = await start(agent, { prompt: "Next" }, { session: { ...session, turn: 2 } });
    expect((await turn1.finish()).state).toBe("canceled");
    expect((await turn2.finish()).state).toBe("completed");

    const runs = recorded();
    expect(runs).toHaveLength(2);
    expect(runs[1]?.pid).toBe(runs[0]?.pid);
    expect(runs[1]?.stdin).toBe("Next");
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
      }),
      { prompt: "Summarize" },
    );
    const [call] = recorded();
    if (call === undefined) throw new Error("the CLI was not launched");
    expect(flag(call.argv, "--permission-prompt-tool")).toBe(PERMISSION_PROMPT_TOOL);
    expect(call.argv).not.toContain("--permission-mode");
    const tools = flag(call.argv, "--tools")?.split(",") ?? [];
    expect(tools).toContain("Bash");
    expect(tools).toContain("WebFetch");
    expect(tools).not.toContain("Read");
    const allowed = flag(call.argv, "--allowedTools")?.split(",") ?? [];
    expect(allowed).not.toContain("Bash");
    expect(allowed).toContain("TodoWrite");
    expect(allowed).toContain("mcp__web");
    expect(call.env["MCP_TOOL_TIMEOUT"]).toBe(String(PERMISSION_TOOL_TIMEOUT_MS));
    const mcpConfig = JSON.parse(
      readFileSync(join(dir, "workspace", ".daimyo", "harness", "claude-mcp.json"), "utf-8"),
    );
    expect(mcpConfig.mcpServers["daimyo"]).toEqual({ type: "http", url: `${url}/mcp` });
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

  test("codex switches off a group it cannot ask for", async () => {
    await run(
      agentFor(`${FIXTURES}/codex-exec.jsonl`, {
        kind: "codex",
        tools: { bash: { policy: "ask" }, files: true, web: false },
        permission: { url: decisionEndpoint() },
      }),
      { prompt: "Look around." },
    );
    const [call] = recorded();
    const toml = readFileSync(join(dir, "workspace", ".daimyo", "harness", "codex", "config.toml"), "utf-8");
    expect(toml).toContain("shell_tool = false");
    expect(toml).not.toContain("apply_patch_freeform = false");
    // Only `files` stays allowed, so the shell sandbox bypass is still needed.
    expect(call?.argv).toContain("--dangerously-bypass-approvals-and-sandbox");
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
    expect(flag(call?.argv ?? [], "--tools")).toBe("bash,read,write,edit,glob,grep");
    expect(call?.argv).toContain("--extension");
    expect(call?.env["DAIMYO_PERMISSION_URL"]).toBe(url);
    expect(call?.argv).not.toContain("--auto-approve");
  });

  test("omp without a decision endpoint auto-approves as before", async () => {
    await run(agentFor(`${FIXTURES}/pi-omp.jsonl`, { kind: "omp", permission: { url: silentEndpoint() } }), {
      prompt: "Review this repository",
    });
    const [call] = recorded();
    expect(call?.argv).toContain("--auto-approve");
    expect(call?.argv).not.toContain("--extension");
    expect(call?.env["DAIMYO_PERMISSION_URL"]).toBeUndefined();
  });
});

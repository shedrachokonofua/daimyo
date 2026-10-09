/**
 * Harness runner tests (spec §6.3): recorded CLI streams replayed by a fake
 * CLI, driven through the agent contract like the engine drives a pod.
 */

import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Agent } from "../src/agent.ts";
import type { SessionHistoryEntry } from "../src/context.ts";
import { parseHarnessConfig, type HarnessConfig, type HarnessKind } from "../src/harness/config.ts";
import { PLACEHOLDER_KEY } from "../src/harness/drivers.ts";
import { parseStructured, renderPrompt } from "../src/harness/prompt.ts";
import { createHarnessAgent } from "../src/harness/runner.ts";
import { claudeMcpConfig } from "../src/mcp.ts";
import { resultOf, statusDataOf, statusOf, type Frame } from "./frames.ts";

const FIXTURES = `${import.meta.dir}/../fixtures`;
const MODEL_BASE_URL = "http://127.0.0.1:15001/v1";
const MCP_SERVERS = [{ name: "deskplane", url: "http://127.0.0.1:15006/deskplane/mcp" }];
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
  deadline: "2026-10-06T21:15:00Z",
  trigger: { kind: "api", by: "user:shdrch" },
};

/** The rendered §6.3 researcher config for `kind`. */
function harnessConfig(kind: HarnessKind = "claude-code"): HarnessConfig {
  return parseHarnessConfig({
    harness: {
      kind,
      model: "moira/strong",
      systemPrompt: "You research topics and write cited reports.",
      skills: { "deep-research": { "SKILL.md": "---\nname: deep-research\n---\nSearch widely.", "refs/a.md": "a" } },
      tools: { bash: true, files: true, web: true },
      maxTurns: 200,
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

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "daimyo-harness-"));
  record = join(dir, "record.jsonl");
  binary = join(dir, "fake-cli");
  writeFileSync(binary, `#!/bin/sh\nexec "${process.execPath}" "${import.meta.dir}/fake-cli.ts" "$@"\n`);
  chmodSync(binary, 0o755);
});

afterEach(() => {
  rmSync(dir, { recursive: true, force: true });
});

/** A runner over the fake CLI replaying `transcript`. */
function agentFor(
  transcript: string,
  opts: { kind?: HarnessKind; exit?: number; sleepMs?: number; mcp?: boolean } = {},
): Agent {
  return createHarnessAgent({
    config: harnessConfig(opts.kind),
    workspace: join(dir, "workspace"),
    modelBaseUrl: MODEL_BASE_URL,
    binary,
    env: {
      PATH: process.env["PATH"],
      HOME: dir,
      DAIMYO_MCP_SERVERS: opts.mcp === false ? undefined : JSON.stringify(MCP_SERVERS),
      FAKE_CLI_RECORD: record,
      FAKE_CLI_TRANSCRIPT: transcript,
      FAKE_CLI_EXIT: String(opts.exit ?? 0),
      FAKE_CLI_SLEEP_MS: String(opts.sleepMs ?? 0),
    },
  });
}

type Recorded = { argv: string[]; stdin: string; cwd: string; env: Record<string, string> };

function recorded(): Recorded[] {
  return readFileSync(record, "utf-8")
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line) as Recorded);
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
  opts: { operation?: string; session?: Session } = {},
): Promise<{ taskId: string; finish: () => Promise<Outcome> }> {
  const task = opts.session === undefined ? TASK : { ...TASK, session: { history: [], ...opts.session } };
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
async function run(agent: Agent, input: unknown, opts: { operation?: string; session?: Session } = {}): Promise<Outcome> {
  return (await start(agent, input, opts)).finish();
}

describe("claude-code runner", () => {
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

  test("launches claude headless on the sidecar's model grant with only the granted tools", async () => {
    await run(agentFor(`${FIXTURES}/claude-harness.jsonl`), { prompt: "Summarize", files: ["notes.md", { path: "data/x.csv" }] });
    const [call] = recorded();
    if (call === undefined) throw new Error("the CLI was not launched");
    expect(call.argv.slice(0, 5)).toEqual(["-p", "--output-format", "stream-json", "--verbose", "--model"]);
    expect(flag(call.argv, "--model")).toBe("moira/strong");
    expect(flag(call.argv, "--permission-mode")).toBe("dontAsk");
    expect(flag(call.argv, "--setting-sources")).toBe("user");
    expect(flag(call.argv, "--tools")).toBe(
      "TodoWrite,Skill,Bash,TaskOutput,TaskStop,Read,Write,Edit,Glob,Grep,NotebookEdit,WebFetch,WebSearch",
    );
    expect(flag(call.argv, "--allowedTools")?.split(",")).toContain("mcp__deskplane");
    expect(flag(call.argv, "--append-system-prompt")).toBe("You research topics and write cited reports.");
    expect(flag(call.argv, "--max-turns")).toBe("200");
    expect(call.argv).toContain("--strict-mcp-config");
    expect(call.argv).toContain("--no-session-persistence");
    expect(call.argv).not.toContain("--resume");
    expect(call.stdin).toBe(
      "Summarize\n\nFiles for this request (paths relative to the working directory):\n- notes.md\n- data/x.csv",
    );
    expect(call.cwd).toBe(join(dir, "workspace"));
    expect(call.env["ANTHROPIC_BASE_URL"]).toBe("http://127.0.0.1:15001");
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
      mcpServers: { deskplane: { type: "http", url: "http://127.0.0.1:15006/deskplane/mcp" } },
    });
  });

  test("without mcp grants no MCP server is loaded", async () => {
    await run(agentFor(`${FIXTURES}/claude-harness.jsonl`, { mcp: false }), { prompt: "hi" });
    const [call] = recorded();
    expect(call?.argv).not.toContain("--mcp-config");
    expect(call?.argv).toContain("--strict-mcp-config");
    expect(flag(call?.argv ?? [], "--allowedTools")).not.toContain("mcp__");
  });

  test("session turns resume Claude Code's own session, across runner restarts", async () => {
    const transcript = `${FIXTURES}/claude-harness.jsonl`;
    const session = { id: "01JA0SESSION0000000000000", turn: 1, resumed: false };
    await run(agentFor(transcript), { prompt: "first" }, { session });
    await run(agentFor(transcript), { prompt: "second" }, { session: { ...session, turn: 2 } });
    // A cold resume restores the workspace (and with it the state dir), so a
    // fresh runner still resumes natively instead of replaying history.
    await run(agentFor(transcript), { prompt: "third" }, {
      session: { ...session, turn: 3, resumed: true, history: [{ turn: 2, role: "user", input: { prompt: "second" } }] },
    });
    const [first, second, third] = recorded();
    expect(first?.argv).not.toContain("--resume");
    expect(first?.argv).not.toContain("--no-session-persistence");
    const nativeId = "6f9e65bd-40fa-4fe6-ac89-28c22e5e1fb9";
    expect(flag(second?.argv ?? [], "--resume")).toBe(nativeId);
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
    expect(toml).toContain('base_url = "http://127.0.0.1:15001/v1"');
    expect(toml).toContain('[mcp_servers.deskplane]\nurl = "http://127.0.0.1:15006/deskplane/mcp"');
    expect(readFileSync(join(home, "AGENTS.md"), "utf-8")).toBe("You research topics and write cited reports.");
    expect(existsSync(join(home, "skills", "deep-research", "SKILL.md"))).toBe(true);
  });

  test("codex: a session's next turn resumes the thread", async () => {
    const session = { id: "01JA0CODEX000000000000000", turn: 1, resumed: false };
    const agent = agentFor(`${FIXTURES}/codex-exec.jsonl`, { kind: "codex" });
    await run(agent, { prompt: "one" }, { session });
    await run(agent, { prompt: "two" }, { session: { ...session, turn: 2 } });
    const [, second] = recorded();
    expect(second?.argv.slice(-3)).toEqual(["resume", "thread_abc123", "-"]);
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
    expect(readFileSync(join(agentDir, "models.yml"), "utf-8")).toContain('baseUrl: "http://127.0.0.1:15001/v1"');
    expect(JSON.parse(readFileSync(join(agentDir, "mcp.json"), "utf-8"))).toEqual({
      mcpServers: { deskplane: { type: "http", url: "http://127.0.0.1:15006/deskplane/mcp" } },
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
});

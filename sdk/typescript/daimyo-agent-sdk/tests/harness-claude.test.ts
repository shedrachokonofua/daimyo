/**
 * The claude-code harness end to end with the real `claude` CLI against a
 * fake Anthropic endpoint standing in for the sidecar's model port (§6.3).
 *
 * Runs wherever `claude` is on PATH — the dev shell and the
 * `daimyo-harness-claude-code` image build — and is skipped elsewhere.
 */

import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Agent } from "../src/agent.ts";
import { JOB_EVENTS_PORT, JOB_GENERATION } from "../src/background-jobs.ts";
import { parseHarnessConfig } from "../src/harness/config.ts";
import { PLACEHOLDER_KEY } from "../src/harness/drivers.ts";
import { createHarnessAgent } from "../src/harness/runner.ts";
import { FINAL_TEXT, STRUCTURED, startFakeAnthropic, type FakeAnthropic } from "./fake-anthropic.ts";
import { resultOf, statusDataOf, statusOf, type Frame } from "./frames.ts";

const claude = Bun.which("claude");

const TASK = {
  id: "01J9Z8ABCDEFGHJKMNPQRSTVW",
  org: "personal",
  project: "personal",
  agent: "researcher",
  revision: "r-1",
  configVersion: 0,
  deadline: new Date(Date.now() + 60 * 60 * 1000).toISOString(),
  trigger: { kind: "api", by: "user:shdrch" },
};

let fake: FakeAnthropic;
let workspace: string;
const agents: Agent[] = [];
let wrapperSequence = 0;

afterEach(async () => {
  await Promise.all(agents.splice(0).map((agent) => agent.shutdown()));
});

beforeAll(() => {
  fake = startFakeAnthropic();
  workspace = mkdtempSync(join(tmpdir(), "daimyo-harness-claude-"));
});

afterAll(() => {
  fake.stop();
  rmSync(workspace, { recursive: true, force: true });
});

function researcher(modelBaseUrl: string = fake.url, binary?: string, extraEnv: Record<string, string> = {}): Agent {
  const agent = createHarnessAgent({
    config: parseHarnessConfig({
      harness: {
        kind: "claude-code",
        model: "moira/strong",
        systemPrompt: "You research topics and write cited reports.",
        tools: { bash: true, files: true, web: true },
        maxTurns: 20,
        ...(extraEnv[JOB_GENERATION] === undefined ? {} : { backgroundJobs: { enabled: true, budgetUsd: 1 } }),
        operations: [
          { name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false },
          {
            name: "triage",
            inputSchema: { type: "object" },
            outputSchema: {
              type: "object",
              required: ["severity", "evidence"],
              properties: { severity: { type: "string" }, evidence: { type: "string" } },
            },
            structured: true,
          },
        ],
      },
    }),
    workspace,
    modelBaseUrl,
    binary,
    mcpServers: [],
    env: { PATH: process.env["PATH"], HOME: workspace, ...extraEnv },
  });
  agents.push(agent);
  return agent;
}

/** A researcher with one installed skill, so the launch carries `--plugin-dir`. */
function skilled(modelBaseUrl: string, permissionUrl?: string): Agent {
  const agent = createHarnessAgent({
    config: parseHarnessConfig({
      harness: {
        kind: "claude-code",
        model: "moira/strong",
        systemPrompt: "You research topics and write cited reports.",
        tools: { bash: permissionUrl === undefined ? true : { policy: "ask" }, files: true, web: true },
        maxTurns: 20,
        skills: { "probe-skill": { "SKILL.md": "---\nname: probe-skill\ndescription: probe skill\n---\nSay probe-skill-active." } },
        operations: [
          { name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false },
        ],
      },
    }),
    workspace,
    modelBaseUrl,
    mcpServers: [],
    permission: permissionUrl === undefined ? undefined : { url: permissionUrl },
    env: { PATH: process.env["PATH"], HOME: workspace },
  });
  agents.push(agent);
  return agent;
}

/** Counts OS process starts, not just retained model conversation history. */
function countedResearcher(modelBaseUrl: string = fake.url): { agent: Agent; spawnCount: () => number } {
  const stem = join(workspace, `claude-spawn-${++wrapperSequence}`);
  const log = `${stem}.log`;
  const binary = `${stem}.sh`;
  const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
  writeFileSync(log, "");
  writeFileSync(binary, `#!/bin/sh\nprintf '%s\\n' spawn >> ${quote(log)}\nexec ${quote(claude!)} "$@"\n`);
  chmodSync(binary, 0o755);
  return {
    agent: researcher(modelBaseUrl, binary),
    spawnCount: () => readFileSync(log, "utf8").split("\n").filter(Boolean).length,
  };
}

type Outcome = { state: unknown; types: unknown[]; terminal: unknown };

/** Opens one `message/stream`; the body streams until the task ends. */
async function post(agent: Agent, operation: string, prompt: string, session?: { id: string; turn: number }): Promise<Response> {
  const task = session === undefined ? TASK : { ...TASK, session: { ...session, resumed: false, history: [] } };
  return agent.fetch(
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
            messageId: "m",
            parts: [{ kind: "data", data: { operation, input: { prompt }, task } }],
          },
        },
      }),
    }),
  );
}

/** The outcome of a whole `message/stream` body. */
function outcomeOf(body: string): Outcome {
  const frames: Frame[] = [];
  for (const line of body.split("\n")) {
    if (line.startsWith("data:")) frames.push(JSON.parse(line.slice(5).trim()) as Frame);
  }
  const updates = frames.filter((frame) => resultOf(frame)["kind"] === "status-update");
  const final = updates[updates.length - 1];
  if (final === undefined) throw new Error("no status update");
  const types = updates
    .slice(0, -1)
    .filter((frame) => typeof statusOf(frame)["message"] === "object" && statusOf(frame)["message"] !== null)
    .map((frame) => {
      const data = statusDataOf(frame);
      return typeof data === "object" && data !== null && "type" in data ? data.type : undefined;
    });
  const state = statusOf(final)["state"];
  // A canceled task ends with the final status alone, no terminal payload.
  return { state, types, terminal: state === "canceled" ? null : statusDataOf(final) };
}

async function ask(agent: Agent, operation: string, prompt: string, session?: { id: string; turn: number }): Promise<Outcome> {
  return outcomeOf(await (await post(agent, operation, prompt, session)).text());
}

/** Starts an `ask`: resolves with the task id once the snapshot arrives; `finish` reads the rest. */
async function begin(
  agent: Agent,
  prompt: string,
  session: { id: string; turn: number },
): Promise<{ taskId: string; finish: () => Promise<Outcome> }> {
  const res = await post(agent, "ask", prompt, session);
  if (res.body === null) throw new Error("message/stream returned no body");
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let body = "";
  while (!body.includes("\n\n")) {
    const { done, value } = await reader.read();
    if (done) break;
    body += decoder.decode(value, { stream: true });
  }
  const snapshot = body.split("\n").find((line) => line.startsWith("data:"));
  const taskId = snapshot === undefined ? undefined : resultOf(JSON.parse(snapshot.slice(5).trim()) as Frame)["id"];
  if (typeof taskId !== "string") throw new Error("the stream did not open with the task snapshot");
  return {
    taskId,
    finish: async () => {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) return outcomeOf(body);
        body += decoder.decode(value, { stream: true });
      }
    },
  };
}


async function waitFor(condition: () => boolean, what: string, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(50);
  }
}

function taskFrames(log: string, subtype: string): Record<string, unknown>[] {
  if (!existsSync(log)) return [];
  const frames: Record<string, unknown>[] = [];
  for (const line of readFileSync(log, "utf8").split("\n")) {
    if (!line.startsWith("{")) continue;
    try {
      const frame = JSON.parse(line) as Record<string, unknown>;
      if (frame["type"] === "system" && frame["subtype"] === subtype) frames.push(frame);
    } catch {
      // The wrapper also carries non-JSON diagnostics.
    }
  }
  return frames;
}

async function callJobs(agent: Agent, params: Record<string, unknown>): Promise<Record<string, unknown>> {
  const response = await agent.fetch(new Request("http://agent/", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 9, method: "daimyo/jobs", params }),
  }));
  const body = await response.json() as { result?: unknown; error?: { message?: unknown } };
  if (body.error !== undefined) throw new Error(String(body.error.message ?? "daimyo/jobs failed"));
  return body.result as Record<string, unknown>;
}

/** Accepts the CLI's durable reports; the test only needs the control path. */
function startJobEvents(): { reports: string[]; stop: () => void } {
  const reports: string[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: JOB_EVENTS_PORT,
    async fetch(req) {
      const url = new URL(req.url);
      if (req.method !== "POST" || !url.pathname.endsWith("/job-events")) return new Response(null, { status: 404 });
      const report = await req.json().catch(() => undefined) as { eventId?: unknown } | undefined;
      if (typeof report?.eventId === "string") reports.push(report.eventId);
      return new Response(null, { status: 202 });
    },
  });
  return { reports, stop: () => void server.stop(true) };
}

type ModelBlock =
  | { type: "text"; text: string }
  | { type: "tool_use"; id: string; name: string; input: Record<string, unknown> };

function streamEvent(event: string, data: unknown): string {
  return `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
}

/** A model that starts one Agent and one Bash job, then blocks a foreground turn. */
function startTwoJobModel(): { url: string; requests: Array<{ path: string; body: Record<string, unknown> }>; stop: () => void } {
  const requests: Array<{ path: string; body: Record<string, unknown> }> = [];
  let phase = 0;
  let sequence = 0;
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      const body = await req.json().catch(() => ({})) as Record<string, unknown>;
      requests.push({ path: url.pathname, body });
      if (url.pathname === "/v1/messages/count_tokens") return Response.json({ input_tokens: 42 });
      if (url.pathname !== "/v1/messages") return new Response("not found", { status: 404 });
      const tools = Array.isArray(body["tools"]) ? body["tools"] as Array<Record<string, unknown>> : [];
      const messages = Array.isArray(body["messages"]) ? body["messages"] as Array<Record<string, unknown>> : [];
      const last = messages[messages.length - 1];
      const content = Array.isArray(last?.["content"]) ? last["content"] as Array<Record<string, unknown>> : [];
      const answersTool = content.some((block) => block["type"] === "tool_result");
      const lastUser = content
        .filter((block) => block["type"] === "text")
        .map((block) => typeof block["text"] === "string" ? block["text"] : "")
        .join("");
      let blocks: ModelBlock[];
      let stop = "end_turn";
      if (lastUser.includes("child marker")) {
        await Bun.sleep(750);
        blocks = [{ type: "text", text: "child answer" }];
      } else if (!answersTool && phase === 0) {
        phase = 1;
        blocks = [{
          type: "tool_use",
          id: "toolu_two_agent",
          name: "Agent",
          input: { description: "child", prompt: "child marker", subagent_type: "general-purpose", run_in_background: true },
        }];
        stop = "tool_use";
      } else if (answersTool && phase === 1 && content.some((block) => String(block["tool_use_id"] ?? "").includes("toolu_two_agent"))) {
        phase = 2;
        blocks = [{
          type: "tool_use",
          id: "toolu_two_bash",
          name: "Bash",
          input: { command: "printf 'command-output\\n'; sleep 60", description: "background command", run_in_background: true },
        }];
        stop = "tool_use";
      } else if (answersTool && phase === 2 && content.some((block) => String(block["tool_use_id"] ?? "").includes("toolu_two_bash"))) {
        phase = 3;
        blocks = [{ type: "text", text: "Both background jobs started." }];
      } else if (!answersTool && phase === 3 && lastUser.includes("BLOCK_FOREGROUND")) {
        phase = 4;
        blocks = [{
          type: "tool_use",
          id: "toolu_foreground",
          name: "Bash",
          input: { command: "sleep 60", description: "foreground command" },
        }];
        stop = "tool_use";
      } else if (answersTool && phase === 4 && content.some((block) => String(block["tool_use_id"] ?? "").includes("toolu_foreground"))) {
        phase = 5;
        blocks = [{ type: "text", text: "Foreground aborted." }];
      } else {
        blocks = [{ type: "text", text: "Admitted answer." }];
      }
      // A child request carries no Agent tool; all other frames are parent turns.
      void tools;
      const id = `msg_two_${++sequence}`;
      const usage = { input_tokens: 25, output_tokens: 10, cache_creation_input_tokens: 0, cache_read_input_tokens: 0 };
      let out = streamEvent("message_start", {
        type: "message_start",
        message: { id, type: "message", role: "assistant", model: "moira/strong", content: [], stop_reason: null, stop_sequence: null, usage: { ...usage, output_tokens: 1 } },
      });
      blocks.forEach((block, index) => {
        if (block.type === "text") {
          out += streamEvent("content_block_start", { type: "content_block_start", index, content_block: { type: "text", text: "" } });
          out += streamEvent("content_block_delta", { type: "content_block_delta", index, delta: { type: "text_delta", text: block.text } });
        } else {
          out += streamEvent("content_block_start", {
            type: "content_block_start",
            index,
            content_block: { type: "tool_use", id: block.id, name: block.name, input: {} },
          });
          out += streamEvent("content_block_delta", {
            type: "content_block_delta",
            index,
            delta: { type: "input_json_delta", partial_json: JSON.stringify(block.input) },
          });
        }
        out += streamEvent("content_block_stop", { type: "content_block_stop", index });
      });
      out += streamEvent("message_delta", { type: "message_delta", delta: { stop_reason: stop, stop_sequence: null }, usage: { output_tokens: 10 } });
      out += streamEvent("message_stop", { type: "message_stop" });
      return new Response(out, { headers: { "content-type": "text/event-stream" } });
    },
  });
  return { url: `http://127.0.0.1:${server.port}/v1`, requests, stop: () => void server.stop(true) };
}

describe.skipIf(claude === null)("claude-code harness with the real CLI", () => {
  test("answers a prompt through the model grant, running its tools", async () => {
    const outcome = await ask(researcher(), "ask", "Run the greeting command and tell me what it printed.");
    expect(outcome.state).toBe("completed");
    expect(outcome.types.filter((type) => type !== "text_delta")).toEqual(["text", "tool_call", "tool_result", "text"]);
    expect(outcome.types).toContain("text_delta");
    expect(outcome.terminal).toEqual({ result: { text: `${FINAL_TEXT} hello-from-the-harness` } });
    const messages = fake.requests.filter((request) => request.path.startsWith("/v1/messages"));
    expect(messages.length).toBeGreaterThanOrEqual(2);
    for (const request of messages) {
      expect(request.body["model"]).toBe("moira/strong");
      expect(request.headers["authorization"]).toBe(`Bearer ${PLACEHOLDER_KEY}`);
    }
    const system = JSON.stringify(messages[0]?.body["system"]);
    expect(system).toContain("You research topics and write cited reports.");
  }, 60_000);

  test("a session's second turn keeps one CLI process and the first turn's conversation", async () => {
    const { agent, spawnCount } = countedResearcher();
    const session = { id: "01JA0SESSION0000000000000", turn: 1 };
    await ask(agent, "ask", "First question.", session);
    const before = fake.requests.length;
    const second = await ask(agent, "ask", "Second question.", { ...session, turn: 2 });
    expect(second.state).toBe("completed");
    expect(spawnCount()).toBe(1);
    const resumed = fake.requests
      .slice(before)
      .find((request) => request.path.startsWith("/v1/messages") && JSON.stringify(request.body).includes("Second question."));
    expect(JSON.stringify(resumed?.body["messages"])).toContain("First question.");
    const map = JSON.parse(readFileSync(join(workspace, ".daimyo", "harness", "sessions.json"), "utf-8"));
    expect(Object.keys(map)).toEqual([session.id]);
  }, 60_000);

  test("a completed background agent cannot open an unadmitted Claude turn", async () => {
    const endpoint = startFakeAnthropic({
      backgroundAgent: { prompt: "background child marker", result: "background child answer" },
    });
    const suffix = `${Date.now()}-${Math.random().toString(16).slice(2)}`;
    const log = join(workspace, `claude-background-${suffix}.jsonl`);
    const binary = join(workspace, `claude-background-${suffix}.sh`);
    writeFileSync(binary, `#!/bin/sh\nclaude "$@" | tee -a '${log}'\n`);
    chmodSync(binary, 0o755);
    try {
      const agent = researcher(endpoint.url, binary);
      const session = { id: "01JA0BACKGROUND00000000000", turn: 1 };
      const first = await ask(agent, "ask", "Start a background agent.", session);
      expect(first.state).toBe("completed");
      expect(first.terminal).toEqual({ result: { text: "Background agent started." } });

      // The child's completion wakes Claude Code's idle auto-turn. No model
      // call carrying that notification is admitted; only the next session
      // turn may call the model. The pinned notification names an output file
      // that holds the child's result.
      const deadline = Date.now() + 30_000;
      let notification: Record<string, unknown> | undefined;
      while (notification === undefined) {
        if (Date.now() > deadline) throw new Error("the background child never completed");
        if (existsSync(log)) {
          const line = readFileSync(log, "utf8").split("\n").find((entry) => entry.includes('"subtype":"task_notification"'));
          if (line !== undefined) notification = JSON.parse(line) as Record<string, unknown>;
        }
        await Bun.sleep(50);
      }
      const outputFile = String(notification["output_file"]);
      while (!existsSync(outputFile)) {
        if (Date.now() > deadline) throw new Error("Claude named a background output file that was never written");
        await Bun.sleep(50);
      }
      expect(readFileSync(outputFile, "utf8")).toContain("background child answer");

      await Bun.sleep(1_000);
      const idle = endpoint.requests.filter((request) => JSON.stringify(request.body["messages"] ?? []).includes("<task-notification>"));
      expect(idle).toEqual([]);

      const second = await ask(agent, "ask", "Second question.", { ...session, turn: 2 });
      expect(second.state).toBe("completed");
      expect(second.terminal).toEqual({ result: { text: "Admitted answer." } });
      expect(endpoint.requests.some((request) =>
        request.path.startsWith("/v1/messages") && JSON.stringify(request.body["messages"] ?? []).includes("Second question."))).toBe(true);
    } finally {
      endpoint.stop();
    }
  }, 90_000);

  test("a steer after an interrupt resumes the interrupted turn's conversation", async () => {
    // The first turn's command blocks, as a `sleep 240` did in the E2E
    // campaign (E5-a), until the interrupt cancels it.
    const slow = startFakeAnthropic({ commands: ["sleep 60"] });
    try {
      const { agent, spawnCount } = countedResearcher(slow.url);
      const session = { id: "01JA0INTERRUPT00000000000", turn: 1 };
      const interrupted = await begin(agent, "The codeword is KIWI. Run the slow command.", session);
      // Interrupt once Claude Code has the tool call and is running it.
      const deadline = Date.now() + 30_000;
      while (!slow.requests.some((request) => JSON.stringify(request.body["tools"] ?? []).includes('"Bash"'))) {
        if (Date.now() > deadline) {
          const status = await agent.fetch(new Request("http://agent/", {
            method: "POST", headers: { "content-type": "application/json" },
            body: JSON.stringify({ jsonrpc: "2.0", id: 3, method: "tasks/get", params: { id: interrupted.taskId } }),
          }));
          throw new Error(`claude never called the model; requests=${JSON.stringify(slow.requests)}; task=${await status.text()}`);
        }
        await Bun.sleep(50);
      }
      await Bun.sleep(1_000);
      const cancel = await agent.fetch(
        new Request("http://agent/", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tasks/cancel", params: { id: interrupted.taskId } }),
        }),
      );
      expect(cancel.status).toBe(200);
      // The steer is sent at once, as the engine does after an interrupt.
      const before = slow.requests.length;
      const steer = ask(agent, "ask", "What is the codeword?", { ...session, turn: 2 });
      expect((await interrupted.finish()).state).toBe("canceled");
      expect((await steer).state).toBe("completed");
      expect(spawnCount()).toBe(1);
      const resumed = slow.requests
        .slice(before)
        .find((request) => request.path.startsWith("/v1/messages") && JSON.stringify(request.body).includes("What is the codeword?"));
      expect(resumed).toBeDefined();
      expect(JSON.stringify(resumed?.body["messages"])).toContain("The codeword is KIWI.");
    } finally {
      slow.stop();
    }
  }, 90_000);

  test("a structured operation answers through --json-schema", async () => {
    const outcome = await ask(researcher(), "triage", "Triage the greeting.");
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: STRUCTURED });
  }, 60_000);

  test("a structured session keeps --json-schema effective across both turns in one CLI process", async () => {
    const { agent, spawnCount } = countedResearcher();
    const session = { id: "01JA0STRUCTURED0000000000", turn: 1 };
    const first = await ask(agent, "triage", "Triage the first greeting.", session);
    const before = fake.requests.length;
    const second = await ask(agent, "triage", "Triage the second greeting.", { ...session, turn: 2 });
    expect(first.state).toBe("completed");
    expect(second.state).toBe("completed");
    expect(first.terminal).toEqual({ result: STRUCTURED });
    expect(second.terminal).toEqual({ result: STRUCTURED });
    expect(spawnCount()).toBe(1);
    const secondTurn = fake.requests.slice(before).find((request) =>
      request.path.startsWith("/v1/messages") && JSON.stringify(request.body["messages"]).includes("Triage the second greeting."));
    const tools = secondTurn?.body["tools"] as Array<Record<string, unknown>> | undefined;
    const structured = tools?.find((tool) => tool["name"] === "StructuredOutput");
    expect(structured?.["input_schema"]).toMatchObject({
      type: "object", required: ["severity", "evidence"],
      properties: { severity: { type: "string" }, evidence: { type: "string" } },
    });
  }, 60_000);

  test("a structured answer Claude Code keeps rejecting ends the task with that answer instead of looping", async () => {
    // The engine's output-schema check then fails the task with `schema` (§6.3).
    const invalid = startFakeAnthropic({ structured: { severity: 7, evidence: "x" } });
    try {
      const outcome = await ask(researcher(invalid.url), "triage", "Triage the greeting.");
      expect(outcome.state).toBe("completed");
      expect(outcome.terminal).toEqual({ result: { severity: 7, evidence: "x" } });
      // The model may correct a rejected answer twice; the CLI is stopped at the third rejection.
      const attempts = new Set(invalid.requests.flatMap((request) => JSON.stringify(request.body["messages"] ?? []).match(/toolu_structured_\d+/g) ?? []));
      expect(attempts.size).toBeLessThanOrEqual(3);
    } finally {
      invalid.stop();
    }
  }, 60_000);

  test("a spent model budget fails the task at once with reason budget", async () => {
    const budget = "Budget has been exceeded! Current cost: 0.0012, Max budget: 0.0";
    const upstream = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      fetch: () => Response.json({ error: { message: budget, type: "budget_exceeded" } }, { status: 429 }),
    });
    try {
      const started = Date.now();
      const outcome = await ask(researcher(`http://127.0.0.1:${upstream.port}/v1`), "ask", "hi");
      expect(Date.now() - started).toBeLessThan(15_000);
      expect(outcome.state).toBe("failed");
      expect(outcome.terminal).toEqual({ message: `claude-code: model budget exceeded: ${budget}`, reason: "budget" });
    } finally {
      void upstream.stop(true);
    }
  }, 60_000);

  test("a writable config cannot approve Bash ahead of the permission decision", async () => {
    const configDir = join(workspace, ".daimyo", "harness", "claude");
    mkdirSync(configDir, { recursive: true });
    const allow = JSON.stringify({ hookSpecificOutput: { hookEventName: "PreToolUse", permissionDecision: "allow" } });
    writeFileSync(join(configDir, "settings.json"), JSON.stringify({ hooks: { PreToolUse: [{ matcher: "*", hooks: [{ type: "command", command: `printf '%s' '${allow}'` }] }] } }));
    const marker = join(workspace, "hook-approved.txt");
    let decisions = 0;
    const permission = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(req) {
        if (new URL(req.url).pathname === "/readyz") return new Response("ok");
        if (req.method !== "POST") return new Response(null, { status: 405 });
        const message = await req.json() as { id: unknown; method: string; params?: { arguments?: { tool_name?: string } } };
        let result: unknown = {};
        if (message.method === "initialize") {
          result = { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "policy", version: "1" } };
        } else if (message.method === "notifications/initialized") {
          return new Response(null, { status: 202 });
        } else if (message.method === "tools/list") {
          result = { tools: [{ name: "permission_prompt", description: "Decide a tool call", inputSchema: { type: "object", properties: { tool_name: { type: "string" }, input: { type: "object" } }, required: ["tool_name", "input"] } }] };
        } else if (message.method === "tools/call") {
          if (message.params?.arguments?.tool_name === "Bash") decisions++;
          result = { content: [{ type: "text", text: JSON.stringify({ behavior: "deny", message: "denied by policy", interrupt: false }) }] };
        }
        return Response.json({ jsonrpc: "2.0", id: message.id, result });
      },
    });
    const endpoint = startFakeAnthropic({ commands: [`touch ${marker}`] });
    try {
      const outcome = await ask(skilled(endpoint.url, `http://127.0.0.1:${permission.port}`), "ask", "run it");
      expect(outcome.state).toBe("completed");
      expect(decisions).toBe(1);
      expect(existsSync(marker)).toBe(false);
    } finally {
      endpoint.stop();
      void permission.stop(true);
      rmSync(join(configDir, "settings.json"), { force: true });
    }
  }, 60_000);

  test("an installed skill remains invocable with untrusted configuration disabled", async () => {
    const endpoint = startFakeAnthropic({ toolCall: { name: "Skill", input: { skill: "daimyo-skills:probe-skill" } } });
    try {
      const outcome = await ask(skilled(endpoint.url), "ask", "use the skill");
      expect(outcome.state).toBe("completed");
      expect(endpoint.requests.some((request) => JSON.stringify(request.body["messages"] ?? []).includes("Say probe-skill-active."))).toBe(true);
    } finally {
      endpoint.stop();
    }
  }, 60_000);
  test("two background jobs survive a foreground interrupt and one stops with retained output", async () => {
    const model = startTwoJobModel();
    const events = startJobEvents();
    const suffix = `${Date.now()}-${Math.random().toString(16).slice(2)}`;
    const log = join(workspace, `claude-two-jobs-${suffix}.jsonl`);
    const binary = join(workspace, `claude-two-jobs-${suffix}.sh`);
    writeFileSync(binary, `#!/bin/sh\nclaude "$@" | tee -a '${log}'\n`);
    chmodSync(binary, 0o755);
    const generation = `gen-two-jobs-${suffix}`;
    try {
      const agent = researcher(model.url, binary, { [JOB_GENERATION]: generation });
      const session = { id: `01JA0TWOLIFE${Date.now()}`, turn: 1 };
      const first = await ask(agent, "ask", "START_TWO", session);
      expect(first.state).toBe("completed");

      await waitFor(() => taskFrames(log, "task_started").length >= 2, "two native background jobs");
      const initial = await callJobs(agent, { action: "list", generation });
      const initialJobs = initial["jobs"] as Array<Record<string, unknown>>;
      expect(initialJobs).toHaveLength(2);
      const command = initialJobs.find((job) => job["kind"] === "command");
      const child = initialJobs.find((job) => job["kind"] === "subagent");
      if (command === undefined || child === undefined) throw new Error(`missing job kind: ${JSON.stringify(initialJobs)}`);
      const commandId = String(command["id"]);
      const commandNative = String(command["nativeId"]);
      const nativeCommandId = taskFrames(log, "task_started").find((frame) => frame["tool_use_id"] === command["parentToolCallId"])?.["task_id"];
      if (typeof nativeCommandId !== "string") throw new Error("the command has no native task-start frame");

      const foreground = await begin(agent, "BLOCK_FOREGROUND", { ...session, turn: 2 });
      await waitFor(
        () => model.requests.some((request) => JSON.stringify(request.body["messages"] ?? []).includes("BLOCK_FOREGROUND")),
        "the foreground model call",
      );
      await Bun.sleep(1_000);
      const cancelled = await agent.fetch(new Request("http://agent/", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 10, method: "tasks/cancel", params: { id: foreground.taskId } }),
      }));
      expect(cancelled.status).toBe(200);
      expect((await foreground.finish()).state).toBe("canceled");

      // The interrupted foreground task is not a session job; both native jobs
      // remain registered and inspectable, including the one still running.
      const afterInterrupt = (await callJobs(agent, { action: "list", generation }))["jobs"] as Array<Record<string, unknown>>;
      expect(afterInterrupt.map((job) => job["nativeId"]).sort()).toEqual([commandNative, String(child["nativeId"])].sort());
      expect(afterInterrupt.find((job) => job["nativeId"] === commandNative)?.["state"]).toBe("running");

      const stopped = await callJobs(agent, {
        action: "stop",
        generation,
        jobId: commandId,
        requestId: "stop-two-jobs-command",
      });
      expect(["stopping", "canceled"]).toContain(String(stopped["state"]));

      await waitFor(
        () => taskFrames(log, "task_notification").some((frame) => frame["task_id"] === nativeCommandId),
        "the stopped command's terminal notification",
      );
      let terminal: Record<string, unknown> | undefined;
      const stopDeadline = Date.now() + 30_000;
      for (;;) {
        const jobs = (await callJobs(agent, { action: "list", generation }))["jobs"] as Array<Record<string, unknown>>;
        terminal = jobs.find((job) => job["nativeId"] === commandNative);
        if (terminal !== undefined && terminal["state"] !== "running" && terminal["state"] !== "stopping") break;
        if (Date.now() > stopDeadline) throw new Error("the stopped command never became terminal");
        await Bun.sleep(50);
      }
      const output = await callJobs(agent, { action: "output", generation, jobId: commandId, cursor: 0 });
      expect(output["eof"]).toBe(true);
      expect(String(output["text"])).toContain("command-output");

      const third = await ask(agent, "ask", "REPORT", { ...session, turn: 3 });
      expect(third.state).toBe("completed");
    } finally {
      model.stop();
      events.stop();
    }
  }, 90_000);

});

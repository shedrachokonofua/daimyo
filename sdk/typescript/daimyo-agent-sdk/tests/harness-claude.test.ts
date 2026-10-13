/**
 * The claude-code harness end to end with the real `claude` CLI against a
 * fake Anthropic endpoint standing in for the sidecar's model port (§6.3).
 *
 * Runs wherever `claude` is on PATH — the dev shell and the
 * `daimyo-harness-claude-code` image build — and is skipped elsewhere.
 */

import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Agent } from "../src/agent.ts";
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

function researcher(modelBaseUrl: string = fake.url, binary?: string): Agent {
  const agent = createHarnessAgent({
    config: parseHarnessConfig({
      harness: {
        kind: "claude-code",
        model: "moira/strong",
        systemPrompt: "You research topics and write cited reports.",
        tools: { bash: true, files: true, web: true },
        maxTurns: 20,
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

  test("a structured answer Claude Code rejects ends the task with that answer instead of looping", async () => {
    // The engine's output-schema check then fails the task with `schema` (§6.3).
    const invalid = startFakeAnthropic({ structured: { severity: 7, evidence: "x" } });
    try {
      const outcome = await ask(researcher(invalid.url), "triage", "Triage the greeting.");
      expect(outcome.state).toBe("completed");
      expect(outcome.terminal).toEqual({ result: { severity: 7, evidence: "x" } });
      const submissions = invalid.requests.filter((request) => JSON.stringify(request.body["messages"] ?? []).includes("toolu_structured_"));
      // Only the call after the rejection saw the attempt; the CLI was stopped before looping.
      expect(submissions.length).toBeLessThanOrEqual(1);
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
});

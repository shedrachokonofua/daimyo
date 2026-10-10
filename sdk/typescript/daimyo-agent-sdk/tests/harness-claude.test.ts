/**
 * The claude-code harness end to end with the real `claude` CLI against a
 * fake Anthropic endpoint standing in for the sidecar's model port (§6.3).
 *
 * Runs wherever `claude` is on PATH — the dev shell and the
 * `daimyo-harness-claude-code` image build — and is skipped elsewhere.
 */

import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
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
  deadline: "2026-10-06T21:15:00Z",
  trigger: { kind: "api", by: "user:shdrch" },
};

let fake: FakeAnthropic;
let workspace: string;

beforeAll(() => {
  fake = startFakeAnthropic();
  workspace = mkdtempSync(join(tmpdir(), "daimyo-harness-claude-"));
});

afterAll(() => {
  fake.stop();
  rmSync(workspace, { recursive: true, force: true });
});

function researcher(modelBaseUrl: string = fake.url): Agent {
  return createHarnessAgent({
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
    mcpServers: [],
    env: { PATH: process.env["PATH"], HOME: workspace },
  });
}

async function ask(
  agent: Agent,
  operation: string,
  prompt: string,
  session?: { id: string; turn: number },
): Promise<{ state: unknown; types: unknown[]; terminal: unknown }> {
  const task = session === undefined ? TASK : { ...TASK, session: { ...session, resumed: false, history: [] } };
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
            messageId: "m",
            parts: [{ kind: "data", data: { operation, input: { prompt }, task } }],
          },
        },
      }),
    }),
  );
  const frames: Frame[] = [];
  for (const line of (await res.text()).split("\n")) {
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
  return { state: statusOf(final)["state"], types, terminal: statusDataOf(final) };
}

describe.skipIf(claude === null)("claude-code harness with the real CLI", () => {
  test("answers a prompt through the model grant, running its tools", async () => {
    const outcome = await ask(researcher(), "ask", "Run the greeting command and tell me what it printed.");
    expect(outcome.state).toBe("completed");
    expect(outcome.types).toEqual(["text", "tool_call", "tool_result", "text"]);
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

  test("a session's second turn resumes the first turn's conversation", async () => {
    const agent = researcher();
    const session = { id: "01JA0SESSION0000000000000", turn: 1 };
    await ask(agent, "ask", "First question.", session);
    const before = fake.requests.length;
    const second = await ask(agent, "ask", "Second question.", { ...session, turn: 2 });
    expect(second.state).toBe("completed");
    const resumed = fake.requests
      .slice(before)
      .find((request) => request.path.startsWith("/v1/messages") && JSON.stringify(request.body).includes("Second question."));
    expect(JSON.stringify(resumed?.body["messages"])).toContain("First question.");
    const map = JSON.parse(readFileSync(join(workspace, ".daimyo", "harness", "sessions.json"), "utf-8"));
    expect(Object.keys(map)).toEqual([session.id]);
  }, 60_000);

  test("a structured operation answers through --json-schema", async () => {
    const outcome = await ask(researcher(), "triage", "Triage the greeting.");
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: STRUCTURED });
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

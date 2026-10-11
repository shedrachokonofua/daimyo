/**
 * The omp harness end to end with the real `omp` CLI against a fake chat
 * completions endpoint standing in for the sidecar's model port (§6.3).
 *
 * Runs wherever `omp` is on PATH — the dev shell and the
 * `daimyo-harness-omp` image build — and is skipped elsewhere.
 */

import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseHarnessConfig } from "../src/harness/config.ts";
import { createHarnessAgent } from "../src/harness/runner.ts";
import { startFakeOpenAI, type FakeOpenAI, type Script } from "./fake-openai.ts";
import { runTask } from "./harness-run.ts";

const omp = Bun.which("omp");

let fake: FakeOpenAI | undefined;
let workspace: string | undefined;

afterEach(() => {
  fake?.stop();
  if (workspace !== undefined) rmSync(workspace, { recursive: true, force: true });
});

function ompAgent(script: Script, maxTurns: number, systemPrompt?: string) {
  fake = startFakeOpenAI(script);
  workspace = mkdtempSync(join(tmpdir(), "daimyo-harness-omp-"));
  return createHarnessAgent({
    config: parseHarnessConfig({
      harness: {
        kind: "omp",
        systemPrompt,
        model: "moira/flash",
        tools: { bash: true, files: true, web: false },
        maxTurns,
        operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
      },
    }),
    workspace,
    modelBaseUrl: fake.url,
    mcpServers: [],
    env: { PATH: process.env["PATH"], HOME: workspace },
  });
}

describe.skipIf(omp === null)("omp harness with the real CLI", () => {
  test("each tool call is reported once, and a task within maxTurns completes", async () => {
    const agent = ompAgent(
      ({ n }) => (n <= 2 ? { kind: "tool", name: "bash", args: { command: `echo step-${n}` } } : { kind: "text", text: "done" }),
      3,
    );
    const outcome = await runTask(agent, "ask", { prompt: "Run two steps" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { text: "done" } });
    expect(outcome.events.map((event) => event["type"])).toEqual(["tool_call", "tool_result", "tool_call", "tool_result", "text"]);
  }, 60_000);

  test("an omp that keeps calling tools is stopped past maxTurns", async () => {
    const agent = ompAgent(({ n }) => ({ kind: "tool", name: "bash", args: { command: `echo step-${n}` } }), 2);
    const outcome = await runTask(agent, "ask", { prompt: "Run echo step-N forever" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: "omp: error_max_turns (maxTurns 2)" });
    expect(outcome.events.filter((event) => event["type"] === "tool_call")).toHaveLength(2);
    expect((fake as FakeOpenAI).calls().length).toBeLessThanOrEqual(3);
  }, 60_000);

  test("a spent model budget fails the task at once with reason budget", async () => {
    const budget = "Budget has been exceeded! Current cost: 0.0012, Max budget: 0.0";
    const agent = ompAgent(() => ({ kind: "error", status: 429, message: budget }), 20);
    const started = Date.now();
    const outcome = await runTask(agent, "ask", { prompt: "hi" });
    expect(Date.now() - started).toBeLessThan(15_000);
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: `omp: model budget exceeded: ${budget}`, reason: "budget" });
  }, 60_000);

  test("the system prompt reaches the model in the chat request", async () => {
    const agent = ompAgent(() => ({ kind: "text", text: "done" }), 3, "You research topics and write cited reports.");
    const outcome = await runTask(agent, "ask", { prompt: "hi" });
    expect(outcome.state).toBe("completed");
    expect(JSON.stringify((fake as FakeOpenAI).calls()[0]?.body["messages"])).toContain("You research topics and write cited reports.");
  }, 60_000);
});

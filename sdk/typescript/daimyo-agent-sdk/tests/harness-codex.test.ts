/**
 * The codex harness end to end with the real `codex` CLI against a fake
 * Responses endpoint standing in for the sidecar's model port (§6.3).
 *
 * Runs wherever `codex` is on PATH — the dev shell and the
 * `daimyo-harness-codex` image build — and is skipped elsewhere.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { McpServer } from "../src/env.ts";
import { parseHarnessConfig } from "../src/harness/config.ts";
import { createHarnessAgent } from "../src/harness/runner.ts";
import { startFakeMcp } from "./fake-mcp.ts";
import { startFakeOpenAI, type FakeOpenAI, type Script } from "./fake-openai.ts";
import { runTask } from "./harness-run.ts";

const codex = Bun.which("codex");

const SUM_OUTPUT = { type: "object", required: ["total"], properties: { total: { type: "integer" } }, additionalProperties: false };

/** Codex offers the fake MCP server's `ping` inside the namespace `mcp__web__` (its name in `tools`). */
const MCP_NAMESPACE = "mcp__web__";
const MCP_PING = { namespace: MCP_NAMESPACE, name: "ping" };

let fake: FakeOpenAI | undefined;
let workspace: string | undefined;

afterEach(() => {
  fake?.stop();
  if (workspace !== undefined) rmSync(workspace, { recursive: true, force: true });
});

/**
 * A codex agent on `script`; `model` may name a catalog model (`…/gpt-5.2-codex` brings apply_patch).
 * `binary` replaces the `codex` on PATH (the argv test wraps it).
 */
function codexAgent(
  script: Script,
  opts: { bash: boolean; files: boolean; maxTurns?: number; model?: string; mcpServers?: McpServer[]; binary?: string },
) {
  fake = startFakeOpenAI(script);
  workspace = mkdtempSync(join(tmpdir(), "daimyo-harness-codex-"));
  return createHarnessAgent({
    config: parseHarnessConfig({
      harness: {
        kind: "codex",
        model: opts.model ?? "moira/flash",
        tools: { bash: opts.bash, files: opts.files, web: false },
        maxTurns: opts.maxTurns ?? 20,
        operations: [
          { name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false },
          { name: "sum", inputSchema: { type: "object" }, outputSchema: SUM_OUTPUT, structured: true },
        ],
      },
    }),
    workspace,
    modelBaseUrl: fake.url,
    mcpServers: opts.mcpServers ?? [],
    binary: opts.binary,
    env: { PATH: process.env["PATH"], HOME: workspace },
  });
}

/** The tool names Codex offered in its first model call. */
function offeredTools(server: FakeOpenAI): unknown[] {
  const tools = server.calls()[0]?.body["tools"];
  return Array.isArray(tools) ? tools.map((tool: Record<string, unknown>) => tool["name"] ?? tool["type"]) : [];
}

describe.skipIf(codex === null)("codex harness with the real CLI", () => {
  test("without bash and files Codex offers neither a shell nor apply_patch", async () => {
    const outcome = await runTask(
      codexAgent(() => ({ kind: "text", text: "NO_TOOL" }), { bash: false, files: false, model: "moira/gpt-5.2-codex" }),
      "ask",
      { prompt: "Run `cat /proc/version`" },
    );
    expect(outcome.state).toBe("completed");
    const tools = offeredTools(fake as FakeOpenAI);
    for (const name of ["exec_command", "write_stdin", "shell", "local_shell", "apply_patch"]) expect(tools).not.toContain(name);
  }, 60_000);

  test("with bash and files the same model gets its shell and apply_patch", async () => {
    await runTask(
      codexAgent(() => ({ kind: "text", text: "ok" }), { bash: true, files: true, model: "moira/gpt-5.2-codex" }),
      "ask",
      { prompt: "hi" },
    );
    const tools = offeredTools(fake as FakeOpenAI);
    expect(tools).toContain("exec_command");
    expect(tools).toContain("apply_patch");
  }, 60_000);

  test("a Codex that keeps calling tools is stopped past maxTurns", async () => {
    const agent = codexAgent(({ n }) => ({ kind: "tool", name: "exec_command", args: { cmd: `echo step-${n}` } }), {
      bash: true,
      files: true,
      maxTurns: 2,
    });
    const outcome = await runTask(agent, "ask", { prompt: "Run echo step-N forever" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: "codex: error_max_turns (maxTurns 2)" });
    expect(outcome.events.filter((event) => event["type"] === "tool_call")).toHaveLength(2);
    expect((fake as FakeOpenAI).calls().length).toBeLessThanOrEqual(3);
  }, 60_000);

  test("a structured operation sends the schema as the response format and in the prompt", async () => {
    const agent = codexAgent(() => ({ kind: "text", text: 'The sum:\n```json\n{"total": 5555}\n```' }), { bash: false, files: false });
    const outcome = await runTask(agent, "sum", { prompt: "What is 1234 + 4321?" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { total: 5555 } });
    const body = (fake as FakeOpenAI).calls()[0]?.body ?? {};
    expect(body["text"]).toMatchObject({ format: { type: "json_schema", schema: SUM_OUTPUT } });
    expect(JSON.stringify(body["input"])).toContain("reply with only a JSON object");
  }, 60_000);

  test("a spent model budget fails the task with reason budget", async () => {
    const budget = "Budget has been exceeded! Current cost: 0.0012, Max budget: 0.0";
    const agent = codexAgent(() => ({ kind: "error", status: 429, message: budget }), { bash: false, files: false });
    const outcome = await runTask(agent, "ask", { prompt: "hi" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: `codex: model budget exceeded: ${budget}`, reason: "budget" });
  }, 60_000);

  test("with bash and files off an MCP tool runs without codex's approval gate, and the shell stays sandboxed", async () => {
    const mcp = startFakeMcp();
    const scratch = mkdtempSync(join(tmpdir(), "daimyo-codex-argv-"));
    const argvLog = join(scratch, "argv.log");
    // A `codex` that records its argv, then runs the real CLI.
    const wrapper = join(scratch, "codex");
    writeFileSync(wrapper, `#!/bin/sh\nprintf '%s\\n' "$*" >> ${JSON.stringify(argvLog)}\nexec ${JSON.stringify(codex)} "$@"\n`);
    chmodSync(wrapper, 0o755);
    try {
      const agent = codexAgent(
        ({ n }) => (n === 1 ? { kind: "tool", ...MCP_PING, args: { message: "hi" } } : { kind: "text", text: "the ping answered" }),
        { bash: false, files: false, mcpServers: [{ name: "web", url: mcp.url }], binary: wrapper },
      );
      const outcome = await runTask(agent, "ask", { prompt: "Call the ping tool with the message hi" });
      expect(outcome.state).toBe("completed");
      expect(mcp.calls()).toEqual([{ name: "ping", arguments: { message: "hi" } }]);
      expect(JSON.stringify((fake as FakeOpenAI).calls()[1]?.body["input"])).toContain("pong:hi");
      const tools = offeredTools(fake as FakeOpenAI);
      expect(tools).toContain(MCP_NAMESPACE);
      for (const name of ["exec_command", "write_stdin", "shell", "local_shell", "apply_patch"]) expect(tools).not.toContain(name);
      const argv = readFileSync(argvLog, "utf-8");
      expect(argv).toContain("--sandbox read-only");
      expect(argv).not.toContain("--dangerously-bypass-approvals-and-sandbox");
    } finally {
      mcp.stop();
      rmSync(scratch, { recursive: true, force: true });
    }
  }, 60_000);
});

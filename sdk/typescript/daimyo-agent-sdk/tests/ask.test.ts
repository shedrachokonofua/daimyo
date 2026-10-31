import { describe, expect, test } from "bun:test";
import { chmodSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseHarnessConfig } from "../src/harness/config.ts";
import { createHarnessAgent } from "../src/harness/runner.ts";
import { runTask } from "./harness-run.ts";
import { ASK_REPLY, askAccepted, askArgs } from "../src/harness/ask.ts";

const args = { question: "Which account?", choices: ["Work", "Personal"], context: "Two match.", on_behalf_of: "dev" };

describe("askArgs", () => {
  test("recognizes every harness spelling of ask_user", () => {
    expect(askArgs("mcp__daimyo__ask_user", args)).toEqual(args);
    expect(askArgs("mcp__daimyo_ask_user", args)).toEqual(args);
    expect(askArgs("write", { path: "xd://mcp__daimyo_ask_user", content: JSON.stringify(args) })).toEqual(args);
  });

  test("ignores other tools, other servers and malformed arguments", () => {
    expect(askArgs("bash", { command: "ls" })).toBeUndefined();
    expect(askArgs("mcp__web__ask_user", args)).toBeUndefined();
    expect(askArgs("write", { path: "xd://mcp__daimyo_ask_user", content: "{not json" })).toBeUndefined();
    expect(askArgs("mcp__daimyo__ask_user", { choices: ["a", "b"] })).toBeUndefined();
  });

  test("keeps only well-typed optional fields", () => {
    expect(askArgs("mcp__daimyo__ask_user", { question: "Q?", choices: [1, 2], context: 3 })).toEqual({ question: "Q?" });
  });
});

describe("askAccepted", () => {
  test("is true only for a successful result carrying the recorded reply", () => {
    expect(askAccepted({ type: "tool_result", id: "1", ok: true, summary: ASK_REPLY, result: [{ type: "text", text: ASK_REPLY }] })).toBe(true);
    expect(askAccepted({ type: "tool_result", id: "1", ok: true, summary: ASK_REPLY })).toBe(true);
    expect(askAccepted({ type: "tool_result", id: "1", ok: false, summary: "error: already asked this turn" })).toBe(false);
    expect(askAccepted({ type: "tool_result", id: "1", ok: true, summary: "pong" })).toBe(false);
  });
});

describe("runner ask handling", () => {
  async function runAsks(results: Array<{ id: string; question: string; reply: string; error?: boolean }>, exit = 0) {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-ask-"));
    const binary = join(dir, "fake-cli");
    const transcript = join(dir, "transcript.jsonl");
    writeFileSync(binary, `#!/bin/sh\nexec "${process.execPath}" "${import.meta.dir}/fake-cli.ts" "$@"\n`);
    chmodSync(binary, 0o755);
    const records: unknown[] = [];
    for (const result of results) {
      records.push({ type: "assistant", message: { id: `msg-${result.id}`, role: "assistant", content: [{ type: "tool_use", id: result.id, name: "mcp__daimyo__ask_user", input: { question: result.question } }] } });
      records.push({ type: "user", message: { role: "user", content: [{ type: "tool_result", tool_use_id: result.id, content: result.reply, is_error: result.error ?? false }] } });
    }
    records.push({ type: "result", subtype: "success", is_error: false, result: "done" });
    writeFileSync(transcript, records.map((record) => JSON.stringify(record)).join("\n") + "\n");
    const agent = createHarnessAgent({
      config: parseHarnessConfig({ harness: { kind: "claude-code", model: "moira/strong", tools: { bash: false, files: false, web: false }, maxTurns: 5, operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }] } }),
      workspace: join(dir, "workspace"),
      modelBaseUrl: "http://127.0.0.1:15001/v1",
      binary,
      env: { PATH: process.env["PATH"], HOME: dir, FAKE_CLI_RECORD: join(dir, "record"), FAKE_CLI_TRANSCRIPT: transcript, FAKE_CLI_EXIT: String(exit) },
    });
    try {
      return await runTask(agent, "ask", { prompt: "hi" });
    } finally {
      await agent.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  }

  test("an accepted ask blocks and a refused second ask cannot replace it", async () => {
    const outcome = await runAsks([
      { id: "1", question: "First?", reply: ASK_REPLY },
      { id: "2", question: "Second?", reply: "already asked this turn", error: true },
    ]);
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ blocked: { reason: "awaiting_input", details: { question: "First?" } } });
  });

  test("a refused ask alone does not block", async () => {
    const outcome = await runAsks([{ id: "1", question: "First?", reply: "already asked this turn", error: true }]);
    expect(outcome.terminal).toEqual({ result: { text: "done" } });
  });

  test("CLI failure after an accepted ask wins", async () => {
    const outcome = await runAsks([{ id: "1", question: "First?", reply: ASK_REPLY }], 1);
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toMatchObject({ message: expect.stringContaining("exited with status 1") });
  });
});

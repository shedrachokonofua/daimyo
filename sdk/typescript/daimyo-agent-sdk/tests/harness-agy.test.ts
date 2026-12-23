import { describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Agent } from "../src/agent.ts";
import { agyDeniedTools } from "../src/harness/drivers.ts";
import { createHarnessAgent, parseHarnessConfig } from "../src/harness/index.ts";
import { statusDataOf, statusOf, type Frame } from "./frames.ts";

function fakeAgyBinary(dir: string, script: string): string {
  const path = join(dir, "fake-agy");
  writeFileSync(path, `#!/bin/sh\nexec "${process.execPath}" "${join(dir, "fake-agy.ts")}" "$@"\n`);
  writeFileSync(join(dir, "fake-agy.ts"), script);
  chmodSync(path, 0o755);
  return path;
}

async function runTurn(
  agent: Agent,
  prompt: string,
  opts: { operation?: string; session?: { id: string; turn: number; resumed: boolean } } = {},
): Promise<{ state: unknown; events: Array<Record<string, unknown>>; terminal: Record<string, unknown> | null }> {
  const task: Record<string, unknown> = {
    id: `task-${crypto.randomUUID().slice(0, 8)}`,
    org: "personal",
    project: "personal",
    agent: "agy-builder",
    revision: "r-1",
    configVersion: 0,
    deadline: new Date(Date.now() + 60_000).toISOString(),
    trigger: { kind: "api", by: "user:shdrch" },
  };
  if (opts.session) task["session"] = { history: [], ...opts.session };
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
            messageId: `msg-${crypto.randomUUID().slice(0, 8)}`,
            contextId: opts.session?.id,
            parts: [{ kind: "data", data: { operation: opts.operation ?? "chat", input: { prompt }, task } }],
          },
        },
      }),
    }),
  );
  const text = await res.text();
  const frames: Frame[] = [];
  for (const block of text.split(/\r?\n\r?\n/)) {
    const data = block
      .split(/\r?\n/)
      .filter((line) => line.startsWith("data:"))
      .map((line) => line.slice(5).trimStart())
      .join("\n");
    if (data) frames.push(JSON.parse(data) as Frame);
  }
  const events: Array<Record<string, unknown>> = [];
  let state: unknown = null;
  let terminal: Record<string, unknown> | null = null;
  for (const frame of frames) {
    const resObj = frame.result;
    if (resObj["kind"] === "status-update") {
      const status = statusOf(frame);
      state = status["state"];
      const final = resObj["final"] === true;
      const msg = status["message"] as Record<string, unknown> | undefined;
      if (msg && Array.isArray(msg["parts"]) && msg["parts"].length > 0) {
        const d = statusDataOf(frame) as Record<string, unknown>;
        if (final) terminal = d;
        else events.push(d);
      }
    }
  }
  return { state, events, terminal };
}

describe("agy harness", () => {
  test("parses agy config and builds deny rules for disabled tool groups", () => {
    const config = parseHarnessConfig({
      harness: {
        kind: "agy",
        model: "gemini-helium-high",
        reasoningEffort: "high",
        tools: { bash: false, files: false, web: false },
        operations: [{ name: "chat", inputSchema: {}, outputSchema: {}, structured: false }],
      },
    });
    expect(config.kind).toBe("agy");
    const denied = agyDeniedTools(config);
    expect(denied).toContain("run_command(*)");
    expect(denied).toContain("write_to_file(*)");
    expect(denied).toContain("search_web(*)");
  });

  test("runs without DAIMYO_MODEL_BASE_URL, writes mcp_config/settings/GEMINI.md, and handles multi-turn + quota errors", async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-agy-test-"));
    const authSeed = join(dir, "auth-seed");
    mkdirSync(authSeed, { recursive: true });
    writeFileSync(join(authSeed, "seed-marker.txt"), "seeded");
    const logPath = join(dir, "invocations.jsonl");

    const binary = fakeAgyBinary(dir, `
      import { appendFileSync } from "node:fs";
      import { createInterface } from "node:readline";
      appendFileSync(${JSON.stringify(logPath)}, JSON.stringify({ argv: process.argv.slice(2), home: process.env.HOME }) + "\\n");
      const convId = "conv-agy-123";
      console.log(JSON.stringify({ event: "init", conversation_id: convId, init: { model: "gemini-helium-high", cwd: process.cwd(), tools: ["call_mcp_tool"], permission_mode: "always-proceed" } }));
      const rl = createInterface({ input: process.stdin });
      let turn = 0;
      for await (const line of rl) {
        if (!line.trim()) continue;
        const msg = JSON.parse(line);
        const content = String(msg?.message?.content ?? "");
        turn += 1;
        if (content.includes("TRIGGER_QUOTA")) {
          console.log(JSON.stringify({ event: "result", result: { conversation_id: convId, status: "ERROR", response: "", error: "RESOURCE_EXHAUSTED: Gemini weekly quota exceeded", duration_seconds: 0.1, num_turns: turn, usage: { input_tokens: 10, output_tokens: 0, thinking_tokens: 0, cache_read_tokens: 0, total_tokens: 10 } } }));
          continue;
        }
        console.log(JSON.stringify({ event: "step_update", step_update: { conversation_id: convId, step_index: 1, state: "ACTIVE", step_type: "tool", tool_name: "daimyo_board_read", tool_info: { args: { item: "1" } } } }));
        console.log(JSON.stringify({ event: "step_update", step_update: { conversation_id: convId, step_index: 1, state: "DONE", step_type: "tool", tool_name: "daimyo_board_read", tool_info: { output: "ok" } } }));
        console.log(JSON.stringify({ event: "step_update", step_update: { conversation_id: convId, step_index: 2, state: "ACTIVE", step_type: "agent_response", text_delta: "reply:" } }));
        console.log(JSON.stringify({ event: "step_update", step_update: { conversation_id: convId, step_index: 2, state: "DONE", step_type: "agent_response", text_delta: content + ":" + turn } }));
        console.log(JSON.stringify({ event: "result", result: { conversation_id: convId, status: "SUCCESS", response: "reply:" + content + ":" + turn, duration_seconds: 0.2, num_turns: turn, usage: { input_tokens: 50, output_tokens: 10, thinking_tokens: 5, cache_read_tokens: 0, total_tokens: 60 } } }));
      }
    `);

    const config = parseHarnessConfig({
      harness: {
        kind: "agy",
        model: "gemini-helium-high",
        systemPrompt: "Use MCP sandbox tools only.",
        tools: { bash: false, files: false, web: false },
        operations: [{ name: "chat", inputSchema: {}, outputSchema: {}, structured: false }],
      },
    });
    const workspace = join(dir, "workspace");
    mkdirSync(workspace, { recursive: true });
    const agent = createHarnessAgent({
      config,
      workspace,
      binary,
      mcpServers: [{ name: "daimyo", url: "http://127.0.0.1:9999/mcp" }],
      env: { ...process.env, DAIMYO_AGY_AUTH_DIR: authSeed, DAIMYO_MODEL_BASE_URL: undefined },
    });
    try {
      const t1 = await runTurn(agent, "hello", { session: { id: "sess-1", turn: 1, resumed: false } });
      expect(t1.state).toBe("completed");
      expect((t1.terminal?.["result"] as Record<string, unknown>)?.["text"]).toBe("reply:hello:1");
      expect(t1.events.some((e) => e["type"] === "tool_call" && e["name"] === "daimyo_board_read")).toBe(true);

      // Second turn on same session reuses the warm agy stream-json process (turn == 2).
      const t2 = await runTurn(agent, "again", { session: { id: "sess-1", turn: 2, resumed: false } });
      expect(t2.state).toBe("completed");
      expect((t2.terminal?.["result"] as Record<string, unknown>)?.["text"]).toBe("reply:again:2");

      // Quota exhaustion error carries typed quota_exhausted prefix.
      const t3 = await runTurn(agent, "TRIGGER_QUOTA", { session: { id: "sess-1", turn: 3, resumed: false } });
      expect(t3.state).toBe("failed");
      expect(JSON.stringify(t3.terminal)).toContain("quota_exhausted");

      // Verify seeded auth, GEMINI.md, mcp_config.json, settings.json, and single process spawn.
      const home = join(workspace, ".daimyo", "harness", "agy-home");
      expect(existsSync(join(home, ".gemini", "antigravity-cli", "seed-marker.txt"))).toBe(true);
      expect(readFileSync(join(home, ".gemini", "GEMINI.md"), "utf8")).toBe("Use MCP sandbox tools only.");
      const mcp = JSON.parse(readFileSync(join(home, ".gemini", "config", "mcp_config.json"), "utf8"));
      expect(mcp.mcpServers.daimyo.serverUrl).toBe("http://127.0.0.1:9999/mcp");
      const invocations = readFileSync(logPath, "utf8").trim().split("\n");
      expect(invocations.length).toBe(1);
    } finally {
      await agent.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("passes --json-schema without duplicating schema in prompt and repairs invalid structured output", async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-agy-schema-"));
    const promptsPath = join(dir, "prompts.jsonl");
    const binary = fakeAgyBinary(dir, `
      import { appendFileSync } from "node:fs";
      import { createInterface } from "node:readline";
      const rl = createInterface({ input: process.stdin });
      let turn = 0;
      for await (const line of rl) {
        if (!line.trim()) continue;
        const msg = JSON.parse(line);
        const content = String(msg?.message?.content ?? "");
        turn += 1;
        appendFileSync(${JSON.stringify(promptsPath)}, JSON.stringify({ argv: process.argv.slice(2), content }) + "\\n");
        if (turn === 1) {
          console.log(JSON.stringify({ event: "result", result: { conversation_id: "c-schema", status: "SUCCESS", response: "not-json", duration_seconds: 0.1, num_turns: 1 } }));
        } else {
          console.log(JSON.stringify({ event: "result", result: { conversation_id: "c-schema", status: "SUCCESS", response: '{"ok":true}', structured_output: { ok: true }, duration_seconds: 0.1, num_turns: 2 } }));
        }
      }
    `);
    const config = parseHarnessConfig({
      harness: {
        kind: "agy",
        model: "gemini-helium-high",
        tools: { bash: true, files: true, web: false },
        operations: [{
          name: "check",
          inputSchema: { type: "object" },
          outputSchema: { type: "object", required: ["ok"], properties: { ok: { type: "boolean" } } },
          structured: true,
        }],
      },
    });
    const workspace = join(dir, "workspace");
    mkdirSync(workspace, { recursive: true });
    const agent = createHarnessAgent({
      config,
      workspace,
      binary,
      env: { ...process.env, DAIMYO_MODEL_BASE_URL: undefined },
    });
    try {
      const res = await runTurn(agent, "run check", { operation: "check", session: { id: "s-schema", turn: 1, resumed: false } });
      expect(res.state).toBe("completed");
      expect(res.terminal?.["result"]).toEqual({ ok: true });
      const calls = readFileSync(promptsPath, "utf8").trim().split("\n").map((l) => JSON.parse(l) as { argv: string[]; content: string });
      expect(calls).toHaveLength(2);
      expect(calls[0]!.argv).toContain("--json-schema");
      expect(calls[0]!.content).not.toContain("JSON Schema");
      expect(calls[1]!.content).toContain("JSON");
    } finally {
      await agent.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("a session turn of another operation answers to its own schema, in the same conversation", async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-agy-switch-"));
    const spawnsPath = join(dir, "spawns.jsonl");
    // Like agy, it answers to the schema it was launched with, whatever the prompt asks.
    const binary = fakeAgyBinary(dir, `
      import { appendFileSync } from "node:fs";
      import { createInterface } from "node:readline";
      const argv = process.argv.slice(2);
      const flag = (name) => argv.includes(name) ? argv[argv.indexOf(name) + 1] : undefined;
      const schema = flag("--json-schema");
      appendFileSync(${JSON.stringify(spawnsPath)}, JSON.stringify({ schema: schema ?? null, resume: flag("--conversation") ?? null }) + "\\n");
      console.log(JSON.stringify({ event: "init", conversation_id: "c-switch", init: {} }));
      for await (const line of createInterface({ input: process.stdin })) {
        if (!line.trim()) continue;
        const answer = schema === undefined ? undefined : { [JSON.parse(schema).required[0]]: "x" };
        console.log(JSON.stringify({ event: "result", result: { conversation_id: "c-switch", status: "SUCCESS", response: answer ? JSON.stringify(answer) : "free text", ...(answer ? { structured_output: answer } : {}), duration_seconds: 0.1, num_turns: 1 } }));
      }
    `);
    const structured = (name: string, field: string) => ({
      name,
      inputSchema: { type: "object" },
      outputSchema: { type: "object", required: [field], properties: { [field]: { type: "string" } }, additionalProperties: false },
      structured: true,
    });
    const config = parseHarnessConfig({
      harness: {
        kind: "agy",
        model: "gemini-helium-high",
        tools: { bash: true, files: true, web: false },
        operations: [
          structured("build", "commit"),
          structured("review", "verdict"),
          { name: "chat", inputSchema: {}, outputSchema: {}, structured: false },
        ],
      },
    });
    const workspace = join(dir, "workspace");
    mkdirSync(workspace, { recursive: true });
    const agent = createHarnessAgent({ config, workspace, binary, env: { ...process.env, DAIMYO_MODEL_BASE_URL: undefined } });
    try {
      const results: unknown[] = [];
      for (const [index, operation] of ["build", "build", "review", "chat"].entries()) {
        const turn = await runTurn(agent, "go", { operation, session: { id: "s-switch", turn: index + 1, resumed: false } });
        expect(turn.state).toBe("completed");
        results.push(turn.terminal?.["result"]);
      }
      expect(results.slice(0, 3)).toEqual([{ commit: "x" }, { commit: "x" }, { verdict: "x" }]);
      expect((results[3] as Record<string, unknown>)["text"]).toBe("free text");
      const spawns = readFileSync(spawnsPath, "utf8").trim().split("\n").map((l) => JSON.parse(l) as { schema: string | null; resume: string | null });
      // One process per schema: the second build reused the first's, and each switch kept the conversation.
      expect(spawns.map((s) => s.schema === null ? null : JSON.parse(s.schema).required[0])).toEqual(["commit", "verdict", null]);
      expect(spawns.map((s) => s.resume)).toEqual([null, "c-switch", "c-switch"]);
    } finally {
      await agent.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  /** An agy whose first `stalls` processes go silent after a tool result, leaving a child on their stdout. */
  function stallingAgent(dir: string, stalls: number, streamIdle: { idleMs: number; toolMs: number }) {
    const log = join(dir, "log.jsonl");
    const binary = fakeAgyBinary(dir, `
      import { appendFileSync, readFileSync } from "node:fs";
      import { spawn } from "node:child_process";
      import { createInterface } from "node:readline";
      const step = (step_update) => console.log(JSON.stringify({ event: "step_update", step_update: { conversation_id: "conv-stall", ...step_update } }));
      const tool = (step_index, state, tool_info) => step({ step_index, state, step_type: "tool", tool_name: "run_command", tool_info });
      for await (const line of createInterface({ input: process.stdin })) {
        const content = JSON.parse(line).message.content;
        appendFileSync(${JSON.stringify(log)}, JSON.stringify({ argv: process.argv.slice(2), content }) + "\\n");
        const run = readFileSync(${JSON.stringify(log)}, "utf8").trim().split("\\n").length;
        tool(1, "ACTIVE", { args: { command: "build" } });
        if (content === "quiet tool") await Bun.sleep(4_000);
        tool(1, "DONE", { output: "x".repeat(2_000_000) });
        if (run <= ${stalls}) {
          spawn("sleep", ["60"], { stdio: ["ignore", "inherit", "inherit"] });
          continue;
        }
        console.log(JSON.stringify({ event: "result", result: { conversation_id: "conv-stall", status: "SUCCESS", response: "done" } }));
      }
    `);
    const workspace = join(dir, "workspace");
    mkdirSync(workspace, { recursive: true });
    const agent = createHarnessAgent({
      config: parseHarnessConfig({
        harness: {
          kind: "agy",
          model: "gemini-helium-high",
          tools: { bash: true, files: true, web: false },
          operations: [{ name: "chat", inputSchema: {}, outputSchema: {}, structured: false }],
        },
      }),
      workspace,
      binary,
      streamIdle,
      env: { ...process.env, DAIMYO_MODEL_BASE_URL: undefined },
    });
    const runs = () => readFileSync(log, "utf8").trim().split("\n").map((l) => JSON.parse(l) as { argv: string[]; content: string });
    return { agent, runs };
  }

  test.concurrent("a silent stream restarts agy in the same conversation and the turn completes", async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-agy-stall-"));
    const { agent, runs } = stallingAgent(dir, 1, { idleMs: 3_000, toolMs: 30_000 });
    try {
      const res = await runTurn(agent, "build it", { session: { id: "s-stall", turn: 1, resumed: false } });
      expect(res.state).toBe("completed");
      expect((res.terminal?.["result"] as Record<string, unknown>)?.["text"]).toBe("done");
      const [first, second, ...rest] = runs();
      expect(rest).toEqual([]);
      expect(first!.argv).not.toContain("--conversation");
      expect(second!.argv[second!.argv.indexOf("--conversation") + 1]).toBe("conv-stall");
      expect(second!.content).toContain("Check the current state before repeating anything");
      expect(second!.content).not.toContain("build it");
    } finally {
      await agent.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  }, 40_000);

  test.concurrent("a second stall fails the turn and the session still serves the next one", async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-agy-stall-"));
    const { agent, runs } = stallingAgent(dir, 2, { idleMs: 3_000, toolMs: 30_000 });
    try {
      const res = await runTurn(agent, "build it", { session: { id: "s-stall", turn: 1, resumed: false } });
      expect(res.state).toBe("failed");
      expect(JSON.stringify(res.terminal)).toContain("the output stream stalled");
      expect(runs()).toHaveLength(2);
      const next = await runTurn(agent, "again", { session: { id: "s-stall", turn: 2, resumed: false } });
      expect(next.state).toBe("completed");
    } finally {
      await agent.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  }, 40_000);

  test.concurrent("a tool call that is quiet for longer than idleMs is not a stall", async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-agy-stall-"));
    const { agent, runs } = stallingAgent(dir, 0, { idleMs: 3_000, toolMs: 30_000 });
    try {
      const res = await runTurn(agent, "quiet tool", { session: { id: "s-quiet", turn: 1, resumed: false } });
      expect(res.state).toBe("completed");
      expect(runs()).toHaveLength(1);
    } finally {
      await agent.shutdown();
      rmSync(dir, { recursive: true, force: true });
    }
  }, 40_000);
});

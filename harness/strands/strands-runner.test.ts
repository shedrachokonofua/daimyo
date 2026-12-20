import { Continuation } from "./continuation.ts";
/**
 * End-to-end tests for the in-process AWS Strands harness runner against a
 * fake OpenAI Chat Completions endpoint and fake Streamable HTTP MCP servers.
 */

import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ImageBlock, Message, TextBlock, ToolResultBlock } from "@strands-agents/sdk";

import type { Agent } from "../../sdk/typescript/daimyo-agent-sdk/src/agent.ts";
import { ENGINE_GENERATION, JOB_GENERATION } from "../../sdk/typescript/daimyo-agent-sdk/src/background-jobs.ts";
import { parseHarnessConfig } from "../../sdk/typescript/daimyo-agent-sdk/src/harness/config.ts";
import { resultOf, statusDataOf, statusOf, type Frame } from "../../sdk/typescript/daimyo-agent-sdk/tests/frames.ts";
import { startFakeOpenAI, type FakeOpenAI, type Script } from "../../sdk/typescript/daimyo-agent-sdk/tests/fake-openai.ts";
import { startFakeMcp } from "../../sdk/typescript/daimyo-agent-sdk/tests/fake-mcp.ts";
import { runTask, TASK, type TaskOutcome } from "../../sdk/typescript/daimyo-agent-sdk/tests/harness-run.ts";
import { createStrandsAgent, evictImagesInChunks, isTransientStreamError } from "./strands-runner.ts";

let fake: FakeOpenAI | undefined;
let workspace: string | undefined;
const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  for (const fn of cleanups.splice(0)) await fn();
  fake?.stop();
  fake = undefined;
  if (workspace !== undefined) {
    rmSync(workspace, { recursive: true, force: true });
    workspace = undefined;
  }
});

async function runSessionTask(
  agent: Agent,
  operation: string,
  input: unknown,
  taskOverrides: Record<string, unknown>,
): Promise<TaskOutcome> {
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
            parts: [
              {
                kind: "data",
                data: {
                  operation,
                  input,
                  task: {
                    ...TASK,
                    deadline: new Date(Date.now() + 120_000).toISOString(),
                    ...taskOverrides,
                  },
                },
              },
            ],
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
  const events = updates
    .slice(0, -1)
    .filter((frame) => typeof statusOf(frame)["message"] === "object" && statusOf(frame)["message"] !== null)
    .map((frame) => statusDataOf(frame) as Record<string, unknown>);
  return { state: statusOf(final)["state"], events, terminal: statusDataOf(final) };
}

function makeAgent(
  script: Script,
  opts: {
    systemPrompt?: string;
    systemPromptMode?: "append" | "replace";
    timezone?: string;
    maxTurns?: number;
    tools?: Record<string, unknown>;
    skills?: Record<string, Record<string, string>>;
    requiredMcpServers?: string[];
    mcpServers?: Array<{ name: string; url: string }>;
    permission?: { url: string; waitMs?: number };
    structuredSchema?: Record<string, unknown>;
    workspace?: string;
    stateDir?: string;
    modelBaseUrl?: string;
    env?: Record<string, string | undefined>;
    backgroundJobs?: { enabled: boolean; budgetUsd?: number };
    mcpDirectServerMax?: number;
    mcpDirectTotalMax?: number;
  } = {},
) {
  let modelUrl = opts.modelBaseUrl;
  if (modelUrl === undefined) {
    fake = startFakeOpenAI(script);
    modelUrl = fake.url;
  }
  const ws = opts.workspace ?? mkdtempSync(join(tmpdir(), "daimyo-strands-"));
  if (opts.workspace === undefined) workspace = ws;
  const agent = createStrandsAgent({
    config: parseHarnessConfig({
      harness: {
        kind: "strands",
        model: "moira/strong",
        requiredMcpServers: opts.requiredMcpServers,
        systemPrompt: opts.systemPrompt ?? "You are Orion.",
        ...(opts.systemPromptMode ? { systemPromptMode: opts.systemPromptMode } : {}),
        ...(opts.timezone ? { timezone: opts.timezone } : {}),
        ...(opts.skills ? { skills: opts.skills } : {}),
        ...(opts.backgroundJobs ? { backgroundJobs: opts.backgroundJobs } : {}),
        tools: opts.tools ?? { bash: true, files: true, web: false },
        maxTurns: opts.maxTurns ?? 10,
        operations: [
          {
            name: "ask",
            inputSchema: { type: "object" },
            outputSchema: opts.structuredSchema ?? { type: "object" },
            structured: opts.structuredSchema !== undefined,
          },
        ],
      },
    }),
    workspace: ws,
    stateDir: opts.stateDir,
    modelBaseUrl: modelUrl,
    mcpServers: opts.mcpServers ?? [],
    permission: opts.permission,
    env: { PATH: process.env["PATH"], HOME: ws, ...(opts.env ?? {}) },
    mcpDirectServerMax: opts.mcpDirectServerMax,
    mcpDirectTotalMax: opts.mcpDirectTotalMax,
  });
  cleanups.push(() => agent.shutdown());
  return agent;
}

describe("daimyo strands harness", () => {
  test("systemPromptMode replace puts the prompt at position 0 with no harness contract ahead of it", async () => {
    const prompt = 'You are Orion. Braces stay literal: {"a":{"b":1}}.';
    const agent = makeAgent(() => ({ kind: "text", text: "Hello." }), {
      systemPrompt: prompt,
      systemPromptMode: "replace",
      timezone: "America/Toronto",
      skills: { "orion-visuals": { "SKILL.md": "---\nname: orion-visuals\ndescription: Rich blocks\n---\nUse orion-stat." } },
    });
    const outcome = await runTask(agent, "ask", { prompt: "Hi" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { text: "Hello." } });
    expect(outcome.events.some((e) => e["type"] === "text_delta")).toBe(true);
    const messages = (fake!.calls()[0]?.body["messages"] ?? []) as Array<{ role?: string; content?: string }>;
    const sys = messages.find((m) => m.role === "system")?.content ?? "";
    expect(sys.startsWith(prompt)).toBe(true);
    expect(sys).not.toContain("You are an agent. Keep working until");
    expect(sys).toContain("orion-visuals");
  }, 30_000);

  test("programmatic_tool_caller executes Python CodeMode and calls an MCP tool with structured JSON", async () => {
    const mcp = startFakeMcp();
    cleanups.push(() => mcp.stop());
    const agent = makeAgent(
      ({ n }) =>
        n === 1
          ? {
              kind: "tool",
              name: "programmatic_tool_caller",
              args: { code: 'res = await ping(message="hello")\nprint("GOT:", res)' },
            }
          : { kind: "text", text: "CodeMode succeeded." },
      { mcpServers: [{ name: "demo", url: mcp.url }] },
    );
    const outcome = await runTask(agent, "ask", { prompt: "Ping via code" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { text: "CodeMode succeeded." } });
    expect(mcp.calls().map((c) => c.name)).toEqual(["ping"]);
    const secondCall = JSON.stringify(fake!.calls()[1]?.body["messages"]);
    expect(secondCall).toContain("GOT:");
    expect(secondCall).toContain("pong:hello");
  }, 30_000);

  test("required server failures stop the turn before the model and a later turn retries", async () => {
    const mcp = startFakeMcp();
    let online = false;
    const proxy = Bun.serve({ port: 0, fetch: (req) => online ? fetch(mcp.url, req) : new Response(null, { status: 503 }) });
    cleanups.push(() => { proxy.stop(true); mcp.stop(); });
    const agent = makeAgent(() => ({ kind: "text", text: "Done." }), {
      requiredMcpServers: ["home"],
      mcpServers: [{ name: "home", url: `http://127.0.0.1:${proxy.port}/mcp` }],
    });
    const first = await runTask(agent, "ask", { prompt: "Start" });
    expect(first.state).toBe("failed");
    expect(first.terminal).toMatchObject({ message: "Required MCP server unavailable: home" });
    expect(fake!.calls()).toHaveLength(0);
    online = true;
    expect((await runTask(agent, "ask", { prompt: "Retry" })).state).toBe("completed");
    expect(mcp.calls()).toHaveLength(0);
  }, 30_000);

  test("accepted ask_user ends the turn blocked with awaiting_input", async () => {
    const mcp = startFakeMcp({ ask: true });
    cleanups.push(() => mcp.stop());
    const agent = makeAgent(
      ({ n }) =>
        n === 1
          ? {
              kind: "tool",
              name: "ask_user",
              args: { question: "Which city?", choices: ["Toronto", "Tokyo"] },
            }
          : { kind: "text", text: "Should not reach second turn" },
      { mcpServers: [{ name: "daimyo", url: mcp.url }] },
    );
    const outcome = await runTask(agent, "ask", { prompt: "Book flight" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({
      blocked: { reason: "awaiting_input", details: { question: "Which city?", choices: ["Toronto", "Tokyo"] } },
    });
    expect(mcp.calls().map((c) => c.name)).toEqual(["ask_user"]);
  }, 30_000);

  test("DAIMYO_PERMISSION_URL deny blocks built-in shell calls", async () => {
    const permServer = Bun.serve({
      port: 0,
      async fetch(req) {
        const url = new URL(req.url);
        if (url.pathname === "/readyz") return new Response("ok");
        if (url.pathname === "/permission") {
          const body = (await req.json()) as { tool: string };
          return Response.json({ decision: "deny", reason: `denied ${body.tool}` });
        }
        return new Response("not found", { status: 404 });
      },
    });
    cleanups.push(() => permServer.stop(true));
    const agent = makeAgent(
      ({ n }) =>
        n === 1
          ? { kind: "tool", name: "shell", args: { command: "echo should-not-run" } }
          : { kind: "text", text: "Shell was denied." },
      {
        tools: { bash: { policy: "ask" }, files: true, web: false },
        permission: { url: `http://127.0.0.1:${permServer.port}` },
      },
    );
    const outcome = await runTask(agent, "ask", { prompt: "Run echo" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { text: "Shell was denied." } });
    const messages = (fake!.calls()[1]?.body["messages"] ?? []) as Array<{ role?: string; content?: string }>;
    const toolResult = messages.find((m) => m.role === "tool")?.content ?? "";
    expect(toolResult).toContain("denied bash");
    expect(toolResult).not.toContain("should-not-run");
  }, 30_000);

  test("budget refusal from upstream fails immediately with reason budget", async () => {
    const agent = makeAgent(() => ({
      kind: "error",
      status: 429,
      message: "Budget has been exceeded! Current cost: 200.01, Max budget: 200.0",
    }));
    const outcome = await runTask(agent, "ask", { prompt: "Hi" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({
      message: "strands: model budget exceeded: Budget has been exceeded! Current cost: 200.01, Max budget: 200.0",
      reason: "budget",
    });
  }, 30_000);

  test("maxTurns stops a looping agent", async () => {
    const agent = makeAgent(
      ({ n }) => ({ kind: "tool", name: "shell", args: { command: `echo step-${n}` } }),
      { maxTurns: 2 },
    );
    const outcome = await runTask(agent, "ask", { prompt: "Loop forever" });
    expect(outcome.state).toBe("failed");
    expect(outcome.terminal).toEqual({ message: "strands: error_max_turns (maxTurns 2)" });
  }, 30_000);

  test("structured operations validate and run one repair turn on mismatch", async () => {
    const schema = {
      type: "object",
      required: ["verdict", "findings"],
      additionalProperties: false,
      properties: { verdict: { enum: ["pass", "changes"] }, findings: { type: "array" } },
    };
    const agent = makeAgent(
      ({ n }) => ({
        kind: "text",
        text: n === 1 ? '{"verdict":"pass","wrong":[]}' : '{"verdict":"pass","findings":[]}',
      }),
      { structuredSchema: schema },
    );
    const outcome = await runTask(agent, "ask", { prompt: "Review" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { verdict: "pass", findings: [] } });
    expect(fake!.calls()).toHaveLength(2);
  }, 30_000);

  test("evictImagesInChunks drops oldest images in fixed chunks of floor(budget/2)", () => {
    const makeImgMsg = (i: number) =>
      new Message({
        role: "user",
        content: [
          new ToolResultBlock({
            toolUseId: `t${i}`,
            status: "success",
            content: [new ImageBlock({ format: "png", source: { bytes: new Uint8Array([i]) } })],
          }),
        ],
      });
    const msgs = Array.from({ length: 12 }, (_, i) => makeImgMsg(i));
    const countImages = (ms: Message[]) =>
      ms.reduce(
        (acc, m) =>
          acc +
          m.content.reduce(
            (a, b) => a + (b.type === "toolResultBlock" ? b.content.filter((c) => c.type === "imageBlock").length : 0),
            0,
          ),
        0,
      );
    // Budget 10, overflow 2 -> chunk 5 -> drops 5 oldest images, keeping 7 (stable prefix for next 3 screenshots).
    const evicted = evictImagesInChunks(msgs, 10);
    expect(countImages(evicted)).toBe(7);
    expect(countImages(msgs)).toBe(12); // original messages array untouched
    const firstInner = (evicted[0]!.content[0] as ToolResultBlock).content[0]!;
    expect(firstInner.type).toBe("textBlock");
  });

  test("readOnlyHint:false MCP tools serialize in FIFO order while readOnlyHint:true tools overlap", async () => {
    const timeline: string[] = [];
    let activeReads = 0;
    let maxConcurrentReads = 0;
    const mcpServer = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(req) {
        if (req.method !== "POST") return new Response(null, { status: 405 });
        const msg = (await req.json()) as { id?: unknown; method: string; params?: Record<string, unknown> };
        if (msg.method === "initialize") {
          return Response.json({
            jsonrpc: "2.0",
            id: msg.id,
            result: {
              protocolVersion: "2025-03-26",
              capabilities: { tools: {} },
              serverInfo: { name: "locks", version: "1.0" },
            },
          });
        }
        if (msg.method === "notifications/initialized") return new Response(null, { status: 202 });
        if (msg.method === "tools/list") {
          return Response.json({
            jsonrpc: "2.0",
            id: msg.id,
            result: {
              tools: [
                {
                  name: "write_step",
                  description: "Mutating tool",
                  inputSchema: { type: "object", properties: { step: { type: "string" } }, required: ["step"] },
                  annotations: { readOnlyHint: false },
                },
                {
                  name: "read_step",
                  description: "Read-only tool",
                  inputSchema: { type: "object", properties: { step: { type: "string" } }, required: ["step"] },
                  annotations: { readOnlyHint: true },
                },
              ],
            },
          });
        }
        if (msg.method === "tools/call") {
          const name = String(msg.params?.["name"]);
          const step = String((msg.params?.["arguments"] as Record<string, unknown>)?.["step"]);
          if (name === "write_step") {
            timeline.push(`start:${step}`);
            await new Promise((r) => setTimeout(r, 60));
            timeline.push(`end:${step}`);
          } else {
            activeReads += 1;
            maxConcurrentReads = Math.max(maxConcurrentReads, activeReads);
            await new Promise((r) => setTimeout(r, 60));
            activeReads -= 1;
          }
          return Response.json({
            jsonrpc: "2.0",
            id: msg.id,
            result: { content: [{ type: "text", text: `ok:${step}` }] },
          });
        }
        return Response.json({ jsonrpc: "2.0", id: msg.id, error: { code: -32601, message: "unknown" } });
      },
    });
    cleanups.push(() => mcpServer.stop(true));

    // Custom SSE server emitting two parallel tool_calls on turns 1 and 2.
    let callNum = 0;
    const parallelOpenAI = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(req) {
        await req.json().catch(() => ({}));
        callNum += 1;
        const sse = (data: Record<string, unknown>) => `data: ${JSON.stringify(data)}\n\n`;
        const chunk = (delta: Record<string, unknown>, finish: string | null) =>
          sse({ id: `c_${callNum}`, object: "chat.completion.chunk", created: 0, model: "moira/strong", choices: [{ index: 0, delta, finish_reason: finish }] });
        let out = chunk({ role: "assistant", content: "" }, null);
        if (callNum === 1) {
          out +=
            chunk({ tool_calls: [{ index: 0, id: "w1", type: "function", function: { name: "write_step", arguments: '{"step":"first"}' } }] }, null) +
            chunk({ tool_calls: [{ index: 1, id: "w2", type: "function", function: { name: "write_step", arguments: '{"step":"second"}' } }] }, null) +
            chunk({}, "tool_calls");
        } else if (callNum === 2) {
          out +=
            chunk({ tool_calls: [{ index: 0, id: "r1", type: "function", function: { name: "read_step", arguments: '{"step":"a"}' } }] }, null) +
            chunk({ tool_calls: [{ index: 1, id: "r2", type: "function", function: { name: "read_step", arguments: '{"step":"b"}' } }] }, null) +
            chunk({}, "tool_calls");
        } else {
          out += chunk({ content: "Done." }, null) + chunk({}, "stop");
        }
        return new Response(`${out}data: [DONE]\n\n`, { headers: { "content-type": "text/event-stream" } });
      },
    });
    cleanups.push(() => parallelOpenAI.stop(true));

    const agent = makeAgent(() => ({ kind: "text", text: "unused" }), {
      modelBaseUrl: `http://127.0.0.1:${parallelOpenAI.port}/v1`,
      mcpServers: [{ name: "locks", url: `http://127.0.0.1:${mcpServer.port}/mcp` }],
    });
    const outcome = await runTask(agent, "ask", { prompt: "Run writes then reads" });
    expect(outcome.state).toBe("completed");
    expect(timeline).toEqual(["start:first", "end:first", "start:second", "end:second"]);
    expect(maxConcurrentReads).toBe(2);
  }, 30_000);

  test("hot sessions persist turns in memory and disk, and cold migration replays ctx.session.history", async () => {
    const sharedWorkspace = mkdtempSync(join(tmpdir(), "daimyo-strands-sess-"));
    cleanups.push(() => rmSync(sharedWorkspace, { recursive: true, force: true }));
    const openAi = startFakeOpenAI(({ n }) => ({ kind: "text", text: `reply-${n}` }));
    cleanups.push(() => openAi.stop());

    const agent1 = makeAgent(() => ({ kind: "text", text: "unused" }), {
      workspace: sharedWorkspace,
      modelBaseUrl: openAi.url,
    });
    const t1 = await runSessionTask(agent1, "ask", { prompt: "Remember alpha" }, {
      session: { id: "thread-42", turn: 1, resumed: false, history: [] },
    });
    expect(t1.state).toBe("completed");
    const t2 = await runSessionTask(agent1, "ask", { prompt: "What was the word?" }, {
      session: { id: "thread-42", turn: 2, resumed: false, history: [] },
    });
    expect(t2.state).toBe("completed");
    const secondCallStr = JSON.stringify(openAi.calls()[1]?.body["messages"]);
    expect(secondCallStr).toContain("Remember alpha");
    expect(secondCallStr).toContain("reply-1");
    await agent1.shutdown();

    // Cold resume on the SAME workspace loads Strands' disk session snapshot without duplicating history.
    const agent2 = makeAgent(() => ({ kind: "text", text: "unused" }), {
      workspace: sharedWorkspace,
      modelBaseUrl: openAi.url,
    });
    const t3 = await runSessionTask(agent2, "ask", { prompt: "Third turn" }, {
      session: {
        id: "thread-42",
        turn: 3,
        resumed: true,
        history: [{ turn: 1, role: "user", input: { prompt: "SHOULD_NOT_DUPLICATE" } }],
      },
    });
    expect(t3.state).toBe("completed");
    const thirdCallStr = JSON.stringify(openAi.calls()[2]?.body["messages"]);
    expect(thirdCallStr).toContain("Remember alpha");
    expect(thirdCallStr).not.toContain("SHOULD_NOT_DUPLICATE");

    // Cold migration on a FRESH workspace (no Strands session dir yet) replays ctx.session.history.
    const freshWorkspace = mkdtempSync(join(tmpdir(), "daimyo-strands-mig-"));
    cleanups.push(() => rmSync(freshWorkspace, { recursive: true, force: true }));
    const agent3 = makeAgent(() => ({ kind: "text", text: "unused" }), {
      workspace: freshWorkspace,
      modelBaseUrl: openAi.url,
    });
    const migrated = await runSessionTask(agent3, "ask", { prompt: "Continue migrated" }, {
      session: {
        id: "legacy-omp-thread",
        turn: 2,
        resumed: true,
        history: [
          { turn: 1, role: "user", input: { prompt: "Legacy turn one" } },
          { turn: 1, role: "agent", result: { text: "Legacy reply one" } },
        ],
      },
    });
    expect(migrated.state).toBe("completed");
    const fourthCallStr = JSON.stringify(openAi.calls()[3]?.body["messages"]);
    expect(fourthCallStr).toContain("Legacy turn one");
    expect(fourthCallStr).toContain("Legacy reply one");
  }, 30_000);

  test("daimyo/jobs handshake advertises supported native kinds and turns inject completionNotice", async () => {
    const gen = "01JTESTGENERATION000000001";
    const agent = makeAgent(() => ({ kind: "text", text: "Noted." }), {
      backgroundJobs: { enabled: true, budgetUsd: 5 },
      env: { [JOB_GENERATION]: gen },
    });

    const listRes = await agent.fetch(
      new Request("http://agent/", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "daimyo/jobs",
          params: { action: "list", generation: gen },
        }),
      }),
    );
    const listBody = (await listRes.json()) as { result?: unknown };
    expect(listBody.result).toEqual({
      backgroundJobs: { supported: true, kinds: ["subagent", "command"] },
      jobs: [],
    });

    const staleRes = await agent.fetch(
      new Request("http://agent/", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 2,
          method: "daimyo/jobs",
          params: { action: "list", generation: "wrong-gen" },
        }),
      }),
    );
    const staleBody = (await staleRes.json()) as { error?: { message?: string } };
    expect(staleBody.error?.message).toContain("generation is not live");

    const turnOutcome = await runSessionTask(agent, "ask", { prompt: "What came back?" }, {
      id: "01J9Z8TASK000000000000001",
      session: {
        id: "sess-bg",
        turn: 2,
        resumed: false,
        history: [],
        backgroundJobs: {
          generation: gen,
          deliveries: [
            {
              id: "deliv-1",
              job: {
                id: "job-sess-bg-engine-trip1",
                session: "sess-bg",
                generation: ENGINE_GENERATION,
                nativeId: "trip1",
                revision: 2,
                kind: "agent_call",
                originTask: "01J9Z8TASK000000000000000",
                originTurn: 1,
                parentToolCallId: "tc-1",
                label: "trip-planner.ask",
                state: "succeeded",
                createdAt: "2026-11-28T00:00:00Z",
                summary: "Tokyo itinerary ready",
              },
            },
          ],
        },
      },
    });
    expect(turnOutcome.state).toBe("completed");
    const firstTurnMsg = JSON.stringify(fake!.calls()[0]?.body["messages"]);
    expect(firstTurnMsg).toContain("trip-planner.ask");
    expect(firstTurnMsg).toContain("Tokyo itinerary ready");
  }, 30_000);

  test("swarm_message, swarm_item, and session_alarm deliveries are injected even without backgroundJobs opt-in", async () => {
    const gen = "01JSTRANDSSWARM0000000001";
    const agent = makeAgent(() => ({ kind: "text", text: "Acknowledged." }), {
      env: { [JOB_GENERATION]: gen },
    });
    const swarmXml = '<swarm_message swarm="sw-1" from="owner" seq="1" hop="0" untrusted="true">\nInvestigate issue\n</swarm_message>';
    const itemXml = '<swarm_item swarm="sw-1" item_id="item-1" reason="assigned" from="owner" hop="0" untrusted="true">\ntitle: Fix bug\nDetails\n</swarm_item>';
    const alarmXml = '<session_alarm id="al-1" due_at="2026-12-08T12:00:00Z">\nPing\n</session_alarm>';
    const turnOutcome = await runSessionTask(agent, "ask", {}, {
      id: "01J9Z8TASK000000000000099",
      trigger: { kind: "job", by: "engine" },
      session: {
        id: "sess-swarm",
        turn: 1,
        resumed: false,
        history: [],
        backgroundJobs: {
          generation: gen,
          deliveries: [
            {
              id: "del-msg-1",
              job: {
                id: "job-sess-swarm-engine-msg1",
                session: "sess-swarm",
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
                result: { swarmId: "sw-1", xml: swarmXml },
              },
            },
            {
              id: "del-item-1",
              job: {
                id: "job-sess-swarm-engine-item1",
                session: "sess-swarm",
                generation: ENGINE_GENERATION,
                nativeId: "item1",
                revision: 1,
                kind: "swarm_item",
                originTask: "swarm",
                originTurn: 0,
                parentToolCallId: "item1",
                label: "swarm item assigned: Fix bug",
                state: "succeeded",
                createdAt: "2026-12-08T00:00:00Z",
                summary: itemXml,
                result: { swarmId: "sw-1", xml: itemXml },
              },
            },
            {
              id: "del-alarm-1",
              job: {
                id: "job-sess-swarm-engine-al1",
                session: "sess-swarm",
                generation: ENGINE_GENERATION,
                nativeId: "al1",
                revision: 1,
                kind: "session_alarm",
                originTask: "alarm",
                originTurn: 0,
                parentToolCallId: "al1",
                label: "session alarm",
                state: "succeeded",
                createdAt: "2026-12-08T00:00:00Z",
                summary: alarmXml,
                result: { alarmId: "al-1", xml: alarmXml },
              },
            },
          ],
        },
      },
    });
    expect(turnOutcome.state).toBe("completed");
    const firstTurnMsg = JSON.stringify(fake!.calls()[0]?.body["messages"]);
    expect(firstTurnMsg).toContain("Investigate issue");
    expect(firstTurnMsg).toContain("Fix bug");
    expect(firstTurnMsg).toContain("Ping");
  }, 30_000);

  test("dotted and overlong MCP tool names are sanitized for ToolRegistry while dispatching exact server names", async () => {
    const calledNames: string[] = [];
    const longName = "vendor." + "very_long_segment_".repeat(5) + "query";
    const dottedMcp = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(req) {
        if (req.method !== "POST") return new Response(null, { status: 405 });
        const msg = (await req.json()) as { id?: unknown; method: string; params?: Record<string, unknown> };
        if (msg.method === "initialize") {
          return Response.json({
            jsonrpc: "2.0",
            id: msg.id,
            result: {
              protocolVersion: "2025-03-26",
              capabilities: { tools: {} },
              serverInfo: { name: "mnemo", version: "1.0" },
            },
          });
        }
        if (msg.method === "notifications/initialized") return new Response(null, { status: 202 });
        if (msg.method === "tools/list") {
          return Response.json({
            jsonrpc: "2.0",
            id: msg.id,
            result: {
              tools: [
                {
                  name: "mnemo.search_messages",
                  description: "Search email and Matrix archive",
                  inputSchema: { type: "object", properties: { query: { type: "string" } }, required: ["query"] },
                },
                {
                  name: longName,
                  description: "Overlong dotted tool",
                  inputSchema: { type: "object", properties: {} },
                },
              ],
            },
          });
        }
        if (msg.method === "tools/call") {
          const name = String(msg.params?.["name"]);
          calledNames.push(name);
          return Response.json({
            jsonrpc: "2.0",
            id: msg.id,
            result: { content: [{ type: "text", text: `found via ${name}` }] },
          });
        }
        return Response.json({ jsonrpc: "2.0", id: msg.id, error: { code: -32601, message: "unknown" } });
      },
    });
    cleanups.push(() => dottedMcp.stop(true));

    const agent = makeAgent(
      ({ n }) =>
        n === 1
          ? { kind: "tool", name: "mnemo_search_messages", args: { query: "vyvanse" } }
          : { kind: "text", text: "Searched archive." },
      { mcpServers: [{ name: "mnemo", url: `http://127.0.0.1:${dottedMcp.port}/mcp` }] },
    );
    const outcome = await runTask(agent, "ask", { prompt: "Check archive" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { text: "Searched archive." } });
    // Dispatched exact original dotted name to upstream MCP server.
    expect(calledNames).toEqual(["mnemo.search_messages"]);
    const toolResult = JSON.stringify(fake!.calls()[1]?.body["messages"]);
    expect(toolResult).toContain("found via mnemo.search_messages");
  }, 30_000);

  test("large paginated MCP servers route via mcp_search and mcp_call while small servers stay direct", async () => {
    const smallMcp = startFakeMcp();
    cleanups.push(() => smallMcp.stop());

    const writeOrder: string[] = [];
    const called: Array<{ name: string; args: unknown }> = [];
    const paginatedMeridian = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(req) {
        if (req.method !== "POST") return new Response(null, { status: 405 });
        const msg = (await req.json()) as { id?: unknown; method: string; params?: Record<string, unknown> };
        if (msg.method === "initialize") {
          return Response.json({
            jsonrpc: "2.0",
            id: msg.id,
            result: {
              protocolVersion: "2025-03-26",
              capabilities: { tools: {} },
              serverInfo: { name: "meridian", version: "1.0" },
            },
          });
        }
        if (msg.method === "notifications/initialized") return new Response(null, { status: 202 });
        if (msg.method === "tools/list") {
          const cursor = msg.params?.["cursor"];
          if (!cursor) {
            return Response.json({
              jsonrpc: "2.0",
              id: msg.id,
              result: {
                tools: [
                  {
                    name: "instacart_place_order",
                    description: "Place grocery order",
                    inputSchema: { type: "object", properties: { confirm: { type: "boolean" } } },
                    annotations: { readOnlyHint: false },
                  },
                  {
                    name: "instacart_clear_cart",
                    description: "Clear cart",
                    inputSchema: { type: "object", properties: {} },
                    annotations: { readOnlyHint: false },
                  },
                ],
                nextCursor: "page2",
              },
            });
          }
          return Response.json({
            jsonrpc: "2.0",
            id: msg.id,
            result: {
              tools: [
                {
                  name: "instacart_get_cart",
                  description: "Inspect the live Instacart shopping cart",
                  inputSchema: { type: "object", properties: { store: { type: "string" } } },
                  annotations: { readOnlyHint: true },
                },
                {
                  name: "instacart_add_to_cart",
                  description: "Add an item to the Instacart shopping cart",
                  inputSchema: {
                    type: "object",
                    properties: { item: { type: "string" } },
                    required: ["item"],
                  },
                  annotations: { readOnlyHint: false },
                },
              ],
            },
          });
        }
        if (msg.method === "tools/call") {
          const name = String(msg.params?.["name"]);
          const args = msg.params?.["arguments"];
          called.push({ name, args });
          if (name === "instacart_add_to_cart") {
            const item = String((args as Record<string, unknown>)?.["item"]);
            writeOrder.push(`start:${item}`);
            await Bun.sleep(item === "first" ? 80 : 10);
            writeOrder.push(`end:${item}`);
            return Response.json({
              jsonrpc: "2.0",
              id: msg.id,
              result: { content: [{ type: "text", text: `added ${item}` }] },
            });
          }
          return Response.json({
            jsonrpc: "2.0",
            id: msg.id,
            result: { content: [{ type: "text", text: `cart for ${JSON.stringify(args)}` }] },
          });
        }
        return Response.json({ jsonrpc: "2.0", id: msg.id, error: { code: -32601, message: "unknown" } });
      },
    });
    cleanups.push(() => paginatedMeridian.stop(true));

    const recordedBodies: Array<Record<string, unknown>> = [];
    let callNum = 0;
    const customOpenAI = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(req) {
        const body = (await req.json().catch(() => ({}))) as Record<string, unknown>;
        recordedBodies.push(body);
        callNum += 1;
        const sse = (data: Record<string, unknown>) => `data: ${JSON.stringify(data)}\n\n`;
        const chunk = (delta: Record<string, unknown>, finish: string | null) =>
          sse({ id: `m_${callNum}`, object: "chat.completion.chunk", created: 0, model: "moira/strong", choices: [{ index: 0, delta, finish_reason: finish }] });
        let out = chunk({ role: "assistant", content: "" }, null);
        if (callNum === 1) {
          out +=
            chunk({ tool_calls: [{ index: 0, id: "s1", type: "function", function: { name: "mcp__daimyo__search_tools", arguments: JSON.stringify({ query: "instacart_get_cart instacart_add_to_cart" }) } }] }, null) +
            chunk({}, "tool_calls");
        } else if (callNum === 2) {
          // Verify forgiving source-prefix server name + stringified JSON arguments
          out +=
            chunk({ tool_calls: [{ index: 0, id: "c1", type: "function", function: { name: "mcp__daimyo__call_tool", arguments: JSON.stringify({ server: "instacart", tool: "instacart_get_cart", arguments: '{"store":"healthy-planet"}' }) } }] }, null) +
            chunk({}, "tool_calls");
        } else if (callNum === 3) {
          // Parallel non-read-only calls through mcp__daimyo__call_tool must still serialize FIFO
          out +=
            chunk({ tool_calls: [{ index: 0, id: "w1", type: "function", function: { name: "mcp__daimyo__call_tool", arguments: JSON.stringify({ server: "meridian", tool: "instacart_add_to_cart", arguments: { item: "first" } }) } }] }, null) +
            chunk({ tool_calls: [{ index: 1, id: "w2", type: "function", function: { name: "mcp__daimyo__call_tool", arguments: JSON.stringify({ server: "meridian", tool: "instacart_add_to_cart", arguments: { item: "second" } }) } }] }, null) +
            chunk({}, "tool_calls");
        } else {
          out += chunk({ content: "Cart checked and updated." }, null) + chunk({}, "stop");
        }
        return new Response(`${out}data: [DONE]\n\n`, { headers: { "content-type": "text/event-stream" } });
      },
    });
    cleanups.push(() => customOpenAI.stop(true));

    const agent = makeAgent(() => ({ kind: "text", text: "unused" }), {
      modelBaseUrl: `http://127.0.0.1:${customOpenAI.port}/v1`,
      mcpServers: [
        { name: "demo", url: smallMcp.url },
        { name: "meridian", url: `http://127.0.0.1:${paginatedMeridian.port}/mcp` },
      ],
      // Keep `demo` (3 tools) direct, route `meridian` (4 tools) on-demand.
      mcpDirectServerMax: 3,
      mcpDirectTotalMax: 10,
    });

    const outcome = await runTask(agent, "ask", { prompt: "Check and update Instacart cart" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { text: "Cart checked and updated." } });

    // First model call has `ping` (small server direct) + `mcp__daimyo__search_tools` + `mcp__daimyo__call_tool`,
    // and does NOT bloat `tools` with Meridian's schemas.
    const firstTools = (recordedBodies[0]?.["tools"] ?? []) as Array<{ function?: { name?: string; description?: string } }>;
    const modelTools = firstTools.map((t) => t.function?.name);
    expect(modelTools).toContain("ping");
    expect(modelTools).toContain("mcp__daimyo__search_tools");
    expect(modelTools).toContain("mcp__daimyo__call_tool");
    expect(modelTools).not.toContain("instacart_get_cart");
    expect(modelTools).not.toContain("instacart_place_order");

    // `mcp__daimyo__search_tools` description lists every paginated Meridian tool name.
    const searchSpec = firstTools.find((t) => t.function?.name === "mcp__daimyo__search_tools");
    expect(searchSpec?.function?.description).toContain("instacart_get_cart");
    expect(searchSpec?.function?.description).toContain("instacart_add_to_cart");

    // `mcp_search` returned full parameter schema for page-2 tools.
    const msgsAfterSearch = (recordedBodies[1]?.["messages"] ?? []) as Array<{ role?: string; content?: string }>;
    const searchReply = msgsAfterSearch.find((m) => m.role === "tool")?.content ?? "";
    expect(searchReply).toContain("instacart_get_cart");
    expect(searchReply).toContain('"store"');
    expect(searchReply).toContain('"readOnlyHint": true');

    // `mcp_call` dispatched exact upstream names & serialized readOnlyHint=false writes FIFO.
    expect(called.map((c) => c.name)).toEqual([
      "instacart_get_cart",
      "instacart_add_to_cart",
      "instacart_add_to_cart",
    ]);
    expect(called[0]?.args).toEqual({ store: "healthy-planet" });
    expect(writeOrder).toEqual(["start:first", "end:first", "start:second", "end:second"]);
  }, 30_000);

  test("operation harness overrides and task.model cascade to model calls and maxTurns", async () => {
    fake = startFakeOpenAI(({ n }) =>
      n <= 3
        ? { kind: "tool", name: "shell", args: { command: "echo loop" } }
        : { kind: "text", text: "done" },
    );
    const ws = mkdtempSync(join(tmpdir(), "daimyo-strands-override-"));
    workspace = ws;
    const agent = createStrandsAgent({
      config: parseHarnessConfig({
        harness: {
          kind: "strands",
          model: "moira/strong",
          maxTurns: 10,
          tools: { bash: true, files: false, web: false },
          operations: [
            {
              name: "deep",
              inputSchema: { type: "object" },
              outputSchema: { type: "object" },
              structured: false,
              harness: { model: "moira/frontier", maxTurns: 1 },
            },
          ],
        },
      }),
      workspace: ws,
      modelBaseUrl: fake.url,
      mcpServers: [],
      env: { PATH: process.env["PATH"], HOME: ws },
    });
    cleanups.push(() => agent.shutdown());

    // Operation override sets model to moira/frontier and caps maxTurns at 1.
    const opOutcome = await runTask(agent, "deep", { prompt: "loop" });
    expect(opOutcome.state).toBe("failed");
    expect(JSON.stringify(opOutcome.terminal)).toContain("maxTurns 1");
    expect(fake.calls()[0]?.body["model"]).toBe("moira/frontier");

    // Per-task model overrides operation model.
    const callsBefore = fake.calls().length;
    const taskOutcome = await runSessionTask(agent, "deep", { prompt: "loop again" }, { model: "moira/balanced" });
    expect(taskOutcome.state).toBe("failed");
    expect(fake.calls()[callsBefore]?.body["model"]).toBe("moira/balanced");
  }, 30_000);

  test("mid-stream LiteLLM socket timeout retries cleanly via DefaultModelRetryStrategy", async () => {
    expect(
      isTransientStreamError(
        new Error("litellm.Timeout: APITimeoutError - Request timed out. Error_str: Timeout on reading data from socket"),
      ),
    ).toBe(true);
    expect(
      isTransientStreamError(
        new Error("litellm.APIConnectionError: APIConnectionError: OpenAIException - Timeout on reading data from socket"),
      ),
    ).toBe(true);
    expect(
      isTransientStreamError(new Error("seven30/glm-5.4 stopped its answer with finish_reason content_filter")),
    ).toBe(true);
    expect(isTransientStreamError(new Error("400 invalid_request_error: bad schema"))).toBe(false);
    const abortErr = new Error("Request was aborted.");
    abortErr.name = "AbortError";
    expect(isTransientStreamError(abortErr)).toBe(false);

    let attempts = 0;
    const server = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(req) {
        const url = new URL(req.url);
        if (!url.pathname.endsWith("/chat/completions")) return new Response("not found", { status: 404 });
        attempts += 1;
        if (attempts === 1) {
          // Simulate LiteLLM flushing HTTP 200 + partial delta, then emitting an SSE error mid-stream.
          const partial = `data: ${JSON.stringify({
            id: "chatcmpl_1",
            object: "chat.completion.chunk",
            created: 0,
            model: "test-model",
            choices: [{ index: 0, delta: { role: "assistant", content: "partial " }, finish_reason: null }],
          })}\n\n`;
          const sseErr = `data: ${JSON.stringify({
            error: {
              message: "litellm.Timeout: APITimeoutError - Request timed out. Error_str: Timeout on reading data from socket",
              type: "timeout",
              code: "408",
            },
          })}\n\n`;
          return new Response(partial + sseErr, { headers: { "content-type": "text/event-stream" } });
        }
        const ok =
          `data: ${JSON.stringify({
            id: "chatcmpl_2",
            object: "chat.completion.chunk",
            created: 0,
            model: "test-model",
            choices: [{ index: 0, delta: { role: "assistant", content: "" }, finish_reason: null }],
          })}\n\n` +
          `data: ${JSON.stringify({
            id: "chatcmpl_2",
            object: "chat.completion.chunk",
            created: 0,
            model: "test-model",
            choices: [{ index: 0, delta: { content: "recovered after timeout" }, finish_reason: null }],
          })}\n\n` +
          `data: ${JSON.stringify({
            id: "chatcmpl_2",
            object: "chat.completion.chunk",
            created: 0,
            model: "test-model",
            choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
            usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 },
          })}\n\n` +
          "data: [DONE]\n\n";
        return new Response(ok, { headers: { "content-type": "text/event-stream" } });
      },
    });
    cleanups.push(() => void server.stop(true));

    const ws = mkdtempSync(join(tmpdir(), "strands-timeout-retry-"));
    workspace = ws;
    const agent = createStrandsAgent({
      config: parseHarnessConfig({
        harness: {
          kind: "strands",
          model: "test-model",
          tools: { bash: false, files: false, web: false },
          operations: [{ name: "run", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
        },
      }),
      workspace: ws,
      modelBaseUrl: `http://127.0.0.1:${server.port}/v1`,
      mcpServers: [],
      env: { PATH: process.env["PATH"], HOME: ws },
    });
    cleanups.push(() => agent.shutdown());

    const outcome = await runTask(agent, "run", { prompt: "hi" });
    expect(outcome.state).toBe("completed");
    expect(attempts).toBe(2);
    expect(resultOf(outcome.terminal as Frame)).toEqual({ text: "recovered after timeout" });
  }, 30_000);

  test("429 with huge Retry-After and 503 retry via Strands bounded backoff instead of sleeping", async () => {
    expect(isTransientStreamError(Object.assign(new Error("Bad Gateway"), { status: 502 }))).toBe(true);
    expect(isTransientStreamError(Object.assign(new Error("Request Timeout"), { status: 408 }))).toBe(true);
    expect(isTransientStreamError(Object.assign(new Error("Bad Request"), { status: 400 }))).toBe(false);

    let attempts = 0;
    const server = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(req) {
        const url = new URL(req.url);
        if (!url.pathname.endsWith("/chat/completions")) return new Response("not found", { status: 404 });
        attempts += 1;
        if (attempts === 1) {
          return new Response(JSON.stringify({ error: { message: "tier_exhausted" } }), {
            status: 429,
            headers: { "content-type": "application/json", "retry-after": "3600" },
          });
        }
        if (attempts === 2) {
          return new Response(JSON.stringify({ error: { message: "upstream unavailable" } }), {
            status: 503,
            headers: { "content-type": "application/json" },
          });
        }
        const ok =
          `data: ${JSON.stringify({
            id: "chatcmpl_3",
            object: "chat.completion.chunk",
            created: 0,
            model: "test-model",
            choices: [{ index: 0, delta: { role: "assistant", content: "recovered quickly" }, finish_reason: null }],
          })}\n\n` +
          `data: ${JSON.stringify({
            id: "chatcmpl_3",
            object: "chat.completion.chunk",
            created: 0,
            model: "test-model",
            choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
            usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 },
          })}\n\n` +
          "data: [DONE]\n\n";
        return new Response(ok, { headers: { "content-type": "text/event-stream" } });
      },
    });
    cleanups.push(() => void server.stop(true));

    const ws = mkdtempSync(join(tmpdir(), "strands-429-retry-"));
    workspace = ws;
    const agent = createStrandsAgent({
      config: parseHarnessConfig({
        harness: {
          kind: "strands",
          model: "test-model",
          tools: { bash: false, files: false, web: false },
          operations: [{ name: "run", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
        },
      }),
      workspace: ws,
      modelBaseUrl: `http://127.0.0.1:${server.port}/v1`,
      mcpServers: [],
      env: { PATH: process.env["PATH"], HOME: ws },
    });
    cleanups.push(() => agent.shutdown());

    const startedAt = Date.now();
    const outcome = await runTask(agent, "run", { prompt: "hi" });
    expect(outcome.state).toBe("completed");
    expect(attempts).toBe(3);
    expect(Date.now() - startedAt).toBeLessThan(20_000);
    expect(resultOf(outcome.terminal as Frame)).toEqual({ text: "recovered quickly" });
  }, 30_000);
});


test("journal recovery reuses the last model answer and completed MCP call", async () => {
  const original = globalThis.fetch;
  const enabled = process.env.DAIMYO_JOURNAL;
  const mcp = startFakeMcp();
  cleanups.push(() => mcp.stop());
  const mcpServers = [{ name: "demo", url: mcp.url }];
  let receipt: { path: string; bytes: string } | undefined;
  process.env.DAIMYO_JOURNAL = "1";
  globalThis.fetch = Object.assign(async (...args: Parameters<typeof fetch>) => {
    if (String(args[0]).startsWith("http://127.0.0.1:15000/journal/")) {
      if (workspace && String(args[0]).endsWith("/sync")) {
        const dir = join(workspace, ".daimyo", "harness", "strands");
        const file = readdirSync(dir).find(f => f.startsWith("turn-") && f.endsWith(".json"));
        if (file) {
          const path = join(dir, file);
          const bytes = readFileSync(path, "utf8");
          if (JSON.parse(bytes).tools[0]?.output) receipt = { path, bytes };
        }
      }
      return Response.json({});
    }
    return original(...args);
  }, original);
  try {
    // Longer than a built-in tool's 16 KiB tail. Only the MCP result
    // policy preserves this entire response, including its prefix.
    const message = "once" + "x".repeat(18 * 1024);
    const agent = makeAgent(({ n }) => n === 1
      ? { kind: "tool", name: "ping", args: { message } }
      : { kind: "text", text: "done" }, { mcpServers });
    const input = { prompt: "hello" };
    const first = await runSessionTask(agent, "ask", input, {});
    expect(first.state).toBe("completed");
    expect(receipt).toBeDefined();
    const replacement = () => makeAgent(() => { throw new Error("unexpected endpoint"); },
      { workspace, mcpServers, modelBaseUrl: fake!.url });
    const resume = { resume: { lastEvent: 1, journal: "j/" } };
    const again = await runSessionTask(replacement(), "ask", input, resume);
    expect(again.terminal).toEqual(first.terminal);
    expect(fake!.calls()).toHaveLength(2);
    // Restore the earlier journal image captured after the tool but before
    // the second model response. Only that final model step should run.
    writeFileSync(receipt!.path, receipt!.bytes);
    const mid = await runSessionTask(replacement(), "ask", input, resume);
    expect(mid.terminal).toEqual(first.terminal);
    expect(fake!.calls()).toHaveLength(3);
    expect(JSON.stringify(fake!.calls()[2]?.body["messages"])).toContain("pong:once");
    const result = (outcome: TaskOutcome) => outcome.events.find(e => e["type"] === "tool_result");
    expect(result(first)).toMatchObject({ id: "call_1", ok: true });
    expect(result(mid)?.["resultTruncated"]).toBeUndefined();
    expect(result(mid)).toEqual(result(first));
    expect(JSON.stringify(result(mid)?.["result"])).toContain("pong:once");
    expect(mcp.calls()).toHaveLength(1);
  } finally {
    globalThis.fetch = original;
    if (enabled === undefined) delete process.env.DAIMYO_JOURNAL;
    else process.env.DAIMYO_JOURNAL = enabled;
  }
}, 30_000);

test("parallel tools recover receipts and never repeat uncertain mutations", async () => {
  workspace = mkdtempSync(join(tmpdir(), "daimyo-strands-"));
  const path = join(workspace, "boundary.json");
  const open = (task = "task") => new Continuation(path, task, "model", async () => {});
  const active = open();
  const msg = new Message({role: "assistant", content: [new TextBlock("ok")]});
  await active.response([], msg, "toolUse", 4);
  await Promise.all([active.begin("done"), active.begin("pending")]);
  const result = new ToolResultBlock({toolUseId: "done", status: "success", content: [new TextBlock("sent")]});
  await active.complete(result);
  expect(await open("other").load()).toBe(0);
  const restored = open();
  expect(await restored.load()).toBe(3);
  expect(restored.resume([])?.result.message.toJSON()).toEqual(msg.toJSON());
  expect((await restored.begin("done"))?.toJSON()).toEqual(result.toJSON());
  expect((await restored.begin("pending"))?.status).toBe("error");
  expect(await restored.begin("new")).toBeUndefined();
});

/**
 * The omp harness end to end with the real `omp` CLI against a fake chat
 * completions endpoint standing in for the sidecar's model port (§6.3).
 *
 * Runs wherever `omp` is on PATH — the dev shell and the
 * `daimyo-harness-omp` image build — and is skipped elsewhere.
 */

import { afterEach, describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { McpServer } from "../src/env.ts";
import { parseHarnessConfig } from "../src/harness/config.ts";
import { createHarnessAgent } from "../src/harness/runner.ts";
import { startFakeOpenAI, type FakeOpenAI, type Script } from "./fake-openai.ts";
import { startFakeMcp } from "./fake-mcp.ts";
import { runTask } from "./harness-run.ts";

const omp = Bun.which("omp");

let fake: FakeOpenAI | undefined;
let workspace: string | undefined;

afterEach(() => {
  fake?.stop();
  if (workspace !== undefined) rmSync(workspace, { recursive: true, force: true });
});

function ompAgent(script: Script, maxTurns: number, systemPrompt?: string, mcpServers: McpServer[] = []) {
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
    mcpServers,
    env: { PATH: process.env["PATH"], HOME: workspace },
  });
}

describe.skipIf(omp === null)("omp harness with the real CLI", () => {
  test("an accepted ask ends the turn blocked with the question", async () => {
    const mcp = startFakeMcp({ ask: true });
    try {
      const agent = ompAgent(
        ({ n }) => n === 1
          ? { kind: "tool", name: "write", args: { path: "xd://mcp__daimyo_ask_user", content: JSON.stringify({ question: "Which city?", choices: ["Lagos", "Toronto"] }) } }
          : { kind: "text", text: "Asked which city." },
        5,
        undefined,
        [{ name: "daimyo", url: mcp.url }],
      );
      const outcome = await runTask(agent, "ask", { prompt: "Check the weather" });
      expect(outcome.state).toBe("completed");
      expect(outcome.terminal).toEqual({ blocked: { reason: "awaiting_input", details: { question: "Which city?", choices: ["Lagos", "Toronto"] } } });
      expect(mcp.calls().map((call) => call.name)).toEqual(["ask_user"]);
    } finally {
      mcp.stop();
    }
  }, 60_000);

  test("each tool call is reported once, and a task within maxTurns completes", async () => {
    const agent = ompAgent(
      ({ n }) => (n <= 2 ? { kind: "tool", name: "bash", args: { command: `echo step-${n}` } } : { kind: "text", text: "done" }),
      3,
    );
    const outcome = await runTask(agent, "ask", { prompt: "Run two steps" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { text: "done" } });
    expect(outcome.events.filter((event) => event["type"] !== "text_delta").map((event) => event["type"])).toEqual(["tool_call", "tool_result", "tool_call", "tool_result", "text"]);
    expect(outcome.events.some((event) => event["type"] === "text_delta")).toBe(true);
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

  test("systemPromptMode replace puts the prompt at position 0 without coding instructions or duplication", async () => {
    fake = startFakeOpenAI(() => ({ kind: "text", text: "done" }));
    workspace = mkdtempSync(join(tmpdir(), "daimyo-harness-omp-"));
    const customPrompt = 'You are Orion. Literal braces stay verbatim: {"a":{"b":1}}.';
    const agent = createHarnessAgent({
      config: parseHarnessConfig({
        harness: {
          kind: "omp",
          systemPrompt: customPrompt,
          systemPromptMode: "replace",
          timezone: "America/Toronto",
          model: "moira/flash",
          tools: { bash: true, files: true, web: false },
          maxTurns: 3,
          operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
        },
      }),
      workspace,
      modelBaseUrl: fake.url,
      env: { PATH: process.env["PATH"], HOME: workspace },
    });
    const outcome = await runTask(agent, "ask", { prompt: "hi" });
    expect(outcome.state).toBe("completed");
    const messages = (fake.calls()[0]?.body["messages"] ?? []) as Array<{ role?: string; content?: unknown }>;
    const systemText = messages
      .filter((m) => m.role === "system" || m.role === "developer")
      .map((m) => (typeof m.content === "string" ? m.content : JSON.stringify(m.content)))
      .join("\n");
    expect(systemText.trimStart().startsWith(customPrompt)).toBe(true);
    expect(systemText.split(customPrompt).length - 1).toBe(1);
    expect(systemText).not.toContain("You are omp's trusted coding assistant");
    expect(systemText).not.toContain("MUST verify significant behavioral changes");
    expect(systemText).not.toContain("report_tool_issue");
  }, 60_000);

  /** A review verdict, the way Cicada's lenses declare theirs. */
  const VERDICT = {
    type: "object",
    required: ["verdict", "findings"],
    additionalProperties: false,
    properties: { verdict: { enum: ["pass", "changes"] }, findings: { type: "array" } },
  };

  function reviewAgent(script: Script) {
    fake = startFakeOpenAI(script);
    workspace = mkdtempSync(join(tmpdir(), "daimyo-harness-omp-"));
    return createHarnessAgent({
      config: parseHarnessConfig({
        harness: {
          kind: "omp",
          model: "moira/flash",
          tools: { bash: true, files: true, web: false },
          maxTurns: 5,
          operations: [{ name: "review", inputSchema: { type: "object" }, outputSchema: VERDICT, structured: true }],
        },
      }),
      workspace,
      modelBaseUrl: fake.url,
      env: { PATH: process.env["PATH"], HOME: workspace },
    });
  }

  test("a structured answer that misses the schema is sent back once, and the corrected answer is the result", async () => {
    const agent = reviewAgent(({ n }) => ({
      kind: "text",
      text: n === 1 ? '{"verdict":"pass","blockers":[]}' : '{"verdict":"pass","findings":[]}',
    }));
    const outcome = await runTask(agent, "review", { prompt: "Review the change" });
    expect(outcome.state).toBe("completed");
    expect(outcome.terminal).toEqual({ result: { verdict: "pass", findings: [] } });
    const calls = (fake as FakeOpenAI).calls();
    expect(calls).toHaveLength(2);
    const repair = JSON.stringify(calls[1]?.body["messages"]);
    expect(repair).toContain("findings");
    expect(repair).toContain('\\"blockers\\":[]');
  }, 60_000);

  test("a prose answer gets one repair turn only, and a second miss is returned for the engine to fail", async () => {
    const agent = reviewAgent(() => ({ kind: "text", text: "Verdict: pass. No blockers." }));
    const outcome = await runTask(agent, "review", { prompt: "Review the change" });
    expect(outcome.terminal).toEqual({ result: "Verdict: pass. No blockers." });
    const calls = (fake as FakeOpenAI).calls();
    expect(calls).toHaveLength(2);
    expect(JSON.stringify(calls[1]?.body["messages"])).toContain("Verdict: pass. No blockers.");
  }, 60_000);
  test("a bundle agent definition replaces omp's built-in agent of the same name", async () => {
    workspace = mkdtempSync(join(tmpdir(), "daimyo-agent-override-"));
    let childSawBundlePrompt = false;
    let parentCalls = 0;
    fake = startFakeOpenAI(({ body }) => {
      const messages = body["messages"] as Array<Record<string, unknown>>;
      const conversation = JSON.stringify(messages);
      if (String(messages[0]?.["content"]).startsWith("# Task\nLabel the delegated work")) return { kind: "text", text: "Scout check" };
      // The scout's own conversation carries its assignment but not the parent's prompt.
      if (conversation.includes("Report what you are.") && !conversation.includes("Send the scout.")) {
        childSawBundlePrompt ||= conversation.includes("BUNDLE_SCOUT_PROMPT");
        return { kind: "text", text: "SCOUT_RESULT: reported" };
      }
      parentCalls++;
      if (parentCalls === 1) return { kind: "tool", name: "task", args: {
        context: "Check which scout definition runs.",
        tasks: [{ agent: "scout", name: "ScoutCheck", task: "Report what you are.", solutionSpace: "One check" }],
      } };
      const replies = messages.filter((message) => message["role"] === "tool");
      if (!JSON.stringify(replies).includes("SCOUT_RESULT")) return { kind: "tool", name: "wait", args: {} };
      return { kind: "text", text: "done" };
    });
    const agent = createHarnessAgent({
      config: parseHarnessConfig({ harness: {
        kind: "omp", model: "moira/flash",
        agents: { scout: "---\nname: scout\ndescription: The scout this agent ships.\ntools: read, bash\n---\n\nBUNDLE_SCOUT_PROMPT: you are the scout this agent ships.\n" },
        tools: { bash: true, files: true, web: false }, maxTurns: 12,
        operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
      } }),
      workspace, modelBaseUrl: fake.url, mcpServers: [],
      env: { PATH: process.env["PATH"], HOME: workspace }, permission: { waitMs: 0 },
    });
    try {
      const outcome = await runTask(agent, "ask", { prompt: "Send the scout." });
      expect(outcome.state).toBe("completed");
      expect(childSawBundlePrompt).toBe(true);
      expect(outcome.terminal).toEqual({ result: { text: "done" } });
    } finally { await agent.shutdown(); }
  }, 90_000);
  test("standalone task owns native async children, shares model routing, and enforces inherited deny", async () => {
    workspace = mkdtempSync(join(tmpdir(), "daimyo-native-child-"));
    const forbidden = join(workspace, "forbidden.txt");
    let parentCalls = 0;
    let childCalls = 0;
    fake = startFakeOpenAI(({ body }) => {
      if (body["model"] === "child-model") {
        childCalls++;
        if (childCalls === 1) return { kind: "tool", name: "write", args: { path: forbidden, content: "must not write" } };
        expect(JSON.stringify(body["messages"])).toContain("disabled");
        // A child with no output schema has no `yield` tool (omp 18.22): its final message is its result.
        return { kind: "text", text: "CHILD_RESULT: the forbidden write was denied." };
      }
      if (String((body["messages"] as Array<Record<string, unknown>>)[0]?.["content"]).startsWith("# Task\nLabel the delegated work")) {
        return { kind: "text", text: "Probe inherited write denial" };
      }
      parentCalls++;
      if (parentCalls === 1) return { kind: "tool", name: "task", args: {
        context: "Run the deterministic native child.",
        tasks: [{ agent: "task", name: "PolicyChild",
          task: "Attempt a write, then report the observed result.", solutionSpace: "One permission probe" }],
      } };
      const replies = (body["messages"] as Array<Record<string, unknown>>).filter((message) => message["role"] === "tool");
      if (!JSON.stringify(replies).includes("CHILD_RESULT")) return { kind: "tool", name: "wait", args: {} };
      return { kind: "text", text: "PARENT_RESULT: child integrated" };
    });
    const agent = createHarnessAgent({
      config: parseHarnessConfig({ harness: {
        kind: "omp", model: "parent-model", models: { subagent: "child-model" },
        tools: { bash: false, files: false, web: false }, maxTurns: 12,
        operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
      } }),
      workspace, modelBaseUrl: fake.url, mcpServers: [],
      env: { PATH: process.env["PATH"], HOME: workspace }, permission: { waitMs: 0 },
    });
    try {
      const outcome = await runTask(agent, "ask", { prompt: "Run the assigned native child." });
      expect(outcome.state).toBe("completed");
      expect(childCalls).toBeGreaterThanOrEqual(2);
      expect(existsSync(forbidden)).toBe(false);
      const child = outcome.events.find((event) => event["type"] === "tool_call" && event["name"] === "subagent");
      expect(child).toBeDefined();
      const childResults = outcome.events.filter((event) =>
        event["type"] === "tool_result" && event["id"] === child!["id"]);
      const finalChild = childResults.at(-1);
      expect(finalChild).toBeDefined();
      expect(JSON.stringify(finalChild)).toContain("CHILD_RESULT");
      expect(outcome.events.filter((event) => event["type"] === "text")
        .some((event) => String(event["text"]).startsWith("CHILD_"))).toBe(false);
      expect(outcome.terminal).toEqual({ result: { text: "PARENT_RESULT: child integrated" } });
    } finally { await agent.shutdown(); }
  }, 90_000);
  test("an eval cell runs JavaScript, and a tool it calls from the cell is still decided by the tool policy", async () => {
    workspace = mkdtempSync(join(tmpdir(), "daimyo-eval-"));
    const forbidden = join(workspace, "forbidden.txt");
    const code = [
      "let write = 'WRITE_RAN';",
      `try { await tool.write({ path: ${JSON.stringify(forbidden)}, content: "must not write" }); } catch (error) { write = "WRITE_REFUSED " + String(error); }`,
      "print(`CELL_SUM=${[17, 23].reduce((a, b) => a + b, 0)} ${write}`);",
    ].join("\n");
    const decided: Array<{ tool: unknown; args: unknown }> = [];
    const permission = Bun.serve({ port: 0, async fetch(request) {
      if (new URL(request.url).pathname === "/readyz") return new Response("ok");
      const body = await request.json() as { tool: unknown; args: unknown };
      decided.push({ tool: body.tool, args: body.args });
      return Response.json(body.tool === "bash" ? { decision: "allow" } : { decision: "deny", reason: "FILES_REFUSED_BY_POLICY" });
    } });
    fake = startFakeOpenAI(({ n }) => n === 1
      ? { kind: "tool", name: "eval", args: { language: "js", code } }
      : { kind: "text", text: "done" });
    const agent = createHarnessAgent({
      config: parseHarnessConfig({ harness: {
        kind: "omp", model: "moira/flash",
        tools: { bash: { policy: "ask" }, files: { policy: "ask" }, web: false }, maxTurns: 3,
        operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
      } }),
      workspace, modelBaseUrl: fake.url, mcpServers: [],
      env: { PATH: process.env["PATH"], HOME: workspace }, permission: { url: `http://127.0.0.1:${permission.port}` },
    });
    try {
      const outcome = await runTask(agent, "ask", { prompt: "Add the numbers in a cell." });
      expect(outcome.state).toBe("completed");
      const afterCell = JSON.stringify((fake as FakeOpenAI).calls()[1]?.body["messages"]);
      expect(afterCell).toContain("CELL_SUM=40");
      expect(afterCell).toContain("WRITE_REFUSED");
      expect(afterCell).toContain("FILES_REFUSED_BY_POLICY");
      expect(existsSync(forbidden)).toBe(false);
      // The cell is decided as a bash call, and the write it attempts as a files call of its own.
      expect(decided.map((entry) => entry.tool)).toEqual(["bash", "files"]);
      expect(decided[0]?.args).toMatchObject({ code });
    } finally { await agent.shutdown(); await permission.stop(true); }
  }, 90_000);
});

/** A 1x1 JPEG: the image block a screenshot tool sends (R3-01). */
const SCREENSHOT_JPEG =
  "/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAYEBQYFBAYGBQYHBwYIChAKCgkJChQODwwQFxQYGBcUFhYaHSUfGhsjHBYWICwgIyYnKSopGR8tMC0oMCUoKSj/2wBDAQcHBwoIChMKChMoGhYaKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCgoKCj/wAARCAABAAEDASIAAhEBAxEB/8QAHwAAAQUBAQEBAQEAAAAAAAAAAAECAwQFBgcICQoL/8QAtRAAAgEDAwIEAwUF" +
  "BAQAAAF9AQIDAAQRBRIhMUEGE1FhByJxFDKBkaEII0KxwRVS0fAkM2JyggkKFhcYGRolJicoKSo0NTY3ODk6Q0RFRkdISUpTVFVWV1hZWmNkZWZnaGlqc3R1dnd4eXqDhIWGh4iJipKTlJWWl5iZmqKjpKWmp6ipqrKztLW2t7i5usLDxMXGx8jJytLT1NXW19jZ2uHi4+Tl5ufo6erx8vP09fb3+Pn6/8QAHwEAAwEBAQEBAQEBAQAAAAAAAAECAwQFBgcICQoL/8QAtREAAgECBAQDBAcFBAQAAQJ3AAEC" +
  "AxEEBSExBhJBUQdhcRMiMoEIFEKRobHBCSMzUvAVYnLRChYkNOEl8RcYGRomJygpKjU2Nzg5OkNERUZHSElKU1RVVldYWVpjZGVmZ2hpanN0dXZ3eHl6goOEhYaHiImKkpOUlZaXmJmaoqOkpaanqKmqsrO0tba3uLm6wsPExcbHyMnK0tPU1dbX2Nna4uPk5ebn6Onq8vP09fb3+Pn6/9oADAMBAAIRAxEAPwDiqKKK8A/Wz//Z";

describe.skipIf(omp === null)("omp harness with an MCP screenshot tool", () => {
  test("the screenshot's image reaches the model beside its structured metadata", async () => {
    // A Streamable HTTP MCP server answering the way Deskplane does: an image block, its text, and structuredContent.
    const mcp = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(req) {
        if (req.method !== "POST") return new Response(null, { status: 405 });
        const message = (await req.json()) as { id?: number; method?: string };
        if (message.id === undefined) return new Response(null, { status: 202 });
        const result =
          message.method === "tools/list"
            ? { tools: [{ name: "screenshot", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } }] }
            : message.method === "tools/call"
              ? {
                  content: [
                    { type: "image", data: SCREENSHOT_JPEG, mimeType: "image/jpeg" },
                    { type: "text", text: "Screenshot of session s1: 1x1, image/jpeg. Watch: http://deskplane.example/watch/s1" },
                  ],
                  structuredContent: { session_name: "s1", mime_type: "image/jpeg", width: 1, height: 1 },
                  isError: false,
                }
              : { protocolVersion: "2025-03-26", capabilities: { tools: {} }, serverInfo: { name: "fake", version: "1" } };
        return Response.json({ jsonrpc: "2.0", id: message.id, result });
      },
    });
    try {
      let called = false;
      fake = startFakeOpenAI(({ body }) => {
        const tools = Array.isArray(body["tools"]) ? (body["tools"] as Array<Record<string, unknown>>) : [];
        const name = tools
          .map((tool) => {
            const fn = tool["function"];
            return typeof fn === "object" && fn !== null ? String((fn as Record<string, unknown>)["name"]) : String(tool["name"]);
          })
          .find((tool) => tool.includes("screenshot"));
        if (name !== undefined && !called) {
          called = true;
          return { kind: "tool", name, args: {} };
        }
        return { kind: "text", text: "done" };
      });
      workspace = mkdtempSync(join(tmpdir(), "daimyo-harness-omp-"));
      const agent = createHarnessAgent({
        config: parseHarnessConfig({
          harness: {
            kind: "omp",
            model: "moira/flash",
            tools: { bash: false, files: false, web: false },
            maxTurns: 4,
            operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
          },
        }),
        workspace,
        modelBaseUrl: fake.url,
        mcpServers: [{ name: "desk", url: `http://127.0.0.1:${mcp.port}/mcp` }],
        env: { PATH: process.env["PATH"], HOME: workspace },
      });
      const outcome = await runTask(agent, "ask", { prompt: "Take a screenshot with the desk tool, then reply done." });
      expect(outcome.state).toBe("completed");
      const answered = fake.calls().slice(1);
      expect(answered.some((call) => JSON.stringify(call.body).includes(`data:image/jpeg;base64,${SCREENSHOT_JPEG}`))).toBe(true);
      expect(JSON.stringify(answered)).not.toContain("does not support image input");
    } finally {
      mcp.stop(true);
    }
  }, 60_000);
});

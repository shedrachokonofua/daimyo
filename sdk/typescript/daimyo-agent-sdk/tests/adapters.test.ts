/** Adapter tests: recorded JSONL streams map to the §13.4 vocabulary. */

import { describe, expect, test } from "bun:test";
import { fromClaudeStreamJson, fromPiOmp, type AdapterOutput } from "../src/adapters.ts";

async function* fixtureLines(path: string): AsyncGenerator<unknown> {
  const file = Bun.file(path);
  const text = await file.text();
  for (const line of text.split("\n")) {
    const trimmed = line.trim();
    if (trimmed) yield JSON.parse(trimmed) as unknown;
  }
}

async function drain(gen: AsyncGenerator<AdapterOutput>): Promise<{ events: Record<string, unknown>[]; result: unknown }> {
  const events: Record<string, unknown>[] = [];
  let result: unknown;
  for await (const output of gen) {
    if (output.frame === "event") events.push(output.event);
    else result = output.result;
  }
  return { events, result };
}

function types(events: Record<string, unknown>[]): unknown[] {
  return events.map((e) => e["type"]);
}


describe("fromClaudeStreamJson", () => {
  test("maps assistant/user/result messages to the vocabulary", async () => {
    const { events, result } = await drain(
      fromClaudeStreamJson(fixtureLines(`${import.meta.dir}/../fixtures/claude-stream.jsonl`)),
    );
    expect(types(events)).toEqual(["text", "tool_call", "tool_result", "reasoning", "text", "tool_call", "tool_result"]);
    expect(events[1]).toMatchObject({ type: "tool_call", name: "Read" });
    expect(events[2]).toMatchObject({ type: "tool_result", ok: true });
    expect(events[6]).toMatchObject({ type: "tool_result", ok: false });
    expect(result).toBe("The bug is the stubbed login in auth.py.");
  });

  test("drops empty thinking blocks and reports each distinct api_retry error once", async () => {
    async function* lines(): AsyncGenerator<unknown> {
      yield { type: "system", subtype: "api_retry", attempt: 1, error_status: 429, error: "rate_limit" };
      yield { type: "system", subtype: "api_retry", attempt: 2, error_status: 429, error: "rate_limit" };
      yield { type: "system", subtype: "api_retry", attempt: 3, error_status: 529, error: "overloaded" };
      yield { type: "assistant", message: { content: [{ type: "thinking", thinking: "" }, { type: "text", text: "391" }] } };
      yield { type: "result", subtype: "success", result: "391" };
    }
    const { events, result } = await drain(fromClaudeStreamJson(lines()));
    expect(events.slice(0, 2)).toEqual([
      { type: "reasoning", text: "claude error: model API error 429: rate_limit" },
      { type: "reasoning", text: "claude error: model API error 529: overloaded" },
    ]);
    expect(events[2]).toMatchObject({ type: "text", text: "391", msg: expect.any(String), block: 1 });
    expect(events).toHaveLength(3);
    expect(result).toBe("391");
  });
});

describe("fromPiOmp terminal ends", () => {
  async function* lines(frames: Record<string, unknown>[]) { yield* frames; }
  const reply = [
    { type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "first reply" }] } },
  ];
  test("a terminal agent_end ends the reply with its last text", async () => {
    const { result } = await drain(fromPiOmp(lines([...reply, { type: "agent_end", isTerminal: true, messages: [] }])));
    expect(result).toBe("first reply");
  });
  test("an end awaiting background work closes the reply; later frames stay with the session", async () => {
    const { result, events } = await drain(fromPiOmp(lines([
      ...reply,
      { type: "agent_end", isTerminal: false, awaitingAsyncWork: true, messages: [] },
      { type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "unadmitted wake" }] } },
    ])));
    expect(result).toBe("first reply");
    expect(JSON.stringify(events)).not.toContain("unadmitted wake");
  });
  test("a scheduling pause is not the end of the reply", async () => {
    const { result } = await drain(fromPiOmp(lines([
      { type: "agent_end", isTerminal: false, messages: [] },
      ...reply,
      { type: "agent_end", isTerminal: true, messages: [] },
    ])));
    expect(result).toBe("first reply");
  });
});

describe("fromPiOmp", () => {
  test("maps session events to the vocabulary", async () => {
    const { events, result } = await drain(
      fromPiOmp(fixtureLines(`${import.meta.dir}/../fixtures/pi-omp.jsonl`)),
    );
    expect(types(events)).toEqual(["text_delta", "text", "tool_call", "text_delta", "tool_result", "reasoning", "tool_call", "tool_result"]);
    expect(events[0]).toMatchObject({ type: "text_delta", text: "Hello ", block: 0, kind: "text", offset: 0 });
    expect(events[1]).toMatchObject({ type: "text", text: "Hello, reviewing now.", msg: events[0]!["msg"], block: 0 });
    expect(events[2]).toMatchObject({ type: "tool_call", id: "call_abc123", name: "bash" });
    expect(events[4]).toMatchObject({ type: "tool_result", id: "call_abc123", ok: true });
    expect(events[6]).toMatchObject({ type: "tool_call", id: "call_def456", name: "read" });
    expect(events[7]).toMatchObject({ type: "tool_result", id: "call_def456", ok: true });
    expect(result).toBe("Hello, reviewing now.");
  });

  test("emits each tool call and tool result of a recorded omp stream once", async () => {
    const { events } = await drain(fromPiOmp(fixtureLines(`${import.meta.dir}/../fixtures/omp-steps.jsonl`)));
    const toolCalls = events.filter((e) => e["type"] === "tool_call");
    const calls = toolCalls.map((e) => e["id"]);
    const msgs = toolCalls.map((e) => e["msg"]);
    const results = events.filter((e) => e["type"] === "tool_result").map((e) => e["id"]);
    expect(calls).toEqual(["call_1", "call_2", "call_3", "call_4", "call_5"]);
    expect(msgs).toEqual(["chatcmpl_1", "chatcmpl_2", "chatcmpl_3", "chatcmpl_4", "chatcmpl_5"]);
    expect(results).toEqual(calls);
  });
});

describe("live adapter deltas", () => {
  test("OMP maps all four kinds and cumulative tool snapshots with codepoint offsets", async () => {
    const { events, result } = await drain(fromPiOmp(fixtureLines(`${import.meta.dir}/../fixtures/omp-deltas.jsonl`)));
    const deltas = events.filter((event) => event["type"] === "text_delta");
    expect(deltas.slice(0, 12)).toEqual([
      { type: "text_delta", msg: "omp-msg-1", block: 0, kind: "reasoning", offset: 0, text: "Think 😀" },
      { type: "text_delta", msg: "omp-msg-1", block: 0, kind: "reasoning", offset: 7, text: " now" },
      { type: "text_delta", msg: "omp-msg-1", block: 1, kind: "text", offset: 0, text: "Hi 😀" },
      { type: "text_delta", msg: "omp-msg-1", block: 1, kind: "text", offset: 4, text: "!" },
      { type: "text_delta", msg: "omp-msg-1", block: 2, kind: "tool_args", offset: 0, text: '{"x":"😀' },
      { type: "text_delta", msg: "omp-msg-1", block: 2, kind: "tool_args", offset: 7, text: '"}' },
      { type: "text_delta", msg: "tool-1", block: 0, kind: "tool_output", offset: 0, text: "Out 😀" },
      { type: "text_delta", msg: "tool-1", block: 1, kind: "tool_output", offset: 0, text: "Second" },
      { type: "text_delta", msg: "tool-1", block: 0, kind: "tool_output", offset: 5, text: "!" },
      { type: "text_delta", msg: "tool-1", block: 1, kind: "tool_output", offset: 6, text: " 😀" },
      { type: "text_delta", msg: "tool-1", block: 1, kind: "tool_output", offset: 8, text: "Replacement 😀" },
      { type: "text_delta", msg: "tool-1", block: 1, kind: "tool_output", offset: 21, text: "!" },
    ]);
    expect(deltas).toHaveLength(14);
    expect(events.filter((event) => event["type"] === "tool_call")).toHaveLength(1);
    expect(events.find((event) => event["type"] === "tool_call")).toMatchObject({ msg: "omp-msg-1" });
    expect(events.filter((event) => event["type"] === "tool_result")).toHaveLength(1);
    expect(events).toContainEqual({ type: "reasoning", msg: "omp-msg-1", block: 0, text: "Think 😀 now" });
    expect(events).toContainEqual({ type: "text", msg: "omp-msg-1", block: 1, text: "Hi 😀!" });
    const nextId = deltas[12]!["msg"];
    expect(nextId).toEqual(expect.any(String));
    expect(nextId).not.toBe("omp-msg-1");
    expect(deltas[13]).toEqual({ type: "text_delta", msg: nextId, block: 0, kind: "text", offset: 6, text: "!" });
    expect(events).toContainEqual({ type: "text", msg: nextId, block: 0, text: "Next 😀!" });
    expect(result).toBe("Next 😀!");
  });

  test("OMP sliding output windows retain only new scalar-aligned tails", async () => {
    const { events } = await drain(fromPiOmp(fixtureLines(`${import.meta.dir}/../fixtures/omp-output-windows.jsonl`)));
    expect(events).toEqual([
      { type: "text_delta", msg: "window-1", block: 0, kind: "tool_output", offset: 0, text: "head 😀 middle" },
      { type: "text_delta", msg: "window-1", block: 0, kind: "tool_output", offset: 13, text: " tail" },
      { type: "text_delta", msg: "window-1", block: 0, kind: "tool_output", offset: 18, text: " 😀" },
      { type: "text_delta", msg: "window-1", block: 0, kind: "tool_output", offset: 20, text: "!" },
      { type: "text_delta", msg: "window-2", block: 0, kind: "tool_output", offset: 0, text: "ababa😀" },
      { type: "text_delta", msg: "window-2", block: 0, kind: "tool_output", offset: 6, text: "!" },
      { type: "text_delta", msg: "window-2", block: 0, kind: "tool_output", offset: 7, text: "xyz" },
    ]);
  });

  test("Claude retains native IDs and streamed block indices on split authoritative finals", async () => {
    const { events, result } = await drain(fromClaudeStreamJson(fixtureLines(`${import.meta.dir}/../fixtures/claude-deltas.jsonl`)));
    const deltas = events.filter((event) => event["type"] === "text_delta");
    expect(deltas).toEqual([
      { type: "text_delta", msg: "claude-msg-1", block: 0, kind: "reasoning", offset: 0, text: "Think 😀" },
      { type: "text_delta", msg: "claude-msg-1", block: 0, kind: "reasoning", offset: 7, text: " now" },
      { type: "text_delta", msg: "claude-msg-1", block: 1, kind: "text", offset: 0, text: "Hi 😀" },
      { type: "text_delta", msg: "claude-msg-1", block: 1, kind: "text", offset: 4, text: "!" },
      { type: "text_delta", msg: "claude-msg-1", block: 2, kind: "tool_args", offset: 0, text: '{"x":"😀' },
      { type: "text_delta", msg: "claude-msg-1", block: 2, kind: "tool_args", offset: 7, text: '"}' },
      { type: "text_delta", msg: "claude-msg-2", block: 0, kind: "text", offset: 0, text: "Next 😀" },
      { type: "text_delta", msg: "claude-msg-2", block: 0, kind: "text", offset: 6, text: "!" },
    ]);
    expect(events).toContainEqual({ type: "reasoning", msg: "claude-msg-1", block: 0, text: "Think 😀 now" });
    expect(events).toContainEqual({ type: "text", msg: "claude-msg-1", block: 1, text: "Hi 😀!" });
    expect(events).toContainEqual({ type: "text", msg: "claude-msg-2", block: 0, text: "Next 😀!" });
    expect(events.filter((event) => event["type"] === "tool_call")).toHaveLength(1);
    expect(events.find((event) => event["type"] === "tool_call")).toMatchObject({ msg: "claude-msg-1" });
    expect(events.filter((event) => event["type"] === "tool_result")).toHaveLength(1);
    expect(result).toBe("Next 😀!");
  });
});

describe("full MCP tool results", () => {
  const cap = 256 * 1024;
  const image = { type: "image", data: "aGVsbG8=", mimeType: "image/png" };
  async function eventsFor(adapter: "omp-end" | "omp-message" | "claude", name: string, args: unknown, content: unknown, details?: unknown) {
    async function* lines() {
      if (adapter === "claude") {
        yield { type: "assistant", message: { content: [{ type: "tool_use", id: "call", name, input: args }] } };
        yield { type: "user", message: { content: [{ type: "tool_result", tool_use_id: "call", content }] } };
      } else if (adapter === "omp-end") {
        yield { type: "tool_execution_start", toolCallId: "call", toolName: name, args };
        yield { type: "tool_execution_end", toolCallId: "call", result: { content, details } };
      } else {
        yield { type: "message_end", message: { role: "assistant", content: [{ type: "toolCall", id: "call", name, arguments: args }] } };
        yield { type: "message_end", message: { role: "toolResult", toolCallId: "call", content, details } };
      }
    }
    const { events } = await drain(adapter === "claude" ? fromClaudeStreamJson(lines()) : fromPiOmp(lines()));
    return events.find((event) => event["type"] === "tool_result")!;
  }

  for (const adapter of ["omp-end", "omp-message", "claude"] as const) {
    test(`${adapter} retains full text and image content without changing summary`, async () => {
      const text = "browser snapshot ".repeat(100);
      const content = [{ type: "text", text }, image];
      const event = await eventsFor(adapter, "read", { path: "xd://mcp__browser_snapshot" }, content);
      expect(event["result"]).toEqual(content);
      expect(event["summary"]).toBe((text + " ").slice(0, 200));
      expect(event).not.toHaveProperty("resultTruncated");
    });

    test(`${adapter} wraps string results and recognizes direct MCP names`, async () => {
      const text = "complete result".repeat(100);
      const event = await eventsFor(adapter, "mcp__browser_snapshot", {}, text);
      expect(event["result"]).toEqual([{ type: "text", text }]);
      expect(event["summary"]).toBe(text.slice(0, 200));
    });

    test(`${adapter} carries short built-in results in full without changing summary`, async () => {
      const event = await eventsFor(adapter, "bash", { command: "echo ok" }, [{ type: "text", text: "ordinary output" }]);
      expect(event["result"]).toEqual([{ type: "text", text: "ordinary output" }]);
      expect(event["summary"]).toBe("ordinary output");
      expect(event).not.toHaveProperty("resultTruncated");
    });

    test(`${adapter} caps built-in results at 16 KiB while MCP results keep the full cap`, async () => {
      const builtinCap = 16 * 1024;
      const text = "evidence line\n".repeat(Math.ceil((40 * 1024) / 14));
      const builtin = await eventsFor(adapter, "eval", { code: "print(1)" }, [{ type: "text", text }]);
      const blocks = builtin["result"] as Array<{ type: string; text: string }>;
      expect(blocks.map((block) => block.type)).toEqual(["text"]);
      expect(blocks[0]!.text.length).toBeGreaterThan(0);
      expect(blocks.reduce((total, block) => total + block.text.length, 0)).toBeLessThanOrEqual(builtinCap);
      expect(new TextEncoder().encode(JSON.stringify(blocks)).byteLength).toBeLessThanOrEqual(builtinCap);
      expect(builtin["resultTruncated"]).toBe(true);
      expect(builtin["summary"]).toBe(text.slice(0, 200));

      const mcp = await eventsFor(adapter, "mcp__x", {}, [{ type: "text", text }]);
      expect(mcp["result"]).toEqual([{ type: "text", text }]);
      expect(mcp).not.toHaveProperty("resultTruncated");
    });

    test(`${adapter} drops oversize images from built-in results and marks truncation`, async () => {
      const largeImage = { ...image, data: "a".repeat(20 * 1024) };
      const event = await eventsFor(adapter, "read", { path: "shot.png" }, [{ type: "text", text: "shot" }, largeImage]);
      expect(event["result"]).toEqual([{ type: "text", text: "shot" }]);
      expect(event["resultTruncated"]).toBe(true);
    });

    test(`${adapter} drops images before truncating JSON-byte-bounded text`, async () => {
      const text = "snapshot";
      const largeImage = { ...image, data: "a".repeat(cap) };
      const event = await eventsFor(adapter, "write", { path: "xd://mcp__browser_snapshot" }, [{ type: "text", text }, largeImage]);
      expect(event["result"]).toEqual([{ type: "text", text }]);
      expect(event["resultTruncated"]).toBe(true);
      const oversized = await eventsFor(adapter, "write", { path: "xd://mcp__browser_snapshot" }, [
        { type: "text", text: "prefix" },
        { type: "text", text: '\"\\\n😀'.repeat(cap) },
        largeImage,
      ]);
      const result = oversized["result"] as Array<{ type: string; text: string }>;
      expect(result.map((block) => block.type)).toEqual(["text", "text"]);
      expect(result[0]!.text).toBe("prefix");
      expect(result[1]!.text.length).toBeGreaterThan(0);
      expect(new TextEncoder().encode(JSON.stringify(result)).byteLength).toBeLessThanOrEqual(cap);
      expect(oversized["resultTruncated"]).toBe(true);
    });
  }

  for (const adapter of ["omp-end", "omp-message"] as const) {
    test(`${adapter} preserves MCP bridge raw content instead of rendered placeholders`, async () => {
      const rawContent = [{ type: "text", text: "snapshot" }, image];
      for (const details of [{ rawContent }, { xdev: { inner: { rawContent } } }]) {
        const event = await eventsFor(adapter, "write", { path: "xd://mcp__browser_snapshot" },
          [{ type: "text", text: "snapshot [Image: image/png]" }], details);
        expect(event["result"]).toEqual(rawContent);
        expect(event["summary"]).toBe("snapshot [Image: image/png]");
      }
    });
  }

  test("Claude base64 image sources normalize to MCP image blocks", async () => {
    const event = await eventsFor("claude", "mcp__browser_snapshot", {}, [
      { type: "image", source: { type: "base64", data: image.data, media_type: image.mimeType } },
    ]);
    expect(event["result"]).toEqual([image]);
  });
});

describe("native children", () => {
  async function* lines(frames: unknown[]) {
    for (const frame of frames) yield frame;
  }

  // omp 18.22.2: rpc-types.ts subagent payloads and task executor AgentProgress.
  function lifecycle(id: string, status = "started", parentToolCallId = "launch") {
    return { type: "subagent_lifecycle", payload: {
      id, index: 0, agent: "scout", agentSource: "built-in", parentToolCallId, status,
    } };
  }

  function progress(id: string, status = "running") {
    return { type: "subagent_progress", payload: {
      index: 0, agent: "scout", agentSource: "built-in", parentToolCallId: "launch", task: "Inspect the source",
      progress: { id, index: 0, agent: "scout", agentSource: "built-in", status, task: "Inspect the source",
        currentTool: "read", currentToolIntent: "Reading source", recentTools: [], recentOutput: ["child-only prose"],
        toolCount: 1, requests: 2, tokens: 300, cost: 0, durationMs: 10 },
    } };
  }

  test("OMP links siblings, deduplicates metadata and keeps child failure local", async () => {
    const { events, result } = await drain(fromPiOmp(lines([
      { type: "tool_execution_start", toolCallId: "launch", toolName: "task", args: { tasks: [] } },
      lifecycle("one"), lifecycle("two"), progress("one"), progress("one"),
      lifecycle("one", "failed"), lifecycle("one", "failed"), progress("one"),
      lifecycle("two", "completed"),
      { type: "subagent_event", payload: { id: "one", event: { type: "message_end", message: { role: "assistant", content: "not parent" } } } },
      { type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "parent answer" }] } },
      { type: "agent_settled" },
    ])));
    const updates = events.filter((event) => event["id"] === "subagent:one" && event["type"] === "tool_call");
    expect(updates).toHaveLength(3);
    expect(updates[1]!["args"]).toMatchObject({ subagentId: "one", parentToolCallId: "launch", agent: "scout",
      status: "running", task: "Inspect the source", currentTool: "read", currentToolIntent: "Reading source", requests: 2, totalTokens: 300 });
    expect(events.filter((event) => event["type"] === "tool_result")).toEqual([
      { type: "tool_result", id: "subagent:one", ok: false, summary: "failed" },
      { type: "tool_result", id: "subagent:two", ok: true, summary: "completed" },
    ]);
    expect(events.filter((event) => event["type"] === "text").map((event) => event["text"])).toEqual(["parent answer"]);
    expect(result).toBe("parent answer");
  });

  test("OMP rejects unsupported status and mismatched child owner", async () => {
    const { events } = await drain(fromPiOmp(lines([
      lifecycle("one"), lifecycle("one", "failed", "other-launch"),
      progress("one", "pending"), lifecycle("one", "invented-status"),
      { type: "subagent_lifecycle", payload: { id: "unowned", agent: "scout", status: "started" } },
      lifecycle("one", "aborted"),
    ])));
    expect(events.map((event) => event["type"])).toEqual(["tool_call", "tool_call", "tool_result"]);
    expect(events[1]!["args"]).toMatchObject({ status: "aborted" });
    expect(events[2]).toEqual({ type: "tool_result", id: "subagent:one", ok: false, summary: "aborted" });
  });

  for (const resultType of ["tool_execution_end", "message_end"] as const) {
    test(`OMP ${resultType} associates full SingleResult output by child id, not sibling index`, async () => {
      const text = "full child result ".repeat(100);
      const details = { results: [
        { id: "two", index: 0, agent: "scout", task: "second", exitCode: 0, output: text, truncated: false, requests: 4, tokens: 500 },
        { id: "one", index: 0, agent: "scout", task: "first", exitCode: 1, output: "child error", truncated: true },
      ] };
      const content = [{ type: "text", text: "complete parent report ".repeat(100) }];
      const terminal = resultType === "tool_execution_end"
        ? { type: resultType, toolCallId: "launch", result: { content, details } }
        : { type: resultType, message: { role: "toolResult", toolCallId: "launch", content, details } };
      const { events } = await drain(fromPiOmp(lines([
        { type: "tool_execution_start", toolCallId: "launch", toolName: "task", args: {} },
        lifecycle("one"), lifecycle("two"), lifecycle("two", "completed"), terminal,
      ])));
      const childResults = events.filter((event) => event["type"] === "tool_result" && event["id"] === "subagent:two");
      expect(childResults.at(-1)).toMatchObject({ ok: true, result: [{ type: "text", text }] });
      expect(events.find((event) => event["type"] === "tool_result" && event["id"] === "subagent:one"))
        .toMatchObject({ ok: false, result: [{ type: "text", text: "child error" }], resultTruncated: true });
      expect(events.find((event) => event["type"] === "tool_result" && event["id"] === "launch")!["result"]).toEqual(content);
      expect(events.filter((event) => event["type"] === "tool_call" && event["id"] === "subagent:two").at(-1)!["args"])
        .toMatchObject({ status: "completed", requests: 4, totalTokens: 500 });
    });
  }

  test("OMP enriches async batch children from exact-id terminal transcript responses", async () => {
    const one = "complete first child output ".repeat(100);
    const two = "complete second child output ".repeat(100);
    const { events } = await drain(fromPiOmp(lines([
      lifecycle("one"), lifecycle("two"), lifecycle("one", "completed"), lifecycle("two", "failed"),
      { type: "message_end", message: { role: "custom", customType: "async-result", content: "combined preview only",
        details: { jobs: [{ jobId: "one", type: "task" }, { jobId: "two", type: "task" }] } } },
      { type: "subagent_result", id: "two", messages: [
        { role: "user", content: "child prompt" },
        { role: "assistant", content: [{ type: "text", text: "earlier output" }] },
        { role: "toolResult", content: [{ type: "text", text: "tool-only output" }] },
        { role: "assistant", content: [{ type: "thinking", thinking: "private reasoning" }, { type: "text", text: two }] },
      ] },
      { type: "subagent_result", id: "one", messages: [{ role: "assistant", content: one }] },
      { type: "subagent_result", id: "one", messages: [{ role: "assistant", content: one }] },
      { type: "subagent_result", id: "one-2", messages: [{ role: "assistant", content: "unowned child" }] },
      { type: "subagent_result", id: "one", messages: [{ role: "toolResult", content: "not assistant output" }] },
    ])));
    const results = events.filter((event) => event["type"] === "tool_result");
    expect(results).toHaveLength(4);
    expect(results[2]).toMatchObject({ id: "subagent:two", ok: false, result: [{ type: "text", text: two }] });
    expect(results[3]).toMatchObject({ id: "subagent:one", ok: true, result: [{ type: "text", text: one }] });
    expect(events.some((event) => event["type"] === "text" || event["type"] === "reasoning")).toBe(false);
  });

  test("OMP retains bounded transcript text on killed children without inventing terminal status", async () => {
    const text = "salvaged child output 😀\n".repeat(50_000);
    const { events } = await drain(fromPiOmp(lines([
      lifecycle("one"),
      { type: "subagent_result", id: "one", truncated: true, messages: [
        { role: "assistant", content: [{ type: "text", text }] },
        { role: "assistant", content: [{ type: "toolCall", id: "last-tool", name: "read", arguments: {} }] },
      ] },
      lifecycle("one", "killed"),
    ])));
    expect(events.map((event) => event["type"])).toEqual(["tool_call", "tool_call", "tool_result"]);
    expect(events[1]!["args"]).toMatchObject({ status: "aborted" });
    expect(events[2]).toMatchObject({ id: "subagent:one", ok: false, resultTruncated: true });
    expect(new TextEncoder().encode(JSON.stringify(events[2]!["result"])).byteLength).toBeLessThanOrEqual(256 * 1024);
  });

  test("native task, wait and Agent parent results retain the existing JSON-byte bound", async () => {
    const text = "large result 😀\n".repeat(50_000);
    for (const name of ["task", "wait", "Agent", "Task"]) {
      const { events } = await drain(fromPiOmp(lines([
        { type: "tool_execution_start", toolCallId: "launch", toolName: name, args: {} },
        { type: "tool_execution_end", toolCallId: "launch", result: { content: [{ type: "text", text }] } },
      ])));
      const result = events.find((event) => event["type"] === "tool_result")!;
      expect(result["resultTruncated"]).toBe(true);
      expect(new TextEncoder().encode(JSON.stringify(result["result"])).byteLength).toBeLessThanOrEqual(256 * 1024);
    }
  });

  test("Claude Agent uses native launch id and isolates all parent_tool_use_id frames", async () => {
    const text = "complete child output ".repeat(100);
    const { events, result } = await drain(fromClaudeStreamJson(lines([
      { type: "assistant", parent_tool_use_id: null, message: { id: "parent", content: [
        { type: "tool_use", id: "launch", name: "Agent", input: { subagent_type: "Explore", prompt: "Inspect source" } },
      ] } },
      { type: "stream_event", parent_tool_use_id: "launch", event: { type: "message_start", message: { id: "child" } } },
      { type: "stream_event", parent_tool_use_id: "launch", event: { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "child delta" } } },
      { type: "assistant", parent_tool_use_id: "launch", message: { content: [{ type: "text", text: "child prose" }] } },
      { type: "system", subtype: "api_retry", parent_tool_use_id: "launch", error: { message: "child-only retry" } },
      { type: "user", parent_tool_use_id: "launch", message: { content: [{ type: "tool_result", tool_use_id: "child-tool", content: "hidden" }] } },
      { type: "result", parent_tool_use_id: "launch", subtype: "error", result: "not parent result" },
      { type: "user", parent_tool_use_id: null, message: { content: [{ type: "tool_result", tool_use_id: "launch", content: [{ type: "text", text }] }] } },
      { type: "assistant", parent_tool_use_id: null, message: { content: [{ type: "text", text: "parent answer" }] } },
      { type: "result", subtype: "success", result: "parent answer" },
    ])));
    expect(events.map((event) => event["type"])).toEqual(["tool_call", "tool_call", "tool_call", "tool_result", "tool_result", "text"]);
    expect(events[1]!["args"]).toMatchObject({ subagentId: "launch", parentToolCallId: "launch", agent: "Explore", task: "Inspect source", status: "running" });
    expect(events[2]!["args"]).toMatchObject({ status: "completed" });
    expect(events[3]).toMatchObject({ id: "subagent:launch", ok: true, result: [{ type: "text", text }] });
    expect(events[4]).toMatchObject({ id: "launch", result: [{ type: "text", text }] });
    expect(result).toBe("parent answer");
  });

  test("Claude child failure is local and a background launch ack is not terminal", async () => {
    const { events, result } = await drain(fromClaudeStreamJson(lines([
      { type: "assistant", message: { content: [
        { type: "tool_use", id: "failed", name: "Task", input: { prompt: "Fail" } },
        { type: "tool_use", id: "background", name: "Agent", input: { run_in_background: true, prompt: "Continue" } },
      ] } },
      { type: "user", message: { content: [
        { type: "tool_result", tool_use_id: "failed", is_error: true, content: "child failed" },
        { type: "tool_result", tool_use_id: "background", content: "launched" },
      ] } },
      { type: "result", subtype: "success", result: "parent survives" },
    ])));
    expect(events.find((event) => event["type"] === "tool_result" && event["id"] === "subagent:failed"))
      .toMatchObject({ ok: false, result: [{ type: "text", text: "child failed" }] });
    expect(events.filter((event) => event["type"] === "tool_call" && event["id"] === "subagent:background")).toHaveLength(1);
    expect(events.some((event) => event["type"] === "tool_result" && event["id"] === "subagent:background")).toBe(false);
    expect(result).toBe("parent survives");
  });

  test("OMP child result is the accepted yield, not rejected attempts or narration", async () => {
    const yielded = "FULL YIELDED RESULT\nsecond line";
    const emitted = JSON.stringify(yielded, null, 2);
    const { events } = await drain(fromPiOmp(lines([
      lifecycle("one"),
      { type: "subagent_result", id: "one", messages: [
        { role: "user", content: "child prompt" },
        { role: "assistant", content: [
          { type: "text", text: "I will submit now." },
          { type: "toolCall", id: "bad", name: "yield", arguments: { data: { wrong: true } } },
        ] },
        { role: "toolResult", toolCallId: "bad", toolName: "yield", isError: true,
          content: [{ type: "text", text: "Output does not match schema." }] },
        { role: "assistant", content: [
          { type: "text", text: "Retrying with the finished report." },
          { type: "toolCall", id: "good", name: "yield", arguments: { data: yielded } },
        ] },
        { role: "toolResult", toolCallId: "good", toolName: "yield", isError: false,
          content: [{ type: "text", text: "Result submitted." }], details: { status: "success", data: yielded } },
        { role: "assistant", content: [{ type: "text", text: "later fetched narration" }] },
      ] },
      lifecycle("one", "completed"),
    ])));
    expect(events.filter((event) => event["type"] === "tool_result" && event["id"] === "subagent:one")).toEqual([
      { type: "tool_result", id: "subagent:one", ok: true, summary: emitted,
        result: [{ type: "text", text: emitted }] },
    ]);
    expect(events.some((event) => event["type"] === "text" || event["type"] === "reasoning")).toBe(false);
  });

  test("OMP child result preserves a full yielded object", async () => {
    const data = { findings: ["alpha", "beta"], nested: { ok: true, count: 2 } };
    const { events } = await drain(fromPiOmp(lines([
      lifecycle("one"),
      { type: "subagent_result", id: "one", messages: [
        { role: "assistant", content: [
          { type: "text", text: "Payload follows." },
          { type: "toolCall", id: "good", name: "yield", arguments: { data } },
        ] },
        { role: "toolResult", toolCallId: "good", toolName: "yield", isError: false,
          content: [{ type: "text", text: "Result submitted." }], details: { status: "success", data } },
      ] },
      lifecycle("one", "completed"),
    ])));
    expect(events.find((event) => event["type"] === "tool_result" && event["id"] === "subagent:one"))
      .toMatchObject({ ok: true, result: [{ type: "text", text: JSON.stringify(data, null, 2) }] });
  });

  for (const transcriptFirst of [true, false]) {
    test(`OMP finalized details output is authoritative when the transcript is fetched ${transcriptFirst ? "first" : "later"}`, async () => {
      const finalized = "finalized child output\nsecond line";
      const transcript = { type: "subagent_result", id: "one", messages: [
        { role: "assistant", content: [
          { type: "text", text: "interim narration" },
          { type: "toolCall", id: "good", name: "yield", arguments: { data: "transcript fallback" } },
        ] },
        { role: "toolResult", toolCallId: "good", toolName: "yield", isError: false,
          content: [{ type: "text", text: "Result submitted." }], details: { status: "success", data: "transcript fallback" } },
      ] };
      const terminal = { type: "tool_execution_end", toolCallId: "launch", result: {
        content: [{ type: "text", text: "parent batch report" }],
        details: { results: [{ id: "one", index: 0, agent: "scout", task: "Inspect", exitCode: 0, output: finalized }] },
      } };
      const { events } = await drain(fromPiOmp(lines([
        lifecycle("one"), lifecycle("one", "completed"),
        ...(transcriptFirst ? [transcript] : []), terminal, ...(transcriptFirst ? [] : [transcript]),
      ])));
      const childResults = events.filter((event) => event["type"] === "tool_result" && event["id"] === "subagent:one");
      const authoritative = childResults.findIndex((event) => {
        const result = event["result"];
        return Array.isArray(result) &&
          result.some((block) => typeof block === "object" && block !== null &&
            (block as Record<string, unknown>)["text"] === finalized);
      });
      expect(authoritative).toBeGreaterThanOrEqual(0);
      expect(childResults.at(-1)).toMatchObject({ ok: true, result: [{ type: "text", text: finalized }] });
      expect(childResults.slice(authoritative + 1).some((event) => {
        const serialized = JSON.stringify(event);
        return serialized.includes("transcript fallback") || serialized.includes("interim narration");
      })).toBe(false);
    });
  }

  test("OMP child sections come from accepted yield toolResult details", async () => {
    const findings = ["first finding", "second finding"];
    const { events } = await drain(fromPiOmp(lines([
      lifecycle("one"),
      { type: "subagent_result", id: "one", messages: [
        { role: "assistant", content: [{ type: "toolCall", id: "s1", name: "yield",
          arguments: { type: ["findings"], data: findings[0] } }] },
        { role: "toolResult", toolCallId: "s1", toolName: "yield", isError: false,
          content: [{ type: "text", text: "Result submitted." }],
          details: { status: "success", type: ["findings"], data: findings[0] } },
        { role: "assistant", content: [
          { type: "text", text: "One section still to go." },
          { type: "toolCall", id: "s2", name: "yield", arguments: { type: ["findings"], data: findings[1] } },
        ] },
        { role: "toolResult", toolCallId: "s2", toolName: "yield", isError: false,
          content: [{ type: "text", text: "Result submitted." }],
          details: { status: "success", type: ["findings"], data: findings[1] } },
      ] },
      lifecycle("one", "killed"),
    ])));
    expect(events.find((event) => event["type"] === "tool_result" && event["id"] === "subagent:one"))
      .toMatchObject({ ok: false, result: [{ type: "text", text: JSON.stringify({ findings }, null, 2) }] });
  });

  test("OMP data-less section resolves the last report turn like the finalizer", async () => {
    const report = "REPORT FOR THE FINDINGS SECTION";
    const { events } = await drain(fromPiOmp(lines([
      lifecycle("one"),
      { type: "subagent_result", id: "one", messages: [
        { role: "assistant", stopReason: "stop", content: [{ type: "text", text: report }] },
        { role: "assistant", content: [{ type: "toolCall", id: "section", name: "yield",
          arguments: { type: ["findings"] } }] },
        { role: "toolResult", toolCallId: "section", toolName: "yield", isError: false,
          content: [{ type: "text", text: "Result submitted." }],
          details: { status: "success", type: ["findings"], useLastTurn: true } },
      ] },
      lifecycle("one", "completed"),
    ])));
    expect(events.find((event) => event["type"] === "tool_result" && event["id"] === "subagent:one"))
      .toMatchObject({ ok: true, result: [{ type: "text", text: JSON.stringify({ findings: report }, null, 2) }] });
  });

  test("OMP aborted last yield surfaces the finalized abort payload", async () => {
    const reason = "model gave up";
    const { events } = await drain(fromPiOmp(lines([
      lifecycle("one"),
      { type: "subagent_result", id: "one", messages: [
        { role: "assistant", content: [{ type: "toolCall", id: "abort", name: "yield",
          arguments: { error: reason } }] },
        { role: "toolResult", toolCallId: "abort", toolName: "yield", isError: false,
          content: [{ type: "text", text: `Task aborted: ${reason}` }],
          details: { status: "aborted", error: reason } },
      ] },
      lifecycle("one", "aborted"),
    ])));
    expect(events.find((event) => event["type"] === "tool_result" && event["id"] === "subagent:one"))
      .toMatchObject({ ok: false,
        result: [{ type: "text", text: JSON.stringify({ aborted: true, error: reason }, null, 2) }] });
  });

  test("OMP data-less finalize uses the preceding report turn, not tool-work narration", async () => {
    const { events } = await drain(fromPiOmp(lines([
      lifecycle("one"),
      { type: "subagent_result", id: "one", messages: [
        { role: "assistant", stopReason: "stop", content: [{ type: "text", text: "REPORT FROM THE FINISHED WORK" }] },
        { role: "assistant", content: [{ type: "toolCall", id: "final", name: "yield", arguments: { type: "result" } }] },
        { role: "toolResult", toolCallId: "final", toolName: "yield", isError: false,
          content: [{ type: "text", text: "Result submitted." }],
          details: { status: "success", type: "result", useLastTurn: true } },
      ] },
      lifecycle("one", "completed"),
    ])));
    expect(events.find((event) => event["type"] === "tool_result" && event["id"] === "subagent:one"))
      .toMatchObject({ ok: true, result: [{ type: "text", text: "REPORT FROM THE FINISHED WORK" }] });
  });

  test("OMP accepted data-less yield never falls back to tool-work narration", async () => {
    const { events } = await drain(fromPiOmp(lines([
      lifecycle("one"),
      { type: "subagent_result", id: "one", messages: [
        { role: "assistant", content: [
          { type: "text", text: "EARLIER NARRATION" },
          { type: "toolCall", id: "probe", name: "read", arguments: { path: "a" } },
        ] },
        { role: "toolResult", toolCallId: "probe", toolName: "read", isError: false,
          content: [{ type: "text", text: "file a" }] },
        { role: "assistant", content: [
          { type: "text", text: "TOOL-WORK NARRATION" },
          { type: "toolCall", id: "probe-two", name: "read", arguments: { path: "b" } },
        ] },
        { role: "toolResult", toolCallId: "probe-two", toolName: "read", isError: false,
          content: [{ type: "text", text: "file b" }] },
        { role: "assistant", content: [
          { type: "toolCall", id: "final", name: "yield", arguments: { type: "result" } },
        ] },
        { role: "toolResult", toolCallId: "final", toolName: "yield", isError: false,
          content: [{ type: "text", text: "Result submitted." }],
          details: { status: "success", type: "result", useLastTurn: true } },
      ] },
      lifecycle("one", "completed"),
    ])));
    const result = events.find((event) => event["type"] === "tool_result" && event["id"] === "subagent:one");
    expect(result).toMatchObject({ ok: true, summary: "completed" });
    expect(result).not.toHaveProperty("result");
    expect(JSON.stringify(events)).not.toContain("TOOL-WORK NARRATION");
  });

});

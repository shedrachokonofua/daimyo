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
    const calls = events.filter((e) => e["type"] === "tool_call").map((e) => e["id"]);
    const results = events.filter((e) => e["type"] === "tool_result").map((e) => e["id"]);
    expect(calls).toEqual(["call_1", "call_2", "call_3", "call_4", "call_5"]);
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

    test(`${adapter} does not expose ordinary tools`, async () => {
      for (const [name, args] of [["bash", {}], ["read", { path: "notes.txt" }], ["other", { path: "xd://mcp__browser_snapshot" }]] as const) {
        const event = await eventsFor(adapter, name, args, "ordinary output");
        expect(event).not.toHaveProperty("result");
        expect(event).not.toHaveProperty("resultTruncated");
      }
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

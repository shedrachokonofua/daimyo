/** Adapter tests: recorded JSONL streams map to the §13.4 vocabulary. */

import { describe, expect, test } from "bun:test";
import { fromClaudeStreamJson, fromCodexExecJson, fromPiOmp, type AdapterOutput } from "../src/adapters.ts";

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

describe("fromCodexExecJson", () => {
  test("maps thread/item events to the vocabulary", async () => {
    const { events, result } = await drain(
      fromCodexExecJson(fixtureLines(`${import.meta.dir}/../fixtures/codex-exec.jsonl`)),
    );
    expect(types(events)).toEqual([
      "reasoning",
      "tool_call",
      "tool_result",
      "tool_call",
      "tool_result",
      "file_change",
      "file_change",
      "text",
    ]);
    expect(events[1]).toMatchObject({ type: "tool_call", name: "exec" });
    expect(events[2]).toMatchObject({ type: "tool_result", ok: true });
    expect(events[3]).toMatchObject({ type: "tool_call", name: "git/log" });
    expect(events[5]).toMatchObject({ type: "file_change", path: "notes.md", kind: "create" });
    expect(events[6]).toMatchObject({ type: "file_change", path: "src/app.ts", kind: "modify" });
    expect(result).toBe("Repo contains docs, sdk, and examples directories.");
  });
});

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
});

describe("fromPiOmp", () => {
  test("maps session events to the vocabulary", async () => {
    const { events, result } = await drain(
      fromPiOmp(fixtureLines(`${import.meta.dir}/../fixtures/pi-omp.jsonl`)),
    );
    expect(types(events)).toEqual(["text", "tool_call", "tool_result", "reasoning", "tool_call", "tool_result"]);
    expect(events[0]).toEqual({ type: "text", text: "Hello, reviewing now." });
    expect(events[1]).toMatchObject({ type: "tool_call", id: "call_abc123", name: "bash" });
    expect(events[2]).toMatchObject({ type: "tool_result", id: "call_abc123", ok: true });
    expect(events[4]).toMatchObject({ type: "tool_call", id: "call_def456", name: "read" });
    expect(events[5]).toMatchObject({ type: "tool_result", id: "call_def456", ok: true });
    expect(result).toBe("Hello, reviewing now.");
  });
});

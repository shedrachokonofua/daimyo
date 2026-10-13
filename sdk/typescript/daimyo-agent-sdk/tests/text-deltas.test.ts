import { afterEach, beforeEach, describe, expect, spyOn, test } from "bun:test";
import { TextDeltaBatcher } from "../src/harness/text-deltas.ts";

let now = 0;
const timers = new Map<NodeJS.Timeout, { at: number; callback: () => void }>();
beforeEach(() => {
  now = 0;
  timers.clear();
  const schedule = (callback: () => void, delay?: number): NodeJS.Timeout => {
    const timer = {} as NodeJS.Timeout;
    timers.set(timer, { at: now + (delay ?? 0), callback });
    return timer;
  };
  spyOn(globalThis, "setTimeout").mockImplementation(
    Object.assign(schedule, { __promisify__: globalThis.setTimeout.__promisify__ }) as typeof globalThis.setTimeout,
  );
  spyOn(globalThis, "clearTimeout").mockImplementation((timer) => {
    timers.delete(timer as NodeJS.Timeout);
  });
});
afterEach(() => {
  spyOn(globalThis, "setTimeout").mockRestore();
  spyOn(globalThis, "clearTimeout").mockRestore();
});

async function advance(ms: number) {
  now += ms;
  for (const [timer, entry] of timers) {
    if (entry.at > now) continue;
    timers.delete(timer);
    entry.callback();
  }
  // Delivery is serialized on a promise chain after a timer fires.
  await Promise.resolve();
  await Promise.resolve();
}

function batcher() {
  const events: Record<string, unknown>[] = [];
  const deltas = new TextDeltaBatcher(async (event) => { events.push(event); });
  return { events, deltas };
}

function delta(text: string, offset: number, block = 0, msg = "message") {
  return { type: "text_delta", msg, block, kind: "text", offset, text };
}

describe("text delta batching", () => {
  test("each message/block has an immediate first fragment", async () => {
    const { events, deltas } = batcher();
    await deltas.push(delta("a", 0));
    await deltas.push(delta("b", 0, 1));
    await deltas.push(delta("c", 0, 0, "other"));
    expect(events).toEqual([delta("a", 0), delta("b", 0, 1), delta("c", 0, 0, "other")]);
    await deltas.finish();
  });

  test("coalesces subsequent fragments in the 50ms window preserving scalar offset", async () => {
    const { events, deltas } = batcher();
    await deltas.push(delta("😀", 0));
    await deltas.push(delta("bc", 1));
    await deltas.push(delta("é", 3));
    expect(events).toEqual([delta("😀", 0)]);
    await advance(49);
    expect(events).toHaveLength(1);
    await advance(1);
    expect(events).toEqual([delta("😀", 0), delta("bcé", 1)]);
    await deltas.push(delta("d", 4));
    expect(events).toHaveLength(2);
    await deltas.finish();
    expect(events[2]).toEqual(delta("d", 4));
  });

  test("flushes at 1024 UTF8 bytes, not characters", async () => {
    const { events, deltas } = batcher();
    await deltas.push(delta("a", 0));
    await deltas.push(delta("😀".repeat(255), 1));
    expect(events).toHaveLength(1);
    await deltas.push(delta("😀", 256));
    expect(events[1]).toEqual(delta("😀".repeat(256), 1));
    await deltas.finish();
  });

  test.each(["text", "reasoning"])("flushes only the matching block before its final %s", async (kind) => {
    const { events, deltas } = batcher();
    await deltas.push({ ...delta("a", 0), kind });
    await deltas.push({ ...delta("b", 1), kind });
    await deltas.push(delta("x", 0, 1));
    await deltas.push(delta("y", 1, 1));
    const final = { type: kind, msg: "message", block: 0, text: "ab" };
    await deltas.push(final);
    expect(events).toEqual([{ ...delta("a", 0), kind }, delta("x", 0, 1), { ...delta("b", 1), kind }, final]);
    await deltas.finish();
    expect(events[4]).toEqual(delta("y", 1, 1));
  });

  test.each([
    ["tool_args", "tool_call"],
    ["tool_output", "tool_result"],
  ])("flushes buffered %s before %s without a block address", async (kind, type) => {
    const { events, deltas } = batcher();
    const first = { ...delta("a", 0), kind };
    const buffered = { ...delta("b", 1), kind };
    await deltas.push(first);
    await deltas.push(buffered);
    await deltas.push(delta("x", 0, 1));
    await deltas.push(delta("y", 1, 1));
    const final = { type, id: "call", name: "tool" };
    await deltas.push(final);
    expect(events).toEqual([first, delta("x", 0, 1), buffered, delta("y", 1, 1), final]);
    await advance(50);
    expect(events).toHaveLength(5);
    await deltas.finish();
  });

  test("turn end flushes all blocks and cancels their timers", async () => {
    const { events, deltas } = batcher();
    await deltas.push(delta("a", 0));
    await deltas.push(delta("b", 1));
    await deltas.push(delta("x", 0, 1));
    await deltas.push(delta("y", 1, 1));
    await deltas.finish();
    expect(events).toEqual([delta("a", 0), delta("x", 0, 1), delta("b", 1), delta("y", 1, 1)]);
    await advance(50);
    expect(events).toHaveLength(4);
  });

  test("serializes timer delivery with final events", async () => {
    const events: Record<string, unknown>[] = [];
    const blocked = Promise.withResolvers<void>();
    const started = Promise.withResolvers<void>();
    const deltas = new TextDeltaBatcher(async (event) => {
      if (event["text"] === "b") {
        started.resolve();
        await blocked.promise;
      }
      events.push(event);
    });
    await deltas.push(delta("a", 0));
    await deltas.push(delta("b", 1));
    await advance(50);
    await started.promise;
    const final = { type: "text", msg: "message", block: 0, text: "ab" };
    const delivered = deltas.push(final);
    expect(events).toEqual([delta("a", 0)]);
    blocked.resolve();
    await delivered;
    expect(events).toEqual([delta("a", 0), delta("b", 1), final]);
    await deltas.finish();
  });
});

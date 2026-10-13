import { describe, expect, test } from "bun:test";
import { fromPiOmp } from "../src/adapters.ts";
import type { Invocation, Turn } from "../src/harness/drivers.ts";
import { createOmpSession } from "../src/harness/omp-session.ts";
import type { SessionProtocol } from "../src/harness/session-protocol.ts";

const first: Turn = { prompt: "first", persist: true };
const invocation: Invocation = {
  argv: ["omp", "-p", "--mode", "json", "--model", "daimyo/model", "--cwd", "/workspace", "--session-dir", "/state/sessions", "--auto-approve"],
  env: { PI_CODING_AGENT_DIR: "/state/omp", DAIMYO_MODEL_API_KEY: "placeholder" },
  cwd: "/workspace",
  stdin: "first",
};
const file = "/state/sessions/2026-10-13_uuid.jsonl";

type ProtocolContext = {
  protocol: SessionProtocol;
  sent: Record<string, unknown>[];
  send: (message: unknown) => void;
};

function setup(turn = first, command = invocation): ProtocolContext {
  const protocol = createOmpSession(command, turn);
  const sent: Record<string, unknown>[] = [];
  const send = (message: unknown) => { sent.push(message as Record<string, unknown>); };
  protocol.start(turn, send);
  return { protocol, sent, send };
}

function handshake(context: ProtocolContext) {
  context.protocol.receive({ type: "ready", protocolVersion: 1, supportedProtocolVersions: [1, 2] }, context.send);
  return context.protocol.receive({ type: "response", id: "daimyo-state", command: "get_state", success: true, data: { sessionId: "uuid", sessionFile: file } }, context.send);
}

describe("omp persistent RPC protocol", () => {
  test("converts print/json invocation without changing environment or cwd", () => {
    const { protocol } = setup();
    expect(protocol.invocation.argv).toEqual(["omp", "--model", "daimyo/model", "--cwd", "/workspace", "--session-dir", "/state/sessions", "--auto-approve", "--mode", "rpc"]);
    expect(protocol.invocation.env).toBe(invocation.env);
    expect(protocol.invocation.cwd).toBe(invocation.cwd);
    expect(protocol.invocation.stdin).toBe("");
    expect(invocation.argv).toContain("-p");
  });

  test("holds the first prompt until session FILE discovery; runs two turns in one protocol", () => {
    const context = setup();
    expect(context.sent).toEqual([]);
    expect(handshake(context)).toEqual({ lines: [{ type: "session", id: file }] });
    expect(context.sent).toEqual([
      { id: "daimyo-state", type: "get_state" },
      { id: "daimyo-prompt-1", type: "prompt", message: "first" },
    ]);
    expect(context.protocol.receive({ type: "response", id: "daimyo-prompt-1", command: "prompt", success: true }, context.send)).toEqual({});
    expect(context.protocol.receive({ type: "message_end", message: { role: "assistant", content: [] } }, context.send).done).toBeUndefined();
    const retryEnd = { type: "agent_end", isTerminal: false, messages: [] };
    expect(context.protocol.receive(retryEnd, context.send)).toEqual({ lines: [retryEnd] });
    const end = { type: "agent_end", messages: [] };
    expect(context.protocol.receive(end, context.send)).toEqual({ lines: [end], done: true });
    context.protocol.start({ prompt: "second", persist: true, resume: file }, context.send);
    expect(context.sent.at(-1)).toEqual({ id: "daimyo-prompt-2", type: "prompt", message: "second" });
    expect(context.protocol.receive({ type: "response", id: "daimyo-prompt-1", success: false, error: "stale" }, context.send)).toEqual({});
    expect(context.protocol.receive(end, context.send).done).toBe(true);
    expect(context.sent.filter((message) => message["type"] === "get_state")).toHaveLength(1);
  });

  test("passes native deltas through to fromPiOmp on both turns", async () => {
    const context = setup();
    handshake(context);
    for (let turn = 1; turn <= 2; turn += 1) {
      if (turn === 2) context.protocol.start({ prompt: "second", persist: true }, context.send);
      const native = [
        { type: "message_start", message: { role: "assistant", id: `answer-${turn}` } },
        { type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "hello " } },
        { type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: "world" } },
        { type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "hello world" }] } },
        { type: "agent_end", messages: [] },
      ];
      const normalized: Record<string, unknown>[] = [];
      for (const message of native) {
        const received = context.protocol.receive(message, context.send);
        expect(received.lines?.[0]).toBe(message);
        normalized.push(...(received.lines ?? []));
      }
      const output = [];
      for await (const frame of fromPiOmp((async function* () { yield* normalized; })())) output.push(frame);
      const deltas = output.filter((frame) => frame.frame === "event" && frame.event.type === "text_delta");
      expect(deltas).toHaveLength(2);
      expect(deltas.map((frame) => frame.frame === "event" ? frame.event["text"] : undefined)).toEqual(["hello ", "world"]);
    }
  });

  test("aborts the active turn and waits for agent_end before admitting another", () => {
    const context = setup();
    expect(context.protocol.interrupt(context.send)).toBe(false);
    handshake(context);
    expect(context.protocol.interrupt(context.send)).toBe(true);
    expect(context.sent.at(-1)).toEqual({ id: "daimyo-abort-1", type: "abort" });
    expect(context.protocol.receive({ type: "response", id: "daimyo-abort-1", command: "abort", success: true }, context.send)).toEqual({});
    expect(context.protocol.receive({ type: "agent_end" }, context.send).done).toBe(true);
    expect(context.protocol.interrupt(context.send)).toBe(false);
    context.protocol.start({ prompt: "after abort", persist: true }, context.send);
    expect(context.sent.at(-1)?.["message"]).toBe("after abort");
  });

  test("reconstructs a crashed CLI using the discovered transcript path, not UUID", () => {
    const context = setup();
    const nativeId = handshake(context).lines?.[0]?.["id"] as string;
    const resumed: Turn = { prompt: "continue after crash", persist: true, resume: nativeId };
    const command = { ...invocation, argv: [...invocation.argv, "--resume", "uuid"] };
    const restarted = setup(resumed, command);
    expect(restarted.protocol.invocation.argv.slice(-4)).toEqual(["--mode", "rpc", "--resume", file]);
    expect(restarted.protocol.invocation.argv).not.toContain("uuid");
    expect(restarted.sent).toEqual([]);
    handshake(restarted);
    expect(restarted.sent.at(-1)?.["message"]).toBe("continue after crash");
  });

  test("accepts equals-mode flags and replaces equals-resume with the exact file", () => {
    const { protocol } = setup({ ...first, resume: file }, { ...invocation, argv: ["omp", "--print", "--mode=json", "--resume=uuid", "--no-title"] });
    expect(protocol.invocation.argv).toEqual(["omp", "--no-title", "--mode", "rpc", "--resume", file]);
  });

  test("fails startup without a durable file and correlates RPC failures", () => {
    const context = setup();
    context.protocol.receive({ type: "ready" }, context.send);
    expect(context.protocol.receive({ type: "response", id: "daimyo-state", success: true, data: { sessionId: "uuid" } }, context.send)).toEqual({ done: true, error: "omp: RPC session did not provide a resumable session file" });
    expect(context.sent).toHaveLength(1);
    const next = setup();
    handshake(next);
    expect(next.protocol.receive({ type: "response", success: false, error: "unrelated" }, next.send)).toEqual({});
    expect(next.protocol.receive({ type: "response", id: "daimyo-prompt-1", success: false, error: "admission failed" }, next.send)).toEqual({ done: true, error: "omp: admission failed" });
  });
});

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
  const state = context.protocol.receive({ type: "response", id: "daimyo-state", command: "get_state", success: true, data: { sessionId: "uuid", sessionFile: file } }, context.send);
  context.protocol.receive({ type: "response", id: "daimyo-subagent-subscription", command: "set_subagent_subscription", success: true, data: { level: "progress" } }, context.send);
  return state;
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

  test("a prompt is accepted only when the runtime acknowledges it", async () => {
    const protocol = createOmpSession(invocation, first);
    const sent: Record<string, unknown>[] = [];
    const send = (message: unknown) => { sent.push(message as Record<string, unknown>); };
    const started = protocol.start(first, send);
    expect(started?.accepted).toBeDefined();
    let accepted = false;
    void started!.accepted!.then(() => { accepted = true; });
    // A written prompt is not yet an admitted one: the runtime has not
    // acknowledged it, so a completion may not be receipted.
    await Promise.resolve();
    expect(accepted).toBe(false);
    protocol.receive({ type: "ready", protocolVersion: 1, supportedProtocolVersions: [1] }, send);
    protocol.receive({ type: "response", id: "daimyo-state", command: "get_state", success: true, data: { sessionId: "uuid", sessionFile: file } }, send);
    protocol.receive({ type: "response", id: "daimyo-subagent-subscription", command: "set_subagent_subscription", success: true, data: { level: "progress" } }, send);
    expect(sent.some((message) => message["type"] === "prompt")).toBe(true);
    await Promise.resolve();
    expect(accepted).toBe(false);
    protocol.receive({ type: "response", id: "daimyo-prompt-1", command: "prompt", success: true }, send);
    await started!.accepted!;
    expect(accepted).toBe(true);
  });

  test("holds the first prompt until session FILE discovery; runs two turns in one protocol", () => {
    const context = setup();
    expect(context.sent).toEqual([]);
    expect(handshake(context)).toEqual({ lines: [{ type: "session", id: file }] });
    expect(context.sent).toEqual([
      { id: "daimyo-state", type: "get_state" },
      { id: "daimyo-subagent-subscription", type: "set_subagent_subscription", level: "progress" },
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
  test("requires successful progress acknowledgement before exposing the initial prompt", () => {
    const context = setup();
    context.protocol.receive({ type: "ready" }, context.send);
    context.protocol.receive({ type: "response", id: "daimyo-state", success: true, data: { sessionFile: file } }, context.send);
    expect(context.sent.some((command) => command["type"] === "prompt")).toBe(false);
    expect(context.protocol.receive({ type: "response", id: "daimyo-subagent-subscription", success: true, data: { level: "events" } }, context.send)).toEqual({ done: true, error: "omp: RPC did not acknowledge subagent progress subscription" });
    expect(context.sent.some((command) => command["type"] === "prompt")).toBe(false);
  });

  test("background jobs survive terminal settle and foreground interrupt", () => {
    const context = setup();
    handshake(context);
    const bg = { type: "subagent_lifecycle", payload: { id: "bg-child", parentToolCallId: "task-call", agent: "worker", status: "started", detached: true } };
    const fg = { type: "subagent_lifecycle", payload: { id: "fg-child", parentToolCallId: "task-call-2", agent: "worker", status: "started" } };
    expect(context.protocol.receive(bg, context.send).lines).toEqual([bg]);
    expect(context.protocol.receive(fg, context.send).lines).toEqual([fg]);
    const end = { type: "agent_end", isTerminal: true, messages: [] };
    // Terminal settle cancels only the foreground child; the detached job runs on.
    expect(context.protocol.receive(end, context.send).done).toBeUndefined();
    const fgCancel = context.sent.find((command) => command["type"] === "cancel_subagent" && command["subagentId"] === "fg-child")!;
    expect(fgCancel).toBeDefined();
    expect(context.sent.some((command) => command["type"] === "cancel_subagent" && command["subagentId"] === "bg-child")).toBe(false);
    expect(context.protocol.receive({ type: "response", id: fgCancel["id"], success: true, data: { cancelled: true } }, context.send)).toEqual({ lines: [end], done: true });
    // A late foreground frame never enters the next turn.
    expect(context.protocol.receive({ type: "subagent_progress", payload: { progress: { id: "fg-child", status: "aborted" } } }, context.send)).toEqual({});
    // The next turn starts; a foreground interrupt preserves the surviving
    // background job, and so does that turn's terminal settle.
    context.protocol.start({ prompt: "second", persist: true }, context.send);
    context.protocol.interrupt(context.send);
    expect(context.sent.some((command) => command["type"] === "cancel_subagent" && command["subagentId"] === "bg-child")).toBe(false);
    const end2 = { type: "agent_end", isTerminal: true, messages: [] };
    // No foreground child remains to cancel, so the interrupted turn settles
    // at once; the background job is untouched.
    expect(context.protocol.receive(end2, context.send)).toEqual({ lines: [end2], done: true });
  });

  test("interrupt preserves a detached background child running past its parent tool call", () => {
    const context = setup();
    handshake(context);
    const child = { type: "subagent_lifecycle", payload: { id: "detached-child", parentToolCallId: "task-call", agent: "worker", status: "started", detached: true } };
    expect(context.protocol.receive(child, context.send).lines).toEqual([child]);
    // Native task has returned while its detached child keeps running.
    context.protocol.receive({ type: "tool_execution_end", toolCallId: "task-call" }, context.send);
    context.protocol.interrupt(context.send);
    // Foreground interrupt aborts the turn, not the session's detached job.
    expect(context.sent.some((command) => command["type"] === "cancel_subagent")).toBe(false);
    expect(context.sent.some((command) => command["type"] === "abort")).toBe(true);
    const end = { type: "agent_end", isTerminal: true, messages: [] };
    expect(context.protocol.receive(end, context.send)).toEqual({ lines: [end], done: true });
    // The detached job survives into the next turn: its frames still route.
    context.protocol.start({ prompt: "next human turn", persist: true }, context.send);
    expect(context.protocol.receive(child, context.send).lines).toEqual([child]);
  });

  test("a default session keeps its turn open until native background results arrive", () => {
    const context = setup();
    handshake(context);
    const pause = { type: "agent_end", awaitingAsyncWork: true, isTerminal: false };
    expect(context.protocol.receive(pause, context.send)).toEqual({});
    expect(() => context.protocol.start({ prompt: "too early", persist: true }, context.send)).toThrow();
    const result = { type: "message_end", message: { role: "assistant", content: [{ type: "text", text: "child finished" }] } };
    expect(context.protocol.receive(result, context.send).lines).toEqual([result]);
    const end = { type: "agent_end", isTerminal: true };
    expect(context.protocol.receive(end, context.send)).toEqual({ lines: [end], done: true });
  });

  test("an enabled session closes an async pause and accepts the next human turn", () => {
    const context = setup(first, { ...invocation, env: { ...invocation.env, DAIMYO_JOB_GENERATION: "generation-1" } });
    handshake(context);
    const pause = { type: "agent_end", awaitingAsyncWork: true, isTerminal: false };
    expect(context.protocol.receive(pause, context.send)).toEqual({ lines: [pause], done: true });
    expect(() => context.protocol.start({ prompt: "second human", persist: true }, context.send)).not.toThrow();
    expect(context.sent.at(-1)?.["message"]).toBe("second human");
  });

  test("normal parent completion closes remaining children, but scheduling pauses do not", () => {
    const context = setup();
    handshake(context);
    context.protocol.receive({ type: "subagent_progress", payload: { progress: { id: "child", status: "running" } } }, context.send);
    expect(context.protocol.receive({ type: "agent_end", isTerminal: false }, context.send).done).toBeUndefined();
    expect(context.sent.some((command) => command["type"] === "cancel_subagent")).toBe(false);
    expect(context.protocol.receive({ type: "agent_end", isTerminal: true }, context.send).done).toBeUndefined();
    const cancellation = context.sent.at(-1)!;
    expect(cancellation["type"]).toBe("cancel_subagent");
    expect(context.protocol.receive({ type: "response", id: cancellation["id"], success: false }, context.send)).toEqual({ done: true, error: "omp: native child cancellation failed" });
  });
  test("batch child terminal transcripts settle within their owning turn, not the next human turn", () => {
    const context = setup();
    handshake(context);
    for (const id of ["batch-a", "batch-b"]) {
      context.protocol.receive({ type: "subagent_lifecycle", payload: { id, status: "started" } }, context.send);
      context.protocol.receive({ type: "subagent_lifecycle", payload: { id, status: "completed" } }, context.send);
    }
    const reads = context.sent.filter((command) => command["type"] === "get_subagent_messages");
    expect(reads.map((command) => command["subagentId"])).toEqual(["batch-a", "batch-b"]);
    // Duplicate terminal progress must not issue another transcript read.
    context.protocol.receive({ type: "subagent_progress", payload: { progress: { id: "batch-a", status: "completed" } } }, context.send);
    expect(context.sent.filter((command) => command["type"] === "get_subagent_messages")).toHaveLength(2);
    const end = { type: "agent_end", isTerminal: true };
    expect(context.protocol.receive(end, context.send).done).toBeUndefined();
    const messages = [{ role: "assistant", content: [{ type: "text", text: "child final result" }] }];
    expect(context.protocol.receive({ type: "response", id: reads[0]!["id"], success: true, data: { messages } }, context.send)).toEqual({ lines: [{ type: "subagent_result", id: "batch-a", messages }] });
    expect(context.protocol.receive({ type: "response", id: reads[1]!["id"], success: true, data: { messages } }, context.send)).toEqual({ lines: [{ type: "subagent_result", id: "batch-b", messages }, end], done: true });
    context.protocol.start({ prompt: "next", persist: true }, context.send);
    expect(context.protocol.receive({ type: "subagent_progress", payload: { progress: { id: "batch-b", status: "completed" } } }, context.send)).toEqual({});
    expect(context.protocol.receive({ type: "subagent_event", payload: { id: "foreign", event: { type: "text_delta", text: "must not become parent" } } }, context.send)).toEqual({});
  });

  test("a missing terminal child transcript preserves native completion without inventing output", () => {
    const context = setup();
    handshake(context);
    const childEnd = { type: "subagent_lifecycle", payload: { id: "child", status: "failed" } };
    expect(context.protocol.receive(childEnd, context.send).lines).toEqual([childEnd]);
    const read = context.sent.at(-1)!;
    const end = { type: "agent_end", isTerminal: true };
    expect(context.protocol.receive(end, context.send).done).toBeUndefined();
    expect(context.protocol.receive({ type: "response", id: read["id"], success: false, error: "transcript unavailable" }, context.send)).toEqual({ lines: [end], done: true });
  });
});

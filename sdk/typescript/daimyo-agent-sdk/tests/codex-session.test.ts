import { describe, expect, spyOn, test } from "bun:test";
import { fromCodexExecJson } from "../src/adapters.ts";
import { createCodexSession } from "../src/harness/codex-session.ts";
import type { Invocation, Turn } from "../src/harness/drivers.ts";

const initial: Turn = { prompt: "first", persist: true };
const invocation: Invocation = {
  argv: ["codex", "exec", "--json", "--skip-git-repo-check", "--cd", "/workspace", "--sandbox", "read-only", "-"],
  cwd: "/workspace", env: { CODEX_HOME: "/state/codex", DAIMYO_MODEL_API_KEY: "grant" }, stdin: "first",
};
function harness(turn = initial, launch = invocation) {
  const protocol = createCodexSession(launch, turn);
  const sent: Record<string, unknown>[] = [];
  const send = (message: unknown) => { sent.push(message as Record<string, unknown>); };
  const receive = (message: Record<string, unknown>) => protocol.receive(message, send);
  const notify = (method: string, params: Record<string, unknown>) => receive({ method, params: { threadId: "thread", turnId: "turn", ...params } });
  const ready = () => {
    protocol.start(turn, send);
    receive({ id: 0, result: {} });
    receive({ id: 1, result: { thread: { id: "thread" } } });
    receive({ id: 2, result: { turn: { id: "turn" } } });
  };
  return { protocol, sent, send, receive, notify, ready };
}

describe("Codex 0.125.0 app-server session", () => {
  test("preserves config, env and cwd, replacing only exec-specific flags", () => {
    const launch = { ...invocation, argv: [...invocation.argv.slice(0, -1), "-c", 'model_provider="daimyo"', "--disable", "shell_tool", "--output-schema", "/schema.json", "-"] };
    const h = harness(initial, launch);
    expect(h.protocol.invocation).toEqual({ ...launch, stdin: "", argv: ["codex", "app-server", "--listen", "stdio://", "-c", 'model_provider="daimyo"', "--disable", "shell_tool"] });
    expect(launch.argv).toContain("exec");
  });

  test("handshakes once and executes two turns on one thread with per-turn schema", () => {
    const schema = { type: "object", properties: { answer: { type: "string" } } };
    const h = harness({ ...initial, outputSchema: schema });
    h.protocol.start({ ...initial, outputSchema: schema }, h.send);
    expect(h.sent).toEqual([{ id: 0, method: "initialize", params: { clientInfo: { name: "daimyo", title: "Daimyo", version: "1.0.0" } } }]);
    h.receive({ id: 0, result: {} });
    expect(h.sent[1]).toEqual({ method: "initialized" });
    expect(h.sent[2]).toMatchObject({ id: 1, method: "thread/start", params: { cwd: "/workspace", sandbox: "read-only", approvalPolicy: "never", ephemeral: false, experimentalRawEvents: false, persistExtendedHistory: false } });
    expect(h.receive({ id: 1, result: { thread: { id: "thread" } } }).lines).toEqual([{ type: "thread.started", thread_id: "thread" }]);
    expect(h.receive({ method: "thread/started", params: { thread: { id: "thread" } } }).lines).toEqual([]);
    expect(h.sent[3]).toEqual({ id: 2, method: "turn/start", params: { threadId: "thread", cwd: "/workspace", approvalPolicy: "never", sandboxPolicy: { type: "readOnly", access: { type: "fullAccess" }, networkAccess: false }, input: [{ type: "text", text: "first", text_elements: [] }], outputSchema: schema } });
    h.receive({ id: 2, result: { turn: { id: "turn" } } });
    expect(h.notify("turn/started", { turn: { id: "turn" } }).lines).toEqual([{ type: "turn.started" }]);
    h.notify("thread/tokenUsage/updated", { tokenUsage: { last: { inputTokens: 10, cachedInputTokens: 3, outputTokens: 2 } } });
    expect(h.notify("turn/completed", { turn: { id: "turn", status: "completed", error: null } })).toEqual({ done: true, lines: [{ type: "turn.completed", usage: { input_tokens: 10, cached_input_tokens: 3, output_tokens: 2 } }] });
    h.protocol.start({ prompt: "second", persist: true }, h.send);
    expect(h.sent[4]).toMatchObject({ id: 3, method: "turn/start", params: { threadId: "thread", input: [{ type: "text", text: "second", text_elements: [] }], outputSchema: null } });
    h.receive({ id: 3, result: { turn: { id: "turn2" } } });
    expect(h.notify("turn/completed", { turn: { id: "turn", status: "completed" } })).toEqual({});
    expect(h.notify("turn/completed", { turn: { id: "turn2", status: "completed" }, turnId: "turn2" }).done).toBe(true);
  });

  test("agent and tool output deltas use scalar offsets and final addresses", () => {
    const h = harness(); h.ready();
    expect(h.notify("item/agentMessage/delta", { itemId: "answer", delta: "\u{1f600}" }).lines).toEqual([{ type: "_text_delta", msg: "answer", block: 0, kind: "text", offset: 0, delta: "\u{1f600}" }]);
    expect(h.notify("item/agentMessage/delta", { itemId: "answer", delta: "ok" }).lines?.[0]?.offset).toBe(1);
    expect(h.notify("item/completed", { item: { type: "agentMessage", id: "answer", text: "\u{1f600}ok" } }).lines).toEqual([{ type: "item.completed", item: { type: "agent_message", id: "answer", msg: "answer", block: 0, text: "\u{1f600}ok" } }]);
    expect(h.notify("item/commandExecution/outputDelta", { itemId: "cmd", delta: "out" }).lines).toEqual([{ type: "_text_delta", msg: "cmd", block: 0, kind: "tool_output", offset: 0, delta: "out" }]);
    expect(h.notify("item/completed", { item: { type: "commandExecution", id: "cmd", command: "pwd", status: "completed", aggregatedOutput: "out", exitCode: 0 } }).lines).toEqual([{ type: "item.completed", item: { type: "command_execution", id: "cmd", msg: "cmd", block: 0, command: "pwd", status: "completed", aggregated_output: "out", exit_code: 0 } }]);
  });

  test("reasoning summary and raw content have disjoint stable blocks and finals", () => {
    const h = harness(); h.ready();
    expect(h.notify("item/reasoning/summaryTextDelta", { itemId: "reason", summaryIndex: 0, delta: "summary" }).lines?.[0]).toMatchObject({ msg: "reason", block: 0, kind: "reasoning", offset: 0 });
    expect(h.notify("item/reasoning/textDelta", { itemId: "reason", contentIndex: 0, delta: "raw" }).lines?.[0]).toMatchObject({ msg: "reason", block: 1, kind: "reasoning", offset: 0 });
    expect(h.notify("item/reasoning/summaryTextDelta", { itemId: "reason", summaryIndex: 1, delta: "next" }).lines?.[0]?.block).toBe(2);
    expect(h.notify("item/reasoning/summaryTextDelta", { itemId: "reason", summaryIndex: 0, delta: "!" }).lines?.[0]?.offset).toBe(7);
    expect(h.notify("item/completed", { item: { type: "reasoning", id: "reason", summary: ["summary!", "next"], content: ["raw"] } }).lines).toEqual([
      { type: "item.completed", item: { type: "reasoning", id: "reason", msg: "reason", block: 0, text: "summary!" } },
      { type: "item.completed", item: { type: "reasoning", id: "reason", msg: "reason", block: 2, text: "next" } },
      { type: "item.completed", item: { type: "reasoning", id: "reason", msg: "reason", block: 1, text: "raw" } },
    ]);
  });

  test("cancel requests the active native turn and completion ends it", () => {
    const h = harness();
    expect(h.protocol.interrupt(h.send)).toBe(false);
    h.protocol.start(initial, h.send);
    expect(h.protocol.interrupt(h.send)).toBe(false);
    h.receive({ id: 0, result: {} }); h.receive({ id: 1, result: { thread: { id: "thread" } } });
    h.receive({ id: 2, result: { turn: { id: "turn" } } });
    expect(h.protocol.interrupt(h.send)).toBe(true);
    expect(h.sent.at(-1)).toEqual({ id: 3, method: "turn/interrupt", params: { threadId: "thread", turnId: "turn" } });
    expect(h.receive({ id: 3, result: {} }).done).toBeUndefined();
    expect(h.notify("turn/completed", { turn: { id: "turn", status: "interrupted" } }).done).toBe(true);
    expect(h.protocol.interrupt(h.send)).toBe(false);
  });

  test("resumes a saved thread instead of starting a replacement", () => {
    const h = harness({ ...initial, resume: "saved" }, { ...invocation, argv: [...invocation.argv.slice(0, -1), "resume", "saved", "-"] });
    h.protocol.start({ ...initial, resume: "saved" }, h.send); h.receive({ id: 0, result: {} });
    expect(h.sent.at(-1)).toMatchObject({ method: "thread/resume", params: { threadId: "saved", excludeTurns: true, sandbox: "read-only", persistExtendedHistory: false } });
    expect(h.receive({ id: 1, result: { thread: { id: "saved" } } }).lines).toEqual([{ type: "thread.started", thread_id: "saved" }]);
    expect(h.sent.at(-1)).toMatchObject({ method: "turn/start", params: { threadId: "saved" } });
  });

  test("tool grants retain no-sandbox policy for thread and turn", () => {
    const h = harness(initial, { ...invocation, argv: ["codex", "exec", "--dangerously-bypass-approvals-and-sandbox", "-"] }); h.ready();
    expect(h.sent[2]).toMatchObject({ params: { sandbox: "danger-full-access", approvalPolicy: "never" } });
    expect(h.sent[3]).toMatchObject({ params: { sandboxPolicy: { type: "dangerFullAccess" }, approvalPolicy: "never" } });
  });

  test.each(["initialize", "thread/start", "turn/start", "turn/interrupt"])("propagates %s request errors", method => {
    const h = harness(); h.protocol.start(initial, h.send);
    let id = 0;
    if (method !== "initialize") { h.receive({ id: 0, result: {} }); id = 1; }
    if (method === "turn/start" || method === "turn/interrupt") { h.receive({ id: 1, result: { thread: { id: "thread" } } }); id = 2; }
    if (method === "turn/interrupt") { h.receive({ id: 2, result: { turn: { id: "turn" } } }); h.protocol.interrupt(h.send); id = 3; }
    expect(h.receive({ id, error: { code: -32000, message: "denied" } })).toEqual({ lines: [{ type: "error", message: `${method}: denied` }], error: `codex: ${method}: denied`, done: true });
  });

  test("server errors and failed turns propagate while retry notifications remain live", () => {
    const h = harness(); h.ready();
    expect(h.notify("error", { error: { message: "retry" }, willRetry: true })).toEqual({ lines: [{ type: "error", message: "retry" }] });
    expect(h.notify("error", { error: { message: "fatal" }, willRetry: false })).toEqual({ lines: [{ type: "error", message: "fatal" }], error: "codex: fatal", done: true });
    const other = harness(); other.ready();
    expect(other.notify("turn/completed", { turn: { id: "turn", status: "failed", error: { message: "provider failed" } } }).error).toBe("codex: provider failed");
  });

  test("normalizes file, MCP and web items without losing tool metadata", () => {
    const h = harness(); h.ready();
    expect(h.notify("item/completed", { item: { type: "fileChange", id: "patch", status: "completed", changes: [{ path: "a", kind: { type: "add" }, diff: "a" }, { path: "b", kind: { type: "delete" }, diff: "b" }] } }).lines?.[0]).toMatchObject({ item: { type: "file_change", changes: [{ path: "a", kind: "add" }, { path: "b", kind: "delete" }] } });
    expect(h.notify("item/completed", { item: { type: "mcpToolCall", id: "mcp", server: "srv", tool: "read", arguments: { key: 1 }, status: "completed", result: {}, error: null } }).lines?.[0]).toMatchObject({ item: { type: "mcp_tool_call", server: "srv", tool: "read", arguments: { key: 1 }, status: "completed" } });
    expect(h.notify("item/completed", { item: { type: "webSearch", id: "web", query: "query" } }).lines?.[0]).toMatchObject({ item: { type: "web_search", query: "query" } });
  });

  test("preserves tool starts for interruption bookkeeping", () => {
    const h = harness(); h.ready();
    expect(h.notify("item/started", { item: { type: "commandExecution", id: "cmd", command: "sleep 60", status: "inProgress", aggregatedOutput: null, exitCode: null } }).lines).toEqual([{ type: "item.started", item: { type: "command_execution", id: "cmd", msg: "cmd", block: 0, command: "sleep 60", status: "inProgress", aggregated_output: null, exit_code: null } }]);
    expect(h.notify("item/started", { item: { type: "mcpToolCall", id: "mcp", server: "srv", tool: "read", arguments: {}, status: "inProgress" } }).lines?.[0]).toMatchObject({ type: "item.started", item: { type: "mcp_tool_call", id: "mcp", server: "srv", tool: "read" } });
    expect(h.notify("item/started", { item: { type: "agentMessage", id: "answer", text: "" } })).toEqual({});
  });

  test("rejects unsupported server requests rather than hanging", () => {
    const h = harness(); h.ready();
    expect(h.receive({ id: "server-1", method: "item/commandExecution/requestApproval", params: {} }).done).toBe(true);
    expect(h.sent.at(-1)).toEqual({ id: "server-1", error: { code: -32601, message: "Unsupported server request: item/commandExecution/requestApproval" } });
  });
  test.each([false, true])("two assistant items preserve both finals, including omitted first completion (%s)", async (omitFirst) => {
    const h = harness(); h.ready();
    const transcript = (await Bun.file(`${import.meta.dir}/../fixtures/codex-two-messages.jsonl`).text()).trim().split("\n").map(line => JSON.parse(line) as Record<string, unknown>);
    const lines: Record<string, unknown>[] = [];
    for (const notification of transcript) {
      const params = notification.params as Record<string, unknown>;
      const item = params.item as Record<string, unknown> | undefined;
      if (omitFirst && notification.method === "item/completed" && item?.id === "msg_A") continue;
      const output = h.receive(notification);
      if (notification.method === "item/started" && item?.id === "msg_B" && omitFirst) {
        expect(output.lines).toEqual([{ type: "item.completed", item: { type: "agent_message", id: "msg_A", msg: "msg_A", block: 0, text: "one\ntwo\nthree\nfour\nfive\nsix\nseven\neight\nnine\nten\neleven\ntwelve\nthirteen\nfourteen\nfifteen\nsixteen\nseventeen\neighteen\n" } }]);
      }
      lines.push(...output.lines ?? []);
    }
    async function* feed() { yield* lines; }
    const events: Record<string, unknown>[] = [];
    let result: unknown;
    for await (const output of fromCodexExecJson(feed())) {
      if (output.frame === "event") events.push(output.event);
      else result = output.result;
    }
    const finals = events.filter(event => event.type === "text");
    expect(finals.map(event => [event.msg, event.block])).toEqual([["msg_A", 0], ["msg_B", 0]]);
    for (const final of finals) {
      const streamed = events.filter(event => event.type === "text_delta" && event.msg === final.msg);
      expect(streamed.every(event => event.block === final.block)).toBe(true);
      expect(final.text).toBe(streamed.map(event => event.text).join(""));
    }
    expect(events.indexOf(finals[0]!)).toBeLessThan(events.findIndex(event => event.msg === "msg_B"));
    expect(finals.map(event => event.text).join("")).toStartWith("one\ntwo\nthree\n");
    expect(finals.map(event => event.text).join("")).toEndWith("thirty\n\nDONE");
    expect(result).toBe(finals[1]!.text);
  });

  test("a tool start closes orphaned text before tool events and drops late completion", () => {
    const h = harness(); h.ready();
    h.notify("item/agentMessage/delta", { itemId: "msg_A", delta: "before tool" });
    const output = h.notify("item/started", { item: { type: "commandExecution", id: "cmd", command: "pwd", status: "inProgress" } });
    expect(output.lines?.map(line => (line.item as Record<string, unknown>).type)).toEqual(["agent_message", "command_execution"]);
    expect(output.lines?.[0]).toMatchObject({ item: { msg: "msg_A", block: 0, text: "before tool" } });
    const debug = spyOn(console, "error").mockImplementation(() => {});
    const warn = spyOn(console, "warn").mockImplementation(() => {});
    try {
      expect(h.notify("item/completed", { item: { type: "agentMessage", id: "msg_A", text: "before tool" } })).toEqual({});
      expect(debug).toHaveBeenCalledWith(expect.stringContaining("msg_A"));
      expect(h.notify("item/completed", { item: { type: "agentMessage", id: "msg_A", text: "different" } })).toEqual({});
      expect(warn).toHaveBeenCalledWith(expect.stringContaining("msg_A"));
    } finally { debug.mockRestore(); warn.mockRestore(); }
    h.notify("item/agentMessage/delta", { itemId: "msg_B", delta: "after tool" });
    expect(h.notify("turn/completed", { turn: { id: "turn", status: "completed" } }).lines).toEqual([
      { type: "item.completed", item: { type: "agent_message", id: "msg_B", msg: "msg_B", block: 0, text: "after tool" } },
      { type: "turn.completed", usage: {} },
    ]);
  });

  test.each(["reasoning", "unknownFutureItem"])("%s start preserves orphaned text even without mapped start events", type => {
    const h = harness(); h.ready();
    h.notify("item/agentMessage/delta", { itemId: "msg_A", delta: "earlier" });
    expect(h.notify("item/started", { item: { type, id: "next" } }).lines?.[0]).toMatchObject({ item: { msg: "msg_A", text: "earlier" } });
  });

  test.each(["interrupted", "failed"])("%s turns do not finalize unfinished deltas", status => {
    const h = harness(); h.ready();
    h.notify("item/agentMessage/delta", { itemId: "msg_A", delta: "partial" });
    const output = h.notify("turn/completed", { turn: { id: "turn", status } });
    expect(output.lines?.some(line => line.type === "item.completed")).toBe(false);
  });

  test("native completions stay authoritative and recovery state is per turn", () => {
    const h = harness(); h.ready();
    h.notify("item/agentMessage/delta", { itemId: "native", delta: "provisional" });
    expect(h.notify("item/completed", { item: { type: "agentMessage", id: "native", text: "authoritative" } }).lines?.[0]).toMatchObject({ item: { msg: "native", text: "authoritative" } });
    h.notify("item/agentMessage/delta", { itemId: "reused", delta: "first turn" });
    h.notify("turn/completed", { turn: { id: "turn", status: "completed" } });
    h.protocol.start({ prompt: "second", persist: true }, h.send);
    h.receive({ id: 3, result: { turn: { id: "turn2" } } });
    expect(h.notify("item/agentMessage/delta", { turnId: "turn2", itemId: "reused", delta: "second turn" }).lines?.[0]).toMatchObject({ msg: "reused", offset: 0 });
    expect(h.notify("item/completed", { turnId: "turn2", item: { type: "agentMessage", id: "reused", text: "second turn" } }).lines?.[0]).toMatchObject({ item: { msg: "reused", text: "second turn" } });
    expect(h.notify("turn/completed", { turnId: "turn2", turn: { id: "turn2", status: "completed" } }).lines).toEqual([{ type: "turn.completed", usage: {} }]);
  });

  test("an unknown done ID completes the sole open message at its delta address", async () => {
    const h = harness(); h.ready();
    const lines: Record<string, unknown>[] = [];
    lines.push(...h.notify("item/agentMessage/delta", { itemId: "stream-id", delta: "provisional" }).lines ?? []);
    const completion = h.notify("item/completed", { item: { type: "agentMessage", id: "done-id", text: "authoritative" } });
    expect(completion.lines).toEqual([{ type: "item.completed", item: { type: "agent_message", id: "done-id", msg: "stream-id", block: 0, text: "authoritative" } }]);
    lines.push(...completion.lines ?? []);
    const terminal = h.notify("turn/completed", { turn: { id: "turn", status: "completed" } });
    expect(terminal.lines).toEqual([{ type: "turn.completed", usage: {} }]);
    lines.push(...terminal.lines ?? []);
    async function* feed() { yield* lines; }
    const outputs = await Array.fromAsync(fromCodexExecJson(feed()));
    const finals = outputs.filter(output => output.frame === "event" && output.event.type === "text");
    expect(finals).toEqual([{ frame: "event", event: { type: "text", msg: "stream-id", block: 0, text: "authoritative" } }]);
    expect(outputs.at(-1)).toEqual({ frame: "result", result: "authoritative" });
  });

  test("unknown completions with zero or multiple open messages remain their own messages", () => {
    const h = harness(); h.ready();
    expect(h.notify("item/completed", { item: { type: "agentMessage", id: "standalone", text: "alone" } }).lines?.[0]).toMatchObject({ item: { msg: "standalone", text: "alone" } });
    h.notify("item/agentMessage/delta", { itemId: "A", delta: "a" });
    h.notify("item/agentMessage/delta", { itemId: "B", delta: "b" });
    expect(h.notify("item/completed", { item: { type: "agentMessage", id: "unknown", text: "separate" } }).lines?.[0]).toMatchObject({ item: { msg: "unknown", text: "separate" } });
    expect(h.notify("turn/completed", { turn: { id: "turn", status: "completed" } }).lines?.length).toBe(3);
  });

  test("a known distinct item is not reconciled to an open message", () => {
    const h = harness(); h.ready();
    h.notify("item/started", { item: { type: "agentMessage", id: "known", text: "" } });
    h.notify("item/agentMessage/delta", { itemId: "open", delta: "streamed" });
    expect(h.notify("item/completed", { item: { type: "agentMessage", id: "known", text: "different message" } }).lines?.[0]).toMatchObject({ item: { msg: "known", text: "different message" } });
    expect(h.notify("turn/completed", { turn: { id: "turn", status: "completed" } }).lines?.[0]).toMatchObject({ item: { msg: "open", text: "streamed" } });
  });
});

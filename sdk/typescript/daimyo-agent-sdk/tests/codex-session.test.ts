import { describe, expect, test } from "bun:test";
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
});

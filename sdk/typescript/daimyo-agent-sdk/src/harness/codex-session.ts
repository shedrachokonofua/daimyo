import type { Invocation, Turn } from "./drivers.ts";
import type { SessionProtocol } from "./session-protocol.ts";

type RecordValue = Record<string, unknown>;
type Send = (message: unknown) => void;
const record = (value: unknown): RecordValue =>
  typeof value === "object" && value !== null ? value as RecordValue : {};
const text = (value: unknown): string => typeof value === "string" ? value : "";

/** Codex 0.125.0 app-server stdio protocol; config remains in CODEX_HOME.
 * Wire schemas: openai/codex rust-v0.125.0 codex-rs/app-server-protocol/schema/typescript/v2.
 */
export function createCodexSession(invocation: Invocation, initialTurn: Turn): SessionProtocol {
  const argv = [invocation.argv[0]!, "app-server", "--listen", "stdio://"];
  let cwd = invocation.cwd;
  let sandbox = "read-only";
  let approvalPolicy = "never";
  for (let i = 1; i < invocation.argv.length; i++) {
    const arg = invocation.argv[i]!;
    const value = () => {
      const next = invocation.argv[++i];
      if (next === undefined) throw new Error(`codex: missing value for ${arg}`);
      return next;
    };
    if (arg === "exec" || arg === "--json" || arg === "--skip-git-repo-check" || arg === "--ephemeral" || arg === "-") continue;
    if (arg === "resume") { value(); continue; }
    if (arg === "--output-schema") { value(); continue; }
    if (arg === "--cd" || arg === "-C") { cwd = value(); continue; }
    if (arg === "--sandbox" || arg === "-s") { sandbox = value(); continue; }
    if (arg === "--dangerously-bypass-approvals-and-sandbox") { sandbox = "danger-full-access"; approvalPolicy = "never"; continue; }
    if (arg === "--ask-for-approval" || arg === "-a") { approvalPolicy = value(); continue; }
    if (arg === "--model" || arg === "-m") { argv.push("-c", `model=${JSON.stringify(value())}`); continue; }
    if (arg === "-c" || arg === "--config" || arg === "--enable" || arg === "--disable") { argv.push(arg, value()); continue; }
    if (arg.startsWith("--config=") || arg.startsWith("--enable=") || arg.startsWith("--disable=")) { argv.push(arg); continue; }
    throw new Error(`codex: unsupported exec argument ${arg}`);
  }
  const sandboxPolicy: RecordValue = sandbox === "danger-full-access" ? { type: "dangerFullAccess" }
    : sandbox === "read-only" ? { type: "readOnly", access: { type: "fullAccess" }, networkAccess: false }
    : sandbox === "workspace-write" ? { type: "workspaceWrite", writableRoots: [cwd], readOnlyAccess: { type: "fullAccess" }, networkAccess: false, excludeTmpdirEnvVar: false, excludeSlashTmp: false }
    : (() => { throw new Error(`codex: unsupported sandbox ${sandbox}`); })();
  let nextId = 0;
  let initialized = false;
  let initializing = false;
  let threadId: string | undefined;
  let publishedThread: string | undefined;
  let turnId: string | undefined;
  let pendingTurn: Turn | undefined;
  let active = false;
  const requests = new Map<number, string>();
  const offsets = new Map<string, number>();
  let usage: RecordValue = {};
  const request = (method: string, params: RecordValue, send: Send) => {
    const id = nextId++;
    requests.set(id, method);
    send({ id, method, params });
  };
  const beginTurn = (send: Send) => {
    if (!pendingTurn || !threadId) return;
    const turn = pendingTurn;
    pendingTurn = undefined;
    request("turn/start", { threadId, input: [{ type: "text", text: turn.prompt, text_elements: [] }], cwd, approvalPolicy, sandboxPolicy, outputSchema: turn.outputSchema ?? null }, send);
  };
  const beginThread = (send: Send) => {
    const common = { cwd, approvalPolicy, sandbox, persistExtendedHistory: false };
    if (initialTurn.resume !== undefined) request("thread/resume", { ...common, threadId: initialTurn.resume, excludeTurns: true }, send);
    else request("thread/start", { ...common, ephemeral: !initialTurn.persist, experimentalRawEvents: false }, send);
  };
  const fail = (message: string) => {
    active = false;
    pendingTurn = undefined;
    turnId = undefined;
    return { lines: [{ type: "error", message }], error: `codex: ${message}`, done: true };
  };
  const sessionLine = (id: string): RecordValue[] => {
    if (publishedThread === id) return [];
    publishedThread = id;
    return [{ type: "thread.started", thread_id: id }];
  };
  return {
    invocation: { ...invocation, argv, cwd, stdin: "" },
    start(turn, send) {
      if (active) throw new Error("codex: a turn is already active");
      active = true;
      pendingTurn = turn;
      turnId = undefined;
      offsets.clear();
      usage = {};
      if (threadId) beginTurn(send);
      else if (initialized) beginThread(send);
      else if (!initializing) {
        initializing = true;
        request("initialize", { clientInfo: { name: "daimyo", title: "Daimyo", version: "1.0.0" } }, send);
      }
    },
    receive(message, send) {
      if (typeof message.method === "string" && message.id !== undefined) {
        send({ id: message.id, error: { code: -32601, message: `Unsupported server request: ${message.method}` } });
        return fail(`Unsupported server request: ${message.method}`);
      }
      if (typeof message.id === "number") {
        const method = requests.get(message.id);
        if (!method) return {};
        requests.delete(message.id);
        if (message.error !== undefined) return fail(`${method}: ${text(record(message.error).message) || JSON.stringify(message.error)}`);
        const result = record(message.result);
        if (method === "initialize") {
          initialized = true;
          send({ method: "initialized" });
          beginThread(send);
        } else if (method === "thread/start" || method === "thread/resume") {
          threadId = text(record(result.thread).id);
          if (!threadId) return fail(`${method}: missing thread id`);
          beginTurn(send);
          return { lines: sessionLine(threadId) };
        } else if (method === "turn/start" && active) {
          turnId = text(record(result.turn).id) || turnId;
          if (!turnId) return fail("turn/start: missing turn id");
        }
        return {};
      }
      const method = text(message.method);
      const params = record(message.params);
      if (params.threadId !== undefined && params.threadId !== threadId) return {};
      if (method === "thread/started") {
        const id = text(record(params.thread).id);
        return id && (!threadId || id === threadId) ? { lines: sessionLine(id) } : {};
      }
      if (!active) return {};
      if (turnId && params.turnId !== undefined && params.turnId !== turnId) return {};
      if (method === "turn/started") {
        turnId = text(record(params.turn).id);
        return { lines: [{ type: "turn.started" }] };
      }
      if (method === "error") {
        const message = text(record(params.error).message) || "app-server error";
        if (params.willRetry === true) return { lines: [{ type: "error", message }] };
        return fail(message);
      }
      if (method === "thread/tokenUsage/updated") {
        const last = record(record(params.tokenUsage).last);
        usage = { input_tokens: last.inputTokens, cached_input_tokens: last.cachedInputTokens, output_tokens: last.outputTokens };
        return {};
      }
      if (method === "turn/completed") {
        const turn = record(params.turn);
        if (turnId && turn.id !== turnId) return {};
        if (turn.status === "failed" || turn.error) return fail(text(record(turn.error).message) || "turn failed");
        active = false;
        turnId = undefined;
        return { lines: [{ type: "turn.completed", usage }], done: true };
      }
      const id = text(params.itemId);
      let kind: string | undefined;
      let block = 0;
      if (method === "item/agentMessage/delta") kind = "text";
      if (method === "item/commandExecution/outputDelta") kind = "tool_output";
      // Interleave summary/content indices so both namespaces have stable, disjoint addresses.
      if (method === "item/reasoning/summaryTextDelta") { kind = "reasoning"; block = Number(params.summaryIndex) * 2; }
      if (method === "item/reasoning/textDelta") { kind = "reasoning"; block = Number(params.contentIndex) * 2 + 1; }
      if (kind && id && typeof params.delta === "string") {
        const key = JSON.stringify([id, block]);
        const offset = offsets.get(key) ?? 0;
        let length = 0;
        for (const _ of params.delta) length++;
        offsets.set(key, offset + length);
        return { lines: [{ type: "_text_delta", msg: id, block, kind, offset, delta: params.delta }] };
      }
      if (method !== "item/completed" && method !== "item/started") return {};
      const item = record(params.item);
      const itemId = text(item.id);
      if (method === "item/started" && (item.type === "agentMessage" || item.type === "reasoning")) return {};
      const completed = (normalized: RecordValue) => ({ type: method === "item/started" ? "item.started" : "item.completed", item: { ...normalized, id: itemId, msg: itemId, block: 0 } });
      if (item.type === "agentMessage") return { lines: [completed({ type: "agent_message", text: item.text })] };
      if (item.type === "reasoning") {
        const lines: RecordValue[] = [];
        for (const [field, parity] of [["summary", 0], ["content", 1]] as const) {
          const parts = Array.isArray(item[field]) ? item[field] as unknown[] : [];
          parts.forEach((part, index) => lines.push({ type: "item.completed", item: { type: "reasoning", id: itemId, msg: itemId, block: index * 2 + parity, text: part } }));
        }
        return { lines };
      }
      if (item.type === "commandExecution") return { lines: [completed({ type: "command_execution", command: item.command, status: item.status, aggregated_output: item.aggregatedOutput, exit_code: item.exitCode })] };
      if (item.type === "fileChange") return { lines: [completed({ type: "file_change", status: item.status, changes: (Array.isArray(item.changes) ? item.changes : []).map(value => { const change = record(value); return { path: change.path, kind: typeof change.kind === "string" ? change.kind : record(change.kind).type }; }) })] };
      if (item.type === "mcpToolCall") return { lines: [completed({ ...item, type: "mcp_tool_call" })] };
      if (item.type === "webSearch") return { lines: [completed({ type: "web_search", query: item.query })] };
      return {};
    },
    interrupt(send) {
      if (!active || !threadId || !turnId) return false;
      request("turn/interrupt", { threadId, turnId }, send);
      return true;
    },
  };
}

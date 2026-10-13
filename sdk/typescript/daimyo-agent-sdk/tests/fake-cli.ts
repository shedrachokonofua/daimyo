/**
 * A stand-in for a harness CLI in runner tests.
 *
 * Appends one JSON line `{argv, stdin, env, at}` to `$FAKE_CLI_RECORD`,
 * prints the recorded stream at `$FAKE_CLI_TRANSCRIPT`, and exits with
 * `$FAKE_CLI_EXIT` (default 0). `$FAKE_CLI_SLEEP_MS` delays before printing,
 * for cancellation tests. With `$FAKE_CLI_HOLD_MS`, a prompt containing
 * `[hold]` prints the transcript's first line (the session id) and holds that
 * long before the rest, like a CLI busy in a tool. With `$FAKE_CLI_TERM_MS`,
 * SIGTERM takes that long to exit (a CLI flushing its transcript) and then
 * appends `{exitedAt}` to `$FAKE_CLI_RECORD.exits`. With
 * `$FAKE_CLI_MODEL_CALL` it first POSTs one Anthropic Messages request to
 * `$ANTHROPIC_BASE_URL`, as Claude Code would. `$FAKE_CLI_LINGER_MS` keeps it
 * running that long after the transcript, like a CLI that has answered but
 * waits on a background shell.
 * Session invocations instead accept multiple prompts and interrupt messages.
 * `$FAKE_CLI_CONTROL_FILE` contains `{transcript, holdMs}` and is reread for
 * each turn; each prompt record also includes `pid` to distinguish reuse.
 */

import { appendFileSync, readFileSync } from "node:fs";
import { createInterface } from "node:readline";
import { join } from "node:path";

const record = process.env["FAKE_CLI_RECORD"];
const termMs = Number(process.env["FAKE_CLI_TERM_MS"] ?? "0");
if (termMs > 0) {
  process.on("SIGTERM", () => {
    setTimeout(() => {
      if (record) appendFileSync(`${record}.exits`, `${JSON.stringify({ exitedAt: Date.now() })}\n`);
      process.exit(143);
    }, termMs);
  });
}
// Session CLIs stay alive across prompts; one-shot replay below is unchanged.
const argv = process.argv.slice(2);
const persistentKind = argv.includes("app-server") ? "codex" : argv.includes("rpc") ? "omp" : argv.includes("--input-format") ? "claude" : undefined;
if (persistentKind !== undefined) {
  const emit = (message: unknown) => process.stdout.write(`${JSON.stringify(message)}\n`);
  const controls = () => {
    const file = process.env["FAKE_CLI_CONTROL_FILE"];
    return file ? JSON.parse(readFileSync(file, "utf8")) as { transcript: string; holdMs: number } : { transcript: process.env["FAKE_CLI_TRANSCRIPT"]!, holdMs: Number(process.env["FAKE_CLI_HOLD_MS"] ?? "0") };
  };
  const transcriptLines = () => readFileSync(controls().transcript, "utf8").trim().split("\n").filter(Boolean).map((line) => JSON.parse(line));
  const initial = transcriptLines();
  const session = initial.find((line) => line.session_id || line.thread_id || line.type === "session");
  let nativeId = session?.session_id ?? session?.thread_id ?? session?.id ?? "fake-session";
  const sessionFile = join(process.cwd(), "native-session.jsonl");
  let turnId = "";
  let active = false;
  let generation = 0;
  let pending: NodeJS.Timeout | undefined;
  const finish = (interrupted = false) => {
    clearTimeout(pending);
    if (!active) return;
    active = false;
    if (persistentKind === "claude") emit({ type: "result", subtype: "success", session_id: nativeId, result: interrupted ? "interrupted" : "" });
    else if (persistentKind === "omp") emit({ type: "agent_end", messages: [] });
    else emit({ method: "turn/completed", params: { threadId: nativeId, turn: { id: turnId, status: interrupted ? "interrupted" : "completed", error: null } } });
  };
  const nativeItem = (item: Record<string, unknown>) => {
    const type = item["type"];
    if (type === "agent_message") return { type: "agentMessage", id: item["id"] ?? "answer", text: item["text"] };
    if (type === "command_execution") return { type: "commandExecution", id: item["id"], command: item["command"], aggregatedOutput: item["aggregated_output"], exitCode: item["exit_code"], status: item["status"] };
    if (type === "reasoning") return { type: "reasoning", id: item["id"], summary: [item["text"]], content: [] };
    if (type === "file_change") return { ...item, type: "fileChange" };
    if (type === "mcp_tool_call") return { ...item, type: "mcpToolCall" };
    return item;
  };
  const replay = (lines: Array<Record<string, unknown>>) => {
    for (const line of lines) {
      if (persistentKind === "claude") {
        emit(line);
        if (line["type"] === "result") active = false;
      } else if (persistentKind === "omp") {
        if (line["type"] !== "session" && line["type"] !== "agent_settled" && line["type"] !== "agent_end") emit(line);
      } else {
        if (line["type"] === "item.started" || line["type"] === "item.completed") emit({ method: line["type"] === "item.started" ? "item/started" : "item/completed", params: { threadId: nativeId, turnId, item: nativeItem(line["item"] as Record<string, unknown>) } });
        else if (line["type"] === "error") emit({ method: "error", params: { threadId: nativeId, turnId, error: { message: line["message"] }, willRetry: false } });
      }
    }
  };
  const begin = (prompt: string, id?: unknown) => {
    generation++;
    const current = generation;
    active = true;
    turnId = `fake-turn-${generation}`;
    if (persistentKind === "omp") appendFileSync(sessionFile, `${JSON.stringify({ prompt })}\n`);
    if (record) {
      const env: Record<string, string> = {};
      for (const [key, value] of Object.entries(process.env)) if (value !== undefined && /^(ANTHROPIC_|CLAUDE_|CODEX_|MCP_|PI_|DAIMYO_|DISABLE_|HOME$|TMPDIR$)/.test(key)) env[key] = value;
      appendFileSync(record, `${JSON.stringify({ argv, stdin: prompt, pid: process.pid, cwd: process.cwd(), env, at: Date.now() })}\n`);
    }
    if (persistentKind === "omp") emit({ type: "response", command: "prompt", id, success: true });
    if (persistentKind === "codex") {
      emit({ id, result: { turn: { id: turnId } } });
      emit({ method: "turn/started", params: { threadId: nativeId, turn: { id: turnId } } });
    }
    const lines = transcriptLines();
    const hold = controls().holdMs;
    const held = hold > 0 && prompt.includes("[hold]");
    const holdLines = Number(process.env["FAKE_CLI_HOLD_LINES"] ?? "1");
    const deliver = () => {
      if (current !== generation || !active) return;
      replay(held ? lines.slice(0, holdLines) : lines);
      if (held) pending = setTimeout(() => { if (current === generation && active) { replay(lines.slice(holdLines)); finish(); } }, hold);
      else finish();
    };
    const delay = Number(process.env["FAKE_CLI_SLEEP_MS"] ?? "0");
    if (delay > 0) pending = setTimeout(deliver, delay);
    else deliver();
  };
  if (persistentKind === "omp") emit({ type: "ready" });
  await new Promise<void>((resolve) => {
    const reader = createInterface({ input: process.stdin, crlfDelay: Infinity });
    reader.on("close", resolve);
    reader.on("line", (raw) => {
      const message = JSON.parse(raw);
      if (persistentKind === "claude") {
        if (message.type === "user") begin(typeof message.message.content === "string" ? message.message.content : message.message.content.map((block: { text: string }) => block.text).join(""));
        else if (message.type === "control_request" && message.request.subtype === "interrupt") {
          emit({ type: "control_response", response: { subtype: "success", request_id: message.request_id, response: {} } });
          finish(true);
        }
      } else if (persistentKind === "omp") {
        if (message.type === "get_state") emit({ type: "response", command: "get_state", id: message.id, success: true, data: { sessionFile, sessionId: nativeId } });
        else if (message.type === "prompt") begin(message.message, message.id);
        else if (message.type === "abort") { emit({ type: "response", command: "abort", id: message.id, success: true }); finish(true); }
      } else {
        if (message.method === "initialize") emit({ id: message.id, result: {} });
        else if (message.method === "thread/start" || message.method === "thread/resume") {
          if (message.method === "thread/resume") nativeId = message.params.threadId;
          emit({ id: message.id, result: { thread: { id: nativeId } } });
        } else if (message.method === "turn/start") begin(message.params.input[0].text, message.id);
        else if (message.method === "turn/interrupt") { emit({ id: message.id, result: {} }); finish(true); }
      }
    });
  });
  process.exit(Number(process.env["FAKE_CLI_EXIT"] ?? "0"));
}
const stdin = await Bun.stdin.text();
if (record) {
  const env: Record<string, string> = {};
  for (const [key, value] of Object.entries(process.env)) {
    // `MCP_` covers Claude Code's `MCP_TOOL_TIMEOUT`, which the runner raises
    // so a tool call parked on an approval is not cut short (§9.4).
    if (value !== undefined && /^(ANTHROPIC_|CLAUDE_|CODEX_|MCP_|PI_|DAIMYO_|DISABLE_|HOME$|TMPDIR$)/.test(key)) env[key] = value;
  }
  appendFileSync(record, `${JSON.stringify({ argv: process.argv.slice(2), stdin, cwd: process.cwd(), env, at: Date.now() })}\n`);
}
if (process.env["FAKE_CLI_MODEL_CALL"]) {
  await fetch(`${process.env["ANTHROPIC_BASE_URL"]}/v1/messages`, { method: "POST", body: JSON.stringify({ model: "m", messages: [] }) });
}
const sleep = Number(process.env["FAKE_CLI_SLEEP_MS"] ?? "0");
if (sleep > 0) await Bun.sleep(sleep);
const transcript = process.env["FAKE_CLI_TRANSCRIPT"];
const hold = Number(process.env["FAKE_CLI_HOLD_MS"] ?? "0");
if (transcript) {
  const text = readFileSync(transcript, "utf-8");
  if (hold > 0 && stdin.includes("[hold]")) {
    const holdLines = Number(process.env["FAKE_CLI_HOLD_LINES"] ?? "1");
    const lines = text.split("\n");
    const firstPart = lines.slice(0, holdLines).join("\n") + "\n";
    const rest = lines.slice(holdLines).join("\n");
    process.stdout.write(firstPart);
    await Bun.sleep(hold);
    process.stdout.write(rest);
  } else {
    process.stdout.write(text);
  }
}
const linger = Number(process.env["FAKE_CLI_LINGER_MS"] ?? "0");
if (linger > 0) await Bun.sleep(linger);
process.exit(Number(process.env["FAKE_CLI_EXIT"] ?? "0"));

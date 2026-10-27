import { appendFileSync, existsSync, readFileSync, watch } from "node:fs";
import { createInterface } from "node:readline";

// A live, line-oriented CLI: normal turn boundaries never close stdout.
const kind = process.env["SESSION_CLI_KIND"]!;
const record = process.env["SESSION_CLI_RECORD"]!;
const argv = process.argv.slice(2);
const resumeIndex = argv.indexOf("--resume");
let session = resumeIndex < 0 ? (kind === "omp" ? `${process.cwd()}/native-session.jsonl` : "native-session") : argv[resumeIndex + 1]!;
let resumed = resumeIndex >= 0;
let sequence = 0;
let active: { prompt: string; text: string; id: string; item: string } | undefined;
appendFileSync(record, `${JSON.stringify({ type: "spawn", pid: process.pid })}\n`);
const emit = (message: unknown) => process.stdout.write(`${JSON.stringify(message)}\n`);
const reply = (id: unknown, result: unknown = {}) => emit({ id, result });
const log = (type: string) => appendFileSync(record, `${JSON.stringify({ type, pid: process.pid })}\n`);

function finish(interrupted = false) {
  const turn = active;
  if (!turn) return;
  active = undefined;
  if (kind === "claude-code") {
    if (!interrupted) emit({ type: "assistant", message: { id: turn.item, role: "assistant", content: [{ type: "text", text: turn.text }] } });
    emit({ type: "result", subtype: "success", session_id: session, result: interrupted ? "interrupted" : turn.text });
  } else if (kind === "omp") {
    if (!interrupted) emit({ type: "message_end", message: { role: "assistant", responseId: turn.item, content: [{ type: "text", text: turn.text }] } });
    emit({ type: "agent_end", messages: [] });
  } else {
    if (!interrupted) emit({ method: "item/completed", params: { threadId: session, turnId: turn.id, item: { type: "agentMessage", id: turn.item, text: turn.text } } });
    emit({ method: "turn/completed", params: { threadId: session, turn: { id: turn.id, status: interrupted ? "interrupted" : "completed", error: null } } });
  }
}

function begin(prompt: string, requestId?: unknown) {
  if (active) throw new Error("overlapping CLI turns");
  sequence++;
  const id = `turn-${sequence}`;
  const item = `message-${sequence}`;
  const text = `${resumed ? `resumed ${session}: ` : ""}answer ${prompt}`;
  active = { prompt, text, id, item };
  if (kind === "omp") appendFileSync(session, `${JSON.stringify({ prompt })}\n`);
  log("turn");
  if (kind === "claude-code") {
    emit({ type: "system", subtype: "init", session_id: session });
    emit({ type: "stream_event", event: { type: "message_start", message: { id: item, role: "assistant", content: [] } } });
    emit({ type: "stream_event", event: { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } } });
    emit({ type: "stream_event", event: { type: "content_block_delta", index: 0, delta: { type: "text_delta", text } } });
  } else if (kind === "omp") {
    emit({ type: "response", command: "prompt", id: requestId, success: true });
    emit({ type: "message_start", message: { role: "assistant", responseId: item, content: [] } });
    emit({ type: "message_update", assistantMessageEvent: { type: "text_delta", contentIndex: 0, delta: text } });
  } else {
    reply(requestId, { turn: { id } });
    emit({ method: "turn/started", params: { threadId: session, turn: { id } } });
    emit({ method: "item/agentMessage/delta", params: { threadId: session, turnId: id, itemId: item, delta: text } });
  }
  release();
}

// The consumer releases a boundary explicitly after observing live output,
// by writing the prompt into the gate file. The directory watch delivers
// that promptly, but a watch on some filesystems never fires at all, which
// stalls the turn until the test's own timeout kills the process. The poll
// is the backstop: a missed event still ends the turn within 50 ms, and a
// turn that is genuinely held never matches the gate.
function release() {
  const gate = process.env["SESSION_CLI_GATE"]!;
  if (!active || !existsSync(gate) || readFileSync(gate, "utf8") !== active.prompt) return;
  if (active.prompt.includes("[crash]")) { process.stderr.write("fixture crash\n"); process.exit(23); }
  if (!active.prompt.includes("[hold]")) finish();
}
watch(process.cwd(), release);
setInterval(release, 50).unref();

if (kind === "omp") emit({ type: "ready" });
createInterface({ input: process.stdin, crlfDelay: Infinity }).on("line", (line) => {
  const message = JSON.parse(line);
  if (kind === "claude-code") {
    if (message.type === "user") begin(typeof message.message.content === "string" ? message.message.content : message.message.content.map((block: { text: string }) => block.text).join(""));
    else if (message.type === "control_request" && message.request.subtype === "interrupt") {
      log("interrupt");
      emit({ type: "control_response", response: { subtype: "success", request_id: message.request_id, response: {} } });
      finish(true);
    }
  } else if (kind === "omp") {
    if (message.type === "get_state") emit({ type: "response", command: "get_state", id: message.id, success: true, data: { sessionFile: session, sessionId: "omp-session-id" } });
    else if (message.type === "set_subagent_subscription") emit({ type: "response", command: "set_subagent_subscription", id: message.id, success: true, data: { level: message.level } });
    else if (message.type === "prompt") begin(message.message, message.id);
    else if (message.type === "abort") {
      log("interrupt");
      emit({ type: "response", command: "abort", id: message.id, success: true });
      finish(true);
    }
  } else {
    if (message.method === "initialize") reply(message.id);
    else if (message.method === "thread/start" || message.method === "thread/resume") {
      if (message.method === "thread/resume") { session = message.params.threadId; resumed = true; }
      reply(message.id, { thread: { id: session } });
    } else if (message.method === "turn/start") begin(message.params.input[0].text, message.id);
    else if (message.method === "turn/interrupt") {
      log("interrupt");
      reply(message.id);
      finish(true);
    }
  }
});

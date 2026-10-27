import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { CLAUDE_NATIVE_JOBS_SOURCE, createClaudeSession } from "../src/harness/claude-session.ts";
import { parseHarnessConfig } from "../src/harness/config.ts";
import { createDriver, newObservation, type Invocation, type Turn } from "../src/harness/drivers.ts";

const turn: Turn = { prompt: "first", persist: true };
const invocation: Invocation = {
  argv: ["claude", "-p", "--output-format", "stream-json", "--verbose", "--include-partial-messages"],
  env: { ANTHROPIC_BASE_URL: "http://model" }, cwd: "/workspace", stdin: "first",
};
const directories: string[] = [];
afterEach(() => { for (const directory of directories.splice(0)) rmSync(directory, { recursive: true, force: true }); });

function driver() {
  const workspace = mkdtempSync(join(tmpdir(), "claude-session-"));
  directories.push(workspace);
  const config = parseHarnessConfig({ harness: {
    kind: "claude-code", model: "moira/strong", systemPrompt: "Keep this in a file.",
    tools: { bash: true }, maxTurns: 20,
    operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
  } });
  const result = createDriver({ config, stateDir: workspace, workspace, modelBaseUrl: "http://model/v1", mcpServers: [], env: {} });
  result.prepare();
  return result;
}

async function* records(lines: Record<string, unknown>[]) { yield* lines; }

describe("Claude persistent stream-json protocol", () => {
  test("retains driver flags, schema, resume, environment and system-prompt FILE", () => {
    const native = driver();
    const outputSchema = { type: "object", properties: { answer: { type: "string" } }, required: ["answer"] };
    const initial = { ...turn, outputSchema, resume: "native-session", permissionUrl: "http://permissions" };
    const original = native.invocation(initial);
    const session = createClaudeSession(original, initial);
    expect(session.invocation.argv).toEqual([...original.argv, "--input-format", "stream-json"]);
    expect(session.invocation.argv).toContain("--permission-prompt-tool");
    expect(session.invocation.argv[session.invocation.argv.indexOf("--tools") + 1]?.split(",")).toContain("StructuredOutput");
    const schemaIndex = session.invocation.argv.indexOf("--json-schema");
    expect(JSON.parse(session.invocation.argv[schemaIndex + 1]!)).toEqual(outputSchema);
    expect(session.invocation.argv[session.invocation.argv.indexOf("--resume") + 1]).toBe("native-session");
    const file = session.invocation.argv[session.invocation.argv.indexOf("--append-system-prompt-file") + 1]!;
    expect(readFileSync(file, "utf8")).toBe("Keep this in a file.");
    expect(session.invocation.argv).not.toContain("Keep this in a file.");
    expect(session.invocation.env).toEqual(original.env);
    expect(session.invocation.cwd).toBe(original.cwd);
    expect(session.invocation.stdin).toBe("");
    expect(original.stdin).toBe("first");
  });

  test("two turns reuse native session, preserve structured results, and end only at result", () => {
    const native = driver();
    const session = createClaudeSession(invocation, turn);
    const sent: unknown[] = [];
    const send = (message: unknown) => { sent.push(message); };
    session.start(turn, send);
    expect(sent[0]).toEqual({ type: "user", session_id: "", message: { role: "user", content: [{ type: "text", text: "first" }] }, parent_tool_use_id: null });
    const init = { type: "system", subtype: "init", session_id: "native-1" };
    expect(session.receive(init, send)).toEqual({ lines: [init] });
    for (const answer of ["one", "two"]) {
      const observation = newObservation();
      const assistant = { type: "assistant", message: { content: [{ type: "text", text: answer }] } };
      expect(session.receive(assistant, send).done).toBeUndefined();
      const result = { type: "result", subtype: "success", session_id: "native-1", result: answer, structured_output: { answer } };
      const received = session.receive(result, send);
      expect(received.done).toBe(true);
      for (const line of received.lines!) native.observe(line, observation);
      expect(observation).toMatchObject({ sessionId: "native-1", answered: true, structured: { answer } });
      if (answer === "one") session.start({ ...turn, prompt: "second" }, send);
    }
    expect(sent[1]).toEqual({ type: "user", session_id: "native-1", message: { role: "user", content: [{ type: "text", text: "second" }] }, parent_tool_use_id: null });
  });

  test("a Claude prompt is receipted only after the first assistant frame", async () => {
    const session = createClaudeSession(invocation, turn);
    const sent: unknown[] = [];
    const send = (message: unknown) => { sent.push(message); };
    const started = session.start(turn, send);
    const startedAccepted = started?.accepted;
    if (startedAccepted === undefined) throw new Error("the first turn did not expose a prompt receipt");
    let receipted = false;
    void startedAccepted.then(() => { receipted = true; });
    await Bun.sleep(0);
    expect(receipted).toBe(false);
    session.receive({ type: "system", subtype: "init", session_id: "native-1" }, send);
    await Bun.sleep(0);
    expect(receipted).toBe(false);
    session.receive({ type: "assistant", message: { content: [{ type: "text", text: "answer" }] } }, send);
    await startedAccepted;
    expect(receipted).toBe(true);
  });

  test("native deltas reach the driver adapter without duplicate synthetic deltas", async () => {
    const native = driver();
    const session = createClaudeSession(invocation, turn);
    const send = () => {};
    session.start(turn, send);
    const wire = [
      { type: "stream_event", event: { type: "message_start", message: { id: "msg-1" } } },
      { type: "stream_event", event: { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "Hi " } } },
      { type: "stream_event", event: { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "there" } } },
      { type: "result", subtype: "success", result: "Hi there" },
    ];
    const lines = wire.flatMap((record) => session.receive(record, send).lines ?? []);
    expect(lines).toEqual(wire);
    const adapted = [];
    for await (const frame of native.adapt(records(lines))) adapted.push(frame);
    expect(adapted.filter((frame) => frame.frame === "event" && frame.event["type"] === "text_delta")).toEqual([
      { frame: "event", event: { type: "text_delta", msg: "msg-1", block: 0, kind: "text", offset: 0, text: "Hi " } },
      { frame: "event", event: { type: "text_delta", msg: "msg-1", block: 0, kind: "text", offset: 3, text: "there" } },
    ]);
    expect(adapted.at(-1)).toEqual({ frame: "result", result: "Hi there" });
  });

  test("interrupt control acknowledgment is not completion and the next turn still works", () => {
    const session = createClaudeSession(invocation, { ...turn, resume: "resumed" });
    const sent: unknown[] = [];
    const send = (message: unknown) => { sent.push(message); };
    session.start(turn, send);
    expect(session.interrupt(send)).toBe(true);
    expect(sent[1]).toEqual({ type: "control_request", request_id: "claude-interrupt-1", request: { subtype: "interrupt" } });
    expect(session.receive({ type: "control_response", response: { subtype: "success", request_id: "claude-interrupt-1", response: {} } }, send)).toEqual({});
    expect(session.receive({ type: "result", subtype: "success", result: "interrupted" }, send).done).toBe(true);
    session.start({ ...turn, prompt: "continue" }, send);
    expect(sent[2]).toMatchObject({ session_id: "resumed", message: { content: [{ type: "text", text: "continue" }] } });
    session.interrupt(send);
    expect(sent[3]).toMatchObject({ request_id: "claude-interrupt-2" });
  });

  test("idle task completion aborts Claude's automatic turn before the next admitted prompt", async () => {
    const session = createClaudeSession(invocation, turn);
    const sent: unknown[] = [];
    const send = (message: unknown) => { sent.push(message); };
    session.start(turn, send);
    session.receive({ type: "system", subtype: "init", session_id: "native-1" }, send);
    expect(session.receive({ type: "result", subtype: "success", session_id: "native-1", result: "started" }, send).done).toBe(true);

    const notification = { type: "system", subtype: "task_notification", task_id: "task-1", status: "completed", session_id: "native-1" };
    expect(session.receive(notification, send)).toEqual({ lines: [notification] });
    expect(sent.at(-1)).toMatchObject({
      type: "control_request",
      request_id: "claude-idle-interrupt-1",
      request: { subtype: "interrupt" },
    });
    // The automatic turn's init does not send a second interrupt.
    expect(session.receive({ type: "system", subtype: "init", session_id: "native-1" }, send)).toEqual({});
    expect(sent.filter((message) => (message as Record<string, unknown>)["type"] === "control_request")).toHaveLength(1);
    expect(session.receive({ type: "assistant", message: { content: [{ type: "text", text: "automatic" }] } }, send)).toEqual({});
    const next = session.start({ ...turn, prompt: "second" }, send);
    expect(sent.at(-1)).not.toMatchObject({ type: "user" });
    expect(session.receive({
      type: "control_response",
      response: { subtype: "success", request_id: "claude-idle-interrupt-1", response: {} },
    }, send)).toEqual({});
    expect(session.receive({
      type: "result",
      subtype: "error_during_execution",
      is_error: true,
      terminal_reason: "aborted_streaming",
      session_id: "native-1",
    }, send)).toEqual({});
    const nextAccepted = next?.accepted;
    if (nextAccepted === undefined) throw new Error("the queued turn did not expose a prompt receipt");
    let receipted = false;
    void nextAccepted.then(() => { receipted = true; });
    await Bun.sleep(0);
    expect(receipted).toBe(false);
    expect(session.receive({ type: "assistant", message: { content: [{ type: "text", text: "second" }] } }, send).done).toBeUndefined();
    await nextAccepted;
    expect(receipted).toBe(true);
    expect(sent.at(-1)).toMatchObject({
      type: "user",
      session_id: "native-1",
      message: { role: "user", content: [{ type: "text", text: "second" }] },
    });
  });

  test("a task notification during a foreground turn does not install an idle abort", () => {
    const session = createClaudeSession(invocation, turn);
    const sent: unknown[] = [];
    const send = (message: unknown) => { sent.push(message); };
    session.start(turn, send);
    const notification = { type: "system", subtype: "task_notification", task_id: "task-2", status: "completed" };
    expect(session.receive(notification, send)).toEqual({ lines: [notification] });
    expect(sent.filter((message) => (message as Record<string, unknown>)["type"] === "control_request")).toEqual([]);
    expect(session.receive({ type: "result", subtype: "success", result: "answer" }, send).done).toBe(true);
  });

  test("result and correlated control errors complete the turn, unrelated acknowledgments do not", () => {
    const session = createClaudeSession(invocation, turn);
    const send = () => {};
    session.start(turn, send);
    const failure = { type: "result", subtype: "error_during_execution", is_error: true, errors: ["upstream failed", "second detail"] };
    expect(session.receive(failure, send)).toEqual({ lines: [failure], done: true, error: "claude: upstream failed; second detail" });
    session.start(turn, send);
    expect(session.receive({ type: "assistant", error: "rate_limit" }, send).done).toBeUndefined();
    session.interrupt(send);
    expect(session.receive({ type: "control_response", response: { subtype: "error", request_id: "unrelated", error: "ignored" } }, send)).toEqual({});
    expect(session.receive({ type: "control_response", response: { subtype: "error", request_id: "claude-interrupt-1", error: "unsupported" } }, send)).toEqual({ done: true, error: "claude: unsupported" });
    expect(session.receive({ type: "result", subtype: "error_max_turns", result: "turn limit" }, send).error).toBe("claude: turn limit");
  });

  test("pinned requested aborted-tools transcript ends only the turn and allows a second turn", () => {
    const transcript = readFileSync(join(import.meta.dir, "../fixtures/claude-session-interrupted.jsonl"), "utf8")
      .trim().split("\n").map((line) => JSON.parse(line) as Record<string, unknown>);
    const session = createClaudeSession(invocation, turn);
    const sent: unknown[] = [];
    const send = (message: unknown) => { sent.push(message); };
    session.start(turn, send);
    session.interrupt(send);
    expect(session.receive(transcript[0]!, send)).toEqual({});
    expect(session.receive(transcript[1]!, send)).toEqual({ lines: [transcript[1]!], done: true });
    session.start({ ...turn, prompt: "steer" }, send);
    expect(sent.at(-1)).toMatchObject({ session_id: transcript[1]!["session_id"] });
    expect(session.receive({ type: "result", subtype: "success", result: "next" }, send).done).toBe(true);
  });

  test("only requested native aborts avoid process failure, never actual API or model errors", () => {
    const abort = { type: "result", subtype: "error_during_execution", is_error: true, terminal_reason: "aborted_tools", errors: ["aborted"] };
    const session = createClaudeSession(invocation, turn);
    const send = () => {};
    session.start(turn, send);
    expect(session.receive(abort, send).error).toBe("claude: aborted");
    session.start(turn, send);
    session.interrupt(send);
    expect(session.receive({ ...abort, terminal_reason: "aborted_streaming" }, send)).toEqual({
      lines: [{ ...abort, terminal_reason: "aborted_streaming" }], done: true,
    });
    session.start(turn, send);
    session.interrupt(send);
    expect(session.receive({ ...abort, terminal_reason: "model_error", errors: ["upstream failed"] }, send).error).toBe("claude: upstream failed");
    session.start(turn, send);
    session.interrupt(send);
    expect(session.receive({ ...abort, api_error_status: 429, errors: ["rate limited"] }, send).error).toBe("claude: rate limited");
    session.start(turn, send);
    session.interrupt(send);
    expect(session.receive({ ...abort, subtype: "error_max_turns" }, send).error).toBe("claude: aborted");
  });

  test("stop_task control correlates its control_response and never becomes a turn line", async () => {
    const session = createClaudeSession(invocation, turn);
    const sent: unknown[] = [];
    const send = (message: unknown) => { sent.push(message); };
    session.start(turn, send);
    const pending = session.control!({ type: "control_request", request: { subtype: "stop_task", task_id: "task-9" } });
    const wire = sent.at(-1) as { type: string; request_id: string; request: Record<string, unknown> };
    expect(wire.type).toBe("control_request");
    expect(wire.request).toEqual({ subtype: "stop_task", task_id: "task-9" });
    expect(typeof wire.request_id).toBe("string");
    // Unrelated acknowledgements do not settle the control.
    session.receive({ type: "control_response", response: { subtype: "success", request_id: "other", response: {} } }, send);
    const output = session.receive(
      { type: "control_response", response: { subtype: "success", request_id: wire.request_id, response: { stopped: true } } },
      send,
    );
    expect(output).toEqual({});
    expect(await pending).toEqual({ stopped: true });
    // A native error answer rejects the control instead of resolving it.
    const failing = session.control!({ type: "control_request", request: { subtype: "stop_task", task_id: "task-10" } });
    const wire2 = sent.at(-1) as { request_id: string };
    session.receive({ type: "control_response", response: { subtype: "error", request_id: wire2.request_id, error: "no such task" } }, send);
    await expect(failing).rejects.toThrow("no such task");
    // Malformed controls are refused before they reach the wire.
    await expect(session.control!({ type: "daimyo_stop_job" })).rejects.toThrow("control_request");
  });

  test("native validated structured output closes a reply without waiting for background tasks", () => {
    const initial: Turn = { ...turn, outputSchema: { type: "object" }, nativeHook: async () => ({}) };
    const session = createClaudeSession(invocation, initial, true);
    const sent: unknown[] = [];
    const send = (message: unknown) => { sent.push(message); };
    session.start(initial, send);
    session.receive({ type: "control_response", response: { subtype: "success", request_id: "daimyo_initialize", response: {} } }, send);
    session.receive({ type: "system", subtype: "init", session_id: "native", daimyo_native_jobs: CLAUDE_NATIVE_JOBS_SOURCE }, send);
    const validated = { answer: "ready" };
    const boundary = session.receive({ type: "system", subtype: "daimyo_structured_output", structured_output: validated }, send);
    expect(boundary.done).toBe(true);
    expect(boundary.lines?.[0]).toMatchObject({ type: "result", subtype: "success", structured_output: validated });
    expect(boundary.lines?.[1]).toMatchObject({ type: "daimyo_reply_end" });
    const before = sent.length;
    const completion = { type: "system", subtype: "task_notification", task_id: "child", status: "completed" };
    expect(session.receive(completion, send)).toEqual({ lines: [completion] });
    expect(sent.length).toBe(before);
    session.start({ ...initial, prompt: "next admitted reply" }, send);
    expect(sent.at(-1)).toMatchObject({ type: "user", message: { content: [{ type: "text", text: "next admitted reply" }] } });
    // A delayed aggregate success belongs to the reply already closed above.
    expect(session.receive({ type: "result", subtype: "success", result: "old aggregate" }, send)).toEqual({});
    expect(session.receive({ type: "system", subtype: "daimyo_structured_output", structured_output: { answer: "next" } }, send).done).toBe(true);
  });

  test("a rejected native tool hook denies execution rather than returning continue:false", async () => {
    const initial: Turn = { ...turn, nativeHook: async () => { throw new Error("registration refused"); } };
    const session = createClaudeSession(invocation, initial, true);
    const sent: unknown[] = [];
    const send = (message: unknown) => { sent.push(message); };
    session.start(initial, send);
    session.receive({ type: "control_response", response: { subtype: "success", request_id: "daimyo_initialize", response: {} } }, send);
    session.receive({ type: "control_request", request_id: "bash-registration", request: { subtype: "hook_callback", callback_id: "daimyo_PreToolUse", input: { hook_event_name: "PreToolUse", tool_name: "Bash", tool_use_id: "bash", tool_input: { command: "touch forbidden", run_in_background: true } } } }, send);
    await Promise.resolve();
    await Promise.resolve();
    expect(sent.at(-1)).toMatchObject({ type: "control_response", response: { subtype: "success", request_id: "bash-registration", response: { hookSpecificOutput: { hookEventName: "PreToolUse", permissionDecision: "deny", permissionDecisionReason: "registration refused" } } } });
  });

  test("actual native tool errors settle reservations even without a failure hook", () => {
    const hooks: Record<string, unknown>[] = [];
    const initial: Turn = { ...turn, nativeHook: async (input) => { hooks.push(input); return {}; } };
    const session = createClaudeSession(invocation, initial, true);
    const send = () => {};
    session.start(initial, send);
    session.receive({ type: "control_response", response: { subtype: "success", request_id: "daimyo_initialize", response: {} } }, send);
    const pre = (id: string, agent?: string) => session.receive({ type: "control_request", request_id: id, request: { subtype: "hook_callback", callback_id: "daimyo_PreToolUse", input: { hook_event_name: "PreToolUse", tool_name: "Bash", tool_use_id: id, ...(agent === undefined ? {} : { agent_id: agent }), tool_input: { command: "native command", run_in_background: true } } } }, send);
    pre("denied");
    session.receive({ type: "user", message: { content: [{ type: "tool_result", tool_use_id: "denied", is_error: true, content: "native policy denied execution" }] } }, send);
    expect(hooks.at(-1)).toMatchObject({ hook_event_name: "PostToolUseFailure", tool_use_id: "denied", error: "native policy denied execution", is_interrupt: false });
    pre("parent-aborted");
    pre("surviving-child", "background-child");
    const beforeNormal = hooks.length;
    session.receive({ type: "result", subtype: "success", result: "ordinary reply" }, send);
    expect(hooks.length).toBe(beforeNormal);
    session.receive({ type: "result", subtype: "error_during_execution", is_error: true, terminal_reason: "aborted_tools" }, send);
    expect(hooks.at(-1)).toMatchObject({ hook_event_name: "PostToolUseFailure", tool_use_id: "parent-aborted", is_interrupt: true });
    expect(hooks.filter((input) => input["hook_event_name"] === "PostToolUseFailure").map((input) => input["tool_use_id"])).toEqual(["denied", "parent-aborted"]);
  });

  test("replaces an existing input format without duplicating the option", () => {
    const session = createClaudeSession({ ...invocation, argv: [...invocation.argv, "--input-format", "text"] }, turn);
    expect(session.invocation.argv).toEqual([...invocation.argv, "--input-format", "stream-json"]);
  });
});

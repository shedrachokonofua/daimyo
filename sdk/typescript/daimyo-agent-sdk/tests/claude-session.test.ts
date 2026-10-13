import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClaudeSession } from "../src/harness/claude-session.ts";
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

  test("replaces an existing input format without duplicating the option", () => {
    const session = createClaudeSession({ ...invocation, argv: [...invocation.argv, "--input-format", "text"] }, turn);
    expect(session.invocation.argv).toEqual([...invocation.argv, "--input-format", "stream-json"]);
  });
});

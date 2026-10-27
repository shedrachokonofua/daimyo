import { expect, test } from "bun:test";
import { createClaudeSession } from "../src/harness/claude-session.ts";
import type { Turn } from "../src/harness/drivers.ts";

function setup(outputSchema?: Record<string, unknown>) {
  const turn: Turn = { prompt: "first", persist: true, nativeHook: async () => ({}), ...(outputSchema === undefined ? {} : { outputSchema }) };
  const session = createClaudeSession({ argv: ["claude"], cwd: "/tmp", env: {}, stdin: "" }, turn, true);
  const sent: unknown[] = [];
  const send = (message: unknown) => { sent.push(message); };
  const started = session.start(turn, send);
  session.receive({ type: "control_response", response: { request_id: "daimyo_initialize", subtype: "success", response: {} } }, send);
  const event = (event: Record<string, unknown>, parent: string | null = null) => session.receive({ type: "stream_event", parent_tool_use_id: parent, event }, send);
  return { turn, session, send, sent, started, event };
}

test("only explicit main native end_turn plus message_stop closes a job-enabled reply", async () => {
  const s = setup();
  s.event({ type: "message_start" });
  s.event({ type: "content_block_delta", delta: { type: "text_delta", text: "hello " } });
  s.event({ type: "content_block_delta", delta: { type: "text_delta", text: "world" } });
  expect(s.event({ type: "message_stop" }).done).toBeUndefined();
  s.event({ type: "message_delta", delta: { stop_reason: "end_turn" } }, "child-tool");
  expect(s.event({ type: "message_stop" }, "child-tool").done).toBeUndefined();
  s.event({ type: "message_delta", delta: { stop_reason: "tool_use" } });
  expect(s.event({ type: "message_stop" }).done).toBeUndefined();
  s.event({ type: "message_delta", delta: { stop_reason: "end_turn" } });
  const end = s.event({ type: "message_stop" });
  expect(end.done).toBe(true);
  expect(end.lines?.at(-1)).toMatchObject({ type: "daimyo_reply_end", result: "hello world" });
  await s.started?.accepted;
  s.session.start({ ...s.turn, prompt: "second" }, s.send);
  expect(s.session.receive({ type: "result", subtype: "success", result: "old aggregate" }, s.send)).toEqual({});
});

test("result-only fallback settles acceptance and preserves genuine errors", async () => {
  const s = setup();
  expect(s.session.receive({ type: "result", subtype: "success", result: "answer" }, s.send).done).toBe(true);
  await s.started?.accepted;
  const error = setup();
  expect(error.session.receive({ type: "result", subtype: "error_max_turns", is_error: true, errors: ["limit"] }, error.send)).toMatchObject({ done: true, error: "claude: limit" });
});

test("structured operations wait for real schema-validated result", () => {
  const s = setup({ type: "object" });
  s.event({ type: "message_delta", delta: { stop_reason: "end_turn" } });
  expect(s.event({ type: "message_stop" }).done).toBeUndefined();
  const result = { type: "result", subtype: "success", structured_output: { answer: "yes" } };
  expect(s.session.receive(result, s.send)).toEqual({ lines: [result], done: true });
});

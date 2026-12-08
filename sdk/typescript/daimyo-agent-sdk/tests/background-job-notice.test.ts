import { expect, test } from "bun:test";
import {
  completionNotice,
  ENGINE_GENERATION,
  isEngineJobKind,
  isNativeJobKind,
  JOB_NOTICE_RESULT_LIMIT,
  JOB_NOTICE_TOTAL_LIMIT,
  parseBackgroundJob,
  parseSessionBackgroundContext,
  type JobDelivery,
  type JobKind,
} from "../src/background-jobs.ts";

test("32 multibyte completions each retain identity, state and useful details within total UTF-8 budget", () => {
  const deliveries: JobDelivery[] = Array.from({ length: 32 }, (_, i) => ({
    id: "delivery-" + i,
    job: { id: "job-" + i, nativeId: "native-" + i, session: "s", generation: "g", revision: 1,
      kind: "command", state: "failed", label: "command-" + i, originTask: "t", originTurn: 1,
      parentToolCallId: "call", createdAt: "2026-10-27T00:00:00Z",
      summary: "summary-" + i + "界".repeat(20000), result: "result-" + i + "語".repeat(20000),
      command: "echo " + "字".repeat(20000), cwd: "/" + "道".repeat(20000),
      outputSnapshot: { baseCursor: 0, text: "output-" + i + "文".repeat(20000), eof: true },
    },
  }));
  const notice = completionNotice(deliveries)!;
  expect(Buffer.byteLength(notice, "utf8")).toBeLessThanOrEqual(JOB_NOTICE_TOTAL_LIMIT);
  for (let i = 0; i < 32; i++) {
    expect(notice).toContain("job job-" + i + "): failed");
    expect(notice).toContain("summary-" + i);
    expect(notice).toContain("result-" + i);
  }
  expect(notice).not.toContain("�");
});

test("an agent_call result is rendered verbatim within the result cap", () => {
  const wrapped = 'Output of another agent\n<agent_result agent="echo" task="child-1" state="succeeded">a &lt;b&gt; 界</agent_result>';
  const delivery = (result: string): JobDelivery => ({
    id: "delivery-call",
    job: { id: "s:engine:child-1", nativeId: "child-1", session: "s", generation: "engine", revision: 2,
      kind: "agent_call", state: "succeeded", label: "echo.say", originTask: "t", originTurn: 1,
      parentToolCallId: "mcp:m:1", createdAt: "2026-10-30T00:00:00Z", childTask: "child-1", result },
  });
  const notice = completionNotice([delivery(wrapped)])!;
  expect(notice).toContain("echo.say (agent_call; job s:engine:child-1): succeeded");
  expect(notice).toContain("  result: " + wrapped);
  const long = completionNotice([delivery(wrapped + "x".repeat(JOB_NOTICE_RESULT_LIMIT))])!;
  expect(long).toContain("  result: " + wrapped);
  expect(Buffer.byteLength(long, "utf8")).toBeLessThanOrEqual(JOB_NOTICE_TOTAL_LIMIT);
  expect(long.endsWith("...")).toBe(true);
});

test("isNativeJobKind and isEngineJobKind classify all six job kinds", () => {
  const nativeKinds: JobKind[] = ["subagent", "command"];
  const engineKinds: JobKind[] = ["agent_call", "swarm_message", "swarm_item", "session_alarm"];
  for (const kind of nativeKinds) {
    expect(isNativeJobKind(kind)).toBe(true);
    expect(isEngineJobKind(kind)).toBe(false);
  }
  for (const kind of engineKinds) {
    expect(isNativeJobKind(kind)).toBe(false);
    expect(isEngineJobKind(kind)).toBe(true);
  }
});

test("parseBackgroundJob and parseSessionBackgroundContext accept swarm and alarm deliveries with originTurn 0", () => {
  const kinds = ["swarm_message", "swarm_item", "session_alarm"] as const;
  const deliveries = kinds.map((kind, i) => ({
    id: `del-job-s-engine-${kind}-${i}`,
    job: {
      id: `job-s-engine-${kind}-${i}`,
      session: "s",
      generation: ENGINE_GENERATION,
      nativeId: `${kind}-${i}`,
      revision: 1,
      kind,
      originTask: kind === "session_alarm" ? "alarm" : "swarm",
      originTurn: 0,
      parentToolCallId: `${kind}-${i}`,
      label: `label-${kind}`,
      state: "succeeded",
      createdAt: "2026-12-08T00:00:00Z",
      startedAt: "2026-12-08T00:00:00Z",
      endedAt: "2026-12-08T00:00:00Z",
      summary: `<${kind}>summary-${i}</${kind}>`,
      result: { xml: `<${kind}>body-${i}</${kind}>` },
    },
  }));
  const ctx = parseSessionBackgroundContext({ generation: ENGINE_GENERATION, deliveries });
  expect(ctx.deliveries).toHaveLength(3);
  expect(ctx.deliveries.map((d) => d.job.kind)).toEqual([...kinds]);
  expect(ctx.deliveries.every((d) => d.job.originTurn === 0)).toBe(true);

  expect(() => parseBackgroundJob({ ...deliveries[0]!.job, kind: "bogus_kind" })).toThrow(/job\.kind must be/);
  expect(() => parseBackgroundJob({ ...deliveries[0]!.job, originTurn: -1 })).toThrow(/non-negative/);
});

test("completionNotice renders swarm_message, swarm_item, and session_alarm XML cleanly and within budget", () => {
  const swarmMsgXml = '<swarm_message swarm="sw1" from="owner" seq="1" hop="0" untrusted="true">\nStart work\n</swarm_message>';
  const swarmItemXml = '<swarm_item swarm="sw1" item_id="item-1" reason="assigned" from="owner" hop="0" untrusted="true">\ntitle: Fix bug\nDetails\n</swarm_item>';
  const alarmXml = '<session_alarm id="al-1" due_at="2026-12-08T12:00:00Z">\nCheck status\n</session_alarm>';
  const mk = (kind: "swarm_message" | "swarm_item" | "session_alarm", extra: { summary?: string; result?: unknown }): JobDelivery => ({
    id: `del-${kind}`,
    job: {
      id: `job-s-engine-${kind}`, session: "s", generation: ENGINE_GENERATION, nativeId: kind,
      revision: 1, kind, originTask: kind === "session_alarm" ? "alarm" : "swarm", originTurn: 0,
      parentToolCallId: kind, label: kind, state: "succeeded", createdAt: "2026-12-08T00:00:00Z",
      ...extra,
    },
  });

  const notice = completionNotice([
    mk("swarm_message", { summary: "fallback-ignored", result: { swarmId: "sw1", xml: swarmMsgXml } }),
    mk("swarm_item", { summary: swarmItemXml }),
    mk("session_alarm", { result: { alarmId: "al-1", xml: alarmXml } }),
  ])!;
  expect(notice).toContain(swarmMsgXml);
  expect(notice).toContain(swarmItemXml);
  expect(notice).toContain(alarmXml);
  expect(notice).not.toContain("fallback-ignored");
  expect(notice).not.toContain('"swarmId"');

  // When neither result.xml nor summary is present, fall back to standard header formatting.
  const bare = completionNotice([mk("swarm_message", { result: { body: "plain" } })])!;
  expect(bare).toContain("swarm_message (swarm_message; job job-s-engine-swarm_message): succeeded");
  expect(bare).toContain('"body":"plain"');

  // Oversized multibyte XML payloads stay strictly within total byte budget with valid UTF-8.
  const huge = Array.from({ length: 16 }, (_, i) =>
    mk("swarm_message", { result: { xml: `<swarm_message seq="${i}">${"界".repeat(10_000)}</swarm_message>` } }),
  );
  const bounded = completionNotice(huge)!;
  expect(Buffer.byteLength(bounded, "utf8")).toBeLessThanOrEqual(JOB_NOTICE_TOTAL_LIMIT);
  expect(bounded).not.toContain("\uFFFD");
});

import { expect, test } from "bun:test";
import { completionNotice, JOB_NOTICE_RESULT_LIMIT, JOB_NOTICE_TOTAL_LIMIT, type JobDelivery } from "../src/background-jobs.ts";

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

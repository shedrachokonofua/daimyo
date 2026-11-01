import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { claudeNativeJobs, observeClaudeTask, ompJobEvent, ompNativeJobs, readClaudeOutput, type ClaudeTask } from "../src/harness/native-jobs.ts";
import type { SessionProcess } from "../src/harness/session-process.ts";
import { SessionJobs } from "../src/harness/session-jobs.ts";
import { JobSpool } from "../src/harness/job-spool.ts";

const directories: string[] = [];
afterEach(() => { for (const directory of directories.splice(0)) rmSync(directory, { recursive: true, force: true }); });

function claudeProcess(seen: Record<string, unknown>[]): SessionProcess {
  return { control: async (command: Record<string, unknown>) => { seen.push(command); return {}; } } as unknown as SessionProcess;
}
describe("omp lifecycle frames", () => {
  test("a terminal frame carries the native tail without a user read", () => {
    const observed = ompJobEvent(
      {
        type: "daimyo_job",
        job: {
          nativeId: "bg_7",
          kind: "command",
          state: "succeeded",
          command: "printf REAL_DONE",
          exitCode: 0,
          result: "REAL_DONE\n",
          outputCursor: 17,
          ready: true,
          parentToolCallId: "call-1",
        },
        output: { baseCursor: 7, text: "REAL_DONE\n", eof: true },
      },
      "session-1",
      "gen-1",
      { task: "task-1", turn: 3 },
    );
    expect(observed).toBeDefined();
    expect(observed?.job.outputSnapshot).toEqual({ baseCursor: 7, text: "REAL_DONE\n", eof: true });
    expect(observed?.job.outputCursor).toBe(17);
    expect(observed?.job.parentJobId).toBeUndefined();
  });

  test("a nested frame names its parent by the engine's job key, not the native id", async () => {
    const directory = mkdtempSync(join(tmpdir(), "daimyo-native-jobs-"));
    directories.push(directory);
    const posted: Record<string, unknown>[] = [];
    const spool = new JobSpool(join(directory, "spool.json"), "session-1", "gen-1", async (report) => {
      posted.push(JSON.parse(JSON.stringify(report.job)) as Record<string, unknown>);
      return "accepted" as const;
    });
    const jobs = new SessionJobs("session-1", "gen-1", spool, ompNativeJobs(claudeProcess([]), "session-1", "gen-1", { task: "task-1", turn: 3 }));
    const frame = (nativeId: string, parentNativeId?: string) => ompJobEvent(
      { type: "daimyo_job", job: { nativeId, kind: "agent", state: "running", parentNativeId, ready: false } },
      "session-1",
      "gen-1",
      { task: "task-1", turn: 3 },
      (native) => jobs.idForNative(native),
    )!;
    await jobs.observe(frame("Research"));
    await jobs.observe(frame("Research.ClusterA", "Research"));
    // The engine stores and resolves jobs by `scoped_job_id(session, generation, nativeId)`.
    expect(posted.map((job) => [job["id"], job["parentJobId"]])).toEqual([
      ["job-session-1-gen-1-Research", undefined],
      ["job-session-1-gen-1-Research.ClusterA", "job-session-1-gen-1-Research"],
    ]);
    expect(ompJobEvent({ type: "message_update" }, "session-1", "gen-1", { task: "task-1", turn: 3 })).toBeUndefined();
    spool.close();
  });
});


describe("Claude task frames", () => {
  test("background Bash and Agent launches keep their kind and notification output", async () => {
    const directory = mkdtempSync(join(tmpdir(), "claude-jobs-"));
    directories.push(directory);
    const output = join(directory, "task.output");
    writeFileSync(output, "line one\nline two\n");
    const tasks = new Map<string, ClaudeTask>([
      ["task-shell", { nativeId: "task-shell", kind: "command", state: "running", output: "", eof: false, parentToolCallId: "toolu_shell" }],
      ["task-agent", { nativeId: "task-agent", kind: "subagent", state: "running", output: "", eof: false, parentToolCallId: "toolu_agent" }],
    ]);
    const shell = observeClaudeTask(tasks, {
      type: "system",
      subtype: "task_started",
      task_id: "task-shell",
      tool_use_id: "toolu_shell",
      description: "dev server",
      task_type: "local_bash",
    }, (toolUseId) => toolUseId === "toolu_shell");
    expect(shell).toMatchObject({ kind: "command", state: "running", summary: "dev server" });
    const agent = observeClaudeTask(tasks, {
      type: "system",
      subtype: "task_started",
      task_id: "task-agent",
      tool_use_id: "toolu_agent",
      description: "research child",
      task_type: "local_agent",
    }, () => false);
    expect(agent).toMatchObject({ kind: "subagent", state: "running", summary: "research child" });
    const settled = observeClaudeTask(tasks, {
      type: "system",
      subtype: "task_notification",
      task_id: "task-shell",
      tool_use_id: "toolu_shell",
      status: "completed",
      output_file: output,
      summary: "dev server exited 0",
    }, () => true);
    expect(settled).toMatchObject({ state: "succeeded", output, eof: true, summary: "dev server exited 0" });

    const seen: Record<string, unknown>[] = [];
    const jobs = claudeNativeJobs(claudeProcess(seen), "session-1", "gen-1", { task: "task-1", turn: 2 }, tasks, readClaudeOutput);
    const listed = await jobs.list();
    expect(listed.map((job) => [job.nativeId, job.kind, job.state])).toEqual([
      ["task-shell", "command", "succeeded"],
      ["task-agent", "subagent", "running"],
    ]);
    const first = await jobs.output(listed[0]!, 0, 7);
    expect(first).toMatchObject({ text: "line on", cursor: 0, nextCursor: 7, eof: false });
    const rest = await jobs.output(listed[0]!, first.nextCursor);
    expect(rest).toMatchObject({ text: "e\nline two\n", cursor: 7, nextCursor: 18, eof: true });
  });

  test("stop uses the pinned stop_task control wire and Claude deliveries need no native injection", async () => {
    const tasks = new Map<string, ClaudeTask>([["task-1", { nativeId: "task-1", kind: "subagent", state: "running", output: "", eof: false, parentToolCallId: "toolu_1" }]]);
    observeClaudeTask(tasks, {
      type: "system",
      subtype: "task_started",
      task_id: "task-1",
      tool_use_id: "toolu_1",
      description: "child",
    }, () => false);
    const seen: Record<string, unknown>[] = [];
    const jobs = claudeNativeJobs(claudeProcess(seen), "session-1", "gen-1", { task: "task-1", turn: 2 }, tasks, readClaudeOutput);
    const [job] = await jobs.list();
    const stopping = await jobs.stop(job!);
    expect(seen).toEqual([{ type: "control_request", request: { subtype: "stop_task", task_id: "task-1" } }]);
    expect(stopping).toMatchObject({ nativeId: "task-1", state: "stopping", kind: "subagent" });
    const deliveries = [{ id: "delivery-1", job: stopping }];
    expect(await jobs.deliver(deliveries, "task-1")).toEqual(["delivery-1"]);
  });
});


test.each([false, true])("Claude live and terminal capture retain exact UTF-8 tail cursors (prior read: %s)", async (priorRead) => {
  const directory = mkdtempSync(join(tmpdir(), "claude-tail-"));
  directories.push(directory);
  const path = join(directory, "native.output");
  const tasks = new Map<string, ClaudeTask>([["shell", { nativeId: "shell", kind: "command", state: "running", output: path, eof: false, parentToolCallId: "call" }]]);
  const native = claudeNativeJobs(claudeProcess([]), "s1", "g1", { task: "origin", turn: 1 }, tasks, readClaudeOutput);
  const spool = new JobSpool(join(directory, "reports.json"), "s1", "g1", async () => "accepted");
  const jobs = new SessionJobs("s1", "g1", spool, native);
  try {
    writeFileSync(path, "START\n");
    await jobs.observe({ eventId: "start", job: (await native.list())[0]! });
    if (priorRead) expect((await jobs.nativeOutput("shell", 0)).text).toBe("START\n");
    const running = "START\n" + String.fromCodePoint(0x1f680).repeat(30_000) + "RUNNING\n";
    writeFileSync(path, running);
    const live = await jobs.nativeOutput("shell", 0);
    expect(live.text.endsWith("RUNNING\n")).toBe(true);
    expect(live.text.includes(String.fromCodePoint(0xfffd))).toBe(false);
    expect(live.gap).toEqual({ from: 0, to: Buffer.byteLength(running) - Buffer.byteLength(live.text) });
    expect(live.nextCursor).toBe(Buffer.byteLength(running));
    expect(live.eof).toBe(false);
    expect(await jobs.nativeOutput("shell", live.nextCursor)).toMatchObject({ text: "", nextCursor: live.nextCursor, eof: false });
    const snapshot = jobs.get("shell")!.outputSnapshot!;
    expect(snapshot.baseCursor + Buffer.byteLength(snapshot.text)).toBe(Buffer.byteLength(running));
    const final = running + "FINAL\n";
    writeFileSync(path, final);
    tasks.get("shell")!.eof = true;
    tasks.get("shell")!.state = "succeeded";
    await jobs.observe({ eventId: "end", job: (await native.list())[0]! });
    const out = jobs.output("shell", 0);
    expect(out.text.endsWith("FINAL\n")).toBe(true);
    expect(out.text.includes(String.fromCodePoint(0xfffd))).toBe(false);
    expect(out.gap).toEqual({ from: 0, to: Buffer.byteLength(final) - Buffer.byteLength(out.text) });
    expect(out.nextCursor).toBe(Buffer.byteLength(final));
    expect(out.eof).toBe(true);
    const past = await native.output((await native.list())[0]!, out.nextCursor + 10);
    expect(past.nextCursor).toBe(out.nextCursor + 10);
  } finally { spool.close(); }
});
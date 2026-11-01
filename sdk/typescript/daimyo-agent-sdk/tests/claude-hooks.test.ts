import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { createClaudeHooks } from "../src/harness/claude-hooks.ts";
import { JobSpool, jobSpoolPath } from "../src/harness/job-spool.ts";
import { SessionJobs, type NativeJobs } from "../src/harness/session-jobs.ts";
import { startModelProxy } from "../src/harness/model-proxy.ts";
import { claudeNativeJobs, observeClaudeTask, type ClaudeTask } from "../src/harness/native-jobs.ts";
import type { SessionProcess } from "../src/harness/session-process.ts";

function setup() {
  const dir = mkdtempSync(join(tmpdir(), "daimyo-claude-hooks-"));
  const ack = Promise.withResolvers<void>();
  const reports: string[] = [];
  const spool = new JobSpool(jobSpoolPath(dir, "s1"), "s1", "g1", async (report) => { reports.push(report.job.nativeId); await ack.promise; return "accepted"; });
  const native: NativeJobs = { kind: "claude-code", kinds: ["subagent", "command"], async list() { return []; }, async output() { throw new Error("unused"); }, async stop() { throw new Error("unused"); }, async deliver() { return []; } };
  const jobs = new SessionJobs("s1", "g1", spool, native);
  const tasks = new Map<string, ClaudeTask>();
  let calls = 0;
  const upstream = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch() { calls++; return Response.json({ ok: true }); } });
  const proxy = startModelProxy(`http://127.0.0.1:${upstream.port}`, { subagentModel: { alias: "daimyo-subagent", target: "child" } });
  const hook = createClaudeHooks({ generation: "g1", origin: () => ({ task: "t1", turn: 1 }), jobs, proxy, tasks, tools: { bash: { enabled: true, policy: "allow" }, files: { enabled: false, policy: "deny" }, web: { enabled: false, policy: "deny" } } });
  return { ack, reports, jobs, tasks, hook, proxy, calls: () => calls, close() { proxy.stop(); upstream.stop(true); rmSync(dir, { recursive: true, force: true }); } };
}

test("Agent first model and child tool wait for exact durable engine registration", async () => {
  const s = setup();
  try {
    await s.hook({ hook_event_name: "PreToolUse", tool_name: "Agent", tool_use_id: "spawn-a", tool_input: { run_in_background: true } });
    const started = s.hook({ hook_event_name: "SubagentStart", agent_id: "agent-a", parent_tool_use_id: "spawn-a" });
    const model = fetch(s.proxy.url, { method: "POST", headers: { "x-daimyo-background-job": "g1 agent-a" }, body: JSON.stringify({ model: "parent-model-override" }) });
    const post = s.hook({ hook_event_name: "PostToolUse", tool_name: "Agent", tool_use_id: "spawn-a", tool_response: { agentId: "agent-a", outputFile: "/native.output" } });
    let toolAccepted = false;
    const child = s.hook({ hook_event_name: "PreToolUse", tool_name: "Bash", agent_id: "agent-a", tool_use_id: "child-tool", tool_input: { command: "true" } }).then(() => { toolAccepted = true; });
    await Bun.sleep(20);
    expect(s.calls()).toBe(0);
    expect(toolAccepted).toBe(false);
    expect(s.jobs.list()).toEqual([expect.objectContaining({ nativeId: "agent-a", originTask: "t1", originTurn: 1, parentToolCallId: "spawn-a" })]);
    s.ack.resolve();
    await Promise.all([post, started]);
    expect((await model).status).toBe(200);
    await child;
    expect(s.jobs.list()[0]?.parentToolCallId).toBe("spawn-a");
  } finally { s.close(); }
});

test("explicit background Bash reserves durable identity before native shell permission", async () => {
  const s = setup();
  try {
    let allowed = false;
    const before = s.hook({ hook_event_name: "PreToolUse", tool_name: "Bash", tool_use_id: "shell-a", tool_input: { run_in_background: true, command: "native command" } }).then(() => { allowed = true; });
    await Bun.sleep(20);
    expect(allowed).toBe(false);
    expect(s.reports).toEqual(["bash:shell-a"]);
    s.ack.resolve();
    await before;
    await s.hook({ hook_event_name: "PostToolUse", tool_name: "Bash", tool_use_id: "shell-a", tool_response: { backgroundTaskId: "native-task-a", outputFile: "/native.output" } });
    expect(s.tasks.get("bash:shell-a")?.actualNativeId).toBe("native-task-a");
    const event = observeClaudeTask(s.tasks, { type: "system", subtype: "task_notification", task_id: "native-task-a", status: "completed" }, () => false);
    expect(event?.nativeId).toBe("bash:shell-a");
    expect(event?.state).toBe("succeeded");
  } finally { s.close(); }
});

test("declared file denial applies without endpoint and ordinary foreground Bash creates no job", async () => {
  const s = setup();
  try {
    const denied = await s.hook({ hook_event_name: "PreToolUse", tool_name: "Read", tool_use_id: "file-a", tool_input: { file_path: "/secret" } });
    expect(denied.hookSpecificOutput).toMatchObject({ permissionDecision: "deny" });
    await s.hook({ hook_event_name: "PreToolUse", tool_name: "Bash", tool_use_id: "fg-a", tool_input: { command: "true" } });
    expect(s.jobs.list()).toHaveLength(0);
  } finally { s.close(); }
});

test("native stop and live output use explicit reserved-to-native task mapping", async () => {
  const tasks = new Map<string, ClaudeTask>([["bash:shell-a", { nativeId: "bash:shell-a", actualNativeId: "task-a", state: "running", kind: "command", output: "/native.output", eof: false, parentToolCallId: "shell-a" }]]);
  const controls: unknown[] = [];
  const process = { async control(command: unknown) { controls.push(command); return {}; } } as unknown as SessionProcess;
  const native = claudeNativeJobs(process, "s1", "g1", { task: "t1", turn: 1 }, tasks, async () => "live output");
  const job = (await native.list())[0]!;
  expect((await native.output(job, 0)).text).toBe("live output");
  await native.stop(job);
  expect(controls).toEqual([{ type: "control_request", request: { subtype: "stop_task", task_id: "task-a" } }]);
});


test("named service readiness preserves execution and rejects duplicate live names", async () => {
  const s = setup();
  const dir = mkdtempSync(join(tmpdir(), "daimyo-service-output-"));
  const path = join(dir, "native.output");
  const args = { name: "web", ready: { log: "READY [web]" }, run_in_background: true, command: "native server" };
  try {
    s.ack.resolve();
    await s.hook({ hook_event_name: "PreToolUse", tool_name: "Bash", tool_use_id: "web-a", tool_input: args });
    const duplicate = await s.hook({ hook_event_name: "PreToolUse", tool_name: "Bash", tool_use_id: "web-b", tool_input: args });
    expect(duplicate.hookSpecificOutput).toMatchObject({ permissionDecision: "deny", permissionDecisionReason: "service web is already running" });
    const invalid = await s.hook({ hook_event_name: "PreToolUse", tool_name: "Bash", tool_use_id: "invalid", tool_input: { ...args, name: "other", run_in_background: false } });
    expect(invalid.hookSpecificOutput).toMatchObject({ permissionDecision: "deny" });
    await Bun.write(path, "booting\n");
    let ready = false;
    const post = s.hook({ hook_event_name: "PostToolUse", tool_name: "Bash", tool_use_id: "web-a", tool_input: args, tool_response: { backgroundTaskId: "native-web", rawOutputPath: path } }).then((response) => { ready = true; return response; });
    await Bun.sleep(20);
    expect(ready).toBe(false);
    await Bun.write(path, "booting\nREADY [web]\n");
    expect((await post).hookSpecificOutput).toMatchObject({ additionalContext: "Service web is ready; its native background job remains running until stopped or exited." });
    expect(s.jobs.list()[0]).toMatchObject({ mode: "service", label: "web", state: "running" });
    expect(s.jobs.hasPendingCompletion()).toBe(false);
    observeClaudeTask(s.tasks, { type: "system", subtype: "task_notification", task_id: "native-web", status: "stopped" }, () => false);
    const replacement = await s.hook({ hook_event_name: "PreToolUse", tool_name: "Bash", tool_use_id: "web-c", tool_input: args });
    expect(replacement.hookSpecificOutput).toMatchObject({ permissionDecision: "allow" });
  } finally {
    s.close();
    rmSync(dir, { recursive: true, force: true });
  }
});


test("failed native Bash launch settles only its reservation and foreground tasks stay unregistered", async () => {
  const s = setup();
  try {
    s.ack.resolve();
    await s.hook({ hook_event_name: "PreToolUse", tool_name: "Bash", tool_use_id: "failed-shell", tool_input: { command: "fails natively", run_in_background: true } });
    await s.hook({ hook_event_name: "PreToolUse", tool_name: "Bash", tool_use_id: "live-shell", tool_input: { command: "continues", run_in_background: true } });
    await s.hook({ hook_event_name: "PostToolUseFailure", tool_name: "Bash", tool_use_id: "failed-shell", error: "permission denied", is_interrupt: false });
    expect(s.jobs.list().find((job) => job.nativeId === "bash:failed-shell")).toMatchObject({ state: "failed", summary: "permission denied" });
    expect(s.jobs.list().find((job) => job.nativeId === "bash:live-shell")?.state).toBe("running");
    expect(observeClaudeTask(s.tasks, { type: "system", subtype: "task_started", task_id: "foreground-agent", task_type: "local_agent" }, () => false)).toBeUndefined();
    expect(s.tasks.has("foreground-agent")).toBe(false);
  } finally { s.close(); }
});

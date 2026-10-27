import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { BackgroundJob, JobDelivery } from "../src/background-jobs.ts";
import { JobSpool, jobSpoolPath } from "../src/harness/job-spool.ts";
import { SessionJobs, unconsumedDeliveries, type NativeJobs } from "../src/harness/session-jobs.ts";

const SESSION = "s1";
const GENERATION = "gen-1";

function job(nativeId: string, state: BackgroundJob["state"] = "running", extra: Partial<BackgroundJob> = {}): BackgroundJob {
  return {
    id: nativeId, session: SESSION, generation: GENERATION, nativeId, revision: 1,
    kind: "command", originTask: "task-1", originTurn: 1, parentToolCallId: "call-1",
    label: nativeId, state, createdAt: "2026-10-27T00:00:00Z", ...extra,
  };
}
function fakeNative(overrides: Partial<NativeJobs> = {}): NativeJobs & { placed: JobDelivery[][] } {
  const placed: JobDelivery[][] = [];
  return {
    kind: "omp", kinds: ["agent", "command"],
    async list() { return []; },
    async output(j, cursor, limit) {
      const text = "tick-1\ntick-2\ntick-3\n";
      const start = Math.min(cursor, text.length);
      const end = Math.min(text.length, start + (limit ?? text.length));
      return { text: text.slice(start, end), cursor: start, nextCursor: end, eof: end >= text.length };
    },
    async stop(j) { return { ...j, state: "canceled" }; },
    async deliver(deliveries) { placed.push([...deliveries]); return deliveries.map((d) => d.id); },
    placed,
    ...overrides,
  };
}
function setup(posted: Array<Record<string, unknown>> = []) {
  const dir = mkdtempSync(join(tmpdir(), "daimyo-session-jobs-"));
  const spool = new JobSpool(jobSpoolPath(dir, SESSION), SESSION, GENERATION, async (report) => {
    posted.push(JSON.parse(JSON.stringify(report)) as Record<string, unknown>);
    return "accepted" as const;
  });
  const native = fakeNative();
  const jobs = new SessionJobs(SESSION, GENERATION, spool, native);
  return { dir, spool, native, jobs, posted };
}

describe("SessionJobs lifecycle", () => {
  test("replayed observations keep one snapshot and one revision per real change", async () => {
    const { jobs, dir } = setup();
    try {
      const first = await jobs.observe({ eventId: "e1", job: job("job-a") });
      expect(first.revision).toBe(1);
      const replay = await jobs.observe({ eventId: "e1", job: job("job-a") });
      expect(replay.revision).toBe(1);
      const done = await jobs.observe({ eventId: "e2", job: job("job-a", "succeeded") });
      expect(done.revision).toBe(2);
      expect(done.state).toBe("succeeded");
      // Terminal snapshots never regress.
      const regressed = await jobs.observe({ eventId: "e3", job: job("job-a", "running") });
      expect(regressed.state).toBe("succeeded");
      expect(jobs.list()).toHaveLength(1);
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });

  test("native output refreshes retained bytes and reports eof", async () => {
    const { jobs, dir } = setup();
    try {
      await jobs.observe({ eventId: "e1", job: job("job-a") });
      const out = await jobs.nativeOutput("job-a", 0);
      expect(out.text).toBe("tick-1\ntick-2\ntick-3\n");
      expect(out.eof).toBe(true);
      const retained = jobs.output("job-a", 0);
      expect(retained.text).toContain("tick-2");
      const tail = await jobs.nativeOutput("job-a", out.nextCursor);
      expect(tail.text).toBe("");
      expect(tail.eof).toBe(true);
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });

  test("stop records stopping then the native terminal snapshot", async () => {
    const { jobs, dir } = setup();
    try {
      await jobs.observe({ eventId: "e1", job: job("job-a") });
      const stopped = await jobs.stop("job-a", "req-1");
      expect(stopped.state).toBe("canceled");
      // A second stop is a no-op on a terminal job.
      expect((await jobs.stop("job-a", "req-2")).state).toBe("canceled");
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });

  test("placement is receipted once and a retry reports the same ids", async () => {
    const posted: Array<Record<string, unknown>> = [];
    const { jobs, spool, native, dir } = setup(posted);
    try {
      const terminal = job("job-a", "succeeded", { result: "done" });
      await jobs.observe({ eventId: "e1", job: terminal });
      const delivery: JobDelivery = { id: "delivery-1", job: terminal };
      expect(await jobs.deliver([delivery], "task-2")).toEqual(["delivery-1"]);
      expect(native.placed).toHaveLength(1);
      // A retry of the same admitted task reports the stable receipt but
      // does not ask the native runtime to drop a second copy.
      expect(await jobs.deliver([delivery], "task-2")).toEqual(["delivery-1"]);
      // Another task never receives the same completion.
      expect(await jobs.deliver([delivery], "task-3")).toEqual([]);
      expect(native.placed).toHaveLength(1);
      expect(spool.consumedBy("delivery-1")).toBe("task-2");
      const acks = posted.filter((report) => report["consumedBy"] === "task-2");
      expect(acks).toHaveLength(1);
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });

  test("a prompt places only completions whose receipt does not name another task", async () => {
    const { jobs, dir } = setup();
    try {
      const terminal = job("job-a", "succeeded", { result: "done" });
      await jobs.observe({ eventId: "e1", job: terminal });
      const delivery: JobDelivery = { id: "delivery-1", job: terminal };
      // Before any receipt, the admitted turn receives it.
      expect(jobs.unconsumed([delivery], "task-1")).toEqual([delivery]);
      await jobs.deliver([delivery], "task-1");
      // A retry of the same admitted task rebuilds its prompt and keeps the
      // result; another task must not receive it a second time.
      expect(jobs.unconsumed([delivery], "task-1")).toEqual([delivery]);
      expect(jobs.unconsumed([delivery], "task-2")).toEqual([]);
      // A delivery for another session or generation is not this turn's.
      expect(jobs.unconsumed([{ id: "delivery-2", job: { ...terminal, session: "s2" } }], "task-1")).toEqual([]);
      expect(jobs.unconsumed([{ id: "delivery-3", job: { ...terminal, generation: "gen-0" } }], "task-1")).toEqual([]);
      // A restarted pod with no registry reads the same spool.
      expect(unconsumedDeliveries(dir, SESSION, GENERATION, [delivery], "task-1")).toEqual([delivery]);
      expect(unconsumedDeliveries(dir, SESSION, GENERATION, [delivery], "task-2")).toEqual([]);
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });

  test("a completion survives a native drop failure and a replaced generation", async () => {
    const posted: Array<Record<string, unknown>> = [];
    const attempts: string[][] = [];
    const failing = fakeNative({
      async deliver(deliveries) {
        attempts.push(deliveries.map((delivery) => delivery.id));
        throw new Error("native queue refused the drop");
      },
    });
    const dir = mkdtempSync(join(tmpdir(), "daimyo-session-jobs-"));
    const spool = new JobSpool(join(dir, "spool.json"), SESSION, GENERATION, async (report) => {
      posted.push(JSON.parse(JSON.stringify(report)) as Record<string, unknown>);
      return "accepted" as const;
    });
    const jobs = new SessionJobs(SESSION, GENERATION, spool, failing);
    try {
      const terminal = job("job-a", "succeeded", { result: "done" });
      await jobs.observe({ eventId: "e1", job: terminal });
      // The prompt already carried the result; a failed CLI queue drop must
      // not fail the turn or lose the engine acknowledgement.
      expect(await jobs.deliver([{ id: "delivery-1", job: terminal }], "task-2")).toEqual(["delivery-1"]);
      expect(spool.consumedBy("delivery-1")).toBe("task-2");
      const old = { ...terminal, generation: "gen-0", nativeId: "old-job" };
      expect(await jobs.deliver([{ id: "delivery-2", job: old }], "task-2")).toEqual(["delivery-2"]);
      // The current-generation job's queue drop was attempted once; the
      // replaced-pod snapshot never reaches a native lookup.
      expect(attempts).toEqual([["delivery-1"]]);
      expect(spool.consumedBy("delivery-2")).toBe("task-2");
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });

  test("a native window appends from its absolute offset without duplication", async () => {
    let reads = 0;
    const native = fakeNative({
      async output(_j, cursor, limit) {
        reads += 1;
        const all = "abcdefghij";
        const next = Math.min(all.length, cursor + (limit ?? all.length));
        return { text: all.slice(cursor, next), cursor, nextCursor: next, eof: true };
      },
    });
    const dir = mkdtempSync(join(tmpdir(), "daimyo-session-jobs-"));
    const jobs = new SessionJobs(SESSION, GENERATION, new JobSpool(join(dir, "spool.json"), SESSION, GENERATION, async () => "accepted" as const), native);
    try {
      await jobs.observe({ eventId: "e1", job: job("job-a") });
      expect((await jobs.nativeOutput("job-a", 0, 4)).text).toBe("abcd");
      // The second read starts at 2 and overlaps the retained 4 bytes; only
      // "efgh" is new, and the returned slice is the caller's absolute view.
      const second = await jobs.nativeOutput("job-a", 2, 4);
      expect(second.text).toBe("cdef");
      expect(jobs.output("job-a", 0).text).toBe("abcdef");
      // A cursor past the end keeps its position and reports the hole.
      const past = await jobs.nativeOutput("job-a", 40);
      expect(past.text).toBe("");
      expect(past.nextCursor).toBe(40);
      expect(past.gap).toEqual({ from: 6, to: 40 });
      expect(reads).toBe(3);
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });

  test("a terminal frame seeds the retained output without a native read", async () => {
    const { jobs, dir } = setup();
    try {
      const snapshot = { baseCursor: 7, text: "REAL_DONE\n", eof: true };
      await jobs.observe({ eventId: "frame-1", job: job("job-a", "succeeded"), outputSnapshot: snapshot });
      const stored = jobs.get("job-a");
      if (stored === undefined) throw new Error("terminal job is missing");
      expect(stored.outputSnapshot).toEqual(snapshot);
      expect(stored.outputCursor).toBe(17);
      expect(jobs.output("job-a", 0)).toMatchObject({ text: "REAL_DONE\n", eof: true, nextCursor: 17 });
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });

  test("registration waits for the spool retry instead of accepting a failed post", async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-session-jobs-"));
    let attempts = 0;
    const spool = new JobSpool(
      jobSpoolPath(dir, SESSION),
      SESSION,
      GENERATION,
      async () => (++attempts === 1 ? "retry" as const : "accepted" as const),
      { baseMs: 5, maxMs: 10 },
    );
    const jobs = new SessionJobs(SESSION, GENERATION, spool, fakeNative());
    try {
      await expect(jobs.observe({ eventId: "e1", job: job("job-a") })).rejects.toThrow("not accepted");
      await jobs.registrationOf("job-a");
      expect(spool.queued()).toEqual([]);
      expect(spool.acceptedEvent("e1")).toBe(true);
      expect(attempts).toBeGreaterThan(1);
    } finally {
      spool.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("a permanently refused registration is not reported as durable", async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-session-jobs-"));
    const spool = new JobSpool(jobSpoolPath(dir, SESSION), SESSION, GENERATION, async () => "refused" as const);
    const jobs = new SessionJobs(SESSION, GENERATION, spool, fakeNative());
    try {
      await jobs.observe({ eventId: "e1", job: job("job-a") });
      await expect(jobs.registrationOf("job-a")).rejects.toThrow("refused");
    } finally {
      spool.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

});

for (const terminal of [false, true]) {
  test(`shrinking ${terminal ? "terminal" : "running"} previews never poison registration`, async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-window-"));
    let prior: BackgroundJob["outputSnapshot"];
    const posted: BackgroundJob[] = [];
    const spool = new JobSpool(jobSpoolPath(dir, SESSION), SESSION, GENERATION, async (report) => {
      const next = report.job.outputSnapshot;
      if (prior && next && (next.baseCursor < prior.baseCursor || next.baseCursor + Buffer.byteLength(next.text) < prior.baseCursor + Buffer.byteLength(prior.text) || (prior.eof && !next.eof))) return "refused";
      prior = next;
      posted.push(report.job);
      return "accepted";
    });
    const jobs = new SessionJobs(SESSION, GENERATION, spool, fakeNative());
    try {
      const first = { baseCursor: 10, text: "long running preview", eof: false };
      await jobs.observe({ eventId: "long", job: job("preview", "running", { outputSnapshot: first }), outputSnapshot: first });
      const short = { baseCursor: 0, text: "完了", eof: terminal };
      await jobs.observe({ eventId: "short", job: job("preview", terminal ? "succeeded" : "running", { revision: 2, outputSnapshot: short }), outputSnapshot: short });
      await jobs.registrationOf("preview");
      expect(spool.refusedReports()).toHaveLength(0);
      const out = jobs.output("preview", 0);
      expect(out.eof).toBe(terminal);
      expect(out.text).toBe(terminal ? short.text : first.text);
      expect(out.nextCursor).toBeGreaterThanOrEqual(30);
      expect(posted.at(-1)?.outputSnapshot).toEqual(jobs.get("preview")?.outputSnapshot);
      const controller = new AbortController();
      controller.abort();
      await jobs.registrationOf("preview", controller.signal);
    } finally { spool.close(); rmSync(dir, { recursive: true, force: true }); }
  });
}

test("an accepted registration succeeds even after its caller aborts", async () => {
  const { jobs, dir, spool } = setup();
  try {
    await jobs.observe({ eventId: "accepted", job: job("accepted") });
    const controller = new AbortController();
    controller.abort();
    await jobs.registrationOf("accepted", controller.signal);
    expect(jobs.registered("accepted")).toBe(true);
  } finally { spool.close(); rmSync(dir, { recursive: true, force: true }); }
});

test("a final body with a reset base preserves both window boundaries and eof", async () => {
  const { jobs, dir, spool } = setup();
  try {
    await jobs.observe({ eventId: "preview", job: job("reset"), outputSnapshot: { baseCursor: 100, text: "preview", eof: false } });
    const finalBody = "final".repeat(30);
    await jobs.observe({ eventId: "final", job: job("reset", "succeeded"), outputSnapshot: { baseCursor: 0, text: finalBody, eof: true } });
    const final = jobs.get("reset")!;
    expect(final.outputSnapshot).toEqual({ baseCursor: 100, text: finalBody, eof: true });
    expect(final.outputCursor).toBe(250);
    // Late running previews cannot reopen an ended output stream.
    await jobs.observe({ eventId: "late", job: job("reset", "running", { revision: 3 }), outputSnapshot: { baseCursor: 100, text: finalBody, eof: false } });
    await jobs.registrationOf("reset");
    expect(jobs.output("reset", 0)).toMatchObject({ text: finalBody, eof: true, gap: { from: 0, to: 100 } });
    expect(spool.refusedReports()).toHaveLength(0);
  } finally { spool.close(); rmSync(dir, { recursive: true, force: true }); }
});


test("terminal observation retains output written after an earlier live read", async () => {
  const { jobs, native, dir, spool, posted } = setup();
  let output = "START\n";
  let ended = false;
  native.output = async (_job, cursor, limit) => {
    const end = Math.min(output.length, cursor + (limit ?? output.length));
    return { text: output.slice(cursor, end), cursor, nextCursor: end, eof: ended && end === output.length };
  };
  try {
    await jobs.observe({ eventId: "started", job: job("live-tail") });
    expect(await jobs.nativeOutput("live-tail", 0)).toMatchObject({ text: "START\n", eof: false });
    output += "FINAL\n";
    ended = true;
    await jobs.observe({ eventId: "ended", job: job("live-tail", "failed", { exitCode: 7 }) });
    expect(jobs.output("live-tail", 0)).toMatchObject({ text: "START\nFINAL\n", eof: true });
    expect((posted.at(-1) as any).job).toMatchObject({ exitCode: 7, outputSnapshot: { baseCursor: 0, text: "START\nFINAL\n", eof: true } });
  } finally { spool.close(); rmSync(dir, { recursive: true, force: true }); }
});

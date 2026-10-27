import { describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { JobReport } from "../src/background-jobs.ts";
import { JobSpool } from "../src/harness/job-spool.ts";

const SESSION = "s1";
const GENERATION = "gen-1";

function report(eventId: string): JobReport {
  return {
    generation: GENERATION,
    eventId,
    job: {
      id: "job-a", session: SESSION, generation: GENERATION, nativeId: "job-a", revision: 1,
      kind: "command", originTask: "task-1", originTurn: 1, parentToolCallId: "call-1",
      label: "job-a", state: "running", createdAt: "2026-10-27T00:00:00Z",
    },
  };
}

describe("JobSpool durability", () => {
  test("reports persist until accepted and are not replayed twice", async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-spool-"));
    const path = join(dir, "spool.json");
    try {
      const seen: string[] = [];
      let accept = false;
      const spool = new JobSpool(path, SESSION, GENERATION, async (r) => { seen.push(r.eventId); return accept ? "accepted" as const : "retry" as const; });
      await expect(spool.submit(report("e1"))).rejects.toThrow("not accepted");
      expect(existsSync(path)).toBe(true);
      expect(spool.queued().map((r) => r.eventId)).toEqual(["e1"]);
      // This spool's retry timer would race the reopened spool below.
      spool.close();
      // A fresh spool over the same file still holds the unaccepted report.
      const reopened = new JobSpool(path, SESSION, GENERATION, async (r) => { seen.push(r.eventId); return "accepted" as const; });
      expect(reopened.queued().map((r) => r.eventId)).toEqual(["e1"]);
      await reopened.flush();
      expect(reopened.queued()).toEqual([]);
      expect(JSON.parse(readFileSync(path, "utf8")).reports).toEqual([]);
      // Duplicate event ids collapse to one stored report.
      accept = true;
      const again = new JobSpool(path, SESSION, GENERATION, async () => "accepted" as const);
      await again.submit(report("e2"));
      await again.submit(report("e2"));
      expect(again.queued()).toEqual([]);
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });

  test("delivery receipts are durable and first-task-wins", async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-spool-"));
    const path = join(dir, "spool.json");
    try {
      const spool = new JobSpool(path, SESSION, GENERATION, async () => "accepted" as const);
      expect(spool.acknowledge("d1", "task-2")).toBe(true);
      expect(spool.acknowledge("d1", "task-2")).toBe(true);
      expect(spool.acknowledge("d1", "task-3")).toBe(false);
      const reopened = new JobSpool(path, SESSION, GENERATION, async () => "accepted" as const);
      expect(reopened.consumedBy("d1")).toBe("task-2");
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });

  test("a report for another generation or session is refused", async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-spool-"));
    try {
      const spool = new JobSpool(join(dir, "spool.json"), SESSION, GENERATION, async () => "accepted" as const);
      const foreign = report("e1");
      foreign.generation = "other";
      await expect(spool.submit(foreign)).rejects.toThrow("generation");
      const wrongSession = report("e2");
      wrongSession.job = { ...wrongSession.job, session: "other" };
      await expect(spool.submit(wrongSession)).rejects.toThrow("session");
    } finally { rmSync(dir, { recursive: true, force: true }); }
  });
  test("a transient failure is retried from the durable spool without another event", async () => {
    const dir = mkdtempSync(join(tmpdir(), "daimyo-spool-"));
    const path = join(dir, "spool.json");
    let attempts = 0;
    const spool = new JobSpool(
      path,
      SESSION,
      GENERATION,
      async () => (++attempts === 1 ? "retry" as const : "accepted" as const),
      { baseMs: 5, maxMs: 10 },
    );
    try {
      await expect(spool.submit(report("e1"))).rejects.toThrow("not accepted");
      expect(spool.queued().map((r) => r.eventId)).toEqual(["e1"]);
      const deadline = Date.now() + 1_000;
      while (spool.queued().length > 0 && Date.now() < deadline) await Bun.sleep(10);
      expect(spool.queued()).toEqual([]);
      expect(spool.acceptedEvent("e1")).toBe(true);
      expect(attempts).toBeGreaterThan(1);
    } finally {
      spool.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });

});

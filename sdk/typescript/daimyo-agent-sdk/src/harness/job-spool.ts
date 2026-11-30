/**
 * Bounded, durable job reports and delivery receipts (spec §11a.9).
 *
 * Reports stay on disk until the engine accepts them. A completion stays
 * pending until an admitted task places it in model context and the spool
 * records that task id. Replaying the same delivery does not post it twice.
 */
import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import {
  JOB_EVENTS_PORT,
  parseJobReport,
  type JobDelivery,
  type JobReport,
} from "../background-jobs.ts";

/** How many unacknowledged reports one session keeps before launches wait. */
export const JOB_SPOOL_LIMIT = 256;

/** First retry delay for a report the engine did not accept. */
export const JOB_SPOOL_RETRY_BASE_MS = 250;

/** Longest wait between report retries while the session stays open. */
export const JOB_SPOOL_RETRY_MAX_MS = 30_000;

type SpoolFile = {
  reports: JobReport[];
  /** Delivery id → admitted task that placed it in model context. */
  receipts: Record<string, string>;
};

/** Where one session's reports and receipts live. */
export function jobSpoolPath(stateDir: string, session: string): string {
  return join(stateDir, "jobs", `${encodeURIComponent(session)}.json`);
}

/** Posts one report and keeps it until the engine answers 2xx. */
export class JobSpool {
  private readonly pending = new Map<string, JobReport>();
  private readonly receipts = new Map<string, string>();
  private readonly waiting: Array<() => void> = [];
  private retryTimer: NodeJS.Timeout | undefined;
  private retryAttempt = 0;
  private closed = false;

  /** Reports the engine permanently refused, kept for diagnosis. */
  private readonly refused = new Map<string, JobReport>();
  /** Event ids the engine accepted in this process, for idempotent waits. */
  private readonly accepted = new Map<string, true>();

  constructor(
    readonly path: string,
    private readonly session: string,
    private readonly generation: string,
    private readonly post: (report: JobReport) => Promise<PostOutcome> = postJobReport,
    private readonly retry: { baseMs?: number; maxMs?: number } = {},
  ) {
    this.load();
    // A report left by an earlier process is already durable. Resume its
    // delivery without waiting for a new native frame or a human turn.
    if (this.pending.size > 0) this.scheduleRetry();
  }

  /** Reports the engine permanently refused (4xx); they no longer block. */
  refusedReports(): readonly JobReport[] {
    return [...this.refused.values()];
  }

  /** Unacknowledged reports, oldest first. */
  queued(): readonly JobReport[] {
    return [...this.pending.values()];
  }

  /** Whether this delivery was already placed in model context. */
  consumedBy(deliveryId: string): string | undefined {
    return this.receipts.get(deliveryId);
  }

  /**
   * Queue a report and wait until the engine accepts it.
   *
   * A repeat of the same event id does not create another report. Callers
   * that would pass the bound wait until an earlier report is accepted.
   */
  async submit(report: JobReport): Promise<void> {
    if (report.generation !== this.generation) throw new Error("job report generation does not match this runtime");
    if (report.job.session !== this.session) throw new Error("job report session does not match this runtime");
    // The report's own generation is this runtime's. The snapshot may come
    // from a delivery the engine retained across a pod replacement; the
    // engine validates that provenance, and refusing it here would lose the
    // acknowledgement of a result this runtime did inject.
    if (this.accepted.has(report.eventId)) return;
    while (this.pending.size >= JOB_SPOOL_LIMIT && !this.pending.has(report.eventId)) {
      const gate = Promise.withResolvers<void>();
      this.waiting.push(gate.resolve);
      await gate.promise;
    }
    if (!this.pending.has(report.eventId)) {
      this.pending.set(report.eventId, report);
      this.persist();
    }
    this.clearRetry();
    await this.flush();
    if (this.pending.has(report.eventId)) throw new Error("job report was not accepted");
  }

  /** Stop scheduling retries; reports already on disk stay there. */
  close(): void {
    this.closed = true;
    this.clearRetry();
  }

  /** Flush pending reports now; a retryable failure reschedules rather than throwing. */
  async flush(): Promise<void> {
    await this.flushNow();
  }

  /** Whether this process saw the engine accept `eventId`. */
  acceptedEvent(eventId: string): boolean {
    return this.accepted.has(eventId);
  }


  /**
   * Record that `taskId` placed `deliveryId` in model context.
   *
   * The first receipt wins. A repeat for the same task is a no-op; a repeat
   * for a different task is refused so the result cannot be injected twice.
   */
  acknowledge(deliveryId: string, taskId: string): boolean {
    const existing = this.receipts.get(deliveryId);
    if (existing !== undefined) return existing === taskId;
    this.receipts.set(deliveryId, taskId);
    this.persist();
    return true;
  }

  /**
   * Durably receipts one completion delivery placed into `taskId`'s prompt and
   * submits the engine report (retrying any earlier unaccepted report on replay).
   */
  async receiptDelivery(
    delivery: JobDelivery,
    taskId: string,
  ): Promise<"placed" | "replay" | "skipped"> {
    const prior = this.consumedBy(delivery.id);
    if (prior !== undefined) {
      if (prior === taskId) {
        void this.flush().catch(() => undefined);
        return "replay";
      }
      return "skipped";
    }
    if (!this.acknowledge(delivery.id, taskId)) return "skipped";
    await this.submit({
      generation: this.generation,
      eventId: `delivery:${delivery.id}:${taskId}`,
      job: delivery.job,
      consumedBy: taskId,
    });
    return "placed";
  }

  private async flushNow(): Promise<void> {
    for (const [eventId, report] of this.pending) {
      let outcome: PostOutcome;
      try {
        outcome = await this.post(report);
      } catch {
        // A transport failure is retryable even when the injected poster did
        // not classify it; the durable report is the source of truth.
        outcome = "retry";
      }
      if (outcome === "retry") {
        break;
      }
      this.pending.delete(eventId);
      if (outcome === "accepted") {
        this.accepted.set(eventId, true);
        if (this.accepted.size > 4096) {
          const oldest = this.accepted.keys().next().value;
          if (oldest !== undefined) this.accepted.delete(oldest);
        }
      }
      // A permanent refusal is recorded, not retried: it must not
      // head-block every later report behind it.
      if (outcome === "refused") this.refused.set(eventId, report);
      this.persist();
      const waiter = this.waiting.shift();
      waiter?.();
    }
    if (this.pending.size === 0) {
      this.retryAttempt = 0;
      this.clearRetry();
      return;
    }
    this.scheduleRetry();
  }

  private scheduleRetry(): void {
    if (this.closed || this.retryTimer !== undefined || this.pending.size === 0) return;
    const base = this.retry.baseMs ?? JOB_SPOOL_RETRY_BASE_MS;
    const cap = this.retry.maxMs ?? JOB_SPOOL_RETRY_MAX_MS;
    const delay = Math.min(cap, base * 2 ** Math.min(this.retryAttempt, 16));
    this.retryAttempt += 1;
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      void this.flush().catch(() => undefined);
    }, delay);
    this.retryTimer.unref?.();
  }

  private clearRetry(): void {
    if (this.retryTimer === undefined) return;
    clearTimeout(this.retryTimer);
    this.retryTimer = undefined;
  }

  private load(): void {
    let parsed: unknown;
    try {
      parsed = JSON.parse(readFileSync(this.path, "utf8"));
    } catch {
      return;
    }
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return;
    const file = parsed as Partial<SpoolFile>;
    if (Array.isArray(file.reports)) {
      for (const entry of file.reports) {
        try {
          const report = parseJobReport(entry);
          if (report.generation === this.generation && report.job.session === this.session) {
            this.pending.set(report.eventId, report);
          }
        } catch {
          // A corrupt entry cannot be replayed; the rest of the spool still is.
        }
      }
    }
    if (typeof file.receipts === "object" && file.receipts !== null && !Array.isArray(file.receipts)) {
      for (const [deliveryId, taskId] of Object.entries(file.receipts)) {
        if (deliveryId.length > 0 && typeof taskId === "string" && taskId.length > 0) this.receipts.set(deliveryId, taskId);
      }
    }
  }

  private persist(): void {
    const file: SpoolFile = { reports: [...this.pending.values()], receipts: Object.fromEntries(this.receipts) };
    mkdirSync(join(this.path, ".."), { recursive: true });
    const temporary = `${this.path}.${process.pid}.tmp`;
    writeFileSync(temporary, JSON.stringify(file));
    renameSync(temporary, this.path);
  }
}

/** Outcome of one report post: accepted, permanently refused, or retryable. */
export type PostOutcome = "accepted" | "refused" | "retry";

/**
 * POST one report to the sidecar's session job-events route.
 *
 * A 4xx is a permanent refusal (the engine will never accept this report);
 * a network failure or 5xx is retryable. Callers must not let a permanent
 * refusal head-block the queue behind it.
 */
export async function postJobReport(report: JobReport, fetchImpl: typeof fetch = fetch): Promise<PostOutcome> {
  const response = await fetchImpl(
    `http://127.0.0.1:${JOB_EVENTS_PORT}/v1/sessions/${encodeURIComponent(report.job.session)}/job-events`,
    {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(report),
    },
  ).catch(() => undefined);
  if (response === undefined) return "retry";
  if (response.ok) return "accepted";
  return response.status >= 400 && response.status < 500 ? "refused" : "retry";
}

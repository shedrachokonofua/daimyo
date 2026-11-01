/**
 * Session-lifetime job registry (spec §11a.9).
 *
 * Native adapters observe, read, stop, and deliver. This module keeps the
 * snapshots, the output spool, and the receipts. It does not start a shell
 * or a model turn. A completion enters model context only through
 * {@link SessionJobs.place}, and only for a delivery the admitted turn named.
 */
import {
  ENGINE_GENERATION,
  isTerminalJobState,
  sliceJobOutput,
  type BackgroundJob,
  type JobDelivery,
  type JobKind,
  type JobOutput,
  type JobOutputSnapshot,
  type JobReport,
  type JobState,
} from "../background-jobs.ts";
import { JobSpool, jobSpoolPath } from "./job-spool.ts";
import { JOB_OUTPUT_RETENTION, jobOutputDir, JobOutputSpool } from "./output-spool.ts";
import { join } from "node:path";

/**
 * Whether a delivery's job may enter this runtime's prompt: a job of the
 * runtime's own generation, or an engine-owned `agent_call` (generation
 * {@link ENGINE_GENERATION}), whose child runs outside every runtime.
 */
function belongsToRuntime(job: BackgroundJob, session: string, generation: string): boolean {
  if (job.session !== session) return false;
  return job.generation === generation || (job.kind === "agent_call" && job.generation === ENGINE_GENERATION);
}

/**
 * Receipt-only filter for a turn whose session registry does not exist yet
 * (a restarted pod, or the first admitted turn). It reads the same spool the
 * registry will use, so a completion receipted for another task is never
 * placed twice even when no process is warm.
 */
export function unconsumedDeliveries(
  stateDir: string,
  session: string,
  generation: string,
  deliveries: readonly JobDelivery[],
  taskId: string,
): JobDelivery[] {
  if (deliveries.length === 0) return [];
  const spool = new JobSpool(jobSpoolPath(stateDir, session), session, generation, async () => "retry");
  // Receipt-only view: do not resume a report queue with a fake poster.
  spool.close();
  return deliveries.filter((delivery) => {
    if (!belongsToRuntime(delivery.job, session, generation)) return false;
    const prior = spool.consumedBy(delivery.id);
    return prior === undefined || prior === taskId;
  });
}
/** What one native runtime can do. The wire behind it stays private. */
export interface NativeJobs {
  readonly kind: "omp" | "claude-code";
  /** Kinds this runtime can actually observe, read, stop, and defer. */
  readonly kinds: readonly JobKind[];
  list(): Promise<BackgroundJob[]>;
  output(job: BackgroundJob, cursor: number, limit?: number): Promise<JobOutput>;
  stop(job: BackgroundJob): Promise<BackgroundJob>;
  /**
   * Place these deliveries into the current admitted model context exactly
   * once. Returns the delivery ids that were placed. Must not start a turn.
   */
  deliver(deliveries: readonly JobDelivery[], taskId: string): Promise<readonly string[]>;
}

/** A native lifecycle frame the protocol decoded while no turn had to be active. */
export type ObservedJob = {
  /** Stable id for this observation. Repeats are idempotent. */
  eventId: string;
  job: BackgroundJob;
  /** Append-only output since the previous observation, when the runtime sent it. */
  output?: string;
  /** Authoritative retained window; replaces the local window when sent. */
  outputSnapshot?: JobOutputSnapshot;
};

/** One registered job plus the output retained for cursor reads. */
type LiveJob = {
  job: BackgroundJob;
  output: JobOutputSpool;
  eof: boolean;
};

/** Supplies the durable output spool for one job id. */
export type OutputSpoolFactory = (jobId: string) => JobOutputSpool;

const RANK: Record<JobState, number> = {
  running: 1,
  stopping: 2,
  succeeded: 3,
  failed: 3,
  canceled: 3,
  lost: 3,
};

/** Jobs of one session generation. */
export class SessionJobs {
  private readonly jobs = new Map<string, LiveJob>();
  private readonly byNative = new Map<string, string>();
  private readonly placed = new Map<string, string>();
  private readonly registration = new Map<string, Promise<void>>();
  /** Last observation event id applied per job; replays keep the snapshot. */
  private readonly lastEvents = new Map<string, string>();
  /** Latest report queued for a job, so registration waits for that report. */
  private readonly lastReport = new Map<string, string>();
  /** Job ids whose completion an admitted turn placed in its prompt. */
  private readonly placedJobs = new Set<string>();
  /** Waiters released by the next admitted turn. */
  private readonly admissions: Array<() => void> = [];

  constructor(
    readonly session: string,
    readonly generation: string,
    private readonly spool: JobSpool,
    private readonly native: NativeJobs,
    private readonly now: () => string = () => new Date().toISOString().replace(/\.\d+Z$/, "Z"),
    private readonly outputFor: OutputSpoolFactory = (jobId) => new JobOutputSpool(jobOutputDir(join(spool.path, ".."), session), jobId),
  ) {}

  /** Kinds this runtime can actually observe, read, stop, and defer. */
  get kinds(): readonly JobKind[] {
    return this.native.kinds;
  }

  /** True only when the native adapter implements the full job contract. */
  get supported(): boolean {
    return this.native.kinds.length > 0;
  }


  /** Whether any job of this generation is still running or stopping. */
  hasLive(): boolean {
    return this.live().length > 0;
  }
  /**
   * Whether a terminal job's completion has not entered any admitted prompt.
   * A CLI that could resume itself must be held until the engine admits one.
   */
  hasPendingCompletion(): boolean {
    return this.list().some((job) => isTerminalJobState(job.state) && !this.placedJobs.has(job.id));
  }

  /** The next admitted turn may consume a completion. */
  admit(): void {
    const pending = this.admissions.splice(0);
    for (const release of pending) release();
  }

  /**
   * Resolves at the next {@link admit}. Rejects when `signal` aborts. Used to
   * hold parent model calls while an idle completion awaits admission.
   */
  untilAdmitted(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) return Promise.reject(new Error("background job admission was aborted"));
    const admitted = Promise.withResolvers<void>();
    const onAbort = () => admitted.reject(new Error("background job admission was aborted"));
    signal?.addEventListener("abort", onAbort, { once: true });
    this.admissions.push(() => {
      signal?.removeEventListener("abort", onAbort);
      admitted.resolve();
    });
    return admitted.promise;
  }


  /** Native inventory for adoption; concrete wires stay in the adapter. */
  nativeList(): Promise<BackgroundJob[]> {
    return this.native.list();
  }


  /**
   * Resolves when no job is live. Rejects when `signal` aborts. Keeps a
   * reply's stream segment open only while native work remains.
   */
  waitForLive(signal?: AbortSignal): Promise<void> {
    if (!this.hasLive()) return Promise.resolve();
    if (signal?.aborted) return Promise.reject(new Error("background job wait was aborted"));
    const done = Promise.withResolvers<void>();
    const onAbort = () => done.reject(new Error("background job wait was aborted"));
    signal?.addEventListener("abort", onAbort, { once: true });
    const poll = setInterval(() => {
      if (!this.hasLive()) {
        clearInterval(poll);
        signal?.removeEventListener("abort", onAbort);
        done.resolve();
      }
    }, 100);
    poll.unref?.();
    return done.promise;
  }

  /** Whether `nativeId` has a durable registration acknowledgement. */
  registered(nativeId: string): boolean {
    const id = this.byNative.get(nativeId);
    if (id === undefined) return false;
    const eventId = this.lastReport.get(id);
    if (eventId === undefined) return true;
    if (this.spool.acceptedEvent(eventId)) return true;
    if (this.refused(nativeId)) return false;
    return !this.spool.queued().some((report) => report.eventId === eventId);
  }

  /**
   * Whether the engine permanently refused `nativeId`'s latest report. The
   * refusal is final: no retry registers it, and the launch gate already
   * answered the native launcher with it.
   */
  refused(nativeId: string): boolean {
    const id = this.byNative.get(nativeId);
    const eventId = id === undefined ? undefined : this.lastReport.get(id);
    return eventId !== undefined && this.spool.refusedReports().some((report) => report.eventId === eventId);
  }

  /**
   * Wait until `nativeId` is durably registered.
   *
   * Resolves once the engine has accepted the latest report. A transient post
   * failure leaves the report on disk and the spool retries it; this waits for
   * that retry instead of declaring a registration that never reached the
   * engine. Rejects on a permanent refusal, on a report that never entered the
   * spool, or when `signal` aborts.
   */
  async registrationOf(nativeId: string, signal?: AbortSignal): Promise<void> {
    const id = this.byNative.get(nativeId);
    if (id === undefined) throw new Error(`background job ${nativeId} is not registered`);
    const eventId = this.lastReport.get(id);
    if (eventId === undefined) throw new Error(`background job ${nativeId} has no registration report`);
    if (this.spool.acceptedEvent(eventId)) return;
    if (signal?.aborted) throw new Error("background job registration was aborted");
    if (this.spool.refusedReports().some((report) => report.eventId === eventId)) {
      throw new Error("job registration was refused");
    }
    const pending = this.registration.get(id);
    if (pending !== undefined) {
      const abort = Promise.withResolvers<void>();
      const onAbort = () => abort.reject(new Error("background job registration was aborted"));
      signal?.addEventListener("abort", onAbort, { once: true });
      try {
        await Promise.race([pending, abort.promise]);
      } catch {
        // A retryable failure is still durable on disk; fall through and wait
        // for the spool's retry rather than reporting a failed registration.
      } finally {
        signal?.removeEventListener("abort", onAbort);
      }
    }
    await this.waitForReport(eventId, signal);
    if (this.spool.acceptedEvent(eventId)) return;
    if (this.spool.refusedReports().some((report) => report.eventId === eventId)) {
      throw new Error("job registration was refused");
    }
    throw new Error("job registration was not accepted");
  }

  private async waitForReport(eventId: string, signal?: AbortSignal): Promise<void> {
    while (this.spool.queued().some((report) => report.eventId === eventId)) {
      if (signal?.aborted) throw new Error("background job registration was aborted");
      await new Promise<void>((resolve, reject) => {
        let timer: NodeJS.Timeout | undefined;
        const onAbort = () => {
          clearTimeout(timer);
          reject(new Error("background job registration was aborted"));
        };
        timer = setTimeout(() => {
          signal?.removeEventListener("abort", onAbort);
          resolve();
        }, 50);
        signal?.addEventListener("abort", onAbort, { once: true });
      });
    }
  }

  /** Observe one native frame and wait until its registration is durable. */
  async observe(observed: ObservedJob): Promise<BackgroundJob> {
    const current = this.lookup(observed.job.nativeId);
    const job = this.merge(current?.job, observed.job, observed.eventId);
    const live = current ?? { job, output: this.outputFor(job.id), eof: false };
    live.job = job;
    this.lastReport.set(job.id, observed.eventId);
    if (observed.outputSnapshot !== undefined) {
      live.output.seed(observed.outputSnapshot);
      // The spool owns the absolute window, including when it ignores stale previews.
      live.job = { ...live.job, outputCursor: live.output.totalBytes, outputSnapshot: live.output.reportWindow() };
    } else if (observed.output !== undefined && observed.output.length > 0) {
      live.output.append(observed.output);
      live.job = { ...live.job, outputCursor: live.output.totalBytes, outputSnapshot: live.output.reportWindow() };
    }
    if (isTerminalJobState(live.job.state)) {
      // A terminal frame with no runtime snapshot (a runtime that reports
      // state only) still captures the end from native output when complete.
      if (observed.outputSnapshot === undefined) {
        try {
          const out = await this.native.output(live.job, 0, JOB_OUTPUT_RETENTION);
          const bytes = Buffer.byteLength(out.text, "utf8");
          const base = out.gap?.to ?? Math.max(0, out.nextCursor - bytes);
          if (out.text.length > 0 && (out.eof || out.nextCursor === base + bytes)) {
            if (live.output.seed({ baseCursor: base, text: out.text, eof: true })) {
              live.job = { ...live.job, outputCursor: base + bytes };
            }
          }
        } catch {
          // The native process may already be gone; frames carry the tail when
          // they can, and an empty snapshot is better than inventing output.
        }
      }
      live.eof = true;
      live.output.close();
      // Even a job that never wrote a byte publishes its end: the engine's
      // durable copy must answer `eof` without this pod.
      live.job = { ...live.job, outputCursor: live.output.totalBytes, outputSnapshot: live.output.reportWindow() };
    }
    this.jobs.set(live.job.id, live);
    this.byNative.set(live.job.nativeId, live.job.id);
    // The snapshot carries the retained tail so the engine can serve reads
    // after this pod is gone; the window base and eof only move forward.
    const report: JobReport = { generation: this.generation, eventId: observed.eventId, job: live.job };
    const posted = this.spool.submit(report);
    // A second observation of the same job queues behind the first, so
    // `registrationOf` cannot resolve on an earlier report alone.
    const previous = this.registration.get(live.job.id);
    const chained = previous === undefined ? posted : previous.then(() => posted, () => posted);
    this.registration.set(live.job.id, chained);
    try {
      await chained;
    } finally {
      if (this.registration.get(live.job.id) === chained) this.registration.delete(live.job.id);
    }
    return live.job;
  }

  /** Every job of this generation, including terminal ones still retained. */
  list(): BackgroundJob[] {
    return [...this.jobs.values()].map((live) => live.job);
  }

  /** Jobs still running or stopping. Native inventory uses this for adoption. */
  live(): BackgroundJob[] {
    return this.list().filter((job) => !isTerminalJobState(job.state));
  }

  get(id: string): BackgroundJob | undefined {
    return this.jobs.get(id)?.job ?? this.lookup(id)?.job;
  }

  /** Read retained output. Missing bytes are a gap, not invented text. */
  output(id: string, cursor = 0, limit?: number): JobOutput {
    const live = this.jobs.get(id) ?? this.lookup(id);
    if (live === undefined) throw new Error(`background job ${id} is not registered`);
    return live.output.read(cursor, limit);
  }

  /** Ask the native runtime to stop one job and record the observed snapshot. */
  async stop(id: string, requestId: string): Promise<BackgroundJob> {
    const live = this.jobs.get(id) ?? this.lookup(id);
    if (live === undefined) throw new Error(`background job ${id} is not registered`);
    if (isTerminalJobState(live.job.state)) return live.job;
    const stopped = await this.native.stop(live.job);
    return this.observe({ eventId: `${requestId}:stopped`, job: { ...live.job, ...stopped, nativeId: live.job.nativeId } });
  }
  /**
   * Deliveries this admitted task may place in its prompt. A receipt for
   * another task means the result already entered model context and must not
   * enter it again. A receipt for *this* task is a retry of the same admitted
   * turn: its prompt is rebuilt, so the result belongs in it again.
   */
  unconsumed(deliveries: readonly JobDelivery[], taskId: string): JobDelivery[] {
    return deliveries.filter((delivery) => {
      if (!belongsToRuntime(delivery.job, this.session, this.generation)) return false;
      const prior = this.spool.consumedBy(delivery.id);
      return prior === undefined || prior === taskId;
    });
  }

  /**
   * Record that an admitted turn placed these completions in model context.
   *
   * The caller composes the completion text into the turn's prompt before
   * calling this: a receipt is only written for a completion that actually
   * entered the prompt, so a receipt never claims a result the model did not
   * receive. A repeat for the same task reports the same ids (the receipt is
   * stable); a completion already receipted for another task is not injected
   * twice and is not reported as placed.
   *
   * A native job of this generation also has its queued native follow-up
   * dropped: the text is already in the prompt, so the CLI must not wake the
   * parent with a second copy. The drop is best effort — the model already
   * has the text and a failed drop leaves the entry deferred, never injected.
   * An engine-owned `agent_call` has no native entry: it is receipted through
   * the same spool path and never reaches {@link NativeJobs.deliver}.
   */
  async deliver(deliveries: readonly JobDelivery[], taskId: string): Promise<readonly string[]> {
    const placed: string[] = [];
    const toDrop: JobDelivery[] = [];
    for (const delivery of deliveries) {
      if (delivery.job.session !== this.session) {
        throw new Error("completion does not belong to this session");
      }
      const prior = this.spool.consumedBy(delivery.id);
      if (prior !== undefined) {
        if (prior === taskId) {
          // The same admitted task is being rebuilt (its first attempt did
          // not reach the prompt): report the ids again and retry any report
          // the first attempt could not post.
          placed.push(delivery.id);
          this.placedJobs.add(delivery.job.id);
          void this.spool.flush().catch(() => undefined);
        }
        continue;
      }
      if (!this.spool.acknowledge(delivery.id, taskId)) continue;
      this.placed.set(delivery.id, taskId);
      this.placedJobs.add(delivery.job.id);
      placed.push(delivery.id);
      await this.spool.submit({
        generation: this.generation,
        eventId: `delivery:${delivery.id}:${taskId}`,
        job: delivery.job,
        consumedBy: taskId,
      });
      if (delivery.job.kind !== "agent_call" && delivery.job.generation === this.generation && this.idForNative(delivery.job.nativeId) !== undefined) {
        toDrop.push(delivery);
      }
    }
    if (toDrop.length > 0) await this.native.deliver(toDrop, taskId).catch(() => undefined);
    return placed;
  }

  private lookup(nativeOrId: string): LiveJob | undefined {
    const id = this.byNative.get(nativeOrId) ?? nativeOrId;
    return this.jobs.get(id);
  }

  /** Stored job id for a native id, without exposing registry internals. */
  idForNative(nativeId: string): string | undefined {
    return this.byNative.get(nativeId);
  }

  /**
   * Native output retained for cursor reads, refreshing from the runtime.
   *
   * Native tails can start after the requested cursor. Preserve their
   * absolute byte offsets, rebasing across a gap instead of appending it
   * as contiguous output. Empty reads never advance the retained stream.
   */
  async nativeOutput(id: string, cursor = 0, limit?: number): Promise<JobOutput> {
    const live = this.jobs.get(id) ?? this.lookup(id);
    if (live === undefined) throw new Error(`background job ${id} is not registered`);
    const out = await this.native.output(live.job, cursor, limit);
    const retained = live.output.totalBytes;
    if (out.text.length > 0 && out.nextCursor > retained) {
      const bytes = Buffer.from(out.text, "utf8");
      const start = out.nextCursor - bytes.length;
      if (start > retained) {
        live.output.seed({ baseCursor: start, text: out.text, eof: false });
      } else {
        live.output.append(bytes.subarray(retained - start).toString("utf8"));
      }
      live.job = { ...live.job, outputCursor: live.output.totalBytes, outputSnapshot: live.output.reportWindow() };
    }
    if (out.eof) {
      live.eof = true;
      live.output.close();
      live.job = { ...live.job, outputSnapshot: live.output.reportWindow() };
    }
    const read = live.output.read(cursor, limit);
    return out.gap !== undefined && read.gap === undefined ? { ...read, gap: out.gap } : read;
  }

  private merge(previous: BackgroundJob | undefined, next: BackgroundJob, eventId?: string): BackgroundJob {
    if (next.session !== this.session || next.generation !== this.generation) {
      throw new Error("job does not belong to this session generation");
    }
    if (previous === undefined) {
      if (eventId !== undefined) this.lastEvents.set(next.id, eventId);
      return { ...next, revision: 1, createdAt: next.createdAt || this.now() };
    }
    if (RANK[next.state] < RANK[previous.state]) return previous;
    if (isTerminalJobState(previous.state) && next.state !== previous.state) return previous;
    // A repeated observation (same idempotent event id, or same state with
    // no newer revision) keeps the stored snapshot: revision counts real
    // lifecycle changes, not replays.
    const sameState = next.state === previous.state;
    if (sameState && next.revision <= previous.revision) return previous;
    if (eventId !== undefined && this.lastEvents.get(previous.id) === eventId) return previous;
    const merged: BackgroundJob = {
      ...previous,
      ...next,
      id: previous.id,
      originTask: previous.originTask,
      originTurn: previous.originTurn,
      parentToolCallId: previous.parentToolCallId,
      parentJobId: previous.parentJobId,
      revision: previous.revision + 1,
      createdAt: previous.createdAt,
      result: next.result ?? previous.result,
      summary: next.summary ?? previous.summary,
      outputCursor: next.outputCursor ?? previous.outputCursor,
    };
    if (eventId !== undefined) this.lastEvents.set(previous.id, eventId);
    return merged;
  }
}

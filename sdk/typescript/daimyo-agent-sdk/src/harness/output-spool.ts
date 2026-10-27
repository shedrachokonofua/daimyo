/**
 * Durable, bounded per-job output (spec §11a.9).
 *
 * Output is appended to one file per job under the harness state dir, so a
 * workspace snapshot carries it across pod loss. Retention keeps the tail:
 * once a file passes the cap, the head is dropped and the first retained
 * byte (`baseCursor`) is what cursor reads report as a gap. Reads are
 * served from the tail window without loading unbounded history.
 */
import { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { sliceJobOutput, type JobOutput, type JobOutputSnapshot } from "../background-jobs.ts";

/** Bytes of output retained per job (the report window is the same cap). */
export const JOB_OUTPUT_RETENTION = 64 * 1024;

/** Directory holding every job's output file for one session. */
export function jobOutputDir(stateDir: string, session: string): string {
  return join(stateDir, "jobs", "output", encodeURIComponent(session));
}

type OutputMeta = { baseCursor: number; totalBytes: number; eof: boolean };

/** Append-only output for one job, trimmed to its retained tail. */
export class JobOutputSpool {
  private meta: OutputMeta;

  constructor(
    private readonly dir: string,
    private readonly jobId: string,
  ) {
    mkdirSync(dir, { recursive: true });
    this.meta = this.loadMeta();
  }

  private get dataPath(): string {
    return join(this.dir, `${encodeURIComponent(this.jobId)}.log`);
  }

  private get metaPath(): string {
    return join(this.dir, `${encodeURIComponent(this.jobId)}.meta.json`);
  }

  /** Total bytes ever appended (the stream's end cursor). */
  get totalBytes(): number {
    return this.meta.totalBytes;
  }

  /** First retained byte; anything before it is a reported gap. */
  get baseCursor(): number {
    return this.meta.baseCursor;
  }

  get eof(): boolean {
    return this.meta.eof;
  }

  /** Append output and persist. The retained tail is capped; the head drops. */
  append(text: string): void {
    if (text.length === 0) return;
    appendFileSync(this.dataPath, text, "utf8");
    this.meta.totalBytes += Buffer.byteLength(text, "utf8");
    this.trim();
    this.saveMeta();
  }

  /** Mark the stream ended (the job reached a terminal state). */
  close(): void {
    if (this.meta.eof) return;
    this.meta.eof = true;
    this.saveMeta();
  }

  /**
   * Replace the retained window with a runtime-provided snapshot.
   *
   * A running snapshot older than the local stream never rewinds it. A
   * terminal snapshot is authoritative: it carries the runtime's final body.
   * Rebase that body when previews were longer, keeping both absolute window
   * boundaries monotone without retaining preview text as final output.
   */
  seed(snapshot: JobOutputSnapshot): boolean {
    const bytes = Buffer.from(snapshot.text, "utf8");
    const end = snapshot.baseCursor + bytes.length;
    if (!snapshot.eof && (end < this.meta.totalBytes || snapshot.baseCursor < this.meta.baseCursor || this.meta.eof)) return false;
    const baseCursor = snapshot.eof
      ? Math.max(snapshot.baseCursor, this.meta.baseCursor, this.meta.totalBytes - bytes.length)
      : snapshot.baseCursor;
    writeFileSync(this.dataPath, snapshot.text, "utf8");
    this.meta = { baseCursor, totalBytes: baseCursor + bytes.length, eof: snapshot.eof };
    this.saveMeta();
    return true;
  }

  /** Read a cursor window from the retained tail. */
  read(cursor = 0, limit?: number): JobOutput {
    const retained = this.tailText();
    const out = sliceJobOutput(retained, Math.max(0, cursor - this.meta.baseCursor), limit, this.meta.eof);
    const end = this.meta.baseCursor + Buffer.byteLength(retained, "utf8");
    const result: JobOutput = {
      text: out.text,
      cursor,
      // A reader past the retained end keeps its cursor; never rewind it.
      nextCursor: cursor > end ? cursor : this.meta.baseCursor + out.nextCursor,
      eof: out.eof,
    };
    if (cursor < this.meta.baseCursor) result.gap = { from: cursor, to: this.meta.baseCursor };
    else if (out.gap !== undefined) result.gap = { from: this.meta.baseCursor + out.gap.from, to: this.meta.baseCursor + out.gap.to };
    return result;
  }

  /** The retained tail as a report window for the engine's durable copy. */
  reportWindow(): JobOutputSnapshot {
    return { baseCursor: this.meta.baseCursor, text: this.tailText(), eof: this.meta.eof };
  }

  private tailText(): string {
    if (!existsSync(this.dataPath)) return "";
    return readFileSync(this.dataPath, "utf8");
  }

  private trim(): void {
    const size = statSync(this.dataPath).size;
    if (size <= JOB_OUTPUT_RETENTION) return;
    const bytes = readFileSync(this.dataPath);
    const tail = bytes.subarray(bytes.length - JOB_OUTPUT_RETENTION);
    const temporary = `${this.dataPath}.${process.pid}.tmp`;
    writeFileSync(temporary, tail);
    renameSync(temporary, this.dataPath);
    this.meta.baseCursor = this.meta.totalBytes - tail.length;
  }

  private loadMeta(): OutputMeta {
    try {
      const parsed = JSON.parse(readFileSync(this.metaPath, "utf8")) as Partial<OutputMeta>;
      if (typeof parsed.baseCursor === "number" && typeof parsed.totalBytes === "number") {
        return { baseCursor: parsed.baseCursor, totalBytes: parsed.totalBytes, eof: parsed.eof === true };
      }
    } catch {
      // No meta yet: an existing data file is its own record.
    }
    const size = existsSync(this.dataPath) ? statSync(this.dataPath).size : 0;
    return { baseCursor: 0, totalBytes: size, eof: false };
  }

  private saveMeta(): void {
    const temporary = `${this.metaPath}.${process.pid}.tmp`;
    writeFileSync(temporary, JSON.stringify(this.meta));
    renameSync(temporary, this.metaPath);
  }
}

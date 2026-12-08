/**
 * Session background jobs (spec §11a.9).
 *
 * JSON is camelCase and matches `daimyo-types` `jobs.rs`. A job is work an
 * admitted turn launched that may continue after that turn's reply ends.
 * These types name the snapshot, the runtime report, and the completion an
 * admitted turn receives. They do not start parent model work.
 */

/** What a background job is. */
export type JobKind =
  | "subagent"
  | "command"
  | "agent_call"
  | "swarm_message"
  | "swarm_item"
  | "session_alarm";

/**
 * How far a background job has got.
 *
 * Terminal states are monotone. A later snapshot of the same terminal state
 * may enrich output; it cannot reopen execution or change the outcome.
 */
export type JobState = "running" | "stopping" | "succeeded" | "failed" | "canceled" | "lost";

/**
 * A named long-running command. Readiness is not an exit. Only `service`
 * exists; an unknown mode is rejected rather than ignored.
 */
export type JobMode = "service";

/** Where a completion sits relative to an admitted turn. */
export type DeliveryState = "pending" | "claimed" | "delivered" | "suppressed" | "refused";

/** One background job snapshot. */
export interface BackgroundJob {
  /** Stable job id. */
  id: string;
  /** Session the job belongs to. */
  session: string;
  /** Runtime generation that owns the native process. */
  generation: string;
  /** Identifier the runtime uses for this job inside `generation`. */
  nativeId: string;
  /** Monotone snapshot revision, starting at 1. */
  revision: number;
  /** Native subagent/command, or engine-owned agent_call, swarm_message, swarm_item, or session_alarm. */
  kind: JobKind;
  /** `service` when a command's readiness is distinct from its exit. */
  mode?: JobMode;
  /** Task that launched the job, or the registered parent job's origin task. */
  originTask: string;
  /** Turn number of `originTask`. */
  originTurn: number;
  /** Tool call inside the origin turn that launched the job. */
  parentToolCallId: string;
  /** Parent job when this job was launched by another job. */
  parentJobId?: string;
  /** Short display name. */
  label: string;
  /** Current lifecycle state. */
  state: JobState;
  /** When the job was first registered, RFC3339. */
  createdAt: string;
  /** When native execution started, RFC3339. */
  startedAt?: string;
  /** When the job reached a terminal state, RFC3339. */
  endedAt?: string;
  /** Command text, for a command job, after redaction. */
  command?: string;
  /** Child task an `agent_call` job executes, so a client can follow the child's own stream. */
  childTask?: string;
  /** Working directory, for a command job, after redaction. */
  cwd?: string;
  /** Process exit status, once known. */
  exitCode?: number;
  /** Bounded terminal or progress summary. */
  summary?: string;
  /** Bounded terminal result. Large output stays a referenced artifact. */
  result?: unknown;
  /** Latest retained output cursor. */
  outputCursor?: number;
  /** Retained output tail, when the runtime reported one. */
  outputSnapshot?: JobOutputSnapshot;
  /** Why a completion could not be delivered, when delivery was refused. */
  deliveryError?: string;
}

/** Retained output tail carried by a report, so reads survive pod loss. */
export interface JobOutputSnapshot {
  /** Byte offset of `text` in the job's full output stream. */
  baseCursor: number;
  /** The retained tail window, at most 64 KiB. */
  text: string;
  /** Whether the output stream has ended. */
  eof: boolean;
}
/**
 * A runtime lifecycle report.
 *
 * `eventId` is idempotent inside `(session, generation)`. `consumedBy` set to
 * the admitted task id acknowledges a claimed completion. A report alone never
 * injects a result into a model turn.
 */
export interface JobReport {
  /** Runtime generation the report claims to come from. */
  generation: string;
  /** Stable native event id. A repeat returns the stored snapshot. */
  eventId: string;
  /** The snapshot the runtime observed. */
  job: BackgroundJob;
  /** Admitted task that consumed this completion, when acknowledging it. */
  consumedBy?: string;
}

/** One completion attached to an admitted turn. */
export interface JobDelivery {
  /** Stable delivery receipt. Redelivery uses the same id. */
  id: string;
  /** Terminal snapshot to deliver. */
  job: BackgroundJob;
}

/** Bytes a cursor read can no longer return. */
export interface JobOutputGap {
  /** First missing byte. */
  from: number;
  /** First retained byte after the hole. */
  to: number;
}

/**
 * A bounded output read.
 *
 * `gap` is present when bytes before `cursor` were not retained. Routes cap
 * `text` at 64 KiB.
 */
export interface JobOutput {
  /** Retained bytes from `cursor`, capped by the route. */
  text: string;
  /** Cursor the caller asked to read from. */
  cursor: number;
  /** Cursor after `text`. */
  nextCursor: number;
  /** Whether the retained stream has ended. */
  eof: boolean;
  /** A hole in retention: bytes `[from, to)` are gone. */
  gap?: JobOutputGap;
}

/** Completions the engine attaches to an admitted session turn. */
export interface SessionBackgroundContext {
  /** Runtime generation whose jobs these deliveries belong to. */
  generation: string;
  /** Claimed completions. Empty when the turn only needs the generation. */
  deliveries: JobDelivery[];
}

/**
 * Engine-to-runtime control on the live A2A capability, method `daimyo/jobs`.
 * It is not a model prompt and does not create a turn.
 */
export type JobControlAction = "list" | "output" | "stop";

/** Parameters of one `daimyo/jobs` request. */
export interface JobControlParams {
  action: JobControlAction;
  /** Runtime generation the caller believes is live. */
  generation: string;
  /** Required for `output` and `stop`. */
  jobId?: string;
  /** Output read start. Absent means 0. */
  cursor?: number;
  /** Output byte cap. The runtime never returns more than 64 KiB. */
  limit?: number;
  /** Caller-supplied control id. Stop is idempotent under it. */
  requestId?: string;
}

/** `list` result: every live job of the generation, including ones to adopt. */
export interface JobListResult {
  /** Honest capability handshake: true only when the adapter implements the full contract for every kind named. */
  backgroundJobs: { supported: boolean; kinds: JobKind[] };
  jobs: BackgroundJob[];
}

/** Nonsecret launch env carrying the persisted runtime generation. */
export const JOB_GENERATION = "DAIMYO_JOB_GENERATION";

/**
 * Reserved generation of engine-owned jobs (`agent_call`, `swarm_message`,
 * `swarm_item`, `session_alarm`). Runtime generations are ULIDs, so it never
 * names a runtime and a pod cannot report against it.
 */
export const ENGINE_GENERATION = "engine";

/**
 * Stable id of one native job of one session generation: the engine's
 * primary key (`scoped_job_id`). A report's `id` and a nested job's
 * `parentJobId` must use it; the engine never resolves a native id.
 */
export function scopedJobId(session: string, generation: string, nativeId: string): string {
  return `job-${session}-${generation}-${nativeId}`;
}

/** Loopback route a CLI harness posts lifecycle reports to. */
export const JOB_EVENTS_PORT = 15003;

/** Largest output body one control response returns. */
export const JOB_OUTPUT_LIMIT = 64 * 1024;

const KINDS: readonly JobKind[] = [
  "subagent",
  "command",
  "agent_call",
  "swarm_message",
  "swarm_item",
  "session_alarm",
];
const STATES: readonly JobState[] = ["running", "stopping", "succeeded", "failed", "canceled", "lost"];
const TERMINAL: Partial<Record<JobState, true>> = { succeeded: true, failed: true, canceled: true, lost: true };

/** Whether `kind` runs natively inside the session pod/runtime. */
export function isNativeJobKind(kind: JobKind): boolean {
  return kind === "subagent" || kind === "command";
}

/** Whether `kind` is owned and delivered by the Daimyo engine (never native). */
export function isEngineJobKind(kind: JobKind): boolean {
  return !isNativeJobKind(kind);
}

/** Whether a state ends execution. */
export function isTerminalJobState(state: JobState): boolean {
  return Object.hasOwn(TERMINAL, state);
}

function record(value: unknown, what: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`${what} must be an object`);
  }
  return value as Record<string, unknown>;
}

function text(value: unknown, what: string): string {
  if (typeof value !== "string" || value.length === 0) throw new Error(`${what} must be a non-empty string`);
  return value;
}

function optionalText(value: unknown, what: string): string | undefined {
  if (value === undefined) return undefined;
  return text(value, what);
}

function integer(value: unknown, what: string): number {
  if (typeof value !== "number" || !Number.isInteger(value)) throw new Error(`${what} must be an integer`);
  return value;
}

function optionalInteger(value: unknown, what: string): number | undefined {
  if (value === undefined) return undefined;
  return integer(value, what);
}

/** Parse one job snapshot. Unknown modes and states are rejected. */
export function parseBackgroundJob(value: unknown): BackgroundJob {
  const raw = record(value, "job");
  const kind = text(raw["kind"], "job.kind");
  if (!KINDS.includes(kind as JobKind)) {
    throw new Error(`job.kind must be one of ${KINDS.join(", ")}`);
  }
  const state = text(raw["state"], "job.state");
  if (!STATES.includes(state as JobState)) throw new Error(`job.state is not a job state: ${state}`);
  const mode = raw["mode"];
  if (mode !== undefined && mode !== "service") throw new Error("job.mode must be service");
  const job: BackgroundJob = {
    id: text(raw["id"], "job.id"),
    session: text(raw["session"], "job.session"),
    generation: text(raw["generation"], "job.generation"),
    nativeId: text(raw["nativeId"], "job.nativeId"),
    revision: integer(raw["revision"], "job.revision"),
    kind: kind as JobKind,
    originTask: text(raw["originTask"], "job.originTask"),
    originTurn: integer(raw["originTurn"], "job.originTurn"),
    parentToolCallId: text(raw["parentToolCallId"], "job.parentToolCallId"),
    label: text(raw["label"], "job.label"),
    state: state as JobState,
    createdAt: text(raw["createdAt"], "job.createdAt"),
  };
  if (job.revision < 1) throw new Error("job.revision must be positive");
  if (job.originTurn < 0) throw new Error("job.originTurn must be non-negative");
  if (mode === "service") job.mode = "service";
  const parentJobId = optionalText(raw["parentJobId"], "job.parentJobId");
  if (parentJobId !== undefined) job.parentJobId = parentJobId;
  const startedAt = optionalText(raw["startedAt"], "job.startedAt");
  if (startedAt !== undefined) job.startedAt = startedAt;
  const endedAt = optionalText(raw["endedAt"], "job.endedAt");
  if (endedAt !== undefined) job.endedAt = endedAt;
  const command = optionalText(raw["command"], "job.command");
  if (command !== undefined) job.command = command;
  const cwd = optionalText(raw["cwd"], "job.cwd");
  if (cwd !== undefined) job.cwd = cwd;
  const exitCode = optionalInteger(raw["exitCode"], "job.exitCode");
  if (exitCode !== undefined) job.exitCode = exitCode;
  const summary = optionalText(raw["summary"], "job.summary");
  if (summary !== undefined) job.summary = summary;
  if (raw["result"] !== undefined) job.result = raw["result"];
  const outputCursor = optionalInteger(raw["outputCursor"], "job.outputCursor");
  if (outputCursor !== undefined) {
    if (outputCursor < 0) throw new Error("job.outputCursor must be non-negative");
    job.outputCursor = outputCursor;
  }
  if (raw["outputSnapshot"] !== undefined) job.outputSnapshot = parseJobOutputSnapshot(raw["outputSnapshot"], "job.outputSnapshot");
  const deliveryError = optionalText(raw["deliveryError"], "job.deliveryError");
  if (deliveryError !== undefined) job.deliveryError = deliveryError;
  const childTask = optionalText(raw["childTask"], "job.childTask");
  if (childTask !== undefined) job.childTask = childTask;
  return job;
}

/** Parse one retained output window. Oversized text is rejected, not truncated. */
export function parseJobOutputSnapshot(value: unknown, what = "output"): JobOutputSnapshot {
  const raw = record(value, what);
  const baseCursor = integer(raw["baseCursor"], `${what}.baseCursor`);
  if (baseCursor < 0) throw new Error(`${what}.baseCursor must be non-negative`);
  const body = text(raw["text"], `${what}.text`);
  if (Buffer.byteLength(body, "utf8") > JOB_OUTPUT_LIMIT) throw new Error(`${what}.text exceeds the retained output limit`);
  if (typeof raw["eof"] !== "boolean") throw new Error(`${what}.eof must be a boolean`);
  return { baseCursor, text: body, eof: raw["eof"] };
}

/** Parse one lifecycle report. */
export function parseJobReport(value: unknown): JobReport {
  const raw = record(value, "job report");
  const report: JobReport = {
    generation: text(raw["generation"], "job report.generation"),
    eventId: text(raw["eventId"], "job report.eventId"),
    job: parseBackgroundJob(raw["job"]),
  };
  const consumedBy = optionalText(raw["consumedBy"], "job report.consumedBy");
  if (consumedBy !== undefined) report.consumedBy = consumedBy;
  // A receipt names the job of the generation that owned the completion, which
  // may be an older runtime or the engine; only a lifecycle report must match.
  if (report.consumedBy === undefined && report.job.generation !== report.generation) {
    throw new Error("job report generation does not match its snapshot");
  }
  return report;
}

/** Parse the background context an admitted turn carries. */
export function parseSessionBackgroundContext(value: unknown): SessionBackgroundContext {
  const raw = record(value, "backgroundJobs");
  const deliveries = raw["deliveries"];
  if (!Array.isArray(deliveries)) throw new Error("backgroundJobs.deliveries must be an array");
  return {
    generation: text(raw["generation"], "backgroundJobs.generation"),
    deliveries: deliveries.map((entry, index) => {
      const delivery = record(entry, `backgroundJobs.deliveries[${index}]`);
      return {
        id: text(delivery["id"], `backgroundJobs.deliveries[${index}].id`),
        job: parseBackgroundJob(delivery["job"]),
      };
    }),
  };
}

/** Parse one `daimyo/jobs` parameter object. */
export function parseJobControlParams(value: unknown): JobControlParams {
  const raw = record(value, "daimyo/jobs params");
  const action = text(raw["action"], "action");
  if (action !== "list" && action !== "output" && action !== "stop") {
    throw new Error("action must be list, output, or stop");
  }
  const params: JobControlParams = {
    action,
    generation: text(raw["generation"], "generation"),
  };
  const jobId = optionalText(raw["jobId"], "jobId");
  if (jobId !== undefined) params.jobId = jobId;
  if ((action === "output" || action === "stop") && params.jobId === undefined) {
    throw new Error(`${action} requires jobId`);
  }
  const cursor = optionalInteger(raw["cursor"], "cursor");
  if (cursor !== undefined) {
    if (cursor < 0) throw new Error("cursor must be non-negative");
    params.cursor = cursor;
  }
  const limit = optionalInteger(raw["limit"], "limit");
  if (limit !== undefined) {
    if (limit < 1) throw new Error("limit must be positive");
    params.limit = limit;
  }
  const requestId = optionalText(raw["requestId"], "requestId");
  if (requestId !== undefined) params.requestId = requestId;
  return params;
}

/** Slice retained output at a cursor, capping the body at 64 KiB. */
export function sliceJobOutput(retained: string, cursor: number, limit?: number, eof = false): JobOutput {
  const bytes = Buffer.from(retained, "utf8");
  const start = Math.max(0, cursor);
  const cap = Math.min(limit ?? JOB_OUTPUT_LIMIT, JOB_OUTPUT_LIMIT);
  if (start >= bytes.length) {
    // A reader past the retained end gets no bytes and keeps its cursor;
    // moving `nextCursor` backwards would rewind the engine's read.
    const output: JobOutput = { text: "", cursor: start, nextCursor: start, eof };
    if (start > bytes.length) output.gap = { from: bytes.length, to: start };
    return output;
  }
  const end = Math.min(bytes.length, start + cap);
  const text = bytes.subarray(start, end).toString("utf8");
  return { text, cursor: start, nextCursor: end, eof: eof && end >= bytes.length };
}

/** Bytes of one job's retained tail a completion notice carries inline. */
export const JOB_NOTICE_TAIL_LIMIT = 4 * 1024;
/** Bytes of one job result the notice serializes inline. */
export const JOB_NOTICE_RESULT_LIMIT = 4 * 1024;
/** Bytes one admitted turn's completion notice may add to its prompt. */
export const JOB_NOTICE_TOTAL_LIMIT = 64 * 1024;

/** The last `maxBytes` bytes of `text`, never splitting a UTF-8 sequence. */
function tailBytes(text: string, maxBytes: number): string {
  const bytes = Buffer.from(text, "utf8");
  if (bytes.length <= maxBytes) return text;
  return bytes.subarray(bytes.length - maxBytes).toString("utf8").replace(/^\uFFFD+/, "");
}

/** Bound UTF-8 text including its truncation marker. */
function noticeText(text: string, maxBytes: number): string {
  const bytes = Buffer.from(text, "utf8");
  if (bytes.length <= maxBytes) return text;
  if (maxBytes < 3) return "";
  let end = maxBytes - 3;
  while (end > 0 && (bytes[end]! & 0xc0) === 0x80) end--;
  return bytes.subarray(0, end).toString("utf8") + "...";
}

function resultText(result: unknown): string {
  if (typeof result === "string") return result;
  try {
    return JSON.stringify(result) ?? String(result);
  } catch {
    return String(result);
  }
}

/**
 * The notice an admitted turn carries for the completions the engine attached.
 *
 * The engine retains each terminal snapshot; this turns it into bounded model
 * context — summary, result and the retained output window — without starting
 * a turn of its own. The caller places the text in the prompt before it
 * records the delivery receipt (spec §11a.9): a receipt never claims a result
 * the model did not receive.
 */
export function completionNotice(deliveries: readonly JobDelivery[]): string | undefined {
  if (deliveries.length === 0) return undefined;
  const introduction =
    "Background jobs finished while this conversation was idle. This is a job completion notice, not a message from the user. " +
    "Use the results below where they matter; do not repeat completed work.\n\n";
  // Every attached delivery is receipted; reserve each one's share first.
  const share = Math.floor((JOB_NOTICE_TOTAL_LIMIT - Buffer.byteLength(introduction, "utf8") - 2 * (deliveries.length - 1)) / deliveries.length);
  const blocks = deliveries.map(({ job }) => {
    if (job.kind === "swarm_message" || job.kind === "swarm_item" || job.kind === "session_alarm") {
      const resultObj =
        typeof job.result === "object" && job.result !== null && !Array.isArray(job.result)
          ? (job.result as Record<string, unknown>)
          : undefined;
      const xml = typeof resultObj?.["xml"] === "string" ? resultObj["xml"] : undefined;
      if (xml !== undefined && xml.length > 0) return noticeText(xml, Math.max(0, share));
      if (job.summary !== undefined && job.summary.length > 0) return noticeText(job.summary, Math.max(0, share));
    }
    const mode = job.mode === "service" ? ", service" : "";
    const header = "- " + noticeText(job.label, 128) + " (" + job.kind + mode + "; job " + job.id + "): " + job.state;
    const fields: Array<{ name: string; text: string; tail?: boolean; cap?: number }> = [];
    if (job.summary !== undefined) fields.push({ name: "summary", text: job.summary });
    if (job.result !== undefined) fields.push({ name: "result", text: resultText(job.result), cap: JOB_NOTICE_RESULT_LIMIT });
    const snapshot = job.outputSnapshot;
    if (snapshot?.text) fields.push({ name: "output tail", text: snapshot.text, tail: true, cap: JOB_NOTICE_TAIL_LIMIT });
    else if (job.outputCursor !== undefined) fields.push({ name: "output bytes", text: String(job.outputCursor) });
    if (job.exitCode !== undefined) fields.push({ name: "exit", text: String(job.exitCode) });
    if (job.command !== undefined) fields.push({ name: "command", text: job.command });
    if (job.cwd !== undefined) fields.push({ name: "cwd", text: job.cwd });
    if (job.deliveryError !== undefined) fields.push({ name: "delivery", text: job.deliveryError });
    let remaining = share - Buffer.byteLength(header, "utf8");
    const lines = [header];
    for (let i = 0; i < fields.length; i++) {
      const field = fields[i]!;
      const prefix = "\n  " + field.name + ": ";
      const allowance = Math.max(0, Math.floor(remaining / (fields.length - i)) - Buffer.byteLength(prefix, "utf8"));
      const cap = Math.min(allowance, field.cap ?? allowance);
      const value = field.tail ? tailBytes(field.text, cap) : noticeText(field.text, cap);
      const line = prefix + value;
      lines.push(line);
      remaining -= Buffer.byteLength(line, "utf8");
    }
    return lines.join("");
  });
  return introduction + blocks.join("\n\n");
}

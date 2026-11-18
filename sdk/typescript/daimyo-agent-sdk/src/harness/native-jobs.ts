import { readFile } from "node:fs/promises";
/**
 * Native job wires for the pinned CLIs.
 *
 * omp uses the shipped RPC commands and lifecycle frames. Claude uses pinned
 * task notifications and `stop_task`. Neither adapter starts a shell of its
 * own.
 */
import {
  JOB_OUTPUT_LIMIT,
  parseJobOutputSnapshot,
  scopedJobId,
  type BackgroundJob,
  type JobDelivery,
  type JobKind,
  type JobOutput,
  type JobOutputSnapshot,
  type JobState,
} from "../background-jobs.ts";
import type { SessionProcess } from "./session-process.ts";
import type { NativeJobs, ObservedJob } from "./session-jobs.ts";

type Wire = {
  nativeId: string;
  kind: JobKind;
  mode?: "service";
  state: JobState;
  command?: string;
  cwd?: string;
  exitCode?: number;
  summary?: string;
  result?: unknown;
  outputCursor?: number;
  ready?: boolean;
  label?: string;
  parentNativeId?: string;
  parentToolCallId?: string;
};

function text(value: unknown): string | undefined {
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

function stateOf(value: unknown): JobState {
  if (value === "running" || value === "stopping" || value === "succeeded" || value === "failed" || value === "canceled" || value === "lost") return value;
  throw new Error("native job state is not recognized");
}

function wireOf(value: unknown): Wire {
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw new Error("native job is not an object");
  const raw = value as Record<string, unknown>;
  const nativeId = text(raw["nativeId"]);
  // The pinned omp patch names a native subagent `agent` on its own wire.
  const native = raw["kind"];
  const kind: JobKind | undefined = native === "agent" ? "subagent" : native === "command" ? "command" : undefined;
  if (nativeId === undefined || kind === undefined) throw new Error("native job is missing its identity");
  const mode = raw["mode"];
  if (mode !== undefined && mode !== "service") throw new Error("native job mode is not recognized");
  return {
    nativeId,
    kind,
    mode,
    state: stateOf(raw["state"]),
    command: text(raw["command"]),
    cwd: text(raw["cwd"]),
    exitCode: typeof raw["exitCode"] === "number" ? raw["exitCode"] : undefined,
    summary: text(raw["summary"]),
    result: raw["result"],
    outputCursor: typeof raw["outputCursor"] === "number" ? raw["outputCursor"] : undefined,
    ready: raw["ready"] === true,
    label: text(raw["label"]),
    parentNativeId: text(raw["parentNativeId"]),
    parentToolCallId: text(raw["parentToolCallId"]),
  };
}

/** Fill the origin the engine stamps. The native wire cannot choose it. */
export function stampJob(wire: Wire, session: string, generation: string, originTask: string, originTurn: number, parentToolCallId: string, parentJobId?: string): BackgroundJob {
  const job: BackgroundJob = {
    id: scopedJobId(session, generation, wire.nativeId),
    session,
    generation,
    nativeId: wire.nativeId,
    revision: 1,
    kind: wire.kind,
    originTask,
    originTurn,
    parentToolCallId,
    label: wire.label ?? wire.summary ?? wire.command ?? wire.nativeId,
    state: wire.state,
    createdAt: new Date().toISOString().replace(/\.\d+Z$/, "Z"),
  };
  if (wire.mode !== undefined) job.mode = wire.mode;
  if (parentJobId !== undefined) job.parentJobId = parentJobId;
  if (wire.command !== undefined) job.command = wire.command;
  if (wire.cwd !== undefined) job.cwd = wire.cwd;
  if (wire.exitCode !== undefined) job.exitCode = wire.exitCode;
  if (wire.summary !== undefined) job.summary = wire.summary;
  if (wire.result !== undefined) job.result = wire.result;
  if (wire.outputCursor !== undefined) job.outputCursor = wire.outputCursor;
  return job;
}

function snapshotFingerprint(text: string): string {
  let hash = 2166136261;
  const step = Math.max(1, Math.floor(text.length / 512));
  for (let index = 0; index < text.length; index += step) {
    hash ^= text.charCodeAt(index);
    hash = Math.imul(hash, 16777619);
  }
  return `${text.length}:${hash >>> 0}`;
}

/**
 * Decode one unsolicited `daimyo_job` frame from the patched omp RPC mode.
 *
 * The frame is emitted without a turn, so this is the path that observes a
 * completion while the reply is idle. Its optional `output` is the runtime's
 * authoritative retained window; `observe` seeds the durable spool from it
 * without asking for a user read.
 */
export function ompJobEvent(
  line: Record<string, unknown>,
  session: string,
  generation: string,
  origin: JobOrigin,
  parentJob: ParentJobResolver = () => undefined,
): ObservedJob | undefined {
  if (line["type"] !== "daimyo_job") return undefined;
  const wire = wireOf(line["job"]);
  const rawSnapshot = line["output"];
  const snapshot = rawSnapshot === undefined ? undefined : parseJobOutputSnapshot(rawSnapshot, "daimyo_job.output");
  const job = stampJob(
    wire,
    session,
    generation,
    origin.task,
    origin.turn,
    wire.parentToolCallId ?? "native",
    wire.parentNativeId === undefined ? undefined : parentJob(wire.parentNativeId),
  );
  if (snapshot !== undefined) {
    job.outputCursor = snapshot.baseCursor + Buffer.byteLength(snapshot.text, "utf8");
    job.outputSnapshot = snapshot;
  }
  const eventId = snapshot === undefined
    ? `daimyo_job:${wire.nativeId}:${wire.state}:${wire.outputCursor ?? 0}`
    : `daimyo_job:${wire.nativeId}:${wire.state}:${snapshot.baseCursor}:${snapshot.eof}:${snapshotFingerprint(snapshot.text)}`;
  return { eventId, job, ...(snapshot === undefined ? {} : { outputSnapshot: snapshot }) };
}

async function command(process: SessionProcess, body: Record<string, unknown>): Promise<Record<string, unknown>> {
  return process.control(body);
}

/** Mutable origin: a registry created at prewarm is stamped by its first turn. */
export type JobOrigin = { task: string; turn: number };

/**
 * Resolve the stored job id of a nested job's native parent, when known.
 * Kept as a lookup so the adapter never invents a parent the registry
 * has not registered.
 */
export type ParentJobResolver = (parentNativeId: string) => string | undefined;

/** omp jobs through the RPC commands the Daimyo job patch adds (`harness/omp/patches`). */
export function ompNativeJobs(process: SessionProcess, session: string, generation: string, origin: JobOrigin, parentJob: ParentJobResolver = () => undefined): NativeJobs {
  const stamp = (wire: Wire, parent = "native"): BackgroundJob => stampJob(wire, session, generation, origin.task, origin.turn, wire.parentToolCallId ?? parent, wire.parentNativeId === undefined ? undefined : parentJob(wire.parentNativeId));
  return {
    kind: "omp",
    kinds: ["subagent", "command"],
    async list() {
      const data = await command(process, { type: "daimyo_list_jobs" });
      const jobs = data["jobs"];
      if (!Array.isArray(jobs)) throw new Error("native job list is missing");
      return jobs.map((job) => stamp(wireOf(job)));
    },
    async output(job, cursor, limit) {
      const data = await command(process, { type: "daimyo_job_output", nativeId: job.nativeId, cursor, limit });
      return {
        text: typeof data["text"] === "string" ? data["text"] : "",
        cursor: typeof data["cursor"] === "number" ? data["cursor"] : cursor,
        nextCursor: typeof data["nextCursor"] === "number" ? data["nextCursor"] : cursor,
        eof: data["eof"] === true,
        gap: typeof data["gap"] === "object" && data["gap"] !== null ? data["gap"] as JobOutput["gap"] : undefined,
      };
    },
    async stop(job) {
      const data = await command(process, { type: "daimyo_stop_job", nativeId: job.nativeId });
      return stamp(wireOf(data["job"]), job.parentToolCallId);
    },
    async deliver(deliveries) {
      const data = await command(process, { type: "daimyo_deliver_jobs", ids: deliveries.map((delivery) => delivery.job.nativeId) });
      const placed = data["placed"];
      if (!Array.isArray(placed)) throw new Error("native delivery did not name the placed jobs");
      const native = new Set(placed.filter((id): id is string => typeof id === "string"));
      return deliveries.filter((delivery) => native.has(delivery.job.nativeId)).map((delivery) => delivery.id);
    },
  };
}

/**
 * One Claude task on the pinned wire. `task_type` discriminates agents from
 * background Bash shells (sdk-tools.d.ts `BashInput.run_in_background` emits
 * the same task_started/task_notification frames as a background Agent).
 */
export type ClaudeTask = {
  nativeId: string;
  /** Native task id explicitly joined to a pre-registered Bash tool call. */
  actualNativeId?: string;
  state: JobState;
  kind?: JobKind;
  mode?: "service";
  label?: string;
  exitCode?: number;
  command?: string;
  summary?: string;
  output: string;
  eof: boolean;
  parentToolCallId: string;
};

/**
 * Fold one pinned Claude system frame into the task table. Returns the
 * snapshot to register, or undefined when the frame carries no lifecycle.
 *
 * A `task_started` whose `tool_use_id` names a `Bash` call with
 * `run_in_background: true` (the caller supplies that lookup, since the
 * frame itself does not repeat the tool input) is a `command`; a background
 * Agent stays an `agent`. Frames for foreground work never reach here.
 */
export function observeClaudeTask(
  tasks: Map<string, ClaudeTask>,
  line: Record<string, unknown>,
  isBackgroundShell: (toolUseId: string) => boolean,
): ClaudeTask | undefined {
  if (line["type"] !== "system") return undefined;
  const subtype = line["subtype"];
  const nativeId = line["task_id"];
  if (typeof nativeId !== "string") return undefined;
  const toolUseId = typeof line["tool_use_id"] === "string" ? line["tool_use_id"] : nativeId;
  const reserved = tasks.get(`bash:${toolUseId}`);
  const mapped = [...tasks.values()].find((task) => task.actualNativeId === nativeId);
  // Hooks alone establish background ownership; native foreground agents
  // emit the same task frames and must never become session jobs.
  const current = tasks.get(nativeId) ?? mapped ?? reserved;
  if (current === undefined) return undefined;
  if (current.nativeId !== nativeId) current.actualNativeId = nativeId;
  if (subtype === "task_started") {
    // Pinned wire evidence (Claude 2.1.123, fake-Anthropic probe):
    // `task_type: "local_bash"` names a background Bash shell; a background
    // Agent carries its own agent task type. The tool-input join is only a
    // fallback for a frame that omits `task_type`.
    const taskType = line["task_type"];
    current.kind ??= taskType === "local_bash" ? "command" : typeof taskType === "string" && taskType.length > 0 ? "subagent" : isBackgroundShell(toolUseId) ? "command" : "subagent";
    if (typeof line["description"] === "string") current.summary = line["description"];
  } else if (subtype === "task_progress" || subtype === "task_updated") {
    if (typeof line["description"] === "string") current.summary = line["description"];
    else if (typeof line["summary"] === "string") current.summary = line["summary"];
    const patch = line["patch"];
    if (typeof patch === "object" && patch !== null) {
      const status = (patch as Record<string, unknown>)["status"];
      const code = (patch as Record<string, unknown>)["exit_code"];
      if (typeof code === "number" && Number.isInteger(code)) current.exitCode = code;
      if (status === "completed") current.state = "succeeded";
      else if (status === "failed") current.state = "failed";
      else if (status === "killed") current.state = "canceled";
      if (status === "completed" || status === "failed" || status === "killed") current.eof = true;
    }
  } else if (subtype === "task_notification") {
    const status = line["status"];
    current.state = status === "completed" ? "succeeded" : status === "failed" ? "failed" : status === "stopped" ? "canceled" : current.state;
    if (typeof line["summary"] === "string") current.summary = line["summary"];
    if (typeof line["output_file"] === "string" && line["output_file"].length > 0) {
      current.output = line["output_file"];
      current.eof = true;
    }
  } else return undefined;
  tasks.set(current.nativeId, current);
  return current;
}

/**
 * Claude Code 2.1.123 tasks retain native output and stop controls. The pinned
 * Bash schema extension adds named-service readiness at the launching hook;
 * readiness never terminalizes the native task.
 */
export function claudeNativeJobs(
  process: SessionProcess,
  session: string,
  generation: string,
  origin: JobOrigin,
  tasks: Map<string, ClaudeTask>,
  readFile: (path: string) => Promise<string>,
): NativeJobs {
  return {
    kind: "claude-code",
    kinds: ["subagent", "command"],
    async list() {
      return [...tasks.values()].map((task) => stampJob({
        nativeId: task.nativeId,
        kind: task.kind ?? "subagent",
        mode: task.mode,
        label: task.label,
        state: task.state,
        exitCode: task.exitCode,
        command: task.command,
        summary: task.summary,
        // `task.output` is the native output *file* path, not output bytes.
      }, session, generation, origin.task, origin.turn, task.parentToolCallId));
    },
    async output(job, cursor, limit) {
      const task = tasks.get(job.nativeId);
      if (task === undefined) throw new Error(`background job ${job.nativeId} is not registered`);
      const text = task.output.length > 0 ? await readFile(task.output) : task.summary ?? "";
      const bytes = Buffer.from(text, "utf8");
      let base = Math.max(0, bytes.length - JOB_OUTPUT_LIMIT);
      while (base < bytes.length && (bytes[base]! & 0xc0) === 0x80) base++;
      const start = Math.min(bytes.length, Math.max(base, cursor));
      const cap = Math.max(1, Math.min(limit ?? JOB_OUTPUT_LIMIT, JOB_OUTPUT_LIMIT));
      let end = Math.min(bytes.length, start + cap);
      while (end > start && end < bytes.length && (bytes[end]! & 0xc0) === 0x80) end--;
      // A caller inside a UTF-8 sequence skips it explicitly rather than
      // returning replacement bytes under an incorrect absolute cursor.
      let aligned = start;
      while (aligned < end && (bytes[aligned]! & 0xc0) === 0x80) aligned++;
      if (end === aligned && aligned < bytes.length) {
        end = aligned + 1;
        while (end < bytes.length && (bytes[end]! & 0xc0) === 0x80) end++;
      }
      const nextCursor = Math.max(cursor, end);
      return {
        text: bytes.subarray(aligned, end).toString("utf8"),
        cursor, nextCursor, eof: task.eof && end >= bytes.length,
        ...(cursor < aligned ? { gap: { from: cursor, to: aligned } } : cursor > bytes.length ? { gap: { from: bytes.length, to: cursor } } : {}),
      };
    },
    async stop(job) {
      const task = tasks.get(job.nativeId);
      if (task === undefined) throw new Error(`background job ${job.nativeId} is not registered`);
      if (task.nativeId.startsWith("bash:") && task.actualNativeId === undefined) throw new Error("native Bash task id is not available yet");
      await command(process, { type: "control_request", request: { subtype: "stop_task", task_id: task.actualNativeId ?? job.nativeId } });
      task.state = "stopping";
      return stampJob({ nativeId: task.nativeId, kind: task.kind ?? job.kind, mode: task.mode, label: task.label, exitCode: task.exitCode, state: "stopping", command: task.command, summary: task.summary }, session, generation, origin.task, origin.turn, task.parentToolCallId);
    },
    async deliver(deliveries: readonly JobDelivery[]) {
      // Claude never resumes the parent on its own: its task frames only
      // report lifecycle. The completion text is already in the admitted
      // prompt (the engine's snapshot), so every named delivery is placed;
      // there is no queued CLI follow-up to drop and no output file to read.
      return deliveries.map((delivery) => delivery.id);
    },
  };
}

export function readClaudeOutput(path: string): Promise<string> {
  return readFile(path, "utf8");
}

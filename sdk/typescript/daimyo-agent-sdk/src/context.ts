/** The per-task context an operation handler receives (spec §13.2, §13.4). */

import { mcpServers, memory, modelBaseUrl } from "./env.ts";
import type { McpServer, MemoryMount } from "./env.ts";
import type { AgentEvent, Trigger } from "./events.ts";
import { parseSessionBackgroundContext, type SessionBackgroundContext } from "./background-jobs.ts";
/** The agent's last `checkpoint` event state (spec §11a.4). */
export type SessionCheckpoint = {
  label: string;
  state: unknown;
};

/** One turn of the transcript sent on resume (spec §11a.4). */
export type SessionHistoryEntry = {
  turn: number;
  role: "user" | "agent";
  input?: unknown;
  result?: unknown;
};

/** The `session` object of a session turn (spec §11a.4). */
export type SessionScope = {
  id: string;
  turn: number;
  resumed: boolean;
  checkpoint?: SessionCheckpoint;
  history: SessionHistoryEntry[];
  /** Present when the admitted revision runs background jobs (§11a.9). */
  backgroundJobs?: SessionBackgroundContext;
};

/** The tool call a crash interrupted, as the resumed agent receives it (spec §8.7). */
export type InterruptedToolCall = {
  id: string;
  name: string;
  args: unknown;
  /** The MCP grant the call targeted, when it was an MCP tool. */
  server?: string;
  /** Any output already journaled for the call. */
  output?: unknown;
};
/** The `resume` object of a relaunched durable task (spec §8.7). */
export type TaskResumeScope = {
  /** The sequence of the last event the journal committed. */
  lastEvent: number;
  /** Every tool call left open when the instance was lost; empty when none was. */
  interrupted: InterruptedToolCall[];
  /** The journal's location in the org bucket. */
  journal: string;
};
/** The `task` object of the message data part (spec §13.2). */
export type TaskScope = {
  id: string;
  org: string;
  project: string;
  agent: string;
  revision: string;
  /** Wire name is `configVersion` (camelCase). */
  configVersion: number;
  deadline: string;
  trigger: Trigger;
  /** Present only for turns of a session-enabled agent (spec §11a.4). */
  session?: SessionScope;
  /** Present only on the relaunch of a durable task (spec §8.7). */
  resume?: TaskResumeScope;
  /** Per-task model override, when supplied on task creation (bounded by model grants). */
  model?: string;
  /** Per-task reasoning-effort override, when supplied on task creation. */
  reasoningEffort?: string;
};

/** Validate the `task` object of a message data part; throws on mismatch. */
export function parseTaskScope(data: unknown): TaskScope {
  if (typeof data !== "object" || data === null || Array.isArray(data)) {
    throw new Error("task is not a valid task context: must be an object");
  }
  const rec = data as Record<string, unknown>;
  for (const key of ["id", "org", "project", "agent", "revision", "deadline"]) {
    if (typeof rec[key] !== "string") {
      throw new Error(`task is not a valid task context: ${key} must be a string`);
    }
  }
  if (typeof rec["configVersion"] !== "number") {
    throw new Error("task is not a valid task context: configVersion must be a number");
  }
  const trigger = rec["trigger"] as Record<string, unknown> | null;
  if (
    typeof trigger !== "object" ||
    trigger === null ||
    typeof trigger["kind"] !== "string" ||
    typeof trigger["by"] !== "string"
  ) {
    throw new Error("task is not a valid task context: trigger needs kind and by");
  }
  const model = rec["model"];
  if (model !== undefined && typeof model !== "string") {
    throw new Error("task is not a valid task context: model must be a string");
  }
  const reasoningEffort = rec["reasoningEffort"];
  if (reasoningEffort !== undefined && typeof reasoningEffort !== "string") {
    throw new Error("task is not a valid task context: reasoningEffort must be a string");
  }
  return {
    id: rec["id"] as string,
    org: rec["org"] as string,
    project: rec["project"] as string,
    agent: rec["agent"] as string,
    revision: rec["revision"] as string,
    configVersion: rec["configVersion"] as number,
    deadline: rec["deadline"] as string,
    trigger: { kind: trigger["kind"] as string, by: trigger["by"] as string },
    session: rec["session"] === undefined ? undefined : parseSessionScope(rec["session"]),
    resume: rec["resume"] === undefined ? undefined : parseResumeScope(rec["resume"]),
    ...(model !== undefined ? { model } : {}),
    ...(reasoningEffort !== undefined ? { reasoningEffort } : {}),
  };
}

/** Validate the `session` object of a session turn; throws on mismatch. */
export function parseSessionScope(data: unknown): SessionScope {
  if (typeof data !== "object" || data === null || Array.isArray(data)) {
    throw new Error("session is not a valid session scope: must be an object");
  }
  const rec = data as Record<string, unknown>;
  if (typeof rec["id"] !== "string" || rec["id"] === "") {
    throw new Error("session is not a valid session scope: id must be a string");
  }
  if (typeof rec["turn"] !== "number" || !Number.isInteger(rec["turn"]) || rec["turn"] < 1) {
    throw new Error("session is not a valid session scope: turn must be a positive integer");
  }
  if (typeof rec["resumed"] !== "boolean") {
    throw new Error("session is not a valid session scope: resumed must be a boolean");
  }
  const checkpoint = rec["checkpoint"];
  if (checkpoint !== undefined) {
    if (
      typeof checkpoint !== "object" ||
      checkpoint === null ||
      Array.isArray(checkpoint) ||
      typeof (checkpoint as Record<string, unknown>)["label"] !== "string"
    ) {
      throw new Error("session is not a valid session scope: checkpoint needs a label");
    }
  }
  const history = rec["history"] ?? [];
  if (!Array.isArray(history)) {
    throw new Error("session is not a valid session scope: history must be an array");
  }
  for (const [index, entry] of history.entries()) {
    if (
      typeof entry !== "object" ||
      entry === null ||
      Array.isArray(entry) ||
      typeof (entry as Record<string, unknown>)["turn"] !== "number" ||
      ((entry as Record<string, unknown>)["role"] !== "user" &&
        (entry as Record<string, unknown>)["role"] !== "agent")
    ) {
      throw new Error(`session is not a valid session scope: history[${index}] needs turn and role`);
    }
  }
  return {
    id: rec["id"] as string,
    turn: rec["turn"] as number,
    resumed: rec["resumed"] as boolean,
    checkpoint: checkpoint as SessionCheckpoint | undefined,
    history: history as SessionHistoryEntry[],
    backgroundJobs: rec["backgroundJobs"] === undefined ? undefined : parseSessionBackgroundContext(rec["backgroundJobs"]),
  };
}

/**
 * What one operation invocation can see and do.
 *
 * `emit` publishes one vocabulary event as an A2A status update.
 * On `tasks/cancel` the SDK aborts `signal` (so `cancelled` is true and
 * `waitCancelled()` resolves). Pass `signal` to every wait — timers,
 * `fetch`, child processes — so the handler stops at once; one that has
 * not returned within the short grace is abandoned and the SDK sends the
 * canceled terminal without it (spec §13.5). `config` is the loaded
 * bundle, and `modelBaseUrl` is `undefined` in job mode.
 */
export class TaskContext {
  readonly task: TaskScope;
  /** The session this turn belongs to, or `undefined` for one-shot tasks (§11a.4). */
  readonly session: SessionScope | undefined;
  /** The resume context of a relaunched durable task, or `undefined` (§8.7). */
  readonly resume: TaskResumeScope | undefined;
  readonly config: unknown;
  readonly taskId: string;
  /** Aborted when `tasks/cancel` arrives for this task. */
  readonly signal: AbortSignal;
  private readonly job: boolean;
  private readonly commitResponse?: (message: string) => Promise<void>;
  private readonly emitFn: (event: Record<string, unknown>) => unknown;

  constructor(opts: {
    task: TaskScope;
    config: unknown;
    job: boolean;
    taskId: string;
    emit: (event: Record<string, unknown>) => unknown;
    commitResponse?: (message: string) => Promise<void>;
    signal: AbortSignal;
  }) {
    this.task = opts.task;
    this.session = opts.task.session;
    this.resume = opts.task.resume;
    this.config = opts.config;
    this.job = opts.job;
    this.taskId = opts.taskId;
    this.emitFn = opts.emit;
    this.commitResponse = opts.commitResponse;
    this.signal = opts.signal;
  }

  /** Flush completed model blocks without replacing the agent's session checkpoint. */
  async commitModelResponse(message: string): Promise<void> {
    await this.commitResponse?.(message);
  }

  /** Whether `tasks/cancel` has been received for this task. */
  get cancelled(): boolean {
    return this.signal.aborted;
  }

  /** The sidecar model endpoint, or `undefined` in job mode (spec §13.6). */
  get modelBaseUrl(): string | undefined {
    if (this.job) return undefined;
    return modelBaseUrl();
  }

  /** The task's MCP servers, or `undefined` when the task has none (spec §13.3). */
  get mcpServers(): McpServer[] | undefined {
    return mcpServers();
  }

  /**
   * The task's mounted memory stores, or `undefined` when it has none (§11c.3).
   *
   * A mount is a directory under `/memory` — `/memory/<store>` — holding the
   * store's markdown documents. Their contents are versioned by Daimyo, and a
   * `write` mount is written back at the end of the task or turn, so what the
   * agent leaves there is what its later tasks and sessions read.
   */
  get memory(): MemoryMount[] | undefined {
    return memory();
  }

  /**
   * Publish one vocabulary event (spec §13.4).
   *
   * Accepts an event object with a `type` field. `done` is reserved for
   * the SDK's terminal frame and is rejected.
   */
  async emit(event: AgentEvent | Record<string, unknown>): Promise<void> {
    const payload = { ...(event as Record<string, unknown>) };
    if (payload["type"] === "done") {
      throw new Error("handlers emit progress events; the SDK emits done");
    }
    if (typeof payload["type"] !== "string") {
      throw new Error("an agent event needs a type");
    }
    await this.emitFn(payload);
  }

  /** Block until this task is canceled. */
  async waitCancelled(): Promise<void> {
    if (this.signal.aborted) return;
    const { promise, resolve } = Promise.withResolvers<void>();
    this.signal.addEventListener("abort", () => resolve(), { once: true });
    await promise;
  }
}

/** Validate the `resume` object of a relaunched durable task; throws on mismatch. */
export function parseResumeScope(data: unknown): TaskResumeScope {
  if (typeof data !== "object" || data === null || Array.isArray(data)) {
    throw new Error("resume is not a valid resume scope: must be an object");
  }
  const rec = data as Record<string, unknown>;
  if (typeof rec["lastEvent"] !== "number" || !Number.isInteger(rec["lastEvent"])) {
    throw new Error("resume is not a valid resume scope: lastEvent must be an integer");
  }
  if (typeof rec["journal"] !== "string") {
    throw new Error("resume is not a valid resume scope: journal must be a string");
  }
  return {
    lastEvent: rec["lastEvent"] as number,
    interrupted: parseInterrupted(rec["interrupted"]),
    journal: rec["journal"] as string,
  };
}

/**
 * The tool calls a crash left open (spec §8.7): a list, or one call from
 * before the list existed, which reads as a one-element list.
 */
function parseInterrupted(data: unknown): InterruptedToolCall[] {
  if (data === undefined || data === null) return [];
  const calls: unknown[] = Array.isArray(data) ? data : [data];
  return calls.map((call) => {
    if (
      typeof call !== "object" ||
      call === null ||
      Array.isArray(call) ||
      typeof (call as Record<string, unknown>)["id"] !== "string" ||
      typeof (call as Record<string, unknown>)["name"] !== "string"
    ) {
      throw new Error("resume is not a valid resume scope: interrupted needs id and name");
    }
    return call as InterruptedToolCall;
  });
}

/**
 * The harness runner: a Daimyo agent whose operations drive a coding-agent
 * CLI headless (spec §6.3).
 *
 * Each task renders its prompt and spawns a CLI; hot session turns feed
 * the same bidirectional CLI process. Both paths map the CLI's JSON stream
 * to §13.4 events with the existing adapters and return `{text}` — or,
 * for a structured operation, the JSON object produced. The engine
 * validates that result against the operation's output schema, so an
 * invalid answer fails the task with `schema`. A CLI that only reads the
 * schema from its prompt (omp) gets one more turn first: an answer that does
 * not match is sent back with the validation error, and the reply to that is
 * the result.
 *
 * Limits the CLI does not enforce itself are enforced here, from the
 * stream: past `maxTurns` model calls, or after `maxModelErrors` failed
 * model calls in a row (an upstream that keeps answering 429), the CLI is
 * stopped and the task fails with the reason. When Claude Code's own schema
 * check rejects a structured answer, the CLI is stopped and that answer is
 * returned, so the engine fails the task with `schema` rather than the
 * model looping until it runs out of turns. The CLI reaches the model
 * through the runner's {@link startModelProxy}: an upstream answer saying
 * the grant's budget is spent stops the CLI at once and fails the task
 * with reason `budget` (§8.6). A CLI with {@link StreamIdleLimits} (agy) whose
 * stream goes silent mid-turn is stopped and its conversation resumed once.
 *
 * Sessions (§11a): the CLI's native session id is stored per Daimyo session
 * in `<stateDir>/sessions.json` and the next turn resumes it natively. The
 * state dir defaults to `<workspace>/.daimyo/harness`, so the CLI's
 * transcripts and the id map are saved with the workspace when the session
 * goes cold and restored with it; a cold-resumed turn with no stored id
 * (e.g. a session started before the runner kept state) replays the
 * transcript `history` in the prompt instead.
 * A path-based native session whose transcript was never written starts fresh;
 * warming omp discovers its path before its first message creates the file.
 *
 * Native ids are stored as soon as reported. Session turns are serialized
 * until the protocol completion signal, including canceled turns. A crashed
 * or wedged CLI is discarded; the next turn resumes its saved conversation.
 * Native files and the id map survive only through workspace/journal restore
 * (§11a.3).
 */

import { spawn, type ChildProcess } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { Agent } from "../agent.ts";
import type { TaskContext } from "../context.ts";
import { journalEnabled, modelBaseUrl, SESSION_ID, workspace } from "../env.ts";
import { Blocked, TaskFailure } from "../events.ts";
import { checkMcpServers } from "../mcp-client.ts";
import { mcpServersFromEnv } from "../mcp.ts";
import type { McpServer } from "../env.ts";
import { askAccepted, askArgs, type AskDetails } from "./ask.ts";
import { effectiveOperationHarness, needsPermissionEndpoint, resolveTools, type HarnessConfig, type HarnessOperation } from "./config.ts";
import type { AdapterOutput } from "../adapters.ts";
import { CLAUDE_SUBAGENT_MODEL_ALIAS, PLACEHOLDER_KEY, createDriver, newObservation, type HarnessDriver, type ModelLimits, type Observation, type StreamIdleLimits, type Turn } from "./drivers.ts";
import { memoryBrief, type IndexShown } from "./memory-brief.ts";
import { answerProblem, fileValues, parseStructured, renderPrompt, schemaRepairPrompt } from "./prompt.ts";
import { startModelProxy, type ModelProxy, type UpstreamFailure } from "./model-proxy.ts";
import { awaitPermissionEndpoint, PERMISSION_BASE_URL, PERMISSION_PORT, PERMISSION_WAIT_MS } from "./permission.ts";
import type { SessionProtocol } from "./session-protocol.ts";
import { TextDeltaBatcher } from "./text-deltas.ts";
import { releasePipes, SessionProcess, TurnLines, type SessionExit } from "./session-process.ts";
import { completionNotice, ENGINE_GENERATION, JOB_GENERATION, type JobListResult } from "../background-jobs.ts";
import { JobSpool, jobSpoolPath } from "./job-spool.ts";
import { ompNativeJobs, claudeNativeJobs, observeClaudeTask, ompJobEvent, stampJob, readClaudeOutput, type ClaudeTask, type JobOrigin } from "./native-jobs.ts";
import { adoptNativeJobs, assertLiveJobGeneration, emptyJobList, SessionJobs, unconsumedDeliveries, type ObservedJob } from "./session-jobs.ts";
import { createClaudeHooks } from "./claude-hooks.ts";

export { awaitPermissionEndpoint, PERMISSION_BASE_URL, PERMISSION_PORT, PERMISSION_WAIT_MS };
function jobFromLine(line: Record<string, unknown>, session: string, generation: string, taskName: string, turn: number, claude?: { tasks: Map<string, ClaudeTask>; shells: Map<string, string> }, jobs?: SessionJobs): ObservedJob | undefined {
  const type = line["type"];
  if (type === "daimyo_job") {
    return ompJobEvent(line, session, generation, { task: taskName, turn }, (nativeId) => jobs?.idForNative(nativeId));
  }
  if (type === "subagent_lifecycle" || type === "subagent_progress") {
    const payload = line["payload"];
    if (typeof payload !== "object" || payload === null) return undefined;
    const raw = payload as Record<string, unknown>;
    const progress = raw["progress"];
    const nested = typeof progress === "object" && progress !== null ? progress as Record<string, unknown> : undefined;
    const detached = raw["detached"] === true || nested?.["detached"] === true;
    if (!detached) return undefined;
    const nativeId = typeof raw["id"] === "string" ? raw["id"] : typeof nested?.["id"] === "string" ? nested["id"] : undefined;
    if (nativeId === undefined) return undefined;
    const status = typeof raw["status"] === "string" ? raw["status"] : typeof nested?.["status"] === "string" ? nested["status"] : "running";
    const state = status === "completed" ? "succeeded" : status === "failed" ? "failed" : status === "aborted" || status === "killed" ? "canceled" : "running";
    return {
      eventId: `${type}:${nativeId}:${status}`,
      job: stampJob({ nativeId, kind: "subagent", state, summary: typeof raw["description"] === "string" ? raw["description"] : undefined }, session, generation, taskName, turn, typeof raw["parentToolCallId"] === "string" ? raw["parentToolCallId"] : typeof nested?.["parentToolCallId"] === "string" ? nested["parentToolCallId"] : nativeId),
    };
  }
  if (type === "system" && (line["subtype"] === "task_started" || line["subtype"] === "task_progress" || line["subtype"] === "task_updated" || line["subtype"] === "task_notification") && typeof line["task_id"] === "string" && claude !== undefined) {
    const task = observeClaudeTask(claude.tasks, line, (toolUseId) => claude.shells.has(toolUseId));
    if (task === undefined) return undefined;
    if (task.kind === "command" && task.command === undefined) {
      task.command = claude.shells.get(task.parentToolCallId);
    }
    const status = line["status"];
    const eventId = line["subtype"] === "task_notification"
      ? `task_notification:${line["task_id"]}:${String(status)}`
      : `${String(line["subtype"])}:${line["task_id"]}:${task.state}`;
    return {
      eventId,
      job: stampJob({
        nativeId: task.nativeId,
        kind: task.kind ?? "subagent",
        mode: task.mode,
        label: task.label,
        state: task.state,
        exitCode: task.exitCode,
        command: task.command,
        summary: task.summary,
      }, session, generation, taskName, turn, task.parentToolCallId),
    };
  }
}
/**
 * Remember background Bash launches from the assistant stream: the pinned
 * `task_started` frame names only the tool call, so the runner joins it to
 * the `Bash` input that carried `run_in_background: true`.
 */
function captureClaudeTask(tasks: Map<string, ClaudeTask>, shells: Map<string, string>, line: Record<string, unknown>): void {
  if (line["type"] === "assistant") {
    const message = line["message"];
    const content = typeof message === "object" && message !== null ? (message as Record<string, unknown>)["content"] : undefined;
    if (Array.isArray(content)) {
      for (const block of content as Array<Record<string, unknown>>) {
        if (block["type"] !== "tool_use" || block["name"] !== "Bash") continue;
        const input = block["input"];
        if (typeof input !== "object" || input === null) continue;
        const raw = input as Record<string, unknown>;
        if (raw["run_in_background"] === true && typeof block["id"] === "string" && typeof raw["command"] === "string") {
          shells.set(block["id"], raw["command"]);
        }
      }
    }
    return;
  }
  observeClaudeTask(tasks, line, (toolUseId) => shells.has(toolUseId));
}

/** Seconds between SIGTERM and SIGKILL when a task is canceled (§13.5 allows 60). */
const KILL_GRACE_MS = 10_000;

/**
 * How long a CLI that has printed its final answer may take to exit before
 * the runner ends it. Claude Code can stay up after its `result` while a
 * shell it started in the background (a dev server) keeps running.
 */
const ANSWERED_GRACE_MS = 5_000;

/** Failed model calls in a row after which a task fails. */
export const DEFAULT_MAX_MODEL_ERRORS = 10;

/**
 * The memory indexes each conversation of this process has been shown, by
 * session id or, for a standalone task, task id (§11c.3). A new process
 * starts empty, so a conversation that moves to a new pod is shown its
 * index again.
 */
const indexesShown = new Map<string, IndexShown>();

/** The record of the indexes `ctx`'s conversation has been shown. */
function indexesShownTo(ctx: TaskContext): IndexShown {
  const conversation = ctx.session?.id ?? ctx.task.id;
  let shown = indexesShown.get(conversation);
  if (shown === undefined) {
    shown = new Map();
    indexesShown.set(conversation, shown);
  }
  return shown;
}

/** How the runner is set up; every field but `config` defaults from the environment. */
export type HarnessRunnerOptions = {
  config: HarnessConfig;
  /** Agent card name; defaults to `daimyo-harness-<kind>`. */
  name?: string;
  /** `DAIMYO_WORKSPACE`, else the current directory. */
  workspace?: string;
  /** `<workspace>/.daimyo/harness`. */
  stateDir?: string;
  /** `DAIMYO_MODEL_BASE_URL`. */
  modelBaseUrl?: string;
  /** `DAIMYO_MCP_SERVERS`. */
  mcpServers?: McpServer[];
  /** The CLI's environment; `process.env`. */
  env?: Record<string, string | undefined>;
  /** The CLI executable; `DAIMYO_HARNESS_BINARY`, else the kind's default name. */
  binary?: string;
  /**
   * Per-alias context and output limits, from {@link resolveModelLimits}; an alias without an
   * entry has unknown limits. Only the omp driver reads them.
   */
  modelLimits?: ReadonlyMap<string, ModelLimits>;
  /** Failed model calls in a row after which a task fails; {@link DEFAULT_MAX_MODEL_ERRORS}. */
  maxModelErrors?: number;
  /** Overrides the driver's {@link StreamIdleLimits}. */
  streamIdle?: StreamIdleLimits;
  /**
   * The session whose CLI process is pre-spawned at startup, so the first
   * turn reuses a ready process instead of paying the CLI's cold start.
   * Defaults to `DAIMYO_SESSION_ID`, set on session pods: `:warm` launches
   * them before any message. The first turn still re-checks liveness and
   * compatibility, so permission-URL and schema changes respawn as before.
   */
  prewarmSession?: string;
  /**
   * The sidecar's tool-decision endpoint (§9.4), probed on every turn so a
   * sidecar that binds after the runner starts is still seen. `url` defaults
   * to {@link PERMISSION_BASE_URL} and `waitMs` to {@link PERMISSION_WAIT_MS}.
   */
  permission?: { url?: string; waitMs?: number };
};

type ClaudeTasks = Map<string, ClaudeTask>;
/** The runtime generation a turn's reports belong to. */
function generationOf(session: { id: string; backgroundJobs?: { generation: string } }, ctx: TaskContext): string {
  return session.backgroundJobs?.generation ?? ctx.task.id;
}

type HotSession = { process: SessionProcess; compatibility: string; permissionUrl?: string; jobs?: SessionJobs; claudeTasks?: ClaudeTasks; claudeShells?: Map<string, string>; jobOrigin?: JobOrigin; lastTurn?: { task: string; turn: number }; admissionHold?: symbol; nativeHook?: Turn["nativeHook"] };
type NativeHookFactory = (entry: HotSession, generation: string, origin: () => JobOrigin) => Turn["nativeHook"];

async function observeJob(process: SessionProcess, jobs: SessionJobs, observed: ObservedJob, line: Record<string, unknown>): Promise<void> {
  const registrationRequired = line["registrationRequired"] === true;
  try {
    try { await jobs.observe(observed); }
    catch (error) { if (!registrationRequired) throw error; }
    if (registrationRequired) await jobs.registrationOf(observed.job.nativeId);
  } catch (error) {
    if (registrationRequired) {
      await process.control({ type: "daimyo_job_registered", nativeId: observed.job.nativeId, accepted: false, error: error instanceof Error ? error.message : String(error) });
    }
    throw error;
  }
  if (registrationRequired) {
    await process.control({ type: "daimyo_job_registered", nativeId: observed.job.nativeId, accepted: true });
  }
}

/**
 * Build the session's job registry over a live process, or return the entry
 * unchanged when it already has one. Shared by prewarm (so the engine's
 * pre-first-turn reconcile handshake answers) and the first turn (which only
 * stamps the origin). Idle frames route to the registry from creation, so a
 * job observed before any turn is never dropped.
 */
function ensureJobs(
  entry: HotSession,
  driver: HarnessDriver,
  stateDir: string,
  session: string,
  generation: string,
  origin: JobOrigin,
  turnOf: () => { task: string; turn: number },
  nativeHookFor: NativeHookFactory,
): void {
  if (entry.jobs !== undefined) return;
  entry.claudeTasks ??= new Map();
  entry.claudeShells ??= new Map();
  const claudeTasks = entry.claudeTasks;
  const claudeShells = entry.claudeShells;
  const spool = new JobSpool(jobSpoolPath(stateDir, session), session, generation);
  const native = driver.kind === "omp"
    ? ompNativeJobs(entry.process, session, generation, origin)
    : claudeNativeJobs(entry.process, session, generation, origin, claudeTasks, readClaudeOutput);
  entry.jobs = new SessionJobs(session, generation, spool, native);
  if (driver.kind === "claude-code") entry.nativeHook = nativeHookFor(entry, generation, turnOf);
  entry.process.onIdle((line) => {
    // No turn is active: frames route to the job registry only.
    const claude = driver.kind === "claude-code" ? { tasks: claudeTasks, shells: claudeShells } : undefined;
    if (claude !== undefined) captureClaudeTask(claude.tasks, claude.shells, line);
    const current = turnOf();
    const observed = jobFromLine(line, session, generation, current.task, current.turn, claude, entry.jobs);
    if (observed === undefined) return;
    const jobs = entry.jobs;
    if (jobs !== undefined) void observeJob(entry.process, jobs, observed, line).catch(() => undefined);
  });
}

/** Daimyo session id → the CLI's native session id, persisted as JSON. */
class SessionMap {
  private readonly ids: Record<string, string>;
  /** The latest CLI run of each session, settled once that CLI has exited. */
  private readonly runs = new Map<string, Promise<void>>();
  /** Tool calls in flight with no result when a session turn was interrupted. */
  private readonly interruptedCalls = new Map<string, Array<{ name: string; args: unknown }>>();

  constructor(private readonly path: string) {
    try {
      this.ids = JSON.parse(readFileSync(path, "utf-8")) as Record<string, string>;
    } catch {
      this.ids = {};
    }
  }

  get(session: string): string | undefined {
    const exact = this.ids[session];
    if (exact !== undefined) return exact;
    // A workspace restored from a fork (or a state dir from before the runner
    // kept ids per key) carries exactly one other entry: the parent's native
    // session. Resuming it continues the copied context (§8.7).
    const entries = Object.values(this.ids);
    return entries.length === 1 ? entries[0] : undefined;
  }

  /** Drops unwritten transcripts before a cold native resume, including inherited fork mappings. */
  resume(session: string, driver: HarnessDriver): string | undefined {
    const native = this.get(session);
    const path = native === undefined ? undefined : driver.resumePath?.(native);
    if (path === undefined || existsSync(path)) return native;
    for (const [key, value] of Object.entries(this.ids)) {
      if (value === native) delete this.ids[key];
    }
    writeFileSync(this.path, JSON.stringify(this.ids, null, 2));
    console.warn(`harness: transcript ${JSON.stringify(native)} is missing; starting session ${JSON.stringify(session)} fresh`);
    return undefined;
  }

  set(session: string, native: string): void {
    if (this.ids[session] === native) return;
    this.ids[session] = native;
    writeFileSync(this.path, JSON.stringify(this.ids, null, 2));
  }

  /** Consumes and returns any tool calls interrupted on the session's previous turn. */
  takeInterrupted(session: string): Array<{ name: string; args: unknown }> {
    const calls = this.interruptedCalls.get(session);
    if (calls !== undefined) {
      this.interruptedCalls.delete(session);
      return calls;
    }
    return [];
  }

  /** Records tool calls left in flight when a session turn was interrupted. */
  setInterrupted(session: string, calls: Array<{ name: string; args: unknown }>): void {
    if (calls.length > 0) {
      this.interruptedCalls.set(session, calls);
    } else {
      this.interruptedCalls.delete(session);
    }
  }

  /**
   * Waits until every earlier CLI run of `session` has exited, then holds
   * the session until the returned release is called. A canceled turn's
   * CLI outlives the turn by up to {@link KILL_GRACE_MS}; resuming its
   * session while it still writes the transcript would lose what it wrote.
   */
  async exclusive(session: string): Promise<() => void> {
    const previous = this.runs.get(session);
    const own = Promise.withResolvers<void>();
    this.runs.set(session, own.promise);
    await previous;
    return () => {
      if (this.runs.get(session) === own.promise) this.runs.delete(session);
      own.resolve();
    };
  }
}

/** How long {@link fetchModelLimits} waits for the gateway's model list. */
export const MODEL_LIMITS_TIMEOUT_MS = 5_000;

/**
 * Reads each granted alias's context window and output cap from the gateway's model list
 * (`GET <base>/models`, LiteLLM `max_input_tokens` / `max_output_tokens`). The sidecar replaces
 * the placeholder credential with the grant's key and lists only granted models (§9.1). A
 * field the gateway omits, or reports as anything but a positive integer, stays unknown; a
 * failed or malformed answer yields no limits at all. The limits only tighten the CLI's own
 * budgeting, so a failure warns and never fails the task.
 */
export async function fetchModelLimits(base: string, timeoutMs: number = MODEL_LIMITS_TIMEOUT_MS): Promise<Map<string, ModelLimits>> {
  const limits = new Map<string, ModelLimits>();
  const url = `${base.replace(/\/+$/, "")}/models`;
  try {
    const res = await fetch(url, { headers: { authorization: `Bearer ${PLACEHOLDER_KEY}` }, signal: AbortSignal.timeout(timeoutMs) });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const body = await res.json() as { data?: unknown };
    if (!Array.isArray(body.data)) throw new Error("no data array");
    const positive = (value: unknown) => typeof value === "number" && Number.isSafeInteger(value) && value > 0 ? value : undefined;
    for (const entry of body.data as unknown[]) {
      if (typeof entry !== "object" || entry === null) continue;
      const record = entry as Record<string, unknown>;
      if (typeof record["id"] !== "string") continue;
      const contextWindow = positive(record["max_input_tokens"]);
      const maxOutputTokens = positive(record["max_output_tokens"]);
      const reasoning =
        typeof record["supports_reasoning"] === "boolean"
          ? record["supports_reasoning"]
          : typeof record["reasoning"] === "boolean"
            ? record["reasoning"]
            : undefined;
      limits.set(record["id"], {
        ...(contextWindow === undefined ? {} : { contextWindow }),
        ...(maxOutputTokens === undefined ? {} : { maxOutputTokens }),
        ...(reasoning === undefined ? {} : { reasoning }),
      });
    }
  } catch (error) {
    console.warn(`harness: model limits unavailable from ${url} (${error instanceof Error ? error.message : String(error)}); context and output limits stay unknown`);
    limits.clear();
  }
  return limits;
}

/**
 * The limits to hand {@link createHarnessAgent} for `config`: fetched for omp, the only driver
 * with a context-window dial (Claude Code's `CLAUDE_CODE_AUTO_COMPACT_WINDOW` is deliberately
 * left unset), and empty for the others so they make no extra request. Run it before the agent
 * is built; `base` defaults to `DAIMYO_MODEL_BASE_URL`.
 */
export async function resolveModelLimits(config: HarnessConfig, base: string | undefined = modelBaseUrl()): Promise<Map<string, ModelLimits>> {
  if ((config.kind !== "omp" && config.kind !== "strands") || base === undefined) return new Map();
  return fetchModelLimits(base);
}

/** Builds the agent serving `options.config`'s operations (§6.3). */
export function createHarnessAgent(options: HarnessRunnerOptions): Agent {
  const { config } = options;
  const env = options.env ?? process.env;
  const cwd = options.workspace ?? workspace() ?? process.cwd();
  const stateDir = options.stateDir ?? join(cwd, ".daimyo", "harness");
  const baseUrl = options.modelBaseUrl ?? modelBaseUrl() ?? (config.kind === "agy" ? "" : undefined);
  if (baseUrl === undefined) throw new Error("DAIMYO_MODEL_BASE_URL is not set: a harness agent needs a model grant");
  // Task pods run with a read-only root filesystem (§8.3): only the
  // workspace is writable, so the CLI's home and temp dirs live in the
  // state dir too.
  const home = join(stateDir, "home");
  const tmp = join(stateDir, "tmp");
  mkdirSync(home, { recursive: true });
  mkdirSync(tmp, { recursive: true });
  // The CLI calls the model through the runner's proxy, which sees every
  // upstream failure the CLI's stream reports without its message.
  const claudeJobs = config.kind === "claude-code" && config.backgroundJobs?.enabled === true;
  if (claudeJobs && [config.model, ...Object.values(config.models ?? {})].includes(CLAUDE_SUBAGENT_MODEL_ALIAS)) {
    throw new Error("the configured model collides with the native subagent admission alias");
  }
  const proxy: ModelProxy = baseUrl
    ? startModelProxy(baseUrl, claudeJobs
      ? { subagentModel: { alias: CLAUDE_SUBAGENT_MODEL_ALIAS, target: config.models?.subagent ?? config.model } }
      : {})
    : {
      url: "",
      hold: () => Symbol("noop"),
      discard: () => {},
      release: () => {},
      watch: () => () => {},
      stop: () => {},
    };
  const mcpServers = options.mcpServers ?? mcpServersFromEnv(env["DAIMYO_MCP_SERVERS"]);
  const driver = createDriver({
    config,
    stateDir,
    workspace: cwd,
    modelBaseUrl: proxy.url,
    modelLimits: options.modelLimits,
    mcpServers,
    env: { ...env, HOME: home, TMPDIR: tmp },
    binary: options.binary ?? env["DAIMYO_HARNESS_BINARY"],
  });
  driver.prepare();
  const sessions = new SessionMap(join(stateDir, "sessions.json"));
  const hot = new Map<string, HotSession>();
  const limits: Limits = {
    maxTurns: config.maxTurns,
    maxModelErrors: options.maxModelErrors ?? DEFAULT_MAX_MODEL_ERRORS,
    streamIdle: options.streamIdle ?? driver.streamIdle,
  };
  const permission: PermissionRequest = {
    url: options.permission?.url ?? PERMISSION_BASE_URL,
    waitMs: options.permission?.waitMs ?? PERMISSION_WAIT_MS,
    required: needsPermissionEndpoint(resolveTools(config.tools)),
  };
  const nativeHookFor: NativeHookFactory = (entry, generation, origin) => createClaudeHooks({
    generation, origin, jobs: entry.jobs!, proxy,
    permissionUrl: entry.permissionUrl, tools: resolveTools(config.tools), tasks: entry.claudeTasks!,
  });
  const prewarmSession = options.prewarmSession ?? env[SESSION_ID];
  if (prewarmSession !== undefined && driver.sessionProtocol !== undefined) {
    // Any spawn failure resurfaces on the first turn, which spawns its own.
    prewarmSessionProcess(driver, config, sessions, hot, permission, prewarmSession, stateDir, env[JOB_GENERATION], nativeHookFor).catch(() => undefined);
  }

  const agent = new Agent(options.name ?? `daimyo-harness-${config.kind}`, {
    description: `A declarative ${config.kind} agent (${config.model}).`,
  });
  for (const operation of config.operations) {
    // The output schema is left to the engine (§6.3: an invalid answer
    // fails with `schema`), so the SDK validates only the input.
    agent.operation(operation.name, {
      inputSchema: operation.inputSchema,
      description: `Runs ${config.kind} on the operation's prompt.`,
    })(async (ctx, input) => {
      await checkMcpServers(mcpServers, config.requiredMcpServers ?? [], ctx.signal);
      const effective = effectiveOperationHarness(config, operation, ctx.task);
      const turnLimits: Limits = {
        maxTurns: effective.maxTurns,
        maxModelErrors: limits.maxModelErrors,
        streamIdle: limits.streamIdle,
      };
      const answer = await runTurn(driver, proxy, sessions, hot, turnLimits, permission, stateDir, operation, ctx, input, env[JOB_GENERATION], nativeHookFor, effective.model, effective.reasoningEffort);
      // A structured answer may name files for its long values (§6.3).
      return operation.structured && !ctx.cancelled ? fileValues(answer, cwd) : answer;
    });
  }
  agent.onJobs(async (params) => {
    const generation = assertLiveJobGeneration(params, env);
    // Only a live CLI owns an inventory. A dead one (budget stop, crash) took
    // its native jobs with it, and the next turn respawns over a fresh
    // registry; asking it would fail every pre-turn reconcile and so wedge
    // the session, since only that turn evicts the dead entry.
    const entry = [...hot.values()].find((candidate) => candidate.jobs?.generation === generation && candidate.process.alive);
    const jobs = entry?.jobs;
    if (jobs === undefined) {
      // Pristine handshake: jobs are enabled and no live process exists, so
      // the inventory is honestly empty and the kinds are the driver's own.
      // The engine marks jobs it still knew live as lost.
      // Output and stop stay fail-closed until a registry exists.
      if (params["action"] === "list") return emptyJobList();
      throw new Error("background job generation is not live");
    }
    if (params["action"] === "list") {
      await adoptNativeJobs(jobs);
      const result: JobListResult = {
        backgroundJobs: { supported: jobs.supported, kinds: [...jobs.kinds] },
        jobs: jobs.list(),
      };
      return result;
    }
    const jobId = params["jobId"];
    if (typeof jobId !== "string") throw new Error("background job id is required");
    if (params["action"] === "output") {
      return jobs.nativeOutput(jobId, typeof params["cursor"] === "number" ? params["cursor"] : 0, typeof params["limit"] === "number" ? params["limit"] : undefined);
    }
    return jobs.stop(jobId, typeof params["requestId"] === "string" ? params["requestId"] : `stop:${jobId}`);
  });
  agent.onShutdown(async () => {
    await Promise.all(Array.from(hot.values(), (entry) => entry.process.kill()));
    hot.clear();
    proxy.stop();
  });
  return agent;
}

/**
 * Pre-spawns `session`'s CLI while a warmed pod idles before its first
 * message, so the first turn finds a ready process in `hot` and sends its
 * prompt at once instead of paying the CLI's cold start.
 *
 * The warm turn mirrors the session's first turn — the same permission
 * endpoint probe and the same persisted native resume — and records the
 * native session the handshake discovers, so adoption is exact; a first
 * turn that arrives first, resolves a different permission URL, or needs a
 * launch-time schema keeps today's behavior and respawns as before.
 */
async function prewarmSessionProcess(
  driver: HarnessDriver,
  config: HarnessConfig,
  sessions: SessionMap,
  hot: Map<string, HotSession>,
  permission: PermissionRequest,
  session: string,
  stateDir: string,
  generation: string | undefined,
  nativeHookFor: NativeHookFactory,
): Promise<void> {
  const permissionUrl = await awaitPermissionEndpoint(permission.url, permission.required ? permission.waitMs : 0);
  if (hot.has(session)) return; // a turn beat the prewarm to it
  const turn: Turn = {
    prompt: "",
    resume: sessions.resume(session, driver),
    persist: true,
    model: config.model,
    reasoningEffort: config.reasoningEffort,
    maxTurns: config.maxTurns,
    permissionUrl,
  };
  const protocol = driver.sessionProtocol?.(turn);
  if (protocol === undefined) return;
  const prewarmed: SessionProtocol = {
    ...protocol,
    receive(message, send) {
      const output = protocol.receive(message, send);
      // The handshake's session line arrives with no active turn to carry
      // it; record the native session anyway, as a first turn would, so a
      // pod that dies before any message still leaves the mapping behind.
      for (const line of output.lines ?? []) {
        if (line["type"] === "session" && typeof line["id"] === "string") sessions.set(session, line["id"]);
      }
      return output;
    },
  };
  const entry: HotSession = {
    process: new SessionProcess(prewarmed),
    // An unstructured turn's key: a structured Claude Code or agy turn, or a model/effort/maxTurns override still respawns.
    compatibility: JSON.stringify([null, permissionUrl, config.model, config.reasoningEffort ?? null, driver.nativeMaxTurns ? (config.maxTurns ?? null) : null]),
    permissionUrl,
  };
  hot.set(session, entry);
  // The engine reconciles before the first turn: the registry must exist
  // now, over the real process, so `list` answers the adapter's (empty)
  // inventory instead of failing the session's first turn.
  if (generation !== undefined && generation.length > 0) {
    entry.jobOrigin = { task: "", turn: 0 };
    entry.lastTurn = { task: "", turn: 0 };
    ensureJobs(entry, driver, stateDir, session, generation, entry.jobOrigin, () => entry.lastTurn ?? { task: "", turn: 0 }, nativeHookFor);
  }
}

type Limits = { maxTurns?: number; maxModelErrors: number; streamIdle?: StreamIdleLimits };
/** The decision endpoint a turn is checked against (§9.4). */
type PermissionRequest = { url: string; waitMs: number; required: boolean };

/** Why the runner stopped a CLI before it finished; `budget` failures end with reason `budget` (§8.6). */
type Halt = { kind: "failed"; reason: string; budget?: true; stalled?: true } | { kind: "schema"; output: unknown };

/**
 * How many structured answers a CLI's own schema check may send back before
 * the runner ends the task with the last one. The rejection names what is
 * wrong, so a model usually corrects it at once (a candidate without its
 * `path`, a value outside an enum); one that repeats the same miss would
 * otherwise loop until `error_max_turns`.
 */
export const MAX_SCHEMA_REJECTIONS = 3;

/** The limit `observation` breaks, if any; `upstream` is the latest failed model call the proxy saw. */
function haltFor(driver: HarnessDriver, limits: Limits, operation: HarnessOperation, observation: Observation, upstream?: UpstreamFailure): Halt | undefined {
  if (observation.rejections >= MAX_SCHEMA_REJECTIONS && observation.attempt !== undefined) return { kind: "schema", output: observation.attempt.output };
  if (!driver.nativeMaxTurns && limits.maxTurns !== undefined && observation.turns > limits.maxTurns) {
    return { kind: "failed", reason: `error_max_turns (maxTurns ${limits.maxTurns})` };
  }
  if (observation.modelErrors >= limits.maxModelErrors) {
    return { kind: "failed", reason: `${observation.modelErrors} model calls failed in a row: ${modelFailure(observation, upstream)}` };
  }
  return undefined;
}

/** The latest failed model call, naming what the upstream said when the CLI reports only a status (Claude Code). */
function modelFailure(observation: Observation, upstream?: UpstreamFailure): string {
  const error = observation.modelError ?? "error";
  return upstream !== undefined && !error.includes(upstream.message) ? `${error} (upstream ${upstream.status}: ${upstream.message})` : error;
}

/**
 * The CLI's stream went silent and the CLI was stopped. `resumable` means the
 * turn had produced events in a native conversation a new process can pick up.
 */
class StreamStalled extends Error {
  constructor(message: string, readonly resumable: boolean, readonly openCalls: ReadonlyArray<{ name: string; args: unknown }>) {
    super(message);
  }
}

/**
 * The prompt that continues a conversation whose CLI was restarted after its
 * stream stalled. The CLI may have kept working unseen, so nothing is assumed
 * undone.
 */
function stalledPrompt(stall: StreamStalled): string {
  const open = stall.openCalls.map((call) => `${call.name}(${JSON.stringify(call.args)})`).join(", ");
  return [
    "[daimyo] Your output stopped arriving mid-turn, so your process was restarted in this same conversation.",
    "Steps you took after that point, including edits, commits and pushes, may already have taken effect.",
    ...(open === "" ? [] : [`No result was received for: ${open}.`]),
    "Check the current state before repeating anything, finish only what is left of the task, then give your complete final answer again, even if you already gave it.",
  ].join("\n");
}

/** SIGTERM, then SIGKILL after {@link KILL_GRACE_MS}. */
function terminate(child: ChildProcess): void {
  releasePipes(child);
  if (child.exitCode !== null || child.signalCode !== null) return;
  child.kill("SIGTERM");
  setTimeout(() => {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
  }, KILL_GRACE_MS).unref();
}

/**
 * Runs one task or session turn through the CLI. A structured answer from a
 * CLI that only reads the schema from its prompt is checked here: one that
 * does not match gets one repair turn in the same conversation (or, without
 * a resumable one, a fresh CLI shown the previous reply), and the reply to
 * that is returned whatever it is, so the engine still fails a second miss
 * with `schema`.
 *
 * A CLI whose stream stalls is restarted once per turn and told to continue
 * its conversation; a second stall, or one with nothing to resume, fails the
 * turn so its session (and swarm) can move on.
 */
async function runTurn(
  driver: HarnessDriver,
  proxy: ModelProxy,
  sessions: SessionMap,
  hot: Map<string, HotSession>,
  limits: Limits,
  permission: PermissionRequest,
  stateDir: string,
  operation: HarnessOperation,
  ctx: TaskContext,
  input: unknown,
  jobGeneration: string | undefined,
  nativeHookFor: NativeHookFactory,
  model: string,
  reasoningEffort: string | undefined,
): Promise<unknown> {
  const release = ctx.session === undefined ? undefined : await sessions.exclusive(ctx.session.id);
  let resumed = false;
  const run = async (prompt?: string): Promise<unknown> => {
    try {
      return await runCli(driver, proxy, sessions, hot, limits, permission, stateDir, operation, ctx, input, jobGeneration, nativeHookFor, model, reasoningEffort, prompt);
    } catch (error) {
      if (!(error instanceof StreamStalled) || !error.resumable || resumed || ctx.cancelled) throw error;
      resumed = true;
      await ctx.emit({ type: "reasoning", text: `${driver.kind}: restarting the CLI to resume its conversation` });
      return await run(stalledPrompt(error));
    }
  };
  try {
    const answer = await run();
    const shouldRepair = driver.schemaRepair ?? driver.schemaInPrompt;
    if (!operation.structured || !shouldRepair || ctx.cancelled) return answer;
    const problem = answerProblem(operation.outputSchema, answer);
    if (problem === undefined) return answer;
    await ctx.emit({ type: "reasoning", text: `${driver.kind}: ${problem}; asking for the answer once more` });
    const repair = schemaRepairPrompt(operation.outputSchema, problem, answer);
    return await run(repair);
  } finally {
    release?.();
  }
}

/**
 * Runs one CLI turn, retaining bidirectional processes for hot sessions.
 * `repair` replaces the rendered prompt with a schema repair or stall
 * recovery request; such a turn places no background completions, which its first turn already did.
 */
async function runCli(
  driver: HarnessDriver,
  proxy: ModelProxy,
  sessions: SessionMap,
  hot: Map<string, HotSession>,
  limits: Limits,
  permission: PermissionRequest,
  stateDir: string,
  operation: HarnessOperation,
  ctx: TaskContext,
  input: unknown,
  jobGeneration: string | undefined,
  nativeHookFor: NativeHookFactory,
  model: string,
  reasoningEffort: string | undefined,
  repair?: string,
): Promise<unknown> {
  // A turn that needs the decision endpoint never starts without it: its groups' policies are enforced there, so a
  // missing endpoint fails the task rather than running them pre-approved (§9.4). Other turns still use the endpoint
  // when it answers, so an org policy binds a group the agent allows.
  const permissionUrl = await awaitPermissionEndpoint(permission.url, permission.required ? permission.waitMs : 0);
  if (permissionUrl === undefined && permission.required) throw new Error("the permission endpoint is unavailable");
  const session = ctx.session;
  // Validate native state only when spawning: a live prewarm may not have
  // written its transcript yet, and must keep serving its first turn.
  const compatibility = JSON.stringify([
    // A CLI that enforces the schema itself takes it at launch (`--json-schema`),
    // so a process launched for another operation answers in that one's shape.
    !driver.schemaInPrompt && operation.structured ? operation.outputSchema : null,
    permissionUrl,
    model,
    reasoningEffort ?? null,
    driver.nativeMaxTurns ? (limits.maxTurns ?? null) : null,
  ]);
  let entry = session === undefined ? undefined : hot.get(session.id);
  if (session !== undefined && entry !== undefined && (!entry.process.alive || entry.compatibility !== compatibility)) {
    await entry.process.kill();
    hot.delete(session.id);
    entry = undefined;
  }
  const journalling = journalEnabled();
  // A durable one-shot task resumes its CLI natively too: its pod journaled
  // the state dir, and the relaunch restored it (§8.7).
  const resumeKey =
    session !== undefined ? session.id : journalling ? `task:${ctx.task.id}` : undefined;
  const resume = resumeKey === undefined ? undefined : entry === undefined ? sessions.resume(resumeKey, driver) : sessions.get(resumeKey);
  const interrupted = ctx.resume?.interrupted ?? [];
  const sessionInterrupted = session !== undefined ? sessions.takeInterrupted(session.id) : [];
  const notice =
    interrupted.length > 0
      ? interruptedNotice(interrupted)
      : sessionInterrupted.length > 0
        ? sessionInterruptedNotice(sessionInterrupted)
        : undefined;
  // Completions the engine attached to this admitted turn enter model
  // context here, as bounded prompt context. The receipt is recorded only
  // after the prompt is on the wire, so it cannot claim an unseen result.
  // A receipt for another task means the result already entered model
  // context; a retry of this task rebuilds its prompt, so it may place the
  // result again. A pod with no warm registry reads the same spool directly.
  const attached = session?.backgroundJobs?.deliveries ?? [];
  const deliveryGeneration =
    jobGeneration !== undefined && jobGeneration.length > 0
      ? jobGeneration
      : session?.backgroundJobs?.generation === ENGINE_GENERATION
        ? ENGINE_GENERATION
        : undefined;
  const deliveries =
    repair !== undefined
      ? []
      : entry?.jobs !== undefined
        ? entry.jobs.unconsumed(attached, ctx.task.id)
        : session !== undefined && deliveryGeneration !== undefined
          ? unconsumedDeliveries(stateDir, session.id, deliveryGeneration, attached, ctx.task.id)
          : [];
  if (deliveries.length > 0 && driver.sessionProtocol === undefined) {
    throw new Error("this agent runtime cannot place background completions");
  }
  const completion = completionNotice(deliveries);
  const prompt = repair ?? renderPrompt(operation, input, {
    history: session?.resumed === true && resume === undefined ? session.history : undefined,
    schemaInstructions: driver.schemaInPrompt,
    notice,
    completion,
    jobOrigin: ctx.task.trigger.kind === "job",
    // Every turn lists the memory as it stands now: the sidecar brings in
    // other writers' versions between turns (§11c.3). A store's index is
    // given in full when it is new to the conversation.
    memory: memoryBrief(ctx.memory, indexesShownTo(ctx)),
  });
  const turn: Turn = {
    prompt,
    resume,
    persist: session !== undefined || journalling,
    outputSchema: operation.structured ? operation.outputSchema : undefined,
    model,
    reasoningEffort,
    maxTurns: limits.maxTurns,
    permissionUrl,
  };
  const invocation = driver.invocation(turn);
  const [command, ...args] = invocation.argv;
  if (command === undefined) throw new Error("the driver produced an empty command line");
  let child: ChildProcess | undefined;
  let persistent: SessionProcess | undefined;
  let stderr = "";
  const done = Promise.withResolvers<SessionExit>();
  const exited = done.promise;
  const observation = newObservation();
  let halt: Halt | undefined;
  let upstream: UpstreamFailure | undefined;
  let lines: AsyncIterable<unknown>;
  const oneShotLines = new TurnLines();
  const stop = (reason: Halt): void => {
    if (halt !== undefined) return;
    halt = reason;
    if (persistent !== undefined) persistent.fail(new Error(reason.kind === "failed" ? reason.reason : "schema rejected"));
    else { oneShotLines.close(); if (child !== undefined) terminate(child); }
  };
  let endedAfterAnswer = false;
  let answeredTimer: NodeJS.Timeout | undefined;
  const unwatch = proxy.watch((failure) => {
    upstream = failure;
    if (failure.budget) stop({ kind: "failed", reason: `model budget exceeded: ${failure.message}`, budget: true });
  });
  const openCalls = new Map<string, { name: string; args: unknown }>();
  /**
   * Before an awaiting-work reply ends: adopt any native job the frame
   * stream has not named yet, then wait for every job's latest report to be
   * durably accepted. A transient failure stays in the spool and this waits
   * for its retry; it never reports a registration the engine did not accept.
   * A permanently refused job is skipped: no wait can register it, its launch
   * gate already answered with the refusal, and failing here would fail every
   * later turn of the session for one job.
   */
  const registrationFlush = async (jobs: SessionJobs): Promise<void> => {
    await adoptNativeJobs(jobs);
    await Promise.all(jobs.list().filter((job) => !jobs.refused(job.nativeId)).map((job) => jobs.registrationOf(job.nativeId, ctx.signal)));
  };
  let lastLine = Date.now();
  const onLine = (rec: Record<string, unknown>): void => {
    if (halt !== undefined) return;
    lastLine = Date.now();
    if (entry !== undefined && entry.admissionHold === undefined) {
      if (entry.jobs !== undefined && rec["type"] === "daimyo_reply_end") {
        // Hold native automatic parent turns while independently routed children continue.
        entry.admissionHold = proxy.hold(new Promise<void>(() => {}), (_request, headers) => !headers.has("x-daimyo-background-job"));
      } else if (entry.jobs === undefined && driver.kind === "claude-code" && rec["type"] === "result") {
        // Without background jobs Claude still wakes itself when a native
        // background task completes; the idle interrupt alone can lose the
        // race to that auto-turn's first model call. Its children carry no
        // job header, so hold only calls carrying the injected notification.
        entry.admissionHold = proxy.hold(new Promise<void>(() => {}), (request) => JSON.stringify(request["messages"] ?? []).includes("<task-notification>"));
      }
    }
    driver.observe(rec, observation);
    if (resumeKey !== undefined && observation.sessionId !== undefined) sessions.set(resumeKey, observation.sessionId);
    if (persistent === undefined) oneShotLines.push(rec);
    const reason = haltFor(driver, limits, operation, observation, upstream);
    if (reason !== undefined) stop(reason);
    if (persistent === undefined && observation.answered === true && answeredTimer === undefined) {
      answeredTimer = setTimeout(() => {
        if (halt !== undefined || child === undefined || child.exitCode !== null || child.signalCode !== null) return;
        endedAfterAnswer = true;
        oneShotLines.close();
        terminate(child);
      }, ANSWERED_GRACE_MS);
      answeredTimer.unref();
    }
    const jobs = entry?.jobs;
    if (jobs !== undefined && session !== undefined) {
      const claude = driver.kind === "claude-code" && entry?.claudeTasks !== undefined && entry?.claudeShells !== undefined
        ? { tasks: entry.claudeTasks, shells: entry.claudeShells }
        : undefined;
      if (claude !== undefined) captureClaudeTask(claude.tasks, claude.shells, rec);
      const observed = jobFromLine(rec, session.id, jobs.generation, ctx.task.id, session.turn, claude, jobs);
      if (observed !== undefined && entry !== undefined) void observeJob(entry.process, jobs, observed, rec).catch(() => undefined);
    }
  };
  if (driver.sessionProtocol !== undefined && (session !== undefined || driver.kind === "omp")) {
    if (entry === undefined) {
      entry = { process: new SessionProcess(driver.sessionProtocol(turn)), compatibility, permissionUrl };
      if (session !== undefined) hot.set(session.id, entry);
    }
    persistent = entry.process;
    if (session !== undefined) {
      const generation = invocation.env[JOB_GENERATION];
      if (generation !== undefined && generation.length > 0) {
        // First turn over a prewarmed entry only stamps the origin; the
        // registry (and its idle routing) already exists from prewarm.
        const current = entry;
        current.jobOrigin ??= { task: ctx.task.id, turn: session.turn };
        current.jobOrigin.task = ctx.task.id;
        current.jobOrigin.turn = session.turn;
        current.lastTurn = { task: ctx.task.id, turn: session.turn };
        ensureJobs(current, driver, stateDir, session.id, generation, current.jobOrigin, () => current.lastTurn ?? { task: ctx.task.id, turn: session.turn }, nativeHookFor);
        turn.nativeHook = current.nativeHook;
      }
    }
    const jobs = entry.jobs;
    const current = entry;
    const admitTurn = jobs === undefined && driver.kind !== "claude-code" ? undefined : (): void => {
      if (current.admissionHold !== undefined) proxy.release(current.admissionHold);
      current.admissionHold = undefined;
      jobs?.admit();
    };
    if (current.admissionHold !== undefined) proxy.discard(current.admissionHold);
    const running = persistent.begin(turn, onLine);
    lines = running.lines;
    // A completion is admitted when this prompt is actually on the wire, not
    // merely when the turn starts: Claude may be holding an auto-turn behind
    // a control interrupt.
    if (admitTurn !== undefined) void running.written.then(admitTurn, () => undefined);
    void running.finished.then(done.resolve);
    if (deliveries.length > 0) {
      // The prompt is composed. Its receipt waits until the runtime has
      // acknowledged it on the wire: a prompt queued behind another turn is
      // not receipted early, and a prompt that never reaches the runtime
      // leaves the completion unclaimed. The drop then removes the CLI's
      // queued copy so it cannot inject a second one.
      if (jobs !== undefined) {
        void running.accepted
          .then(() => jobs.deliver(deliveries, ctx.task.id))
          .catch(() => undefined);
      } else if (session !== undefined && jobGeneration !== undefined && jobGeneration.length > 0) {
        const receiptGeneration = jobGeneration;
        void running.accepted
          .then(async () => {
            const spool = new JobSpool(jobSpoolPath(stateDir, session.id), session.id, receiptGeneration);
            try {
              for (const delivery of deliveries) {
                await spool.receiptDelivery(delivery, ctx.task.id).catch(() => undefined);
              }
            } finally {
              spool.close();
            }
          })
          .catch(() => undefined);
      }
    }
  } else {
    child = spawn(command, args, { cwd: invocation.cwd, env: invocation.env, stdio: ["pipe", "pipe", "pipe"] });
    child.once("error", (error) => done.resolve({ code: null, signal: null, error }));
    child.once("close", (code, signal) => done.resolve({ code, signal }));
    child.stdin!.on("error", () => {});
    child.stdin!.end(invocation.stdin);
    child.stderr!.setEncoding("utf8");
    child.stderr!.on("data", (chunk: string) => { stderr = (stderr + chunk).slice(-4096); });
    const reader = createInterface({ input: child.stdout!, crlfDelay: Infinity });
    reader.on("line", (raw) => {
      try { onLine(JSON.parse(raw) as Record<string, unknown>); } catch { return; }
    });
    reader.once("close", () => oneShotLines.close());
    lines = oneShotLines;
  }
  const cancel = (): void => {
    if (persistent !== undefined) persistent.interrupt();
    else if (child !== undefined) terminate(child);
  };
  ctx.signal.addEventListener("abort", cancel, { once: true });
  if (ctx.cancelled) cancel();
  const deadline = Date.parse(ctx.task.deadline);
  let deadlineTimer: NodeJS.Timeout | undefined;
  const armDeadline = (): void => {
    const remaining = deadline - Date.now();
    deadlineTimer = setTimeout(() => {
      if (Date.now() < deadline) armDeadline();
      else stop({ kind: "failed", reason: "session turn deadline exceeded" });
    }, Math.max(0, Math.min(remaining, 0x7fffffff)));
    deadlineTimer.unref();
  };
  if (persistent !== undefined && Number.isFinite(deadline)) armDeadline();

  let idleTimer: NodeJS.Timeout | undefined;
  const watchStream = (idle: StreamIdleLimits): void => {
    // A CLI that printed its terminal record owes the stream nothing more.
    if (halt !== undefined || observation.answered === true) return;
    const limit = openCalls.size > 0 ? idle.toolMs : idle.idleMs;
    const remaining = lastLine + limit - Date.now();
    if (remaining <= 0) {
      const during = openCalls.size > 0 ? ` with ${[...openCalls.values()].map((call) => call.name).join(", ")} open` : "";
      stop({ kind: "failed", reason: `the output stream stalled: no output for ${Math.round(limit / 1000)}s${during}`, stalled: true });
      return;
    }
    // Look again within `idleMs`: a tool call that ends shortens the limit.
    idleTimer = setTimeout(() => watchStream(idle), Math.min(remaining, idle.idleMs));
    idleTimer.unref();
  };
  if (limits.streamIdle !== undefined) watchStream(limits.streamIdle);

  let text = "";
  let progressed = false;
  const deltas = new TextDeltaBatcher((event) => ctx.emit(event));
  let exit: Awaited<typeof exited>;
  const jobs = entry?.jobs;
  let pollTimer: ReturnType<typeof setInterval> | undefined;
  if (jobs !== undefined) {
    pollTimer = setInterval(() => {
      void adoptNativeJobs(jobs).catch(() => undefined);
    }, 500);
    pollTimer.unref();
  }
  const adapted = (async function* (): AsyncGenerator<AdapterOutput> {
    yield* driver.adapt(lines);
    // A reply closed by `agent_end awaitingAsyncWork` must not end before
    // every adopted job's latest report is queued durably: otherwise the
    // engine can observe an idle session before it knows the work exists.
    // A halted turn already killed its CLI and fails with the halt reason;
    // a flush would only replace that reason with "CLI is not running".
    if (jobs !== undefined && halt === undefined) {
      try { await registrationFlush(jobs); }
      catch (error) { if (!ctx.signal.aborted) throw error; }
      if (session !== undefined && entry !== undefined) hot.set(session.id, entry);
    }
  })();
  const askCalls = new Map<string, AskDetails>();
  let asked: AskDetails | undefined;
  try {
    for await (const output of adapted) {
      if (output.frame === "event") {
        progressed = true;
        const ev = output.event;
        const evType = ev["type"];
        if (evType === "tool_call") {
          const id = typeof ev["id"] === "string" ? ev["id"] : "";
          const name = typeof ev["name"] === "string" ? ev["name"] : "tool";
          const args = ev["args"] ?? {};
          openCalls.set(id, { name, args });
          const ask = askArgs(name, args);
          if (ask !== undefined) askCalls.set(id, ask);
        } else if (evType === "tool_result") {
          const id = typeof ev["id"] === "string" ? ev["id"] : "";
          const ask = askCalls.get(id);
          if (ask !== undefined && askAccepted(ev)) asked = ask;
          askCalls.delete(id);
          openCalls.delete(id);
        }
        await deltas.push(ev);
      } else {
        text = typeof output.result === "string" ? output.result : JSON.stringify(output.result);
      }
    }
    exit = await exited;
  } finally {
    clearTimeout(answeredTimer);
    clearTimeout(deadlineTimer);
    clearTimeout(idleTimer);
    if (pollTimer !== undefined) clearInterval(pollTimer);
    ctx.signal.removeEventListener("abort", cancel);
    unwatch();
    // Standalone omp tasks also need subscribed native-child RPC, but never
    // retain a hot process after their owning task has drained its turn.
    if (session === undefined && persistent !== undefined) await persistent.kill();
    await deltas.finish();
  }

  if (ctx.cancelled) {
    if (session !== undefined) {
      const calls = Array.from(openCalls.values());
      sessions.setInterrupted(session.id, calls);
    }
    return { text };
  }
  if (halt?.kind === "schema") return halt.output;
  if (halt?.kind === "failed") {
    await ctx.emit({ type: "reasoning", text: `${driver.kind} error: ${halt.reason}` });
    const message = `${driver.kind}: ${halt.reason}`;
    if (halt.stalled === true) {
      const resumable = progressed && resumeKey !== undefined && sessions.get(resumeKey) !== undefined;
      throw new StreamStalled(message, resumable, [...openCalls.values()]);
    }
    throw halt.budget === true ? new TaskFailure(message, "budget") : new Error(message);
  }
  if (exit.error !== undefined) throw new Error(persistent === undefined
    ? `${driver.kind}: cannot start ${command}: ${exit.error.message}`
    : observation.error ?? exit.error.message);
  // A CLI that ran out of turns after its schema check sent an answer back
  // still holds that answer: returned, the engine's own check fails the task
  // with `schema` and says what is wrong with it.
  if (observation.error?.includes("error_max_turns") === true && observation.rejections > 0 && observation.attempt !== undefined) {
    return observation.attempt.output;
  }
  if (observation.error !== undefined) throw new Error(observation.error);
  if (exit.code !== 0 && !endedAfterAnswer) {
    const how = exit.signal !== null ? `signal ${exit.signal}` : `status ${exit.code}`;
    throw new Error(`${driver.kind} exited with ${how}: ${stderr.trim().slice(-1024)}`);
  }
  if (asked !== undefined) throw new Blocked("awaiting_input", asked);
  // The CLI gave up on its last model call (a 401 it does not retry, say)
  // and closed the reply with nothing after it: that is no answer, so the
  // turn fails with the error instead of succeeding with empty text.
  if (observation.modelErrors > 0) throw new Error(`${driver.kind}: the model call failed: ${modelFailure(observation, upstream)}`);
  if (!operation.structured) return { text };
  if (observation.structured !== undefined) return observation.structured;
  // The CLI ended the turn in prose after its schema check sent an answer
  // back: that answer is what the model meant to return, and the engine's
  // check says what is wrong with it.
  if (observation.rejections > 0 && observation.attempt !== undefined) return observation.attempt.output;
  return parseStructured(text);
}

/**
 * The prompt notice for the tool calls the crash interrupted (§8.7).
 *
 * None was repeated automatically — the sidecar's replay guard answers each
 * non-safe retry `tool_interrupted` — so the CLI is told every call that was
 * in flight and that its effect may already exist. Every call is named, in
 * the order the journal recorded them.
 */
export function interruptedNotice(
  interrupted: readonly { name: string; args: unknown; output?: unknown }[],
): string {
  const single = interrupted.length === 1;
  const named = interrupted.map((call, index) => {
    const output =
      call.output === undefined || call.output === null ? "none" : JSON.stringify(call.output);
    const label = single ? "" : `${index + 1}. `;
    return (
      `${label}the tool call "${call.name}" with arguments ${JSON.stringify(call.args)} ` +
      `(output journaled before the loss: ${output})`
    );
  });
  const header = single
    ? "[daimyo] The previous instance of this task was lost while a tool call was in flight."
    : `[daimyo] The previous instance of this task was lost while ${interrupted.length} tool calls were in flight.`;
  return [
    `${header} ${single ? "The call was" : "The calls were"} NOT repeated automatically, and ${single ? "it may" : "each may"} already have taken effect:`,
    ...named,
    `Do not blindly re-run ${single ? "it" : "them"}: verify ${single ? "its effect" : "each one's effect"} first`,
    "(read the target, check the side effect), then continue the task from where it stopped.",
  ].join("\n");
}

/**
 * The prompt notice prepended on the first turn after an interrupt (§11a.3).
 *
 * Names each tool call that was in flight with no result when the interrupt
 * landed, warning the model that effects are unknown and that it did not finish.
 */
export function sessionInterruptedNotice(
  interrupted: readonly { name: string; args: unknown }[],
): string {
  const single = interrupted.length === 1;
  const summary = interrupted
    .map((c) => {
      let argSummary: string;
      if (typeof c.args === "object" && c.args !== null && !Array.isArray(c.args)) {
        const entries = Object.entries(c.args as Record<string, unknown>);
        argSummary = entries.length === 1 && typeof entries[0]![1] === "string"
          ? JSON.stringify(entries[0]![1])
          : JSON.stringify(c.args);
      } else {
        argSummary = JSON.stringify(c.args);
      }
      return `${c.name}(${argSummary})`;
    })
    .join(", ");
  return (
    `Your previous turn was interrupted while ${single ? "this tool call was" : "these tool calls were"} ` +
    `running; ${single ? "it" : "they"} did not complete and ${single ? "its effects are" : "their effects are"} ` +
    `unknown: ${summary}.`
  );
}

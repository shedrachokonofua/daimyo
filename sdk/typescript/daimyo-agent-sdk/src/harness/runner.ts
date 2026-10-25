/**
 * The harness runner: a Daimyo agent whose operations drive a coding-agent
 * CLI headless (spec §6.3).
 *
 * Each task renders its prompt and spawns a CLI; hot session turns feed
 * the same bidirectional CLI process. Both paths map the CLI's JSON stream
 * to §13.4 events with the existing adapters and return `{text}` — or,
 * for a structured operation, the JSON object produced. The engine
 * validates that result against the operation's output schema, so an
 * invalid answer fails the task with `schema`.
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
 * with reason `budget` (§8.6).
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
import Ajv from "ajv";
import { Agent } from "../agent.ts";
import type { TaskContext } from "../context.ts";
import { journalEnabled, modelBaseUrl, SESSION_ID, workspace } from "../env.ts";
import { TaskFailure } from "../events.ts";
import { mcpServersFromEnv } from "../mcp.ts";
import type { McpServer } from "../env.ts";
import { needsPermissionEndpoint, resolveTools, type HarnessConfig, type HarnessOperation } from "./config.ts";
import { createDriver, newObservation, type HarnessDriver, type Observation, type Turn } from "./drivers.ts";
import { parseStructured, renderPrompt } from "./prompt.ts";
import { startModelProxy, type ModelProxy, type UpstreamFailure } from "./model-proxy.ts";
import type { SessionProtocol } from "./session-protocol.ts";
import { TextDeltaBatcher } from "./text-deltas.ts";
import { SessionProcess, type SessionExit } from "./session-process.ts";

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

const answerCheck = new Ajv({ strict: false });

/** The sidecar's tool-decision port (§9.4): `ports::DECISION`. */
export const PERMISSION_PORT = 15008;

/** The sidecar's tool-decision endpoint on loopback (§9.4). */
export const PERMISSION_BASE_URL = `http://127.0.0.1:${PERMISSION_PORT}`;

/** How long a turn that needs the decision endpoint waits for it before it fails (§9.4). */
export const PERMISSION_WAIT_MS = 60_000;

/**
 * The decision endpoint's base URL once its `/readyz` answers 200, else
 * `undefined`. It is probed until it answers or `waitMs` has passed, and at
 * least once, so a turn that needs no hook passes `waitMs` 0 and pays one
 * probe. The sidecar binds the port before it reports ready, and only for a
 * grants file with a policy block (§9.4): a turn that needs the hook waits
 * for it rather than running its groups pre-approved.
 */
export async function awaitPermissionEndpoint(base: string, waitMs: number): Promise<string | undefined> {
  const deadline = Date.now() + waitMs;
  for (;;) {
    const response = await fetch(`${base}/readyz`, { signal: AbortSignal.timeout(1500) }).catch(() => undefined);
    if (response?.ok === true) return base;
    if (Date.now() >= deadline) return undefined;
    const { promise, resolve } = Promise.withResolvers<void>();
    setTimeout(resolve, 250);
    await promise;
  }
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
  /** Failed model calls in a row after which a task fails; {@link DEFAULT_MAX_MODEL_ERRORS}. */
  maxModelErrors?: number;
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

/** A minimal async queue: the line reader pushes, the adapter pulls. */
class LineQueue implements AsyncIterable<unknown> {
  private readonly items: unknown[] = [];
  private waiter: (() => void) | null = null;
  private closed = false;

  push(item: unknown): void {
    this.items.push(item);
    this.wake();
  }

  close(): void {
    this.closed = true;
    this.wake();
  }

  private wake(): void {
    const waiter = this.waiter;
    this.waiter = null;
    waiter?.();
  }

  async *[Symbol.asyncIterator](): AsyncGenerator<unknown> {
    for (;;) {
      if (this.items.length > 0) {
        yield this.items.shift();
        continue;
      }
      if (this.closed) return;
      const next = Promise.withResolvers<void>();
      this.waiter = next.resolve;
      await next.promise;
    }
  }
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

/** Builds the agent serving `options.config`'s operations (§6.3). */
export function createHarnessAgent(options: HarnessRunnerOptions): Agent {
  const { config } = options;
  const env = options.env ?? process.env;
  const cwd = options.workspace ?? workspace() ?? process.cwd();
  const stateDir = options.stateDir ?? join(cwd, ".daimyo", "harness");
  const baseUrl = options.modelBaseUrl ?? modelBaseUrl();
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
  const proxy = startModelProxy(baseUrl);
  const driver = createDriver({
    config,
    stateDir,
    workspace: cwd,
    modelBaseUrl: proxy.url,
    mcpServers: options.mcpServers ?? mcpServersFromEnv(env["DAIMYO_MCP_SERVERS"]),
    env: { ...env, HOME: home, TMPDIR: tmp },
    binary: options.binary ?? env["DAIMYO_HARNESS_BINARY"],
  });
  driver.prepare();
  const sessions = new SessionMap(join(stateDir, "sessions.json"));
  const hot = new Map<string, { process: SessionProcess; compatibility: string }>();
  const limits: Limits = {
    maxTurns: config.maxTurns,
    maxModelErrors: options.maxModelErrors ?? DEFAULT_MAX_MODEL_ERRORS,
  };
  const permission: PermissionRequest = {
    url: options.permission?.url ?? PERMISSION_BASE_URL,
    waitMs: options.permission?.waitMs ?? PERMISSION_WAIT_MS,
    required: needsPermissionEndpoint(resolveTools(config.tools)),
  };
  const prewarmSession = options.prewarmSession ?? env[SESSION_ID];
  if (prewarmSession !== undefined && driver.sessionProtocol !== undefined) {
    // Any spawn failure resurfaces on the first turn, which spawns its own.
    prewarmSessionProcess(driver, sessions, hot, permission, prewarmSession).catch(() => undefined);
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
    })((ctx, input) => runTurn(driver, proxy, sessions, hot, limits, permission, operation, ctx, input));
  }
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
  sessions: SessionMap,
  hot: Map<string, { process: SessionProcess; compatibility: string }>,
  permission: PermissionRequest,
  session: string,
): Promise<void> {
  const permissionUrl = await awaitPermissionEndpoint(permission.url, permission.required ? permission.waitMs : 0);
  if (hot.has(session)) return; // a turn beat the prewarm to it
  const turn: Turn = { prompt: "", resume: sessions.resume(session, driver), persist: true, permissionUrl };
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
  hot.set(session, {
    process: new SessionProcess(prewarmed),
    // An unstructured turn's key: a structured Claude turn still respawns.
    compatibility: JSON.stringify([null, permissionUrl]),
  });
}

type Limits = { maxTurns?: number; maxModelErrors: number };
/** The decision endpoint a turn is checked against (§9.4). */
type PermissionRequest = { url: string; waitMs: number; required: boolean };

/** Why the runner stopped a CLI before it finished; `budget` failures end with reason `budget` (§8.6). */
type Halt = { kind: "failed"; reason: string; budget?: true } | { kind: "schema"; output: unknown };

/** The limit `observation` breaks, if any; `upstream` is the latest failed model call the proxy saw. */
function haltFor(driver: HarnessDriver, limits: Limits, operation: HarnessOperation, observation: Observation, upstream?: UpstreamFailure): Halt | undefined {
  if (observation.rejected && observation.attempt !== undefined) return { kind: "schema", output: observation.attempt.output };
  if (!driver.nativeMaxTurns && limits.maxTurns !== undefined && observation.turns > limits.maxTurns) {
    return { kind: "failed", reason: `error_max_turns (maxTurns ${limits.maxTurns})` };
  }
  if (observation.modelErrors >= limits.maxModelErrors) {
    let error = observation.modelError ?? "error";
    // Claude Code reports only a status; name what the upstream said.
    if (upstream !== undefined && !error.includes(upstream.message)) error += ` (upstream ${upstream.status}: ${upstream.message})`;
    return { kind: "failed", reason: `${observation.modelErrors} model calls failed in a row: ${error}` };
  }
  return undefined;
}

/** SIGTERM, then SIGKILL after {@link KILL_GRACE_MS}. */
function terminate(child: ChildProcess): void {
  if (child.exitCode !== null || child.signalCode !== null) return;
  child.kill("SIGTERM");
  setTimeout(() => {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
  }, KILL_GRACE_MS).unref();
}

/** Runs one task or session turn through the CLI. */
async function runTurn(
  driver: HarnessDriver,
  proxy: ModelProxy,
  sessions: SessionMap,
  hot: Map<string, { process: SessionProcess; compatibility: string }>,
  limits: Limits,
  permission: PermissionRequest,
  operation: HarnessOperation,
  ctx: TaskContext,
  input: unknown,
): Promise<unknown> {
  const release = ctx.session === undefined ? undefined : await sessions.exclusive(ctx.session.id);
  try {
    return await runCli(driver, proxy, sessions, hot, limits, permission, operation, ctx, input);
  } finally {
    release?.();
  }
}

/** Runs one CLI turn, retaining bidirectional processes for hot sessions. */
async function runCli(
  driver: HarnessDriver,
  proxy: ModelProxy,
  sessions: SessionMap,
  hot: Map<string, { process: SessionProcess; compatibility: string }>,
  limits: Limits,
  permission: PermissionRequest,
  operation: HarnessOperation,
  ctx: TaskContext,
  input: unknown,
): Promise<unknown> {
  // A turn that needs the decision endpoint never starts without it: its groups' policies are enforced there, so a
  // missing endpoint fails the task rather than running them pre-approved (§9.4). Other turns still use the endpoint
  // when it answers, so an org policy binds a group the agent allows.
  const permissionUrl = await awaitPermissionEndpoint(permission.url, permission.required ? permission.waitMs : 0);
  if (permissionUrl === undefined && permission.required) throw new Error("the permission endpoint is unavailable");
  const session = ctx.session;
  // Validate native state only when spawning: a live prewarm may not have
  // written its transcript yet, and must keep serving its first turn.
  const compatibility = JSON.stringify([driver.kind === "claude-code" && operation.structured ? operation.outputSchema : null, permissionUrl]);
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
  const prompt = renderPrompt(operation, input, {
    history: session?.resumed === true && resume === undefined ? session.history : undefined,
    schemaInstructions: driver.schemaInPrompt,
    notice,
  });
  const turn = {
    prompt,
    resume,
    persist: session !== undefined || journalling,
    outputSchema: operation.structured ? operation.outputSchema : undefined,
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
  const oneShotLines = new LineQueue();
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
  const onLine = (rec: Record<string, unknown>): void => {
    if (halt !== undefined) return;
    driver.observe(rec, observation);
    // Stored at once: a turn interrupted before the CLI exits still hands
    // its session to the next turn.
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
  };
  if (session !== undefined && driver.sessionProtocol !== undefined) {
    if (entry === undefined) {
      entry = { process: new SessionProcess(driver.sessionProtocol(turn)), compatibility };
      hot.set(session.id, entry);
    }
    persistent = entry.process;
    const running = persistent.begin(turn, onLine);
    lines = running.lines;
    void running.finished.then(done.resolve);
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

  let text = "";
  const deltas = new TextDeltaBatcher((event) => ctx.emit(event));
  let exit: Awaited<typeof exited>;
  try {
    for await (const output of driver.adapt(lines)) {
      if (output.frame === "event") {
        const ev = output.event;
        const evType = ev["type"];
        if (evType === "tool_call") {
          const id = typeof ev["id"] === "string" ? ev["id"] : "";
          const name = typeof ev["name"] === "string" ? ev["name"] : "tool";
          const args = ev["args"] ?? {};
          openCalls.set(id, { name, args });
        } else if (evType === "tool_result") {
          const id = typeof ev["id"] === "string" ? ev["id"] : "";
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
    ctx.signal.removeEventListener("abort", cancel);
    unwatch();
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
    throw halt.budget === true ? new TaskFailure(message, "budget") : new Error(message);
  }
  if (exit.error !== undefined) throw new Error(persistent === undefined
    ? `${driver.kind}: cannot start ${command}: ${exit.error.message}`
    : observation.error ?? exit.error.message);
  if (observation.error !== undefined) throw new Error(observation.error);
  if (exit.code !== 0 && !endedAfterAnswer) {
    const how = exit.signal !== null ? `signal ${exit.signal}` : `status ${exit.code}`;
    throw new Error(`${driver.kind} exited with ${how}: ${stderr.trim().slice(-1024)}`);
  }
  if (!operation.structured) return { text };
  return observation.structured ?? parseStructured(text);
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

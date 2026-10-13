/**
 * The harness runner: a Daimyo agent whose operations drive a coding-agent
 * CLI headless (spec §6.3).
 *
 * Each task (or session turn) renders its prompt, spawns the CLI through
 * its {@link HarnessDriver}, maps the CLI's JSON stream to §13.4 events with
 * the existing adapters, and returns `{text}` — or, for an operation with a
 * declared output schema, the JSON object the CLI produced. The engine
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
 *
 * The id is stored the moment the CLI reports it, and a session's turns
 * run their CLIs one at a time: a steer turn after an interrupt waits for
 * the canceled turn's CLI to exit, then resumes its session, so the
 * interrupted turn's message and finished steps stay in the context
 * (§11a.3).
 */

import { spawn, type ChildProcess } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";
import Ajv from "ajv";
import { Agent } from "../agent.ts";
import type { TaskContext } from "../context.ts";
import { journalEnabled, modelBaseUrl, workspace } from "../env.ts";
import { TaskFailure } from "../events.ts";
import { mcpServersFromEnv } from "../mcp.ts";
import type { McpServer } from "../env.ts";
import { needsPermissionEndpoint, resolveTools, type HarnessConfig, type HarnessOperation } from "./config.ts";
import { createDriver, newObservation, type HarnessDriver, type Observation } from "./drivers.ts";
import { parseStructured, renderPrompt } from "./prompt.ts";
import { startModelProxy, type ModelProxy, type UpstreamFailure } from "./model-proxy.ts";
import { TextDeltaBatcher } from "./text-deltas.ts";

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
  const limits: Limits = {
    maxTurns: config.maxTurns,
    maxModelErrors: options.maxModelErrors ?? DEFAULT_MAX_MODEL_ERRORS,
  };
  const permission: PermissionRequest = {
    url: options.permission?.url ?? PERMISSION_BASE_URL,
    waitMs: options.permission?.waitMs ?? PERMISSION_WAIT_MS,
    required: needsPermissionEndpoint(resolveTools(config.tools)),
  };

  const agent = new Agent(options.name ?? `daimyo-harness-${config.kind}`, {
    description: `A declarative ${config.kind} agent (${config.model}).`,
  });
  for (const operation of config.operations) {
    // The output schema is left to the engine (§6.3: an invalid answer
    // fails with `schema`), so the SDK validates only the input.
    agent.operation(operation.name, {
      inputSchema: operation.inputSchema,
      description: `Runs ${config.kind} on the operation's prompt.`,
    })((ctx, input) => runTurn(driver, proxy, sessions, limits, permission, operation, ctx, input));
  }
  return agent;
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
    // A structured answer the CLI gave last that fails the output schema is the task's answer: the engine fails it with `schema`, as it does a rejected Claude Code answer (§6.3).
    if (operation.structured && observation.lastMessage !== undefined) {
      const answer = parseStructured(observation.lastMessage);
      if (!answerCheck.compile(operation.outputSchema)(answer)) return { kind: "schema", output: answer };
    }
    return { kind: "failed", reason: `error_max_turns (maxTurns ${limits.maxTurns})` };
  }
  if (observation.modelErrors >= limits.maxModelErrors) {
    let error = observation.modelError ?? "error";
    // Claude Code and Codex report only a status; name what the upstream said.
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
  limits: Limits,
  permission: PermissionRequest,
  operation: HarnessOperation,
  ctx: TaskContext,
  input: unknown,
): Promise<unknown> {
  const release = ctx.session === undefined ? undefined : await sessions.exclusive(ctx.session.id);
  try {
    return await runCli(driver, proxy, sessions, limits, permission, operation, ctx, input);
  } finally {
    release?.();
  }
}

/** Spawns the CLI for one turn and returns once it has exited. */
async function runCli(
  driver: HarnessDriver,
  proxy: ModelProxy,
  sessions: SessionMap,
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
  const journalling = journalEnabled();
  // A durable one-shot task resumes its CLI natively too: its pod journaled
  // the state dir, and the relaunch restored it (§8.7).
  const resumeKey =
    session !== undefined ? session.id : journalling ? `task:${ctx.task.id}` : undefined;
  const resume = resumeKey === undefined ? undefined : sessions.get(resumeKey);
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
  const invocation = driver.invocation({
    prompt,
    resume,
    persist: session !== undefined || journalling,
    outputSchema: operation.structured ? operation.outputSchema : undefined,
    permissionUrl,
  });

  const [command, ...args] = invocation.argv;
  if (command === undefined) throw new Error("the driver produced an empty command line");
  const child = spawn(command, args, { cwd: invocation.cwd, env: invocation.env, stdio: ["pipe", "pipe", "pipe"] });
  const { promise: exited, resolve: settle } = Promise.withResolvers<{
    code: number | null;
    signal: NodeJS.Signals | null;
    error?: Error;
  }>();
  child.once("error", (error) => settle({ code: null, signal: null, error }));
  child.once("close", (code, signal) => settle({ code, signal }));
  child.stdin.on("error", () => {
    // A CLI that exits before reading its prompt reports through its exit status.
  });
  child.stdin.end(invocation.stdin);

  let stderr = "";
  child.stderr.setEncoding("utf-8");
  child.stderr.on("data", (chunk: string) => {
    stderr = (stderr + chunk).slice(-4096);
  });

  const observation = newObservation();
  let halt: Halt | undefined;
  let upstream: UpstreamFailure | undefined;
  const lines = new LineQueue();
  const stop = (reason: Halt): void => {
    if (halt !== undefined) return;
    halt = reason;
    lines.close();
    terminate(child);
  };
  // Set when the runner ends a CLI that had already answered: its exit status
  // is then the runner's doing, not a failure of the turn.
  let endedAfterAnswer = false;
  let answeredTimer: NodeJS.Timeout | undefined;
  const unwatch = proxy.watch((failure) => {
    upstream = failure;
    // A spent budget does not recover: fail now instead of letting the CLI retry.
    if (failure.budget) stop({ kind: "failed", reason: `model budget exceeded: ${failure.message}`, budget: true });
  });
  const openCalls = new Map<string, { name: string; args: unknown }>();
  let codexStartedCommand: string | undefined;
  const reader = createInterface({ input: child.stdout, crlfDelay: Infinity });
  reader.on("line", (raw) => {
    // Past a halt the CLI's output is no longer part of the task.
    if (halt !== undefined) return;
    const trimmed = raw.trim();
    if (!trimmed.startsWith("{")) return;
    let line: unknown;
    try {
      line = JSON.parse(trimmed);
    } catch {
      return;
    }
    const rec = line as Record<string, unknown>;
    driver.observe(rec, observation);
    if (driver.kind === "codex") {
      if (rec["type"] === "item.started") {
        const item = rec["item"];
        if (typeof item === "object" && item !== null) {
          const itemRec = item as Record<string, unknown>;
          if (itemRec["type"] === "command_execution") {
            codexStartedCommand = typeof itemRec["command"] === "string" ? itemRec["command"] : "";
          }
        }
      } else if (rec["type"] === "item.completed") {
        codexStartedCommand = undefined;
      }
    }
    // Stored at once: a turn interrupted before the CLI exits still hands
    // its session to the next turn.
    if (resumeKey !== undefined && observation.sessionId !== undefined) sessions.set(resumeKey, observation.sessionId);
    lines.push(line);
    const reason = haltFor(driver, limits, operation, observation, upstream);
    if (reason !== undefined) stop(reason);
    if (observation.answered === true && answeredTimer === undefined) {
      answeredTimer = setTimeout(() => {
        if (halt !== undefined || child.exitCode !== null || child.signalCode !== null) return;
        endedAfterAnswer = true;
        lines.close();
        terminate(child);
      }, ANSWERED_GRACE_MS);
      answeredTimer.unref();
    }
  });
  reader.once("close", () => lines.close());

  void ctx.waitCancelled().then(() => terminate(child));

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
    unwatch();
    await deltas.finish();
  }

  if (ctx.cancelled) {
    if (session !== undefined) {
      const calls = Array.from(openCalls.values());
      if (driver.kind === "codex" && calls.length === 0) {
        if (codexStartedCommand !== undefined) {
          calls.push({ name: "exec", args: { command: codexStartedCommand } });
        } else if (observation.turns > 0) {
          calls.push({ name: "command", args: "cut off" });
        }
      }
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
  if (exit.error !== undefined) throw new Error(`${driver.kind}: cannot start ${command}: ${exit.error.message}`);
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

/**
 * The `workflow-runner` job (§11.5).
 *
 * Daimyo starts this as the one step of a script workflow. The task input
 * carries the script, the workflow input and the seed; this process installs
 * the SDK globals and runs the script. Every `agent`, `approval`, `waitEvent` and `sleep`
 * call is reported to the engine, which stores it as a workflow step keyed by
 * its place in the script, so a restarted runner replays finished calls and
 * re-attaches to the ones still running.
 */
import { Agent, TaskCanceled, apiUrl } from "../src/index.ts";
import type { TaskContext } from "../src/index.ts";

/**
 * Structured task failure reasons used for classified retries on `agent()`.
 *
 * Note: `lost` requires explicit opt-in in `retryOn` (omitted from defaults
 * because unreadable journals leave interrupted tool calls unknown). Normal
 * task transitions currently emit `lost`, `start`, or `agent_error`; `crash`
 * is retained for tasks that record it explicitly.
 */
export type FailureReason =
  | "start"
  | "crash"
  | "lost"
  | "timeout"
  | "budget"
  | "schema"
  | "agent_error"
  | "canceled"
  | "policy"
  | "limits"
  | "outcome"
  | "availability_hold"
  | "no_place";

/** Optional classified retry policy for a script `agent()` call (§11.5). */
export type AgentRetryOptions = {
  /** Total attempts allowed, including the first (retries count toward the call cap). */
  maxAttempts: number;
  /** Exponential backoff bounds between attempts (defaults to 1s..=30s). */
  backoff?: { initial: string; max: string };
  /** Structured `FailureReason` values eligible for retry (defaults to start/crash; `lost` requires explicit opt-in). */
  retryOn?: FailureReason[];
};

/** One call the engine records (§11.5). */
type ScriptCall =
  | {
      kind: "agent";
      agent: string;
      operation: string;
      input: unknown;
      endpoint?: string;
      timeout?: string;
      model?: string;
      reasoningEffort?: string;
      retry?: AgentRetryOptions;
    }
  | { kind: "approval"; title: string; assignees: string[]; description?: string; form?: unknown; decisions: string[] }
  | { kind: "waitEvent"; type: string; subject: string; filter?: string; timeout?: string }
  | { kind: "sleep"; duration: string };

/** Where a call sits: the phase path plus its index, or the caller's key. */
type CallSite = { phase: string; index: number; key?: string };

/** What the engine answers with. */
type CallOutcome = {
  stepPath: string;
  done: boolean;
  output?: unknown;
  taskId?: string;
  approvalId?: string;
  dueAt?: string;
  completedAt?: string;
};

/** The runner task's input. */
type RunnerInput = {
  workflowRunId: string;
  language: "typescript" | "python";
  source: string;
  phases?: string[];
  concurrency: number;
  input: unknown;
  seed: string;
  startedAt: string;
};

/** The globals a script is allowed to touch (§11.5). */
type ScriptGlobals = {
  input: unknown;
  agent: (
    ref: string,
    input: unknown,
    opts?: {
      endpoint?: string;
      timeout?: string;
      key?: string;
      model?: string;
      reasoningEffort?: string;
      retry?: AgentRetryOptions;
    },
  ) => Promise<unknown>;
  parallel: (
    thunks: Array<() => Promise<unknown>>,
    opts?: { concurrency?: number },
  ) => Promise<unknown[]>;
  approval: (req: {
    title: string;
    assignees: string[];
    description?: string;
    form?: unknown;
    decisions: string[];
  }) => Promise<unknown>;
  waitEvent: (opts: { type: string; subject: string; filter?: string; timeout?: string; key?: string }) => Promise<unknown>;
  sleep: (duration: string) => Promise<void>;
  phase: <T>(name: string, fn: () => Promise<T>) => Promise<T>;
  log: (event: unknown) => void;
  fail: (reason: string) => never;
};

const agent = new Agent("workflow-runner", {
  description: "Runs script workflows (§11.5).",
  job: true,
});

agent.operation("job", {
  description: "Execute one script workflow.",
  inputSchema: { type: "object" },
  outputSchema: { type: "object" },
})(async (ctx: TaskContext, raw: unknown) => {
  const input = raw as RunnerInput;
  const task = ctx.task as { org?: string; project?: string };
  const scope = { org: task.org ?? "", project: task.project ?? "" };
  return scriptOutput(await runScript(scope, input));
});

/** The host's wall clock: waits pace on it, the script never sees it (D-Q3). */
const wallNow = Date.now;

/**
 * Runs one attempt of a script with the script clock and `Math.random` seeded
 * from the run, restoring the host's afterwards (§11.5). A replay of the same
 * calls reads the same values. A Python script seeds its own runtime.
 */
export async function runScript(
  scope: { org: string; project: string },
  input: RunnerInput,
): Promise<unknown> {
  if (input.language === "python") return await runPythonScript(scope, input);
  const clock = new ScriptClock(input.startedAt);
  const hostDate = Date;
  const hostNow = Date.now;
  const hostRandom = Math.random;
  Date.now = () => clock.current;
  // A no-argument `new Date()` reads the script clock; every other form, `Date.prototype`
  // and the statics are the host's, forwarded by the proxy (§11.5).
  globalThis.Date = new Proxy(hostDate, {
    construct(target, args, newTarget) {
      return Reflect.construct(target, args.length === 0 ? [clock.current] : args, newTarget);
    },
  });
  Math.random = seededRandom(input.seed);
  try {
    const globals = globalsFor(scope, input, clock);
    const names = Object.keys(globals);
    const compiled = new Function(
      ...names,
      `"use strict"; return (async () => {\n${input.source}\n})();`,
    ) as (...args: unknown[]) => Promise<unknown>;
    return await compiled(...names.map((name) => globals[name as keyof ScriptGlobals]));
  } finally {
    globalThis.Date = hostDate;
    Date.now = hostNow;
    Math.random = hostRandom;
  }
}

/**
 * The script-visible clock (§11.5). It starts at the run's start time and moves
 * only to the completion times the engine recorded for finished calls, never
 * with the host's wall clock, so a replay reads the same values.
 */
export class ScriptClock {
  /** The script's current time, in epoch milliseconds. */
  current: number;

  constructor(startedAt: string) {
    this.current = Date.parse(startedAt);
  }

  /** Moves to a finished call's completion time; the clock never runs backwards. */
  observe(completedAt: string | undefined): void {
    if (completedAt === undefined) return;
    this.current = Math.max(this.current, Date.parse(completedAt));
  }
}

/** A `Math.random` that repeats the same sequence for the same seed (§11.5). */
function seededRandom(seed: string): () => number {
  let state = hash(seed);
  return () => {
    state = (state * 1664525 + 1013904223) >>> 0;
    return state / 0x100000000;
  };
}

/** Executes the Python workflow runtime. */
export async function runPythonScript(
  scope: { org: string; project: string },
  input: RunnerInput,
): Promise<unknown> {
  const child = Bun.spawn(["python3", `${import.meta.dir}/workflow_script.py`], {
    stdin: "pipe", stdout: "pipe", stderr: "pipe",
  });
  child.stdin.write(JSON.stringify({ ...input, ...scope, apiUrl: apiUrl(), retry: retryPolicy }));
  child.stdin.end();
  let stderr = "";
  const forwardStderr = async () => {
    const decoder = new TextDecoder();
    for await (const chunk of child.stderr) {
      process.stderr.write(chunk);
      stderr = (stderr + decoder.decode(chunk, { stream: true })).slice(-8192);
    }
    stderr += decoder.decode();
  };
  const [stdout, exitCode] = await Promise.all([
    new Response(child.stdout).text(), child.exited, forwardStderr(),
  ]);
  let envelope: unknown;
  try {
    envelope = JSON.parse(stdout);
  } catch {
    envelope = null;
  }
  if (envelope && typeof envelope === "object" && "status" in envelope) {
    if (envelope.status === "succeeded" && "output" in envelope) return envelope.output;
    if (envelope.status === "canceled" && "error" in envelope && typeof envelope.error === "string") {
      throw new TaskCanceled(envelope.error);
    }
    if (envelope.status === "failed" && "error" in envelope && typeof envelope.error === "string") {
      throw new Error(envelope.error);
    }
  }
  throw new Error(`python workflow runner returned no valid envelope (exit code ${exitCode}): ${stderr.trim().split("\n").slice(-10).join("\n")}`);
}

/**
 * The run's output: what the script returns, which must be a JSON object (§11.5).
 *
 * Anything else fails the run with this reason, rather than the operation's
 * output-schema check that would otherwise report only "result does not match".
 */
export function scriptOutput(value: unknown): Record<string, unknown> {
  if (typeof value === "object" && value !== null && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  const kind = value === null ? "null" : Array.isArray(value) ? "an array" : typeof value;
  throw new Error(`the script must return a JSON object, not ${kind}`);
}

/**
 * Parses a workflow `agent(ref, ...)` target into the engine's `(agent, operation)`
 * pair: `<agent>/<operation>` for the workflow's own project, or
 * `<project>/<agent>/<operation>` for a cross-project call (§11.5).
 */
export function parseAgentRef(ref: string): { agent: string; operation: string } {
  const parts = ref.split("/");
  if (parts.length === 2 && parts[0] && parts[1]) {
    return { agent: parts[0], operation: parts[1] };
  }
  if (parts.length === 3 && parts[0] && parts[1] && parts[2]) {
    return { agent: `${parts[0]}/${parts[1]}`, operation: parts[2] };
  }
  throw new Error(
    `agent ref ${JSON.stringify(ref)} is not <agent>/<operation> or <project>/<agent>/<operation>`,
  );
}

/**
 * The SDK globals bound to one workflow run (§11.5).
 *
 * Call indexes count per phase in source order, so a replay reports the same
 * site and the engine returns the stored result.
 */
function globalsFor(
  scope: { org: string; project: string },
  input: RunnerInput,
  clock: ScriptClock,
): ScriptGlobals {
  const callCounts: Record<string, number> = {};
  const phaseStack: string[] = [];
  const report = (key: string | undefined, body: ScriptCall): Promise<unknown> => {
    const current = phaseStack.length === 0 ? "." : phaseStack.join(".");
    const index = callCounts[current] ?? 0;
    callCounts[current] = index + 1;
    return durableCall(scope, input.workflowRunId, { phase: current, index, key }, body, clock);
  };
  return {
    input: input.input,
    agent: (ref, args, opts) => {
      const { agent: agentName, operation } = parseAgentRef(ref);
      return report(opts?.key, {
        kind: "agent",
        agent: agentName,
        operation,
        input: args,
        endpoint: opts?.endpoint,
        timeout: opts?.timeout,
        model: opts?.model,
        reasoningEffort: opts?.reasoningEffort,
        retry: opts?.retry,
      });
    },
    parallel: async (thunks, opts) => {
      const limit = Math.min(opts?.concurrency ?? input.concurrency, input.concurrency);
      const results: unknown[] = new Array(thunks.length);
      let cursor = 0;
      const worker = async () => {
        for (;;) {
          const index = cursor++;
          if (index >= thunks.length) return;
          const thunk = thunks[index];
          if (thunk === undefined) return;
          results[index] = await thunk();
        }
      };
      await Promise.all(Array.from({ length: Math.min(limit, thunks.length) }, worker));
      return results;
    },
    approval: (req) =>
      report(undefined, {
        kind: "approval",
        title: req.title,
        description: req.description,
        assignees: req.assignees,
        form: req.form ?? {},
        decisions: req.decisions,
      }),
    waitEvent: (opts) => report(opts.key, {
      kind: "waitEvent", type: opts.type, subject: opts.subject,
      filter: opts.filter, timeout: opts.timeout,
    }),
    sleep: async (duration) => {
      await report(undefined, { kind: "sleep", duration });
    },
    phase: async (name, fn) => {
      if (input.phases && !input.phases.includes(name)) {
        throw new Error(`phase-not-allowed: phase ${JSON.stringify(name)} is not declared`);
      }
      phaseStack.push(name);
      try {
        return await fn();
      } finally {
        phaseStack.pop();
      }
    },
    log: (event) => {
      process.stderr.write(`${JSON.stringify(event)}\n`);
    },
    fail: (reason) => {
      throw new Error(reason);
    },
  };
}

/**
 * Reports one call and waits until the engine says it is done (§11.5). A
 * finished call moves the script clock, when one is given, to the completion
 * time the engine recorded.
 */
export async function durableCall(
  scope: { org: string; project: string },
  workflowRunId: string,
  site: CallSite,
  body: ScriptCall,
  clock?: ScriptClock,
): Promise<unknown> {
  let outcome = await postCall(scope, "script-calls", { workflowRunId, site, call: body });
  while (!outcome.done) {
    // Waits pace on the host clock. The script clock is replayed, not paced,
    // so reading it here would stretch every wait by the runner's start lag (D-Q3).
    const target = outcome.dueAt ? Date.parse(outcome.dueAt) : wallNow() + 1000;
    const wait = Math.max(0, Math.min(target - wallNow(), 15_000));
    const { promise, resolve } = Promise.withResolvers<void>();
    setTimeout(resolve, wait);
    await promise;
    // The step path carries `/` and a leading `.` (`./0`, `review/0`): sent
    // raw, the URL parser folds `/./` away and the extra segment misses the
    // route, so the path travels as one encoded segment the server decodes.
    outcome = await postCall(
      scope,
      `script-calls/${encodeURIComponent(outcome.stepPath)}`,
      { workflowRunId },
    );
  }
  clock?.observe(outcome.completedAt);
  return outcome.output;
}

/**
 * How the runner retries a script-call report or poll that fails transiently:
 * a connect error, a 5xx or a 429. A retried call is safe, since the engine
 * answers a repeated call from its record. Waits are capped and stop once the
 * budget is spent (K-D2-2).
 */
export const retryPolicy = { baseMs: 500, capMs: 15_000, budgetMs: 5 * 60_000 };

/** `POST /v1/orgs/{org}/projects/{project}/workflow-runs/{suffix}` through the sidecar. */
async function postCall(
  scope: { org: string; project: string },
  suffix: string,
  body: unknown,
): Promise<CallOutcome> {
  const base = apiUrl();
  if (!base) throw new Error("DAIMYO_API_URL is not set");
  const url = `${base}/v1/orgs/${scope.org}/projects/${scope.project}/workflow-runs/${suffix}`;
  const began = wallNow();
  for (let attempt = 0; ; attempt += 1) {
    const spent = wallNow() - began >= retryPolicy.budgetMs;
    let response: Response | undefined;
    let failure: unknown;
    try {
      response = await fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
    } catch (error) {
      failure = error;
    }
    if (response?.ok) return (await response.json()) as CallOutcome;
    const transient = response === undefined || response.status >= 500 || response.status === 429;
    if (transient && !spent) {
      const { promise, resolve } = Promise.withResolvers<void>();
      setTimeout(resolve, Math.min(retryPolicy.capMs, retryPolicy.baseMs * 2 ** attempt));
      await promise;
      continue;
    }
    if (response === undefined) throw failure;
    const problem = (await response.json().catch(() => ({}))) as ProblemBody;
    const err = rejection(response.status, problem);
    // Only a terminal workflow-run 409 conflict means the run was canceled
    // under this runner; other 409s (such as revision-not-ready) fail normally.
    const terminalRun =
      response.status === 409 &&
      err.kind === "conflict" &&
      (err.code === "run-terminal" ||
        (err.code === undefined && problem.detail?.endsWith("is terminal") === true));
    if (terminalRun) {
      throw new TaskCanceled(err.message);
    }
    throw err;
  }
}

/** The problem a rejected call answers with (RFC 9457, §16). */
type ProblemBody = {
  type?: string;
  detail?: string;
  code?: string;
  errors?: unknown[];
  failureReason?: string;
  taskState?: string;
};

/** Structured error raised when the engine rejects or fails a script call. */
export class ScriptCallError extends Error {
  readonly status: number;
  readonly kind: string;
  readonly code?: string;
  readonly failureReason?: string;
  readonly taskState?: string;

  constructor(
    status: number,
    kind: string,
    message: string,
    code?: string,
    failureReason?: string,
    taskState?: string,
  ) {
    super(message);
    this.name = "ScriptCallError";
    this.status = status;
    this.kind = kind;
    this.code = code;
    this.failureReason = failureReason;
    this.taskState = taskState;
  }
}

/**
 * The run failure of a rejected call: its class, its reason and its detail, as
 * `invalid-input: script-key-reused: <detail>` (§11.5).
 */
function rejection(status: number, problem: ProblemBody): ScriptCallError {
  const kind = problem.type?.split("/").pop() ?? `http-${status}`;
  const firstError = problem.errors?.[0];
  const reason =
    typeof firstError === "string"
      ? firstError.split(":")[0]
      : firstError &&
          typeof firstError === "object" &&
          "message" in firstError &&
          typeof firstError.message === "string"
        ? firstError.message
        : undefined;
  const message = [kind, reason, problem.detail].filter(Boolean).join(": ");
  return new ScriptCallError(
    status,
    kind,
    message,
    problem.code,
    problem.failureReason,
    problem.taskState,
  );
}

/** FNV-1a, the seed for the replay's `Math.random` (§11.5). */
function hash(text: string): number {
  let value = 2166136261;
  for (const char of text) value = Math.imul(value ^ char.charCodeAt(0), 16777619);
  return value >>> 0;
}

if (import.meta.main) {
  await agent.serve();
}

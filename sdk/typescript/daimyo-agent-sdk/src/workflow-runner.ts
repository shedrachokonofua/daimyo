/**
 * The `workflow-runner` job (§11.5).
 *
 * Daimyo starts this as the one step of a script workflow. The task input
 * carries the script, the workflow input and the seed; this process installs
 * the SDK globals and runs the script. Every `agent`, `approval` and `sleep`
 * call is reported to the engine, which stores it as a workflow step keyed by
 * its place in the script, so a restarted runner replays finished calls and
 * re-attaches to the ones still running.
 */
import { Agent, apiUrl } from "../src/index.ts";
import type { TaskContext } from "../src/index.ts";

/** One call the engine records (§11.5). */
type ScriptCall =
  | { kind: "agent"; agent: string; operation: string; input: unknown; endpoint?: string; timeout?: string }
  | { kind: "approval"; title: string; assignees: string[]; description?: string; form?: unknown; decisions: string[] }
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
    opts?: { endpoint?: string; timeout?: string; key?: string },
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
  let randomState = hash(input.seed);
  Math.random = () => {
    randomState = (randomState * 1664525 + 1013904223) >>> 0;
    return randomState / 0x100000000;
  };
  const startedAt = Date.parse(input.startedAt);
  const clock = Date.now;
  const origin = clock();
  Date.now = () => startedAt + (clock() - origin);
  const globals = globalsFor(scope, input);
  if (input.language === "python") {
    return scriptOutput(await runPythonScript(scope, input));
  }
  const names = Object.keys(globals);
  const compiled = new Function(
    ...names,
    `"use strict"; return (async () => {\n${input.source}\n})();`,
  ) as (...args: unknown[]) => Promise<unknown>;
  const result = await compiled(...names.map((name) => globals[name as keyof ScriptGlobals]));
  return scriptOutput(result);
});

/** Executes the Python workflow runtime. */
export async function runPythonScript(
  scope: { org: string; project: string },
  input: RunnerInput,
): Promise<unknown> {
  const child = Bun.spawn(["python3", `${import.meta.dir}/workflow_script.py`], {
    stdin: "pipe", stdout: "pipe", stderr: "pipe",
  });
  child.stdin.write(JSON.stringify({ ...input, ...scope, apiUrl: apiUrl() }));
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
 * The SDK globals bound to one workflow run (§11.5).
 *
 * Call indexes count per phase in source order, so a replay reports the same
 * site and the engine returns the stored result.
 */
function globalsFor(scope: { org: string; project: string }, input: RunnerInput): ScriptGlobals {
  const callCounts: Record<string, number> = {};
  const phaseStack: string[] = [];
  const report = (key: string | undefined, body: ScriptCall): Promise<unknown> => {
    const current = phaseStack.length === 0 ? "." : phaseStack.join(".");
    const index = callCounts[current] ?? 0;
    callCounts[current] = index + 1;
    return durableCall(scope, input.workflowRunId, { phase: current, index, key }, body);
  };
  return {
    input: input.input,
    agent: (ref, args, opts) => {
      const parts = ref.split("/");
      const agentName = parts.length === 3 ? parts[1] : parts[0];
      const operation = parts[parts.length - 1];
      if (agentName === undefined || operation === undefined) {
        throw new Error(`agent ref ${JSON.stringify(ref)} is not <agent>/<operation>`);
      }
      return report(opts?.key, {
        kind: "agent",
        agent: agentName,
        operation,
        input: args,
        endpoint: opts?.endpoint,
        timeout: opts?.timeout,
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

/** Reports one call and waits until the engine says it is done (§11.5). */
export async function durableCall(
  scope: { org: string; project: string },
  workflowRunId: string,
  site: CallSite,
  body: ScriptCall,
): Promise<unknown> {
  let outcome = await postCall(scope, "script-calls", { workflowRunId, site, call: body });
  while (!outcome.done) {
    const target = outcome.dueAt ? Date.parse(outcome.dueAt) : Date.now() + 1000;
    const wait = Math.max(0, Math.min(target - Date.now(), 15_000));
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
  return outcome.output;
}

/** `POST /v1/orgs/{org}/projects/{project}/workflow-runs/{suffix}` through the sidecar. */
async function postCall(
  scope: { org: string; project: string },
  suffix: string,
  body: unknown,
): Promise<CallOutcome> {
  const base = apiUrl();
  if (!base) throw new Error("DAIMYO_API_URL is not set");
  const response = await fetch(
    `${base}/v1/orgs/${scope.org}/projects/${scope.project}/workflow-runs/${suffix}`,
    {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    },
  );
  if (!response.ok) {
    const problem = (await response.json().catch(() => ({}))) as ProblemBody;
    throw rejection(response.status, problem);
  }
  return (await response.json()) as CallOutcome;
}

/** The problem a rejected call answers with (RFC 9457, §16). */
type ProblemBody = { type?: string; detail?: string; errors?: string[] };

/**
 * The run failure of a rejected call: its class, its reason and its detail, as
 * `invalid-input: script-key-reused: <detail>` (§11.5).
 */
function rejection(status: number, problem: ProblemBody): Error {
  const kind = problem.type?.split("/").pop() ?? `http-${status}`;
  const reason = problem.errors?.[0]?.split(":")[0];
  return new Error([kind, reason, problem.detail].filter(Boolean).join(": "));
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

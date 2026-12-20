/** The agent application: spec §13.1 served over plain HTTP, no framework. */

import Ajv from "ajv";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import * as a2a from "./a2a.ts";
import type { Json } from "./a2a.ts";
import { parseTaskScope, TaskContext, type TaskScope } from "./context.ts";
import type { SessionCheckpoint, SessionHistoryEntry } from "./context.ts";
import { CONFIG, journalEnabled, journalUrl } from "./env.ts";
import { Blocked, TaskCanceled, TaskFailure } from "./events.ts";
import { parseJobControlParams } from "./background-jobs.ts";

/** An operation handler receives `(ctx, input)` and returns the result. */
export type Handler = (ctx: TaskContext, input: unknown) => Promise<unknown>;

/**
 * A resume hook: `onResume(checkpoint, history)` runs before the handler
 * when `session.resumed` is true (spec §11a.4).
 */
export type ResumeHook = (
  checkpoint: SessionCheckpoint | undefined,
  history: SessionHistoryEntry[],
) => Promise<void> | void;

/** Cleanup invoked once serving stops, after in-flight task terminals. */
export type ShutdownHook = () => Promise<void> | void;

export type OperationOptions = {
  inputSchema?: Record<string, unknown>;
  outputSchema?: Record<string, unknown>;
  description?: string;
  /** Overrides the agent's job mode for this operation only. */
  job?: boolean;
};

export type Operation = {
  name: string;
  handler: Handler;
  inputSchema: Record<string, unknown>;
  outputSchema: Record<string, unknown>;
  description: string;
  job: boolean;
};

export type AgentOptions = {
  description?: string;
  version?: string;
  url?: string;
  config?: unknown;
  /** Job mode (spec §13.6): same contract, no model endpoint exposed. */
  job?: boolean;
  cancelGrace?: number;
  /** Milliseconds between SSE keepalive comments on a quiet event stream.
   *  A model turn or tool call can be silent for minutes; without bytes on
   *  the wire, idle timeouts on the path cut the stream. */
  keepaliveMs?: number;
  /** Resume hook invoked before the handler when `session.resumed` is true. */
  onResume?: ResumeHook;
};

/** Seconds a canceled handler has to return after `ctx.signal` aborts
 *  before the SDK sends the canceled terminal without it: well inside the
 *  contract's 60 s (spec §13.5), so the terminal never races the caller's
 *  bound. */
export const CANCEL_GRACE_SECONDS = 10;
/** Default interval between SSE keepalive comments. */
export const KEEPALIVE_MS = 15_000;

type Outcome =
  | { kind: "result"; result: unknown }
  | { kind: "blocked"; blocked: Blocked }
  | { kind: "failed"; message: string; reason?: TaskFailure["reason"] }
  | { kind: "canceled" };

type FrameSink = (frame: string | null) => void;

type Task = {
  id: string;
  contextId: string;
  requestId: unknown;
  userMessage: Json;
  state: string;
  status: Json;
  history: Json[];
  artifacts: Json[];
  frames: string[];
  subscribers: Set<FrameSink>;
  /** Aborted by `tasks/cancel`; the handler sees it as `ctx.signal`. */
  cancel: AbortController;
  done: boolean;
  closed: boolean;
  events: Array<Record<string, unknown>>;
  /** The session turn this task is, for the journal (spec §8.7). */
  turn: number | undefined;
};

type ParsedMessage = {
  incoming: Record<string, unknown>;
  task: TaskScope;
  operation: string;
  input: unknown;
};

class ParamError extends Error {}

/**
 * A Daimyo agent: operations plus the A2A 0.3.0 JSON-RPC server.
 *
 * Register operations with {@link Agent.operation} before serving.
 * `fetch` is the fetch-style handler (Bun-native, works anywhere);
 * `serve` listens on port 8080.
 */
export class Agent {
  readonly name: string;
  readonly description: string;
  readonly version: string;
  readonly url: string;
  private readonly config: unknown;
  private readonly job: boolean;
  private readonly cancelGrace: number;
  private readonly keepaliveMs: number;
  private onResumeHook: ResumeHook | undefined;
  private readonly shutdownHooks: ShutdownHook[] = [];
  private jobControl: ((params: Record<string, unknown>) => Promise<unknown>) | undefined;
  private readonly executions = new Map<Task, { promise: Promise<void>; deadline: number }>();
  private stopping = false;
  private shutdownPromise: Promise<void> | undefined;
  private readonly operations = new Map<string, Operation>();
  private readonly tasks = new Map<string, Task>();
  /** In-flight journal posts; `journalDrained` resolves when they land (§8.7). */
  private readonly journalPosts = new Set<Promise<unknown>>();
  private readonly ajv = new Ajv({ strict: false });

  constructor(name: string, opts: AgentOptions = {}) {
    this.name = name;
    this.description = opts.description ?? "";
    this.version = opts.version ?? "0.1.0";
    this.url = opts.url ?? "http://127.0.0.1:8080/";
    this.config = opts.config;
    this.job = opts.job ?? false;
    this.cancelGrace = opts.cancelGrace ?? CANCEL_GRACE_SECONDS;
    this.keepaliveMs = opts.keepaliveMs ?? KEEPALIVE_MS;
    this.onResumeHook = opts.onResume;
  }

  /**
   * Register the resume hook: `onResume(checkpoint, history)` runs before
   * the operation handler when the message carries a session with
   * `resumed` true (spec §11a.4). Without a hook, `history` stays
   * available to the handler on `ctx.session`.
   */
  onResume(handler: ResumeHook): ResumeHook {
    this.onResumeHook = handler;
    return handler;
  }

  /** Register cleanup for resources kept alive between operation calls. */
  onShutdown(handler: ShutdownHook): ShutdownHook {
    this.shutdownHooks.push(handler);
    return handler;
  }
  /**
   * Register `daimyo/jobs`. The handler answers list, output, and stop.
   * It must not start a model turn.
   */
  onJobs(handler: (params: Record<string, unknown>) => Promise<unknown>): void {
    this.jobControl = handler;
  }

  /** Stop accepting turns, drain task terminals, then run registered cleanup once. */
  shutdown(): Promise<void> {
    if (this.shutdownPromise) return this.shutdownPromise;
    this.stopping = true;
    this.shutdownPromise = (async () => {
      const timers = new Set<NodeJS.Timeout>();
      const atDeadline = (deadline: number, callback: () => void) => {
        let timer: NodeJS.Timeout;
        const arm = () => {
          // Node timers overflow beyond ~25 days; recheck the absolute deadline.
          timer = setTimeout(() => {
            timers.delete(timer);
            if (Date.now() < deadline) arm();
            else callback();
          }, Math.max(0, Math.min(2_147_483_647, deadline - Date.now())));
          timers.add(timer);
        };
        arm();
        return () => {
          clearTimeout(timer);
          timers.delete(timer);
        };
      };
      const now = Date.now();
      let drainDeadline = now + this.cancelGrace * 1000;
      try {
        // Do not interrupt a live turn before its existing task deadline.
        const drains = [...this.executions].map(async ([task, execution]) => {
          const remaining = execution.deadline - now;
          const delay = Number.isFinite(remaining) ? Math.max(0, remaining) : 0;
          drainDeadline = Math.max(drainDeadline, now + delay + this.cancelGrace * 1000);
          const cancelAbort = atDeadline(now + delay, () => task.cancel.abort());
          const bound = Promise.withResolvers<void>();
          const cancelTerminal = atDeadline(now + delay + this.cancelGrace * 1000, bound.resolve);
          try {
            await Promise.race([execution.promise, bound.promise]);
            // Journal I/O or an uncooperative handler must not hold shutdown forever.
            if (!task.closed) await this.close(task, { kind: "canceled" });
          } finally {
            cancelAbort();
            cancelTerminal();
          }
        });
        await Promise.allSettled(drains);
        const journalBound = Promise.withResolvers<void>();
        atDeadline(drainDeadline, journalBound.resolve);
        await Promise.race([this.journalDrained(), journalBound.promise]);
        for (const hook of this.shutdownHooks) {
          try {
            await hook();
          } catch (err) {
            console.error("Agent shutdown hook failed", err);
          }
        }
      } finally {
        for (const timer of timers) clearTimeout(timer);
      }
    })();
    return this.shutdownPromise;
  }

  private installShutdownSignals(stop: () => Promise<void>): void {
    let signaled = false;
    const finish = (signal: "SIGTERM" | "SIGINT") => {
      if (signaled) return;
      signaled = true;
      void this.shutdown().finally(async () => {
        try {
          await stop();
        } finally {
          process.off("SIGTERM", terminate);
          process.off("SIGINT", interrupt);
          // Removing our handlers restores the runtime's normal signal exit.
          process.kill(process.pid, signal);
        }
      });
    };
    const terminate = () => finish("SIGTERM");
    const interrupt = () => finish("SIGINT");
    process.on("SIGTERM", terminate);
    process.on("SIGINT", interrupt);
  }

  /**
   * Register `name` and return the decorator for its async handler.
   *
   * The handler receives `(ctx, input)` and returns the result. Raising
   * {@link Blocked} reports that the operation cannot finish.
   */
  operation(name: string, opts: OperationOptions = {}): (handler: Handler) => Handler {
    return (handler: Handler): Handler => {
      if (this.operations.has(name)) throw new Error(`operation ${JSON.stringify(name)} is already registered`);
      this.operations.set(name, {
        name,
        handler,
        inputSchema: opts.inputSchema ?? {},
        outputSchema: opts.outputSchema ?? {},
        description: opts.description ?? `Operation ${name}.`,
        job: opts.job ?? this.job,
      });
      return handler;
    };
  }

  /** The registered operations, keyed by name. */
  getOperations(): Map<string, Operation> {
    return new Map(this.operations);
  }

  /** The A2A agent card; one skill per operation (spec §13.1). */
  card(): Json {
    return {
      protocolVersion: "0.3.0",
      name: this.name,
      description: this.description,
      url: this.url,
      preferredTransport: "JSONRPC",
      version: this.version,
      capabilities: { streaming: true, pushNotifications: false },
      defaultInputModes: ["application/json"],
      defaultOutputModes: ["application/json"],
      skills: [...this.operations.values()].map((op) => ({
        id: op.name,
        name: op.name,
        description: op.description,
        tags: [op.job ? "job" : "agent"],
        examples: [],
      })),
    };
  }

  private busy(): boolean {
    return [...this.tasks.values()].some((task) => !task.done);
  }

  /** Fetch-style handler: `Bun.serve({ fetch: agent.fetch })` or direct calls. */
  fetch = (req: Request): Promise<Response> => this.handleRequest(req);

  /** Serve the agent until interrupted. Bun-first; falls back to node:http. */
  async serve(host = "0.0.0.0", port = 8080): Promise<void> {
    if (typeof Bun !== "undefined") {
      // idleTimeout 0: Bun's default 10s idle timeout closes an event stream
      // while the agent waits on a slow model call (the engine then marks
      // the task lost). Keepalive comments cover any other hop.
      const server = Bun.serve({ hostname: host, port, idleTimeout: 0, fetch: (req: Request) => this.handleRequest(req) });
      this.installShutdownSignals(async () => { await server.stop(); });
      return;
    }
    const server = createServer(async (req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (chunk: Buffer) => {
        chunks.push(chunk);
      });
      await once(req, "end");
      const body = Buffer.concat(chunks);
      const headers: Record<string, string> = {};
      for (const [key, value] of Object.entries(req.headers)) {
        if (typeof value === "string") headers[key] = value;
      }
      const request = new Request(`http://localhost${req.url ?? "/"}`, {
        method: req.method ?? "GET",
        headers,
        body: body.length > 0 ? body : undefined,
      });
      const response = await this.handleRequest(request);
      res.writeHead(response.status, Object.fromEntries(response.headers.entries()));
      if (response.body) {
        for await (const chunk of response.body) res.write(chunk);
      }
      res.end();
    });
    // No per-request deadline: event streams last as long as the task.
    server.requestTimeout = 0;
    const { promise, resolve } = Promise.withResolvers<void>();
    server.listen(port, host, resolve);
    await promise;
    this.installShutdownSignals(() => new Promise<void>((resolve, reject) => {
      server.close((err) => err ? reject(err) : resolve());
    }));
  }

  private async handleRequest(req: Request): Promise<Response> {
    const url = new URL(req.url);
    if (req.method === "GET" && url.pathname === "/readyz") return new Response(null, { status: this.stopping ? 503 : 200 });
    if (req.method === "GET" && url.pathname === "/status") {
      return Response.json({ state: this.busy() ? "busy" : "idle" });
    }
    if (req.method === "GET" && url.pathname === "/.well-known/agent-card.json") {
      return Response.json(this.card());
    }
    if (req.method === "POST" && url.pathname === "/") return this.rpc(req);
    return new Response("Not Found", { status: 404 });
  }

  private async rpc(req: Request): Promise<Response> {
    let body: unknown;
    try {
      body = await req.json();
    } catch {
      return Response.json(a2a.failure(null, a2a.CODE_PARSE_ERROR, "Invalid JSON payload"));
    }
    if (typeof body !== "object" || body === null || Array.isArray(body)) {
      return Response.json(a2a.failure(null, a2a.CODE_INVALID_REQUEST, "Invalid JSON-RPC Request"));
    }
    const envelope = body as Record<string, unknown>;
    if (envelope["jsonrpc"] !== a2a.JSONRPC || typeof envelope["method"] !== "string") {
      const id = "id" in envelope ? (envelope["id"] as unknown) : null;
      return Response.json(a2a.failure(id ?? null, a2a.CODE_INVALID_REQUEST, "Invalid JSON-RPC Request"));
    }
    const requestId = envelope["id"] ?? null;
    const params = envelope["params"] ?? {};
    if (typeof params !== "object" || params === null || Array.isArray(params)) {
      return Response.json(a2a.failure(requestId, a2a.CODE_INVALID_PARAMS, "Invalid method parameters"));
    }
    const method = envelope["method"];
    const p = params as Record<string, unknown>;
    if (method === a2a.METHOD_MESSAGE_STREAM) return this.messageStream(requestId, p);
    if (method === a2a.METHOD_TASKS_GET) return this.tasksGet(requestId, p);
    if (method === a2a.METHOD_TASKS_CANCEL) return this.tasksCancel(requestId, p);
    if (method === a2a.METHOD_TASKS_RESUBSCRIBE) return this.tasksResubscribe(requestId, p);
    if (method === a2a.METHOD_JOBS) return this.jobs(requestId, p);
    return Response.json(a2a.failure(requestId, a2a.CODE_METHOD_NOT_FOUND, "Method not found"));
  }
  /** Job control returns one JSON-RPC result. It never opens `message/stream`. */
  private async jobs(requestId: unknown, params: Record<string, unknown>): Promise<Response> {
    if (this.jobControl === undefined) {
      return Response.json(a2a.failure(requestId, a2a.CODE_METHOD_NOT_FOUND, "Method not found"));
    }
    try {
      parseJobControlParams(params);
      const result = await this.jobControl(params);
      return Response.json(a2a.success(requestId, result));
    } catch (err) {
      const messageText = err instanceof Error ? err.message : "Invalid method parameters";
      const code = messageText.startsWith("background job ") ? a2a.CODE_TASK_NOT_FOUND : a2a.CODE_INVALID_PARAMS;
      return Response.json(a2a.failure(requestId, code, messageText));
    }
  }

  private messageStream(requestId: unknown, params: Record<string, unknown>): Response {
    if (this.stopping) {
      return Response.json(a2a.failure(requestId, -32603, "Agent is shutting down"), { status: 503 });
    }
    let parsed: ParsedMessage;
    try {
      parsed = this.parseMessage(params);
    } catch (err) {
      const messageText = err instanceof ParamError ? err.message : "Invalid method parameters";
      return Response.json(a2a.failure(requestId, a2a.CODE_INVALID_PARAMS, messageText));
    }
    const operation = this.operations.get(parsed.operation);
    if (!operation) {
      return Response.json(
        a2a.failure(requestId, a2a.CODE_INVALID_PARAMS, `Unknown operation ${JSON.stringify(parsed.operation)}`),
      );
    }
    // A job-origin turn's input is the engine's completion envelope, not a
    // request: it is validated by the engine, never against the operation's
    // user-input schema (spec §11a.9).
    if (parsed.task.trigger.kind !== "job" && !this.validSchema(operation.inputSchema, parsed.input)) {
      return Response.json(
        a2a.failure(requestId, a2a.CODE_INVALID_PARAMS, "Input does not match the operation schema"),
      );
    }

    const taskId = crypto.randomUUID();
    const rawContext = parsed.incoming["contextId"];
    const contextId = typeof rawContext === "string" ? rawContext : crypto.randomUUID();
    const userMessage: Json = { ...parsed.incoming, taskId, contextId };
    const task: Task = {
      id: taskId,
      contextId,
      requestId,
      userMessage,
      state: a2a.STATE_SUBMITTED,
      status: a2a.taskStatus(a2a.STATE_SUBMITTED),
      history: [userMessage],
      artifacts: [],
      frames: [],
      subscribers: new Set(),
      cancel: new AbortController(),
      done: false,
      closed: false,
      events: [],
      turn: parsed.task.session?.turn,
    };
    this.tasks.set(taskId, task);
    const promise = this.runTask(task, operation, parsed.task, parsed.input).catch(async () => {
      if (!task.closed) await this.close(task, { kind: "failed", message: "internal error" });
    });
    this.executions.set(task, { promise, deadline: Date.parse(parsed.task.deadline) });
    void promise.finally(() => this.executions.delete(task));
    return this.streamResponse(task);
  }

  private parseMessage(params: Record<string, unknown>): ParsedMessage {
    const message = params["message"];
    if (typeof message !== "object" || message === null || Array.isArray(message)) {
      throw new ParamError("message/stream requires a message");
    }
    const msg = message as Record<string, unknown>;
    if (msg["kind"] !== undefined && msg["kind"] !== a2a.KIND_MESSAGE) {
      throw new ParamError("message/stream requires a message");
    }
    const parts = msg["parts"];
    if (!Array.isArray(parts) || parts.length !== 1) {
      throw new ParamError("the message must have a single data part");
    }
    const first = parts[0];
    if (typeof first !== "object" || first === null || Array.isArray(first)) {
      throw new ParamError("the message must have a single data part");
    }
    const part = first as Record<string, unknown>;
    if (part["kind"] !== "data" || typeof part["data"] !== "object" || part["data"] === null) {
      throw new ParamError("the message must have a single data part");
    }
    const data = part["data"] as Record<string, unknown>;
    for (const key of ["operation", "input", "task"]) {
      if (!(key in data)) throw new ParamError(`the data part is missing ${JSON.stringify(key)}`);
    }
    if (typeof data["operation"] !== "string") throw new ParamError("operation must be a string");
    try {
      return { incoming: msg, task: parseTaskScope(data["task"]), operation: data["operation"], input: data["input"] };
    } catch (err) {
      throw new ParamError(err instanceof Error ? err.message : "task is not a valid task context");
    }
  }

  private streamResponse(task: Task): Response {
    const replayed = [...task.frames];
    const queue: Array<string | null> = [];
    let waiter: (() => void) | null = null;
    const sink: FrameSink = (frame) => {
      queue.push(frame);
      if (waiter) {
        const wake = waiter;
        waiter = null;
        wake();
      }
    };
    const alreadyDone = task.done;
    if (!alreadyDone) task.subscribers.add(sink);
    // Set when the client goes away (engine reconnect, cancel, interrupt).
    // The writer loop must stop then: enqueueing on a cancelled stream
    // throws, and an unhandled rejection kills the agent process.
    let cancelled = false;
    const write = (controller: ReadableStreamDefaultController<Uint8Array>, text: string) => {
      if (cancelled) return false;
      try {
        controller.enqueue(new TextEncoder().encode(text));
        return true;
      } catch {
        cancelled = true;
        return false;
      }
    };
    const stream = new ReadableStream<Uint8Array>({
      start: (controller) => {
        void (async () => {
          try {
            for (const frame of replayed) if (!write(controller, frame)) return;
            if (alreadyDone) {
              controller.close();
              return;
            }
            for (;;) {
              if (cancelled) return;
              const next = queue.shift();
              if (next === undefined) {
                if (task.done && queue.length === 0) {
                  controller.close();
                  return;
                }
                const pending = Promise.withResolvers<void>();
                waiter = pending.resolve;
                let timer: ReturnType<typeof setTimeout> | undefined;
                const quiet = new Promise<"quiet">((resolve) => {
                  timer = setTimeout(() => resolve("quiet"), this.keepaliveMs);
                });
                const woke = await Promise.race([pending.promise, quiet]);
                clearTimeout(timer);
                if (cancelled) return;
                // An SSE comment: ignored by every consumer, keeps the stream warm.
                if (woke === "quiet" && !write(controller, ": keepalive\n\n")) return;
                continue;
              }
              if (next === null) {
                controller.close();
                return;
              }
              if (!write(controller, next)) return;
            }
          } catch {
            // A close racing a cancel; nothing left to deliver to.
          } finally {
            task.subscribers.delete(sink);
          }
        })();
      },
      cancel: () => {
        cancelled = true;
        task.subscribers.delete(sink);
        if (waiter) {
          const wake = waiter;
          waiter = null;
          wake();
        }
      },
    });
    return new Response(stream, { headers: { "content-type": "text/event-stream" } });
  }

  private async publish(task: Task, result: unknown): Promise<void> {
    const frame = a2a.sse(task.requestId, result);
    task.frames.push(frame);
    for (const sink of [...task.subscribers]) sink(frame);
  }

  private finish(task: Task): void {
    task.done = true;
    for (const sink of [...task.subscribers]) sink(null);
  }

  private snapshot(task: Task): Json {
    return a2a.taskObject({
      taskId: task.id,
      contextId: task.contextId,
      status: task.status,
      history: task.history,
      artifacts: task.artifacts.length > 0 ? task.artifacts : null,
    });
  }

  private async setStatus(task: Task, state: string, statusMessage: Json | null, final: boolean): Promise<void> {
    task.state = state;
    task.status = a2a.taskStatus(state, statusMessage);
    await this.publish(
      task,
      a2a.statusUpdate({ taskId: task.id, contextId: task.contextId, status: task.status, final }),
    );
  }

  private validSchema(schema: Record<string, unknown>, instance: unknown): boolean {
    if (Object.keys(schema).length === 0) return true;
    try {
      return this.ajv.compile(schema)(instance) === true;
    } catch {
      return false;
    }
  }

  private async runTask(task: Task, operation: Operation, scope: TaskScope, input: unknown): Promise<void> {
    await this.publish(task, this.snapshot(task));
    await this.setStatus(task, a2a.STATE_WORKING, null, false);
    const outcome = await this.drive(task, operation, scope, input);
    if (!task.closed) await this.close(task, outcome);
  }

  private async drive(task: Task, operation: Operation, scope: TaskScope, input: unknown): Promise<Outcome> {
    const signal = task.cancel.signal;
    // Wakes the loop below the moment `tasks/cancel` arrives.
    const aborted = Promise.withResolvers<void>();
    if (signal.aborted) aborted.resolve();
    else signal.addEventListener("abort", () => aborted.resolve(), { once: true });
    let emitted = Promise.withResolvers<void>();
    // Preserve intent/result order even if the handler emits without awaiting.
    // Only durability boundaries hold the handler. Live deltas bypass storage.
    let journalTail = Promise.resolve();
    const append = (event: Record<string, unknown>): Promise<void> => {
      const post = journalTail.then(() => this.journal(task, event));
      this.journalPosts.add(post);
      // A boundary must also fail if an earlier block never reached the sidecar.
      journalTail = post;
      const forget = () => this.journalPosts.delete(post);
      void post.then(forget, forget);
      return post;
    };
    const ctx = new TaskContext({
      task: scope,
      config: this.config,
      job: operation.job,
      taskId: task.id,
      emit: (event) => {
        if (task.closed) return;
        task.events.push(event);
        emitted.resolve();
        const kind = event["type"];
        if (kind === "text_delta" || !journalEnabled()) return;
        const boundary = kind === "tool_call" || kind === "tool_result" || kind === "checkpoint";
        const post = append(event);
        if (boundary) return post;
      },
      commitResponse: async (message) => {
        if (task.closed || !journalEnabled()) return;
        await append({ type: "checkpoint", label: "model_response", state: { message } });
      },
      signal,
    });

    let settled = false;
    let outcome: Outcome | null = null;
    const finished = (async (): Promise<void> => {
      try {
        // The turn's state starts from what the previous turn left, before
        // its CLI writes anything (§8.7).
        if (task.turn !== undefined) await this.journalTurn(task.turn);
        if (this.onResumeHook !== undefined) {
          if (scope.session?.resumed === true) {
            await this.onResumeHook(scope.session.checkpoint, scope.session.history);
          } else if (scope.resume !== undefined) {
            // A durable task relaunched from its journal (§8.7): no session
            // checkpoint, and the transcript is the restored workspace.
            await this.onResumeHook(undefined, []);
          }
        }
        const result = await operation.handler(ctx, input);
        if (signal.aborted) outcome = { kind: "canceled" };
        else if (!this.validSchema(operation.outputSchema, result)) {
          outcome = { kind: "failed", message: "result does not match the operation output schema" };
        } else outcome = { kind: "result", result };
      } catch (err) {
        if (err instanceof Blocked) outcome = { kind: "blocked", blocked: err };
        else if (signal.aborted || err instanceof TaskCanceled) outcome = { kind: "canceled" };
        else if (err instanceof TaskFailure) outcome = { kind: "failed", message: err.message, reason: err.reason };
        else outcome = { kind: "failed", message: err instanceof Error ? err.message || err.name : String(err) };
      } finally {
        settled = true;
      }
    })();

    let forced = false;
    while (!settled) {
      emitted = Promise.withResolvers<void>();
      for (;;) {
        const event = task.events.shift();
        if (event === undefined) break;
        await this.emitProgress(task, event);
      }
      if (settled) break;
      if (signal.aborted) {
        // The handler saw `ctx.signal` abort; it has the grace to return.
        // One that does not is abandoned and the terminal sent without it
        // (spec §13.5).
        const grace = Promise.withResolvers<void>();
        const timer = setTimeout(grace.resolve, this.cancelGrace * 1000);
        await Promise.race([finished, grace.promise]);
        clearTimeout(timer);
        if (!settled) forced = true;
        break;
      }
      await Promise.race([finished, emitted.promise, aborted.promise]);
    }
    for (;;) {
      const event = task.events.shift();
      if (event === undefined) break;
      await this.emitProgress(task, event);
    }
    if (!forced) await finished;
    if (forced) return { kind: "canceled" };
    // The state the finished turn left is archived under its turn (§8.7).
    if (task.turn !== undefined) await this.journalSync();
    return outcome ?? { kind: "canceled" };
  }

  private async emitProgress(task: Task, event: Record<string, unknown>): Promise<void> {
    const statusMessage = a2a.message({
      role: "agent",
      parts: [a2a.dataPart(event)],
      messageId: crypto.randomUUID(),
      taskId: task.id,
      contextId: task.contextId,
    });
    if (event["type"] === "text_delta") {
      // Live hints are neither replayable status nor recovery history.
      const frame = a2a.sse(task.requestId, a2a.statusUpdate({
        taskId: task.id,
        contextId: task.contextId,
        status: a2a.taskStatus(a2a.STATE_WORKING, statusMessage),
        final: false,
      }));
      for (const sink of task.subscribers) sink(frame);
      return;
    }
    task.history.push(statusMessage);
    await this.setStatus(task, a2a.STATE_WORKING, statusMessage, false);
  }

  /**
   * Starts a session turn in the journal (§8.7): waits for the posts of the
   * turns before it, then has the sidecar archive what they left and tag
   * what follows with `turn`. A turn that cannot be started does not run.
   */
  private async journalTurn(turn: number): Promise<void> {
    if (!journalEnabled()) return;
    await this.journalDrained();
    const response = await fetch(journalUrl("turn"), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ turn }),
    });
    if (!response.ok) throw new Error(`the journal did not start turn ${turn}: HTTP ${response.status}`);
  }

  /**
   * Archives the state a finished turn left (§8.7). Best effort: the
   * sidecar's interval sync retries whatever this one misses.
   */
  private async journalSync(): Promise<void> {
    if (!journalEnabled()) return;
    await this.journalDrained();
    await fetch(journalUrl("sync"), { method: "POST" }).catch(() => undefined);
  }

  private async journal(task: Task, event: Record<string, unknown>): Promise<void> {
    const response = await fetch(journalUrl(), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify([{ turn: task.turn, event }]),
    });
    await response.body?.cancel();
    if (!response.ok) throw new Error(`journal event rejected: HTTP ${response.status}`);
  }

  /** Resolves once every journal post so far has landed; a test seam (§8.7). */
  async journalDrained(): Promise<void> {
    while (this.journalPosts.size > 0) {
      await Promise.allSettled([...this.journalPosts]);
    }
  }

  private async close(task: Task, outcome: Outcome): Promise<void> {
    task.closed = true;
    if (outcome.kind === "canceled") {
      // A canceled task has no terminal payload: the final status alone
      // ends it, with no message and no result artifact.
      await this.setStatus(task, a2a.STATE_CANCELED, null, true);
      this.finish(task);
      return;
    }
    let state: string;
    let data: Record<string, unknown>;
    if (outcome.kind === "blocked") {
      state = a2a.STATE_COMPLETED;
      data = { blocked: outcome.blocked.payload() };
    } else if (outcome.kind === "failed") {
      state = a2a.STATE_FAILED;
      data = outcome.reason === undefined ? { message: outcome.message } : { message: outcome.message, reason: outcome.reason };
    } else {
      state = a2a.STATE_COMPLETED;
      data = { result: outcome.result };
    }

    // The final status data part is the terminal payload itself
    // ({"result"} or {"blocked"}), which is what the engine decodes.
    // A `done` vocabulary event is not also sent: the contract treats it
    // as the terminal payload, and a non-final `done` is a contract error.
    const doneMessage = a2a.message({
      role: "agent",
      parts: [a2a.dataPart(data)],
      messageId: crypto.randomUUID(),
      taskId: task.id,
      contextId: task.contextId,
    });
    task.history.push(doneMessage);
    const artifact = a2a.resultArtifact(task.id, data);
    task.artifacts.push(artifact);
    await this.publish(task, a2a.artifactUpdate({ taskId: task.id, contextId: task.contextId, artifact }));
    await this.setStatus(task, state, doneMessage, true);
    this.finish(task);
  }

  private tasksGet(requestId: unknown, params: Record<string, unknown>): Response {
    const id = params["id"];
    const task = typeof id === "string" ? this.tasks.get(id) : undefined;
    if (!task) return Response.json(a2a.failure(requestId, a2a.CODE_TASK_NOT_FOUND, "Task not found"));
    return Response.json(a2a.success(requestId, this.snapshot(task)));
  }

  private tasksCancel(requestId: unknown, params: Record<string, unknown>): Response {
    const id = params["id"];
    const task = typeof id === "string" ? this.tasks.get(id) : undefined;
    if (!task) return Response.json(a2a.failure(requestId, a2a.CODE_TASK_NOT_FOUND, "Task not found"));
    if (task.state in a2a.TERMINAL_STATES) {
      return Response.json(a2a.failure(requestId, a2a.CODE_TASK_NOT_CANCELABLE, "Task cannot be canceled"));
    }
    task.cancel.abort();
    return Response.json(a2a.success(requestId, this.snapshot(task)));
  }

  private tasksResubscribe(requestId: unknown, params: Record<string, unknown>): Response {
    const id = params["id"];
    const task = typeof id === "string" ? this.tasks.get(id) : undefined;
    if (!task) return Response.json(a2a.failure(requestId, a2a.CODE_TASK_NOT_FOUND, "Task not found"));
    task.requestId = requestId;
    return this.streamResponse(task);
  }
}


/**
 * Load the config bundle from `path` or `DAIMYO_CONFIG`.
 *
 * Returns `undefined` when no bundle is configured. A missing file is an
 * error: the launcher always mounts the bundle the environment names.
 */
export function loadConfig(path?: string): unknown {
  const bundle = path ?? process.env[CONFIG];
  if (!bundle) return undefined;
  return JSON.parse(readFileSync(bundle, "utf-8"));
}

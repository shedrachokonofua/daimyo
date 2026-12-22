import { spawn, type ChildProcess, type ChildProcessWithoutNullStreams } from "node:child_process";
import { createInterface } from "node:readline";
import type { Turn } from "./drivers.ts";
import type { SessionProtocol } from "./session-protocol.ts";

export type SessionExit = { code: number | null; signal: NodeJS.Signals | null; error?: Error };

/** How long a terminated CLI's pipes may stay open after it exits before they are destroyed. */
const PIPE_DRAIN_MS = 1_000;

/**
 * Lets a terminated CLI's `close` event fire even when a process it started
 * (a dev server) survives it and still holds its stdout or stderr. Without
 * this, a turn that waits for `close` outlives the CLI that was killed.
 */
export function releasePipes(child: ChildProcess): void {
  const release = (): void => {
    setTimeout(() => {
      child.stdout?.destroy();
      child.stderr?.destroy();
    }, PIPE_DRAIN_MS).unref();
  };
  if (child.exitCode !== null || child.signalCode !== null) release();
  else child.once("exit", release);
}

export class TurnLines implements AsyncIterable<unknown> {
  private items: unknown[] = [];
  private closed = false;
  private wake?: () => void;
  push(line: unknown): void { this.items.push(line); this.wake?.(); }
  close(): void { this.closed = true; this.wake?.(); }
  async *[Symbol.asyncIterator](): AsyncGenerator<unknown> {
    for (;;) {
      if (this.items.length > 0) { yield this.items.shift(); continue; }
      if (this.closed) return;
      const next = Promise.withResolvers<void>();
      this.wake = next.resolve;
      await next.promise;
      this.wake = undefined;
    }
  }
}

/** One live process; a protocol boundary, rather than EOF, completes each turn. */
export class SessionProcess {
  private readonly child: ChildProcessWithoutNullStreams;
  private active?: { lines: TurnLines; resolve: (exit: SessionExit) => void; accepted: PromiseWithResolvers<void>; written: PromiseWithResolvers<void>; onLine: (line: Record<string, unknown>) => void };
  private idle?: (line: Record<string, unknown>) => void;
  private dead = false;
  private stderr = "";
  private interruptTimer?: NodeJS.Timeout;
  private killTimer?: NodeJS.Timeout;
  private pendingError?: Error;
  private readonly controls = new Map<string, { resolve: (data: Record<string, unknown>) => void; reject: (error: Error) => void }>();
  private controlSequence = 0;
  private readonly closed = Promise.withResolvers<void>();
  private readonly send = (message: unknown): void => {
    if (this.dead) throw new Error("session CLI is not running");
    this.child.stdin.write(`${JSON.stringify(message)}\n`);
  };

  constructor(private readonly protocol: SessionProtocol) {
    const [command, ...args] = protocol.invocation.argv;
    if (command === undefined) throw new Error("the driver produced an empty command line");
    this.child = spawn(command, args, { cwd: protocol.invocation.cwd, env: protocol.invocation.env, stdio: ["pipe", "pipe", "pipe"] });
    protocol.onFailure?.((error) => this.fail(error));
    this.child.stdin.on("error", () => {});
    this.child.stderr.setEncoding("utf8");
    this.child.stderr.on("data", (chunk: string) => { this.stderr = (this.stderr + chunk).slice(-4096); });
    const reader = createInterface({ input: this.child.stdout, crlfDelay: Infinity });
    reader.on("line", (raw) => {
      if (this.dead) return;
      let record: Record<string, unknown>;
      try { record = JSON.parse(raw) as Record<string, unknown>; } catch { return; }
      try {
        const output = this.protocol.receive(record, this.send);
        if (record["type"] === "response" && typeof record["id"] === "string" && this.controls.has(record["id"])) {
          const data = record["success"] === true && typeof record["data"] === "object" && record["data"] !== null
            ? record["data"] as Record<string, unknown>
            : new Error(typeof record["error"] === "string" ? record["error"] : "native job control failed");
          this.settleControl(record["id"], data);
        }
        for (const line of output.lines ?? []) {
          if (this.active !== undefined) {
            this.active.lines.push(line);
            this.active.onLine(line);
          } else this.idle?.(line);
        }
        if (output.error !== undefined) this.fail(new Error(output.error));
        else if (output.done) this.complete({ code: 0, signal: null });
      } catch (error) { this.fail(error instanceof Error ? error : new Error(String(error))); }
    });
    this.child.once("error", (error) => this.fail(error));
    this.child.once("close", (code, signal) => {
      this.dead = true;
      clearTimeout(this.killTimer);
      const error = this.pendingError ?? new Error(`session CLI exited mid-turn with ${signal ?? code}: ${this.stderr.trim()}`);
      this.protocol.close?.(error);
      for (const pending of this.controls.values()) pending.reject(error);
      this.controls.clear();
      this.complete({ code, signal, error });
      this.closed.resolve();
    });
  }

  get alive(): boolean { return !this.dead; }

  begin(turn: Turn, onLine: (line: Record<string, unknown>) => void): {
    lines: AsyncIterable<unknown>;
    finished: Promise<SessionExit>;
    accepted: Promise<void>;
    written: Promise<void>;
  } {
    if (this.dead) throw new Error("session CLI is not running");
    if (this.active !== undefined) throw new Error("session CLI already has an active turn");
    const lines = new TurnLines();
    const done = Promise.withResolvers<SessionExit>();
    // A completion may be receipted only after the runtime acknowledged this
    // prompt on the wire. A protocol whose write is acceptance resolves
    // immediately; a failed start leaves the gate pending, never receipting
    // a prompt the runtime did not receive.
    const accepted = Promise.withResolvers<void>();
    const written = Promise.withResolvers<void>();
    void accepted.promise.catch(() => undefined);
    void written.promise.catch(() => undefined);
    this.active = { lines, resolve: done.resolve, accepted, written, onLine };
    try {
      const started = this.protocol.start(turn, this.send);
      if (started?.accepted === undefined) accepted.resolve();
      else void started.accepted.then(accepted.resolve, () => undefined);
      if (started?.written === undefined) written.resolve();
      else void started.written.then(written.resolve, written.reject);
    } catch (error) {
      this.fail(error instanceof Error ? error : new Error(String(error)));
    }
    return { lines, finished: done.promise, accepted: accepted.promise, written: written.promise };
  }

  /** Receive protocol lines while no turn is active. Replaces any previous listener. */
  onIdle(listener: ((line: Record<string, unknown>) => void) | undefined): void {
    this.idle = listener;
  }
  /**
   * Send one native control while a turn may or may not be active.
   * The protocol correlates the response and must not treat it as a turn line.
   */
  control(command: Record<string, unknown>, signal?: AbortSignal): Promise<Record<string, unknown>> {
    if (this.dead) return Promise.reject(new Error("session CLI is not running"));
    if (signal?.aborted) return Promise.reject(new Error("session control was aborted"));
    // A protocol that speaks its own control wire (Claude's stream-json
    // control requests) sends and correlates the exchange itself. Every
    // other protocol keeps the generic JSON-lines path below: the
    // transport stamps a `daimyo-control-*` id and the protocol's
    // receive() passes the response through without treating it as a
    // turn line, so the correlation here settles it.
    if (this.protocol.control !== undefined && command["type"] === "control_request") {
      return this.protocol.control(command, signal);
    }
    const id = `daimyo-control-${++this.controlSequence}`;
    const done = Promise.withResolvers<Record<string, unknown>>();
    const onAbort = () => {
      this.controls.delete(id);
      done.reject(new Error("session control was aborted"));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    this.controls.set(id, {
      resolve: (data) => {
        signal?.removeEventListener("abort", onAbort);
        done.resolve(data);
      },
      reject: (error) => {
        signal?.removeEventListener("abort", onAbort);
        done.reject(error);
      },
    });
    try {
      this.send({ ...command, id });
    } catch (error) {
      this.controls.delete(id);
      signal?.removeEventListener("abort", onAbort);
      return Promise.reject(error instanceof Error ? error : new Error(String(error)));
    }
    return done.promise;
  }

  /** Resolve a control the protocol recognized. Unknown ids are ignored. */
  settleControl(id: string, data: Record<string, unknown> | Error): void {
    const pending = this.controls.get(id);
    if (pending === undefined) return;
    this.controls.delete(id);
    if (data instanceof Error) pending.reject(data);
    else pending.resolve(data);
  }

  interrupt(): void {
    if (this.active === undefined) return;
    try {
      if (!this.protocol.interrupt(this.send)) {
        this.fail(new Error("session CLI cannot interrupt without restarting"));
        return;
      }
      // An unacknowledged interrupt must not block the next turn indefinitely.
      clearTimeout(this.interruptTimer);
      this.interruptTimer = setTimeout(() => this.fail(new Error("session CLI did not complete its interrupted turn")), 5000);
      this.interruptTimer.unref();
    } catch (error) { this.fail(error instanceof Error ? error : new Error(String(error))); }
  }

  fail(error: Error): void {
    this.pendingError ??= error;
    // The active turn remains exclusive until the CLI has flushed and closed.
    void this.kill();
  }

  async kill(): Promise<void> {
    if (!this.dead) {
      this.dead = true;
      clearTimeout(this.interruptTimer);
      releasePipes(this.child);
      if (this.child.exitCode === null && this.child.signalCode === null) {
        this.signal("SIGTERM");
        this.killTimer = setTimeout(() => {
          if (this.child.exitCode === null && this.child.signalCode === null) this.signal("SIGKILL");
        }, 10_000);
        this.killTimer.unref();
      }
    }
    await this.closed.promise;
  }

  private signal(signal: NodeJS.Signals): void {
    try { this.child.kill(signal); }
    catch (error) { this.pendingError ??= error instanceof Error ? error : new Error(String(error)); }
  }

  private complete(exit: SessionExit): void {
    clearTimeout(this.interruptTimer);
    const active = this.active;
    this.active = undefined;
    if (exit.error !== undefined || exit.code !== 0 || exit.signal !== null) {
      const error = exit.error ?? new Error("session prompt was not accepted");
      active?.accepted.reject(error);
      active?.written.reject(error);
    } else {
      active?.accepted.resolve();
      active?.written.resolve();
    }
    active?.lines.close();
    active?.resolve(exit);
  }
}

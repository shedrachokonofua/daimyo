import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { createInterface } from "node:readline";
import type { Turn } from "./drivers.ts";
import type { SessionProtocol } from "./session-protocol.ts";

export type SessionExit = { code: number | null; signal: NodeJS.Signals | null; error?: Error };

class TurnLines implements AsyncIterable<unknown> {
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
  private active?: { lines: TurnLines; resolve: (exit: SessionExit) => void; onLine: (line: Record<string, unknown>) => void };
  private dead = false;
  private stderr = "";
  private interruptTimer?: NodeJS.Timeout;
  private killTimer?: NodeJS.Timeout;
  private pendingError?: Error;
  private readonly closed = Promise.withResolvers<void>();
  private readonly send = (message: unknown): void => {
    if (this.dead) throw new Error("session CLI is not running");
    this.child.stdin.write(`${JSON.stringify(message)}\n`);
  };

  constructor(private readonly protocol: SessionProtocol) {
    const [command, ...args] = protocol.invocation.argv;
    if (command === undefined) throw new Error("the driver produced an empty command line");
    this.child = spawn(command, args, { cwd: protocol.invocation.cwd, env: protocol.invocation.env, stdio: ["pipe", "pipe", "pipe"] });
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
        for (const line of output.lines ?? []) {
          this.active?.lines.push(line);
          this.active?.onLine(line);
        }
        if (output.error !== undefined) this.fail(new Error(output.error));
        else if (output.done) this.complete({ code: 0, signal: null });
      } catch (error) { this.fail(error instanceof Error ? error : new Error(String(error))); }
    });
    this.child.once("error", (error) => this.fail(error));
    this.child.once("close", (code, signal) => {
      this.dead = true;
      clearTimeout(this.killTimer);
      this.complete({ code, signal, error: this.pendingError ?? new Error(`session CLI exited mid-turn with ${signal ?? code}: ${this.stderr.trim()}`) });
      this.closed.resolve();
    });
  }

  get alive(): boolean { return !this.dead; }

  begin(turn: Turn, onLine: (line: Record<string, unknown>) => void): { lines: AsyncIterable<unknown>; finished: Promise<SessionExit> } {
    if (this.dead) throw new Error("session CLI is not running");
    if (this.active !== undefined) throw new Error("session CLI already has an active turn");
    const lines = new TurnLines();
    const done = Promise.withResolvers<SessionExit>();
    this.active = { lines, resolve: done.resolve, onLine };
    try { this.protocol.start(turn, this.send); }
    catch (error) { this.fail(error instanceof Error ? error : new Error(String(error))); }
    return { lines, finished: done.promise };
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
    active?.lines.close();
    active?.resolve(exit);
  }
}

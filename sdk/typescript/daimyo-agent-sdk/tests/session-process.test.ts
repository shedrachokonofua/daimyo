import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AdapterOutput } from "../src/adapters.ts";
import { createClaudeSession } from "../src/harness/claude-session.ts";
import { createOmpSession } from "../src/harness/omp-session.ts";
import { parseHarnessConfig } from "../src/harness/config.ts";
import { createDriver, newObservation, type HarnessDriver, type Turn } from "../src/harness/drivers.ts";
import { SessionProcess } from "../src/harness/session-process.ts";

type CliHarnessKind = "claude-code" | "omp";

let dir: string;
let binary: string;
let record: string;
const children: SessionProcess[] = [];
beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "daimyo-session-process-"));
  mkdirSync(join(dir, "state"), { recursive: true });
  binary = join(dir, "cli");
  record = join(dir, "processes.jsonl");
  writeFileSync(binary, `#!/bin/sh\nexec "${process.execPath}" "${import.meta.dir}/../fixtures/session-cli.ts" "$@"\n`);
  chmodSync(binary, 0o755);
});
afterEach(async () => {
  await Promise.all(children.splice(0).map((child) => child.kill()));
  rmSync(dir, { recursive: true, force: true });
});

function driverFor(kind: CliHarnessKind) {
  return createDriver({
    config: parseHarnessConfig({ harness: { kind, model: "moira/strong", systemPrompt: "Answer briefly.", tools: { bash: false, files: false, web: false }, operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }] } }),
    workspace: dir, stateDir: join(dir, "state"), modelBaseUrl: "http://127.0.0.1:15001/v1", mcpServers: [], binary,
    env: { PATH: process.env["PATH"], HOME: dir, SESSION_CLI_KIND: kind, SESSION_CLI_RECORD: record, SESSION_CLI_GATE: join(dir, "release") },
  });
}
const factories = { "claude-code": createClaudeSession, omp: createOmpSession };
function spawnSession(kind: CliHarnessKind, driver: HarnessDriver, turn: Turn) {
  const child = new SessionProcess(factories[kind](driver.invocation(turn), turn));
  children.push(child);
  return child;
}
function records() {
  return existsSync(record) ? readFileSync(record, "utf8").trim().split("\n").map((line) => JSON.parse(line) as { type: string; pid: number }) : [];
}
function begin(child: SessionProcess, driver: HarnessDriver, prompt: string) {
  const observation = newObservation();
  const outputs: AdapterOutput[] = [];
  const firstDelta = Promise.withResolvers<Record<string, unknown>>();
  const stream = child.begin({ prompt, persist: true }, (line) => driver.observe(line, observation));
  let finished = false;
  const terminal = stream.finished.then((exit) => { finished = true; return exit; });
  const consumed = (async () => {
    for await (const output of driver.adapt(stream.lines)) {
      outputs.push(output);
      if (output.frame === "event" && output.event["type"] === "text_delta") firstDelta.resolve(output.event);
    }
  })();
  return { observation, outputs, get terminal() { writeFileSync(join(dir, "release"), prompt); return terminal; }, consumed, delta: firstDelta.promise, isFinished: () => finished };
}
function textOf(outputs: AdapterOutput[]) {
  return outputs.filter((output) => output.frame === "event" && output.event["type"] === "text").map((output) => output.frame === "event" ? output.event["text"] : "").join("");
}

for (const kind of ["claude-code", "omp"] as const) {
  describe(`${kind} real SessionProcess`, () => {
    // One fixture CLI serves both turns: each streams its delta, then waits
    // on a filesystem watch for the release file before the boundary. Bun's
    // default 5 s kills that on a cold, loaded CI runner — it SIGTERMs the
    // process mid-turn — so this budgets the cold start. The assertions still
    // require the delta before the boundary and exactly one spawn, so a stall
    // fails the test rather than passing inside the budget.
    test("two turns share one live process and stream deltas before the boundary", async () => {
      const driver = driverFor(kind);
      const child = spawnSession(kind, driver, { prompt: "first", persist: true });
      const first = begin(child, driver, "first");
      expect((await first.delta)["text"]).toBe("answer first");
      expect(first.isFinished()).toBe(false);
      expect((await first.terminal).error).toBeUndefined();
      await first.consumed;
      expect(child.alive).toBe(true);
      expect(textOf(first.outputs)).toBe("answer first");
      const second = begin(child, driver, "second");
      expect((await second.delta)["text"]).toBe("answer second");
      expect(second.isFinished()).toBe(false);
      expect((await second.terminal).error).toBeUndefined();
      await second.consumed;
      expect(textOf(second.outputs)).toBe("answer second");
      expect(child.alive).toBe(true);
      expect(records().filter((entry) => entry.type === "spawn")).toHaveLength(1);
    }, 60_000);

    test("cancel interrupts the active turn without killing the reusable process", async () => {
      const driver = driverFor(kind);
      const child = spawnSession(kind, driver, { prompt: "[hold]", persist: true });
      const held = begin(child, driver, "[hold]");
      await held.delta;
      child.interrupt();
      expect((await held.terminal).error).toBeUndefined();
      await held.consumed;
      expect(child.alive).toBe(true);
      const next = begin(child, driver, "after cancel");
      await next.terminal;
      await next.consumed;
      expect(textOf(next.outputs)).toBe("answer after cancel");
      expect(records().filter((entry) => entry.type === "spawn")).toHaveLength(1);
      expect(records().filter((entry) => entry.type === "interrupt")).toHaveLength(1);
    });

    test("a mid-turn crash fails the stream and the replacement resumes saved native state", async () => {
      const driver = driverFor(kind);
      const child = spawnSession(kind, driver, { prompt: "[crash]", persist: true });
      const crashed = begin(child, driver, "[crash]");
      await crashed.delta;
      const exit = await crashed.terminal;
      await crashed.consumed;
      expect(exit.error?.message).toContain("exited mid-turn");
      expect(exit.code).toBe(23);
      expect(child.alive).toBe(false);
      expect(() => process.kill(records().find((entry) => entry.type === "spawn")!.pid, 0)).toThrow();
      const saved = crashed.observation.sessionId;
      expect(saved).toBeDefined();
      if (kind === "omp") expect(existsSync(saved!)).toBe(true);
      const replacement = spawnSession(kind, driver, { prompt: "recovered", persist: true, resume: saved });
      const recovered = begin(replacement, driver, "recovered");
      expect((await recovered.terminal).error).toBeUndefined();
      await recovered.consumed;
      expect(textOf(recovered.outputs)).toBe(`resumed ${saved}: answer recovered`);
      expect(records().filter((entry) => entry.type === "spawn")).toHaveLength(2);
    });

    test("transport deadline failure kills the process and the next turn resumes", async () => {
      const driver = driverFor(kind);
      const child = spawnSession(kind, driver, { prompt: "[hold]", persist: true });
      const held = begin(child, driver, "[hold]");
      await held.delta;
      const pid = records().find((entry) => entry.type === "spawn")!.pid;
      const deadline = new Error("task deadline exceeded");
      child.fail(deadline);
      expect((await held.terminal).error).toBe(deadline);
      await held.consumed;
      expect(child.alive).toBe(false);
      expect(() => process.kill(pid, 0)).toThrow();
      const saved = held.observation.sessionId;
      expect(saved).toBeDefined();
      if (kind === "omp") expect(existsSync(saved!)).toBe(true);
      const replacement = spawnSession(kind, driver, { prompt: "after deadline", persist: true, resume: saved });
      const next = begin(replacement, driver, "after deadline");
      expect((await next.terminal).error).toBeUndefined();
      await next.consumed;
      expect(textOf(next.outputs)).toBe(`resumed ${saved}: answer after deadline`);
      expect(records().filter((entry) => entry.type === "spawn")).toHaveLength(2);
    });

    test("awaiting kill closes the active stream and completes cleanup before replacement", async () => {
      const driver = driverFor(kind);
      const child = spawnSession(kind, driver, { prompt: "[hold]", persist: true });
      const held = begin(child, driver, "[hold]");
      await held.delta;
      const pid = records().find((entry) => entry.type === "spawn")!.pid;
      const cleanup = child.kill();
      expect(child.alive).toBe(false);
      expect(() => child.begin({ prompt: "too early", persist: true }, () => {})).toThrow();
      await Promise.all([cleanup, child.kill()]);
      const exit = await held.terminal;
      await held.consumed;
      expect(exit.error).toBeInstanceOf(Error);
      expect(() => process.kill(pid, 0)).toThrow();
      const saved = held.observation.sessionId;
      const replacement = spawnSession(kind, driver, { prompt: "after cleanup", persist: true, resume: saved });
      const next = begin(replacement, driver, "after cleanup");
      expect((await next.terminal).error).toBeUndefined();
      await next.consumed;
      expect(textOf(next.outputs)).toBe(`resumed ${saved}: answer after cleanup`);
      expect(records().filter((entry) => entry.type === "spawn")).toHaveLength(2);
    });
    test("a CLI exit rejects outstanding native job controls", async () => {
      const driver = driverFor(kind);
      const child = spawnSession(kind, driver, { prompt: "[crash]", persist: true });
      const crashed = begin(child, driver, "[crash]");
      await crashed.delta;
      const command = kind === "claude-code"
        ? { type: "control_request", request: { subtype: "stop_task", task_id: "running-job" } }
        : { type: "daimyo_list_jobs" };
      const result = child.control(command).then(
        () => ({ error: undefined as Error | undefined }),
        (error: unknown) => ({ error: error instanceof Error ? error : new Error(String(error)) }),
      );
      expect((await crashed.terminal).code).toBe(23);
      await crashed.consumed;
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        const settled = await Promise.race([
          result,
          new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new Error("native control remained pending after CLI exit")), 1000); }),
        ]);
        expect(settled.error?.message).toContain("session CLI exited");
      } finally { clearTimeout(timer); }
    });
  });
}

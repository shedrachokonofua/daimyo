import { describe, expect, test } from "bun:test";
import { retryPolicy, runPythonScript } from "../src/workflow-runner.ts";
import { TaskCanceled } from "../src/events.ts";

const scope = { org: "qa", project: "qa" };
const calls = "/v1/orgs/qa/projects/qa/workflow-runs/script-calls";
function run(source: string, phases?: string[]) {
  return runPythonScript(scope, {
    workflowRunId: "run", language: "python", source, phases,
    concurrency: 2, input: { text: "hi" }, seed: "seed", startedAt: "2026-10-11T00:00:00Z",
  });
}

describe("Python workflows", () => {
  test("wait_event reports its subscription and polls until the event arrives", async () => {
    const seen: {path: string; body: unknown}[] = [];
    const event = {type: "deploy", data: {ready: true}};
    const outcomes = [
      {stepPath: "./deployed", done: false, dueAt: "2020-01-01T00:00:00Z"},
      {stepPath: "./deployed", done: false, dueAt: "2020-01-01T00:00:00Z"},
      {stepPath: "./deployed", done: true, output: event},
    ];
    const server = Bun.serve({port: 0, async fetch(req) {
      seen.push({path: new URL(req.url).pathname, body: await req.json()});
      return Response.json(outcomes[seen.length - 1]);
    }});
    process.env.DAIMYO_API_URL = `http://127.0.0.1:${server.port}`;
    try {
      expect(await run('return await wait_event({"type": "deploy", "subject": "deploy", "filter": "event.data.ready == true", "timeout": "1m", "key": "deployed"})')).toEqual(event);
      expect(seen).toEqual([
        {path: calls, body: {workflowRunId: "run", site: {phase: ".", index: 0, key: "deployed"}, call: {kind: "waitEvent", type: "deploy", subject: "deploy", filter: "event.data.ready == true", timeout: "1m"}}},
        {path: `${calls}/.%2Fdeployed`, body: {workflowRunId: "run"}},
        {path: `${calls}/.%2Fdeployed`, body: {workflowRunId: "run"}},
      ]);
    } finally {
      delete process.env.DAIMYO_API_URL;
      server.stop(true);
    }
  });

  test("reports keyed agent and approval calls and polls encoded paths", async () => {
    const seen: { path: string; body: unknown }[] = [];
    const outcomes = [
      { stepPath: "./hello", done: false, dueAt: "2020-01-01T00:00:00Z" },
      { stepPath: "./hello", done: true, output: { echo: "hi" } },
      { stepPath: "./1", done: true, output: { decision: "approve", values: {} } },
    ];
    const server = Bun.serve({ port: 0, async fetch(req) {
      seen.push({ path: new URL(req.url).pathname, body: await req.json() });
      return Response.json(outcomes[seen.length - 1]);
    } });
    const previous = process.env.DAIMYO_API_URL;
    process.env.DAIMYO_API_URL = `http://127.0.0.1:${server.port}`;
    try {
      expect(await run(`result = await agent("echo/say", input, {"key": "hello"})
review = await approval({"title": "Continue?", "assignees": ["user:qa"], "decisions": ["approve", "reject"]})
return {"result": result, "review": review}`)).toEqual({ result: { echo: "hi" }, review: { decision: "approve", values: {} } });
      expect(seen).toEqual([
        { path: calls, body: { workflowRunId: "run", site: { phase: ".", index: 0, key: "hello" }, call: { kind: "agent", agent: "echo", operation: "say", input: { text: "hi" } } } },
        { path: `${calls}/.%2Fhello`, body: { workflowRunId: "run" } },
        { path: calls, body: { workflowRunId: "run", site: { phase: ".", index: 1 }, call: { kind: "approval", title: "Continue?", assignees: ["user:qa"], decisions: ["approve", "reject"], form: {} } } },
      ]);
    } finally {
      if (previous === undefined) delete process.env.DAIMYO_API_URL;
      else process.env.DAIMYO_API_URL = previous;
      server.stop(true);
    }
  });

  test("preserves the project prefix in cross-project agent('proj/agent/op') calls", async () => {
    const seen: { path: string; body: unknown }[] = [];
    const server = Bun.serve({ port: 0, async fetch(req) {
      seen.push({ path: new URL(req.url).pathname, body: await req.json() });
      return Response.json({ stepPath: "./remote", done: true, output: { ok: true } });
    } });
    const previous = process.env.DAIMYO_API_URL;
    process.env.DAIMYO_API_URL = `http://127.0.0.1:${server.port}`;
    try {
      expect(await run(`return await agent("foundry/judgment/review", input, {"key": "remote"})`))
        .toEqual({ ok: true });
      expect(seen).toEqual([
        { path: calls, body: { workflowRunId: "run", site: { phase: ".", index: 0, key: "remote" }, call: { kind: "agent", agent: "foundry/judgment", operation: "review", input: { text: "hi" } } } },
      ]);
      await expect(run('return await agent("malformed", input)')).rejects.toThrow(
        "is not <agent>/<operation> or <project>/<agent>/<operation>",
      );
    } finally {
      if (previous === undefined) delete process.env.DAIMYO_API_URL;
      else process.env.DAIMYO_API_URL = previous;
      server.stop(true);
    }
  });

  test("fail preserves the reason", async () => {
    await expect(run('fail("boom")')).rejects.toThrow(/^boom$/);
  });

  test("syntax and runtime errors terminate without hanging", async () => {
    await expect(run("return (")).rejects.toThrow(/never closed/);
    await expect(run('raise RuntimeError("broken")')).rejects.toThrow(/^broken$/);
  });

  test("rejects undeclared phases and seeds random for replay", async () => {
    await expect(run('await phase("other", lambda: sleep("1s"))', ["declared"])).rejects.toThrow('phase "other" is not declared');
    const source = "import random\nreturn random.random()";
    expect(await run(source)).toBe(await run(source));
  });

  test("parallel caps concurrency and phase counts resume after nested phases", async () => {
    const seen: { site: unknown; call: unknown }[] = [];
    const pair = Promise.withResolvers<void>();
    let active = 0;
    let maximum = 0;
    const server = Bun.serve({ port: 0, async fetch(req) {
      const body: unknown = await req.json();
      if (!body || typeof body !== "object" || !("site" in body) || !("call" in body)) {
        throw new Error("expected a script call");
      }
      seen.push({ site: body.site, call: body.call });
      maximum = Math.max(maximum, ++active);
      if (seen.length === 2) pair.resolve();
      if (seen.length <= 2) await pair.promise;
      active--;
      const output = body.call && typeof body.call === "object" && "input" in body.call ? body.call.input : null;
      return Response.json({ done: true, stepPath: "unused", output });
    } });
    const previous = process.env.DAIMYO_API_URL;
    process.env.DAIMYO_API_URL = `http://127.0.0.1:${server.port}`;
    try {
      expect(await run(`async def nested():
    await sleep("5s")
async def fan():
    result = await parallel([lambda: agent("echo/say", 0, {"endpoint": "stable", "timeout": "1m"}), lambda: agent("echo/say", 1), lambda: agent("echo/say", 2)], concurrency=10)
    await phase("nested", nested)
    await agent("echo/say", 3)
    return result
return await phase("fan", fan)`, ["fan", "nested"])).toEqual([0, 1, 2]);
      expect(maximum).toBe(2);
      // The first two calls run at once, so their arrival order is arbitrary: compare them as a set.
      const siteOf = (entry: { site: unknown }) => entry.site as { phase: string; index: number };
      expect(seen.slice(0, 2).map(siteOf).sort((a, b) => a.index - b.index)).toEqual([
        { phase: "fan", index: 0 }, { phase: "fan", index: 1 },
      ]);
      // The third call starts only once one of the first two has finished, so its place is fixed.
      expect(seen.slice(2).map(({ site }) => site)).toEqual([
        { phase: "fan", index: 2 }, { phase: "fan.nested", index: 0 }, { phase: "fan", index: 3 },
      ]);
      expect(seen.find((entry) => siteOf(entry).phase === "fan" && siteOf(entry).index === 0)!.call)
        .toEqual({ kind: "agent", agent: "echo", operation: "say", input: 0, endpoint: "stable", timeout: "1m" });
      expect(seen.find((entry) => siteOf(entry).phase === "fan.nested")!.call).toEqual({ kind: "sleep", duration: "5s" });
    } finally {
      if (previous === undefined) delete process.env.DAIMYO_API_URL;
      else process.env.DAIMYO_API_URL = previous;
      server.stop(true);
    }
  });

  test("missing or invalid child envelopes include exit code and stderr", async () => {
    await expect(run('import os, sys\nprint("child diagnostic", file=sys.stderr, flush=True)\nos._exit(7)')).rejects.toThrow(/exit code 7.*child diagnostic/);
    await expect(run('import os\nos.write(1, b"bad envelope\\n")\nos._exit(0)')).rejects.toThrow(/no valid envelope \(exit code 0\)/);
  });

  test("script printing and log do not corrupt the final envelope", async () => {
    expect(await run('print("debug")\nlog({"event": "done"})\nreturn {"ok": True}')).toEqual({ ok: true });
  });
});

/** Runs `source` as a Python script that starts at `startedAt`, against the stub engine at `url`. */
function runAt(url: string, source: string, startedAt: string) {
  const previous = process.env.DAIMYO_API_URL;
  process.env.DAIMYO_API_URL = url;
  return runPythonScript(scope, {
    workflowRunId: "run", language: "python", source, concurrency: 2,
    input: {}, seed: "seed", startedAt,
  }).finally(() => {
    if (previous === undefined) delete process.env.DAIMYO_API_URL;
    else process.env.DAIMYO_API_URL = previous;
  });
}

/** A stub engine that records each call's completion, so a repeated call is answered from the record (§11.5). */
function recordingEngine(start: string): { url: string; close(): void } {
  const recorded = new Map<string, Record<string, unknown>>();
  let ticks = 0;
  const server = Bun.serve({ port: 0, async fetch(req) {
    const body = (await req.json()) as { site: { phase: string; index: number; key?: string } };
    const id = JSON.stringify(body.site);
    if (!recorded.has(id)) {
      ticks += 1;
      recorded.set(id, {
        stepPath: `${body.site.phase}/${body.site.key ?? body.site.index}`,
        done: true, output: {},
        completedAt: new Date(Date.parse(start) + ticks * 2000).toISOString(),
      });
    }
    return Response.json(recorded.get(id));
  } });
  return { url: `http://127.0.0.1:${server.port}`, close: () => server.stop(true) };
}

describe("Python script clock", () => {
  const START = "2026-10-11T00:00:00Z";

  test("a restarted script reads the same time and random values for the same calls", async () => {
    // A stub engine that records each call's completion and answers a repeated call from the record (§11.5).
    const recorded = new Map<string, Record<string, unknown>>();
    let ticks = 0;
    const server = Bun.serve({ port: 0, async fetch(req) {
      const body = (await req.json()) as { site: { phase: string; index: number; key?: string } };
      const id = JSON.stringify(body.site);
      if (!recorded.has(id)) {
        ticks += 1;
        recorded.set(id, {
          stepPath: `${body.site.phase}/${body.site.key ?? body.site.index}`,
          done: true, output: {},
          completedAt: new Date(Date.parse(START) + ticks * 2000).toISOString(),
        });
      }
      return Response.json(recorded.get(id));
    } });
    const source = `import random
import time
before = time.time()
await agent("echo/say", {"text": str(before)}, {"key": "clock"})
after = time.time()
await sleep("1s")
return {"before": before, "after": after, "later": time.time(), "random": random.random()}`;
    try {
      const first = await runAt(`http://127.0.0.1:${server.port}`, source, START);
      const startSeconds = Date.parse(START) / 1000;
      expect(first).toEqual({
        before: startSeconds, after: startSeconds + 2, later: startSeconds + 4, random: expect.any(Number),
      });
      // A restart replays the same calls from the record; the wall clock plays no part.
      expect(await runAt(`http://127.0.0.1:${server.port}`, source, START)).toEqual(first);
    } finally {
      server.stop(true);
    }
  });

  test("datetime reads the script clock, and a restart reads the same values", async () => {
    // Started in 2000, so the host clock plays no part in what the script reads.
    const then = "2000-01-01T00:00:00Z";
    const engine = recordingEngine(then);
    const source = `import datetime
now = datetime.datetime.now()
utc = datetime.datetime.utcnow()
today = datetime.date.today()
await agent("echo/say", {"text": "stamp"}, {"key": "clock"})
from datetime import datetime as Clock
return {
    "now": now.timestamp(),
    "utc": utc.isoformat(),
    "today": today == now.date(),
    "later": Clock.now().timestamp(),
    "utcLater": Clock.utcnow().isoformat(),
    "wall": datetime.datetime.today().timestamp(),
}`;
    try {
      const first = await runAt(engine.url, source, then);
      const seconds = Date.parse(then) / 1000;
      expect(first).toEqual({
        now: seconds, utc: "2000-01-01T00:00:00", today: true,
        later: seconds + 2, utcLater: "2000-01-01T00:00:02", wall: seconds + 2,
      });
      // A restart replays the recorded call, so the same values come back.
      expect(await runAt(engine.url, source, then)).toEqual(first);
    } finally {
      engine.close();
    }
  });

  test("a sleep is paced by the host clock, not the seeded script clock", async () => {
    // The run started ten seconds before this runner. Real timers on purpose:
    // the pacing of the wait is the behavior under test, and a fake clock would hide the lag (D-Q3).
    const due = new Date(Date.now() + 300).toISOString();
    const outcomes = [
      { stepPath: "./0", done: false, dueAt: due },
      { stepPath: "./0", done: true, output: {}, completedAt: due },
    ];
    let seen = 0;
    const server = Bun.serve({ port: 0, async fetch() {
      seen += 1;
      return Response.json(outcomes[Math.min(seen, outcomes.length) - 1]);
    } });
    const began = Date.now();
    try {
      await runAt(`http://127.0.0.1:${server.port}`, 'await sleep("300ms")\nreturn {}',
        new Date(Date.now() - 10_000).toISOString());
      const waited = Date.now() - began;
      expect(waited).toBeGreaterThanOrEqual(250);
      expect(waited).toBeLessThan(2000);
    } finally {
      server.stop(true);
    }
  });

  test("a run canceled under the runner ends the script canceled, not failed", async () => {
    // The engine answers 409 once the run is terminal (D-Q6).
    const server = Bun.serve({ port: 0, fetch: () => new Response(
      JSON.stringify({ type: "https://daimyo.home.shdr.ch/errors/conflict", status: 409,
        code: "run-terminal",
        detail: "workflow run run is canceled, which is terminal" }),
      { status: 409, headers: { "content-type": "application/problem+json" } },
    ) });
    try {
      await expect(runAt(`http://127.0.0.1:${server.port}`, 'await sleep("1s")', "2026-10-11T00:00:00Z"))
        .rejects.toBeInstanceOf(TaskCanceled);
    } finally {
      server.stop(true);
    }
  });

  test("Python exposes structured ScriptCallError and treats non-terminal 409 as failure", async () => {
    const server = Bun.serve({
      port: 0,
      async fetch(req) {
        const body = (await req.json()) as { call?: { agent?: string } };
        if (body.call?.agent === "not-ready") {
          return new Response(
            JSON.stringify({
              type: "https://daimyo.home.shdr.ch/errors/revision-not-ready",
              status: 409,
              detail: "revision is not ready",
            }),
            { status: 409, headers: { "content-type": "application/problem+json" } },
          );
        }
        return new Response(
          JSON.stringify({
            type: "https://daimyo.home.shdr.ch/errors/invalid-input",
            status: 422,
            code: "schema-error",
            failureReason: "schema",
            taskState: "failed",
            errors: [{ path: "/x", message: "bad input" }],
            detail: "the agent call failed",
          }),
          { status: 422, headers: { "content-type": "application/problem+json" } },
        );
      },
    });
    try {
      const result = await runAt(
        `http://127.0.0.1:${server.port}`,
        [
          "try:",
          '    await agent("echo/say", {})',
          "except ScriptCallError as err:",
          '    captured = {"status": err.status, "kind": err.kind, "code": err.code, "failureReason": err.failure_reason, "taskState": err.task_state}',
          "try:",
          '    await agent("not-ready/say", {})',
          "except ScriptCallError as err:",
          '    captured["conflictKind"] = err.kind',
          "return captured",
        ].join("\n"),
        "2026-10-11T00:00:00Z",
      );
      expect(result).toEqual({
        status: 422,
        kind: "invalid-input",
        code: "schema-error",
        failureReason: "schema",
        taskState: "failed",
        conflictKind: "revision-not-ready",
      });
    } finally {
      server.stop(true);
    }
  });
});

describe("Python transient failures", () => {
  test("a script call answered 503 twice is retried until it succeeds", async () => {
    // The engine is restarting: its first two answers are 503s (K-D2-2).
    let seen = 0;
    const server = Bun.serve({ port: 0, fetch() {
      seen += 1;
      if (seen <= 2) return new Response("unavailable", { status: 503 });
      return Response.json({ stepPath: "./1", done: true, output: { ok: true } });
    } });
    const saved = { ...retryPolicy };
    Object.assign(retryPolicy, { baseMs: 1, capMs: 2 });
    try {
      expect(await runAt(`http://127.0.0.1:${server.port}`, 'return await agent("echo/say", {}, {"key": "k"})', "2026-10-11T00:00:00Z"))
        .toEqual({ ok: true });
      expect(seen).toBe(3);
    } finally {
      Object.assign(retryPolicy, saved);
      server.stop(true);
    }
  });
});

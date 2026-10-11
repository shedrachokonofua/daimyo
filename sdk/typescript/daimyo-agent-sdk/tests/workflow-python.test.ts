import { describe, expect, test } from "bun:test";
import { runPythonScript } from "../src/workflow-runner.ts";

const scope = { org: "qa", project: "qa" };
const calls = "/v1/orgs/qa/projects/qa/workflow-runs/script-calls";
function run(source: string, phases?: string[]) {
  return runPythonScript(scope, {
    workflowRunId: "run", language: "python", source, phases,
    concurrency: 2, input: { text: "hi" }, seed: "seed", startedAt: "2026-10-11T00:00:00Z",
  });
}

describe("Python workflows", () => {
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
      expect(seen.map(({ site }) => site)).toEqual([
        { phase: "fan", index: 0 }, { phase: "fan", index: 1 },
        { phase: "fan", index: 2 }, { phase: "fan.nested", index: 0 },
        { phase: "fan", index: 3 },
      ]);
      expect(seen[0]!.call).toEqual({ kind: "agent", agent: "echo", operation: "say", input: 0, endpoint: "stable", timeout: "1m" });
      expect(seen[3]!.call).toEqual({ kind: "sleep", duration: "5s" });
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

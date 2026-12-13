import { afterEach, expect, test } from "bun:test";
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Agent } from "../src/agent.ts";
import { effectiveOperationHarness, parseHarnessConfig } from "../src/harness/config.ts";
import { createDriver, type ModelLimits } from "../src/harness/drivers.ts";
import { createHarnessAgent } from "../src/harness/runner.ts";

const roots: string[] = [];
const agents: Agent[] = [];

afterEach(async () => {
  await Promise.all(agents.splice(0).map((agent) => agent.shutdown()));
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
});

function makeRoot(prefix: string): string {
  const root = mkdtempSync(join(tmpdir(), prefix));
  roots.push(root);
  return root;
}

test("effectiveOperationHarness resolves task <- operation <- agent reasoningEffort", () => {
  const config = parseHarnessConfig({
    harness: {
      kind: "omp",
      model: "main",
      reasoningEffort: "low",
      tools: { bash: false, files: false, web: false },
      operations: [
        { name: "plain", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false },
        {
          name: "deep",
          inputSchema: { type: "object" },
          outputSchema: { type: "object" },
          structured: false,
          harness: { reasoningEffort: "medium" },
        },
      ],
    },
  });
  expect(effectiveOperationHarness(config, config.operations[0]!).reasoningEffort).toBe("low");
  expect(effectiveOperationHarness(config, config.operations[1]!).reasoningEffort).toBe("medium");
  expect(effectiveOperationHarness(config, config.operations[1]!, { reasoningEffort: "high" }).reasoningEffort).toBe("high");
});

test("parseHarnessConfig rejects empty reasoningEffort", () => {
  expect(() =>
    parseHarnessConfig({
      harness: {
        kind: "claude-code",
        model: "main",
        reasoningEffort: "   ",
        tools: { bash: false, files: false, web: false },
        operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
      },
    }),
  ).toThrow(/reasoningEffort/);
});

test("claude-code driver passes --effort once when specified and omits it when absent", () => {
  const root = makeRoot("daimyo-claude-effort-");
  const base = parseHarnessConfig({
    harness: {
      kind: "claude-code",
      model: "claude-sonnet",
      tools: { bash: false, files: false, web: false },
      operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
    },
  });
  const driver = createDriver({ config: base, stateDir: root, workspace: root, modelBaseUrl: "http://127.0.0.1/v1", mcpServers: [], env: {} });
  driver.prepare();

  const omitted = driver.invocation({ prompt: "hi", persist: false }).argv;
  expect(omitted).not.toContain("--effort");

  const withEffort = driver.invocation({ prompt: "hi", persist: false, reasoningEffort: "high" }).argv;
  const occurrences = withEffort.filter((arg) => arg === "--effort");
  expect(occurrences).toHaveLength(1);
  expect(withEffort[withEffort.indexOf("--effort") + 1]).toBe("high");
});

test("omp driver passes --thinking once and derives models.yml reasoning flag from capability or effort", () => {
  const root = makeRoot("daimyo-omp-effort-");
  const config = parseHarnessConfig({
    harness: {
      kind: "omp",
      model: "main",
      tools: { bash: false, files: false, web: false },
      operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
    },
  });
  const limits = new Map<string, ModelLimits>([["capable", { reasoning: true }]]);
  const driver = createDriver({
    config,
    stateDir: root,
    workspace: root,
    modelBaseUrl: "http://127.0.0.1/v1",
    modelLimits: limits,
    mcpServers: [],
    env: {},
  });
  driver.prepare();

  const omitted = driver.invocation({ prompt: "hi", persist: false }).argv;
  expect(omitted).not.toContain("--thinking");
  expect(readFileSync(join(root, "omp", "models.yml"), "utf-8")).toContain("reasoning: false");

  const withEffort = driver.invocation({ prompt: "hi", persist: false, reasoningEffort: "medium" }).argv;
  expect(withEffort.filter((arg) => arg === "--thinking")).toHaveLength(1);
  expect(withEffort[withEffort.indexOf("--thinking") + 1]).toBe("medium");
  expect(readFileSync(join(root, "omp", "models.yml"), "utf-8")).toContain("reasoning: true");

  // Capable model from gateway metadata MUST stay reasoning: false when no effort is configured (round 2 §1.6).
  driver.invocation({ prompt: "hi", persist: false, model: "capable" });
  const ymlWithoutEffort = readFileSync(join(root, "omp", "models.yml"), "utf-8");
  const capableSection = ymlWithoutEffort.slice(ymlWithoutEffort.indexOf('id: "capable"'));
  expect(capableSection).toContain("reasoning: false");

  // Once effort IS explicitly configured on that capable model, reasoning becomes true.
  driver.invocation({ prompt: "hi", persist: false, model: "capable", reasoningEffort: "high" });
  const ymlWithEffort = readFileSync(join(root, "omp", "models.yml"), "utf-8");
  const capableEnabled = ymlWithEffort.slice(ymlWithEffort.indexOf('id: "capable"'));
  expect(capableEnabled).toContain("reasoning: true");
});

test("session runner respawns CLI with --resume when reasoningEffort changes across turns", async () => {
  const root = makeRoot("daimyo-effort-session-");
  const logFile = join(root, "invocations.jsonl");
  const fakeClaude = join(root, "fake-claude.ts");
  writeFileSync(
    fakeClaude,
    `#!/usr/bin/env bun
import { appendFileSync } from "node:fs";
import { createInterface } from "node:readline";
appendFileSync(${JSON.stringify(logFile)}, JSON.stringify(process.argv.slice(2)) + "\\n");
console.log(JSON.stringify({ type: "system", subtype: "init", session_id: "native-sess-1" }));
const rl = createInterface({ input: process.stdin });
for await (const line of rl) {
  if (!line.trim()) continue;
  const msg = JSON.parse(line);
  if (msg.type === "user") {
    console.log(JSON.stringify({ type: "assistant", message: { content: [{ type: "text", text: "ok" }] } }));
    console.log(JSON.stringify({ type: "result", subtype: "success", session_id: "native-sess-1", result: "ok" }));
  }
}
`,
  );
  chmodSync(fakeClaude, 0o755);

  const config = parseHarnessConfig({
    harness: {
      kind: "claude-code",
      model: "claude-sonnet",
      reasoningEffort: "low",
      tools: { bash: false, files: false, web: false },
      operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
    },
  });
  const agent = createHarnessAgent({
    config,
    workspace: root,
    stateDir: join(root, "state"),
    modelBaseUrl: "http://127.0.0.1:1/v1",
    mcpServers: [],
    binary: fakeClaude,
    env: { PATH: process.env["PATH"], HOME: root },
  });
  agents.push(agent);

  let turn = 0;
  const send = async (id: string, reasoningEffort?: string) => {
    turn += 1;
    const req = new Request("http://local/", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id,
        method: "message/stream",
        params: {
          message: {
            kind: "message",
            role: "user",
            messageId: id,
            parts: [
              {
                kind: "data",
                data: {
                  operation: "ask",
                  input: { prompt: "ping" },
                  task: {
                    id,
                    org: "org",
                    project: "proj",
                    agent: "a",
                    revision: "r-1",
                    configVersion: 0,
                    deadline: new Date(Date.now() + 60_000).toISOString(),
                    trigger: { kind: "api", by: "user:test" },
                    ...(reasoningEffort !== undefined ? { reasoningEffort } : {}),
                    session: { id: "sess-1", turn, resumed: false, history: [] },
                  },
                },
              },
            ],
          },
        },
      }),
    });
    const res = await agent.fetch(req);
    expect(res.status).toBe(200);
    await res.text();
  };

  // Turn 1: agent default ("low")
  await send("01J9Z8ABCDEFGHJKMNPQRSTV1");
  // Turn 2: same effort ("low") -> reuses existing hot CLI process
  await send("01J9Z8ABCDEFGHJKMNPQRSTV2", "low");
  // Turn 3: different effort ("high") -> must respawn CLI with --effort high and --resume
  await send("01J9Z8ABCDEFGHJKMNPQRSTV3", "high");

  const spawns = readFileSync(logFile, "utf-8")
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line) as string[]);
  expect(spawns).toHaveLength(2);
  expect(spawns[0]![spawns[0]!.indexOf("--effort") + 1]).toBe("low");
  expect(spawns[1]![spawns[1]!.indexOf("--effort") + 1]).toBe("high");
  expect(spawns[1]).toContain("--resume");
});

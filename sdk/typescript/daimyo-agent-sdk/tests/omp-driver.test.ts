import { afterEach, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseHarnessConfig } from "../src/harness/config.ts";
import { createDriver } from "../src/harness/drivers.ts";
const roots: string[] = [];
afterEach(() => { for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true }); });
for (const enabled of [false, true]) for (const persist of [false, true]) {
  test("omp root completion deferral opt-in enabled=" + enabled + " persist=" + persist, () => {
    const root = mkdtempSync(join(tmpdir(), "omp-driver-origin-")); roots.push(root);
    const config = parseHarnessConfig({ harness: {
      kind: "omp", model: "test", tools: { bash: true, files: false, web: false },
      ...(enabled ? { backgroundJobs: { enabled: true, budgetUsd: 1 } } : {}),
      operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
    } });
    const driver = createDriver({ config, stateDir: root, workspace: root, modelBaseUrl: "http://127.0.0.1/v1", mcpServers: [], env: { DAIMYO_JOB_GENERATION: "engine-generation" } });
    driver.prepare();
    const invocation = driver.invocation({ prompt: "run", persist });
    expect(invocation.env["DAIMYO_JOB_GENERATION"]).toBe(enabled && persist ? "engine-generation" : undefined);
    expect(invocation.argv[invocation.argv.indexOf("--tools") + 1]).toBe("task,wait,bash,eval");
  });
}

function ompTools(tools: Record<string, unknown>): string[] {
  const root = mkdtempSync(join(tmpdir(), "omp-driver-tools-")); roots.push(root);
  const config = parseHarnessConfig({ harness: {
    kind: "omp", model: "test", tools,
    operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false }],
  } });
  const driver = createDriver({ config, stateDir: root, workspace: root, modelBaseUrl: "http://127.0.0.1/v1", mcpServers: [], env: {} });
  driver.prepare();
  const argv = driver.invocation({ prompt: "run", persist: false }).argv;
  return (argv[argv.indexOf("--tools") + 1] ?? "").split(",");
}

// `eval` runs arbitrary code in the bash sandbox, so it is enabled exactly when the bash group is.
test("omp --tools lists eval exactly when the bash group is enabled", () => {
  expect(ompTools({ bash: true, files: false, web: false })).toEqual(["task", "wait", "bash", "eval"]);
  expect(ompTools({ bash: { policy: "ask" }, files: true, web: true })).toEqual(["task", "wait", "bash", "eval", "read", "write", "edit", "glob", "grep", "web_search"]);
  expect(ompTools({ bash: false, files: true, web: false })).toEqual(["task", "wait", "read", "write", "edit", "glob", "grep"]);
  expect(ompTools({ bash: { policy: "deny" }, files: true, web: true })).toEqual(["task", "wait", "read", "write", "edit", "glob", "grep", "web_search"]);
});

/**
 * omp task-agent definitions (spec §6.3): `harness.agents` carries the text
 * of each bundle `agents/<name>.md`; the omp driver writes them where omp
 * discovers user agents (`$HOME/.omp/agent/agents`) so one overrides the
 * bundled agent of the same name, and clears them when the spec drops them.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { existsSync, mkdtempSync, readFileSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseHarnessConfig } from "../src/harness/config.ts";
import { createDriver } from "../src/harness/drivers.ts";

const roots: string[] = [];
afterEach(() => { for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true }); });

const SCOUT = "---\nname: scout\ndescription: Scout with a shell\ntools: read, grep, bash\n---\nCompute it.";

function config(kind: string, agents?: unknown) {
  return parseHarnessConfig({
    harness: {
      kind,
      model: "moira/strong",
      tools: { bash: true, files: true, web: false },
      ...(agents === undefined ? {} : { agents }),
      operations: [{ name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" } }],
    },
  });
}

function prepare(stateDir: string, harness: ReturnType<typeof config>, env: Record<string, string> = {}): void {
  createDriver({
    config: harness,
    stateDir,
    workspace: stateDir,
    modelBaseUrl: "http://127.0.0.1/v1",
    mcpServers: [],
    env,
  }).prepare();
}

describe("harness.agents config", () => {
  test("parses name -> markdown and defaults to none", () => {
    expect(config("omp", { scout: SCOUT }).agents).toEqual({ scout: SCOUT });
    expect(config("omp").agents).toEqual({});
  });

  test("rejects non-string text, path-like names and other harness kinds", () => {
    expect(() => config("omp", { scout: 3 })).toThrow("agents.scout must be a string");
    expect(() => config("omp", { "../scout": SCOUT })).toThrow("single path segment");
    expect(() => config("omp", ["scout"])).toThrow("agents must be an object");
    expect(() => config("claude-code", { scout: SCOUT })).toThrow("only supported by the omp harness");
  });
});

describe("omp driver agents", () => {
  test("prepare writes agents/<name>.md under the CLI's home and clears dropped ones", () => {
    const stateDir = mkdtempSync(join(tmpdir(), "daimyo-omp-agents-"));
    roots.push(stateDir);
    // The runner points the CLI's HOME at `<stateDir>/home`.
    const home = join(stateDir, "home");
    const agentsDir = join(home, ".omp", "agent", "agents");

    prepare(stateDir, config("omp", { scout: SCOUT, reviewer: "---\nname: reviewer\n---\nx" }), { HOME: home });
    expect(readFileSync(join(agentsDir, "scout.md"), "utf8")).toBe(SCOUT);
    expect(readdirSync(agentsDir).sort()).toEqual(["reviewer.md", "scout.md"]);

    // A second prepare with `reviewer` dropped removes its file.
    prepare(stateDir, config("omp", { scout: SCOUT }), { HOME: home });
    expect(readdirSync(agentsDir)).toEqual(["scout.md"]);

    // No agents at all: nothing is left behind.
    prepare(stateDir, config("omp"), { HOME: home });
    expect(existsSync(agentsDir)).toBe(false);
  });

  test("without a HOME in the driver env the agents go under the state dir's home", () => {
    const stateDir = mkdtempSync(join(tmpdir(), "daimyo-omp-agents-"));
    roots.push(stateDir);
    prepare(stateDir, config("omp", { scout: SCOUT }));
    expect(readFileSync(join(stateDir, "home", ".omp", "agent", "agents", "scout.md"), "utf8")).toBe(SCOUT);
  });
});

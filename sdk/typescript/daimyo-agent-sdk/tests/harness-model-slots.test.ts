/**
 * Model-slot tests (spec §6.3): each driver that supports slots maps them to
 * the pinned CLI's documented dials — Claude Code env vars and omp's
 * models.yml/config.yml — and leaves an unset slot on the main alias.
 */
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseHarnessConfig, type HarnessConfig, type HarnessKind } from "../src/harness/config.ts";
import { createDriver, type ModelLimits } from "../src/harness/drivers.ts";

let dir: string;

function config(kind: HarnessKind, models?: HarnessConfig["models"]): HarnessConfig {
  return parseHarnessConfig({
    harness: {
      kind,
      model: "moira/strong",
      ...(models === undefined ? {} : { models }),
      tools: { bash: true, files: true, web: true },
      operations: [
        { name: "ask", inputSchema: { type: "object" }, outputSchema: { type: "object" }, structured: false },
      ],
    },
  });
}

function prepare(kind: HarnessKind, models?: HarnessConfig["models"], modelLimits?: Map<string, ModelLimits>) {
  const driver = createDriver({
    config: config(kind, models),
    stateDir: dir,
    workspace: dir,
    modelBaseUrl: "http://127.0.0.1:15001/v1",
    modelLimits,
    mcpServers: [],
    env: {},
  });
  driver.prepare();
  return driver;
}

const ompConfigYml = () => readFileSync(join(dir, "omp", "config.yml"), "utf-8");

const modelsYml = () => readFileSync(join(dir, "omp", "models.yml"), "utf-8");

function envModelSlots(models?: HarnessConfig["models"]): Record<string, string | undefined> {
  const driver = prepare("claude-code", models);
  return driver.invocation({ prompt: "hi", persist: false }).env;
}

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "daimyo-model-slots-"));
});

afterEach(() => {
  rmSync(dir, { recursive: true, force: true });
});

describe("claude-code model slots", () => {
  test("tiles the main alias when no slot is set", () => {
    const env = envModelSlots();
    expect(env["ANTHROPIC_MODEL"]).toBe("moira/strong");
    expect(env["ANTHROPIC_DEFAULT_OPUS_MODEL"]).toBe("moira/strong");
    expect(env["ANTHROPIC_DEFAULT_SONNET_MODEL"]).toBe("moira/strong");
    expect(env["ANTHROPIC_DEFAULT_HAIKU_MODEL"]).toBe("moira/strong");
    expect(env["ANTHROPIC_SMALL_FAST_MODEL"]).toBe("moira/strong");
    expect(env["CLAUDE_CODE_SUBAGENT_MODEL"]).toBe("moira/strong");
  });

  test("maps slots to the documented env vars", () => {
    const env = envModelSlots({ small: "moira/smol", subagent: "moira/sub" });
    expect(env["ANTHROPIC_MODEL"]).toBe("moira/strong");
    expect(env["ANTHROPIC_DEFAULT_OPUS_MODEL"]).toBe("moira/strong");
    expect(env["ANTHROPIC_DEFAULT_SONNET_MODEL"]).toBe("moira/strong");
    expect(env["ANTHROPIC_DEFAULT_HAIKU_MODEL"]).toBe("moira/smol");
    expect(env["ANTHROPIC_SMALL_FAST_MODEL"]).toBe("moira/smol");
    expect(env["CLAUDE_CODE_SUBAGENT_MODEL"]).toBe("moira/sub");
  });
});

describe("harness config model slots", () => {
  test("rejects an unknown slot", () => {
    expect(() =>
      config("claude-code", { small: "moira/smol", skript: "moira/x" } as Record<string, string>)
    ).toThrow('harness config: unknown model slot "skript"');
  });

  test("rejects a non-string slot", () => {
    expect(() => config("claude-code", { small: 42 } as unknown as Record<string, string>)).toThrow(
      "harness config: models.small must be a string",
    );
  });
});

describe("omp model slots", () => {
  test("pins every role and compaction to the main alias when unset", () => {
    prepare("omp");
    const models = modelsYml();
    const entries = models.split("\n").filter((line) => line.includes(" - id:"));
    expect(entries).toHaveLength(1);
    expect(models).toContain('- id: "moira/strong"');
    expect(models).toContain('compactionModel: "daimyo/moira/strong"');
    // omp's 16,384 default for undeclared models truncated long answers.
    expect(models).toContain("maxTokens: 65536");
    // omp's default of 5 for an unlisted provider evicted an image on every screenshot.
    expect(models).toContain("imageCountBudget: 10");
    const roles = readFileSync(join(dir, "omp", "config.yml"), "utf-8");
    expect(roles).toContain('smol: "daimyo/moira/strong"');
    expect(roles).toContain('task: "daimyo/moira/strong"');
  });

  test("maps slots to roles and compactionModel", () => {
    const driver = prepare("omp", {
      small: "moira/smol",
      subagent: "moira/sub",
      compaction: "moira/compact",
    });
    const models = modelsYml();
    expect(models).toContain('- id: "moira/strong"');
    expect(models).toContain('- id: "moira/smol"');
    expect(models).toContain('- id: "moira/sub"');
    expect(models).toContain('- id: "moira/compact"');
    expect(models).toContain('compactionModel: "daimyo/moira/compact"');
    const roles = readFileSync(join(dir, "omp", "config.yml"), "utf-8");
    expect(roles).toContain('smol: "daimyo/moira/smol"');
    expect(roles).toContain('task: "daimyo/moira/sub"');
    const invocation = driver.invocation({ prompt: "hi", persist: false });
    expect(invocation.argv.join(" ")).toContain("--model daimyo/moira/strong");
  });

  // Incident: routeway/glm-5.3-flash-uncensored (window 262,144, no output cap) was asked for 65,536
  // output tokens while omp's default reserve let input reach 199,817.
  test("known window: writes contextWindow and a fixed compaction trigger below window - maxTokens", () => {
    prepare("omp", undefined, new Map([["moira/strong", { contextWindow: 262_144 }]]));
    const models = modelsYml();
    expect(models).toContain("contextWindow: 262144");
    expect(models).toContain("maxTokens: 65536");
    const trigger = 262_144 - 65_536 - 24_576;
    expect(ompConfigYml()).toContain(`compaction:\n  modelThresholds:\n    "daimyo/moira/strong": "f${trigger}"`);
    expect(trigger).toBeLessThan(196_608);
  });

  test("an output cap below 65,536 clamps maxTokens and moves the trigger", () => {
    prepare("omp", undefined, new Map([["moira/strong", { contextWindow: 272_000, maxOutputTokens: 32_000 }]]));
    expect(modelsYml()).toContain("maxTokens: 32000");
    expect(ompConfigYml()).toContain(`"daimyo/moira/strong": "f${272_000 - 32_000 - 24_576}"`);
  });

  test("an output cap above 65,536 leaves the request at 65,536", () => {
    prepare("omp", undefined, new Map([["moira/strong", { contextWindow: 272_000, maxOutputTokens: 128_000 }]]));
    expect(modelsYml()).toContain("maxTokens: 65536");
    expect(ompConfigYml()).toContain(`"daimyo/moira/strong": "f${272_000 - 65_536 - 24_576}"`);
  });

  test("an output cap without a window clamps maxTokens and writes no threshold", () => {
    prepare("omp", undefined, new Map([["moira/strong", { maxOutputTokens: 8_192 }]]));
    expect(modelsYml()).toContain("maxTokens: 8192");
    expect(modelsYml()).not.toContain("contextWindow");
    expect(ompConfigYml()).not.toContain("compaction");
  });

  test("unknown limits leave the generated files unchanged", () => {
    prepare("omp");
    const withoutLimits = [modelsYml(), ompConfigYml()];
    rmSync(join(dir, "omp"), { recursive: true });
    prepare("omp", undefined, new Map());
    expect([modelsYml(), ompConfigYml()]).toEqual(withoutLimits);
    expect(withoutLimits[0]).not.toContain("contextWindow");
    expect(withoutLimits[1]).not.toContain("compaction");
  });

  test("limits apply per alias, including slot aliases", () => {
    prepare("omp", { subagent: "moira/sub" }, new Map([["moira/sub", { contextWindow: 100_000 }]]));
    const config = ompConfigYml();
    expect(config).toContain('"daimyo/moira/sub": "f50000"');
    expect(config).not.toContain('"daimyo/moira/strong": "f');
  });

  test("a window smaller than the reservation floors the trigger at half the window", () => {
    prepare("omp", undefined, new Map([["moira/strong", { contextWindow: 64_000 }]]));
    expect(ompConfigYml()).toContain('"daimyo/moira/strong": "f32000"');
  });
});

describe("omp MCP discovery", () => {
  // Incident: omp's 250 ms default builds the first prompt from the servers that answered in time, so
  // sessions listed a partial `xd://` roster and called devices that mounted seconds later. The wait
  // stays under the engine's 30 s job-control timeout, which spans the CLI's whole startup.
  test("config.yml gives omp 20 s to discover the granted MCP servers before the first prompt", () => {
    prepare("omp");
    expect(ompConfigYml()).toContain("mcp:\n  startupTimeoutMs: 20000\n");
  });
});

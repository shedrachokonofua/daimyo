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
import { createDriver } from "../src/harness/drivers.ts";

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

function prepare(kind: HarnessKind, models?: HarnessConfig["models"]) {
  const driver = createDriver({
    config: config(kind, models),
    stateDir: dir,
    workspace: dir,
    modelBaseUrl: "http://127.0.0.1:15001/v1",
    mcpServers: [],
    env: {},
  });
  driver.prepare();
  return driver;
}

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
});

test("codex config pins the main alias without secondary slots", () => {
  const driver = prepare("codex");
  const invocation = driver.invocation({ prompt: "hi", persist: false });
  expect(invocation.env["CODEX_HOME"]).toBe(join(dir, "codex"));
  const config = readFileSync(join(dir, "codex", "config.toml"), "utf-8");
  expect(config).toContain('model = "moira/strong"');
  expect(config).toContain('model_provider = "daimyo"');
});

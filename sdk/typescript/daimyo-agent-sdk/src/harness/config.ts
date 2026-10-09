/**
 * The harness config a declarative agent's revision pins (spec §6.3).
 *
 * The controller renders it into the revision's bundle, so the runner reads
 * it from `DAIMYO_CONFIG` as `{"harness": {...}}`. See
 * `crates/daimyo-config/src/harness.rs` for the producer.
 */

/** The coding-agent CLI the harness runs. */
export type HarnessKind = "claude-code" | "codex" | "omp";

/** Built-in tool groups the agent enables; everything else stays off. */
export type HarnessTools = { bash: boolean; files: boolean; web: boolean };

/** One served operation with its resolved schemas. */
export type HarnessOperation = {
  name: string;
  inputSchema: Record<string, unknown>;
  outputSchema: Record<string, unknown>;
  /** The agent declared an output schema: the harness must answer in JSON. */
  structured: boolean;
  /** CEL over `input` producing the prompt; absent means `input.prompt`. */
  promptTemplate?: string;
};

/** The rendered harness config. */
export type HarnessConfig = {
  kind: HarnessKind;
  /** Model alias the model grant resolves (LiteLLM). */
  model: string;
  systemPrompt?: string;
  /** Skill name → relative path → file text; each has a `SKILL.md`. */
  skills: Record<string, Record<string, string>>;
  tools: HarnessTools;
  maxTurns?: number;
  operations: HarnessOperation[];
};

const KINDS: readonly HarnessKind[] = ["claude-code", "codex", "omp"];

function object(value: unknown, what: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`harness config: ${what} must be an object`);
  }
  return value as Record<string, unknown>;
}

function string(value: unknown, what: string): string {
  if (typeof value !== "string") throw new Error(`harness config: ${what} must be a string`);
  return value;
}

/** Validates the `{"harness": {...}}` bundle; throws on any mismatch. */
export function parseHarnessConfig(bundle: unknown): HarnessConfig {
  const harness = object(object(bundle, "the bundle")["harness"], "harness");
  const kind = string(harness["kind"], "kind");
  if (!KINDS.includes(kind as HarnessKind)) throw new Error(`harness config: unknown kind ${JSON.stringify(kind)}`);

  const tools = object(harness["tools"] ?? {}, "tools");
  const skills: Record<string, Record<string, string>> = {};
  for (const [name, files] of Object.entries(object(harness["skills"] ?? {}, "skills"))) {
    const entries: Record<string, string> = {};
    for (const [path, text] of Object.entries(object(files, `skills.${name}`))) {
      entries[path] = string(text, `skills.${name}.${path}`);
    }
    skills[name] = entries;
  }

  const operations = harness["operations"];
  if (!Array.isArray(operations) || operations.length === 0) {
    throw new Error("harness config: operations must be a non-empty list");
  }
  const maxTurns = harness["maxTurns"];
  if (maxTurns !== undefined && (typeof maxTurns !== "number" || !Number.isInteger(maxTurns) || maxTurns < 1)) {
    throw new Error("harness config: maxTurns must be a positive integer");
  }
  const systemPrompt = harness["systemPrompt"];
  return {
    kind: kind as HarnessKind,
    model: string(harness["model"], "model"),
    systemPrompt: systemPrompt === undefined ? undefined : string(systemPrompt, "systemPrompt"),
    skills,
    tools: { bash: tools["bash"] === true, files: tools["files"] === true, web: tools["web"] === true },
    maxTurns: maxTurns as number | undefined,
    operations: operations.map((raw, index) => {
      const op = object(raw, `operations[${index}]`);
      const template = op["promptTemplate"];
      return {
        name: string(op["name"], `operations[${index}].name`),
        inputSchema: object(op["inputSchema"], `operations[${index}].inputSchema`),
        outputSchema: object(op["outputSchema"], `operations[${index}].outputSchema`),
        structured: op["structured"] === true,
        promptTemplate: template === undefined ? undefined : string(template, `operations[${index}].promptTemplate`),
      };
    }),
  };
}

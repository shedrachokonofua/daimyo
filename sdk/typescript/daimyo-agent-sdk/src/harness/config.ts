/**
 * The harness config a declarative agent's revision pins (spec §6.3).
 *
 * The controller renders it into the revision's bundle, so the runner reads
 * it from `DAIMYO_CONFIG` as `{"harness": {...}}`. See
 * `crates/daimyo-config/src/harness.rs` for the producer.
 *
 * Built-in tool groups carry a permission policy (§9.4): `false` leaves the
 * group off, `true` enables it allowed, and `{policy, when?}` enables it with
 * `allow`, `deny`, `ask` or `auto`. The runner turns each group into CLI
 * flags — a denied group's tools are not given to the CLI at all, and an
 * `ask`/`auto` group goes through the sidecar's decision endpoint, which the
 * CLI's native permission hook calls.
 */

/** The agent harness runtime the agent runs on. */
export type HarnessKind = "claude-code" | "omp" | "strands" | "agy";

/** The policy a built-in tool group carries (§9.4). */
export type ToolPolicyName = "allow" | "deny" | "ask" | "auto";

/** The built-in tool groups (§6.3). */
export type ToolGroup = "bash" | "files" | "web";

/** One group's setting as the bundle carries it (§9.4). */
export type HarnessToolSetting = boolean | { policy: ToolPolicyName; when?: string };

/** Built-in tool groups the agent enables; everything else stays off. */
export type HarnessTools = Record<ToolGroup, HarnessToolSetting> & { askUser?: boolean };

/** A group resolved to what the runner needs: whether the CLI gets it, and
 * the policy the sidecar's decision endpoint applies to its calls (§9.4). */
export type ResolvedTool = { enabled: boolean; policy: ToolPolicyName };

/** Every group resolved, keyed by group name. */
export type ResolvedTools = Record<ToolGroup, ResolvedTool>;

/** The tool policies a `when` rule may carry (§9.4). */
const POLICIES: readonly ToolPolicyName[] = ["allow", "deny", "ask", "auto"];

/** The built-in groups, in declaration order. */
export const TOOL_GROUPS: readonly ToolGroup[] = ["bash", "files", "web"];

/** One model slot a harness can point at another alias (§6.3): the CLI's own
 * lightweight calls, its delegated sub-agents and context compaction. */
export type HarnessModelSlot = "small" | "subagent" | "compaction";

/** The harness's model slots (§6.3): each alias is granted with the main model. */
export type HarnessModelSlots = Partial<Record<HarnessModelSlot, string>>;

/** The model slots, in declaration order. */
export const MODEL_SLOTS: readonly HarnessModelSlot[] = ["small", "subagent", "compaction"];

/** Per-operation harness overrides rendered from `OperationSpec.harness`. */
export type OperationHarnessOverride = {
  model?: string;
  reasoningEffort?: string;
  temperature?: number;
  maxTurns?: number;
  skills?: string[];
};

/** One served operation with its resolved schemas. */
export type HarnessOperation = {
  name: string;
  inputSchema: Record<string, unknown>;
  outputSchema: Record<string, unknown>;
  /** The agent declared an output schema: the harness must answer in JSON. */
  structured: boolean;
  /** CEL over `input` producing the prompt; absent means `input.prompt`. */
  promptTemplate?: string;
  /** Per-operation harness overrides layered over the agent-level harness defaults. */
  harness?: OperationHarnessOverride;
};

/** How `systemPrompt` combines with the harness CLI's built-in prompt. */
export type SystemPromptMode = "append" | "replace";

/** The rendered harness config. */
export type HarnessConfig = {
  kind: HarnessKind;
  /** Model alias the model grant resolves (LiteLLM). */
  model: string;
  /** Default reasoning effort for this agent (`omp`, `claude-code`). */
  reasoningEffort?: string;
  /** Model slots the revision pins (§6.3); unset slots stay on `model`. */
  models?: HarnessModelSlots;
  systemPrompt?: string;
  /** Whether `systemPrompt` appends to or replaces the built-in coding prompt (default `append`). */
  systemPromptMode?: SystemPromptMode;
  /** IANA timezone exposed as `TZ` to the harness process. */
  timezone?: string;
  /** Skill name → relative path → file text; each has a `SKILL.md`. */
  skills: Record<string, Record<string, string>>;
  /** Agent-level default skills when operations introduce op-only skills. */
  defaultSkills?: string[];
  /** omp task-agent definition name → markdown (`agents/<name>.md` of the bundle); omp only. */
  agents: Record<string, string>;
  tools: HarnessTools;
  /** Derived from the revision's MCP grants. Absent in older bundles. */
  requiredMcpServers?: string[];
  maxTurns?: number;
  /** Session background jobs the revision enables (§11a.9); absent is off. */
  backgroundJobs?: { enabled: true; budgetUsd: number };
  operations: HarnessOperation[];
};

/** Effective harness settings for one turn after applying `agent <- operation <- task`. */
export type EffectiveOperationHarness = {
  model: string;
  reasoningEffort?: string;
  maxTurns?: number;
  skills?: string[];
};

/** Resolves effective per-turn settings: `agent.harness <- operation.harness <- task.{model, reasoningEffort}`. */
export function effectiveOperationHarness(
  config: HarnessConfig,
  operation: HarnessOperation,
  task?: { model?: string; reasoningEffort?: string },
): EffectiveOperationHarness {
  const opHarness = operation.harness;
  return {
    model: task?.model ?? opHarness?.model ?? config.model,
    reasoningEffort: task?.reasoningEffort ?? opHarness?.reasoningEffort ?? config.reasoningEffort,
    maxTurns: opHarness?.maxTurns ?? config.maxTurns,
    skills: opHarness?.skills ?? config.defaultSkills,
  };
}

const KINDS: readonly HarnessKind[] = ["claude-code", "omp", "strands", "agy"];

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

/** Parses one group's setting: absent is off, a boolean is the toggle, and
 * an object carries the policy (§9.4). */
function toolSetting(value: unknown, what: string): HarnessToolSetting {
  if (value === undefined) return false;
  if (typeof value === "boolean") return value;
  const setting = object(value, `tools.${what}`);
  const policy = string(setting["policy"], `tools.${what}.policy`) as ToolPolicyName;
  const when = setting["when"];
  return {
    policy,
    when: when === undefined ? undefined : string(when, `tools.${what}.when`),
  };
}

/** Resolves one group's setting: `false` is off, `true` is on and allowed,
 * and a `deny` policy is off — the CLI never gets a denied tool (§9.4). */
export function resolveTool(setting: HarnessToolSetting, what: string): ResolvedTool {
  if (typeof setting === "boolean") return { enabled: setting, policy: "allow" };
  if (!POLICIES.includes(setting.policy)) {
    throw new Error(`harness config: tools.${what}.policy must be one of ${POLICIES.join(", ")}`);
  }
  return { enabled: setting.policy !== "deny", policy: setting.policy };
}

/** Every group of `tools` resolved (§9.4). */
export function resolveTools(tools: HarnessTools): ResolvedTools {
  return {
    bash: resolveTool(tools.bash, "bash"),
    files: resolveTool(tools.files, "files"),
    web: resolveTool(tools.web, "web"),
  };
}

/** Whether any enabled group's policy needs a per-call decision, so the
 * runner points the CLI's permission hook at the sidecar (§9.4).
 *
 * A group the agent leaves `allow` still goes through the hook when the
 * endpoint is there: an org-level policy can ask for a group the agent
 * allows, and only the sidecar's engine sees both levels. */
export function needsPermissionHook(tools: ResolvedTools): boolean {
  return TOOL_GROUPS.some((group) => tools[group].enabled && (tools[group].policy === "ask" || tools[group].policy === "auto"));
}

/** Whether any group carries a policy other than `allow`. Such a turn needs the sidecar's decision endpoint: the
 * endpoint enforces the group's policy, so the turn must not run without it (§9.4). */
export function needsPermissionEndpoint(tools: ResolvedTools): boolean {
  return TOOL_GROUPS.some((group) => tools[group].policy !== "allow");
}

/** Validates the `{"harness": {...}}` bundle; throws on any mismatch. */
export function parseHarnessConfig(bundle: unknown): HarnessConfig {
  const harness = object(object(bundle, "the bundle")["harness"], "harness");
  const kind = string(harness["kind"], "kind");
  if (!KINDS.includes(kind as HarnessKind)) throw new Error(`harness config: unknown kind ${JSON.stringify(kind)}`);

  const tools = object(harness["tools"] ?? {}, "tools");
  const askUser = tools["askUser"];
  if (askUser !== undefined && typeof askUser !== "boolean") throw new Error("harness config: tools.askUser must be boolean");
  const required = harness["requiredMcpServers"] ?? [];
  if (!Array.isArray(required)) throw new Error("harness config: requiredMcpServers must be an array");
  const requiredMcpServers = required.map((name, index) => string(name, `requiredMcpServers[${index}]`));
  const skills: Record<string, Record<string, string>> = {};
  for (const [name, files] of Object.entries(object(harness["skills"] ?? {}, "skills"))) {
    const entries: Record<string, string> = {};
    for (const [path, text] of Object.entries(object(files, `skills.${name}`))) {
      entries[path] = string(text, `skills.${name}.${path}`);
    }
    skills[name] = entries;
  }

  const agents: Record<string, string> = {};
  for (const [name, text] of Object.entries(object(harness["agents"] ?? {}, "agents"))) {
    if (name === "" || name === "." || name === ".." || /[/\\]/.test(name)) {
      throw new Error(`harness config: agents.${JSON.stringify(name)} is not a single path segment`);
    }
    agents[name] = string(text, `agents.${name}`);
  }
  if (kind !== "omp" && Object.keys(agents).length > 0) {
    throw new Error(`harness config: agents are only supported by the omp harness, not ${kind}`);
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
  const rawSystemPromptMode = harness["systemPromptMode"];
  let systemPromptMode: SystemPromptMode | undefined;
  if (rawSystemPromptMode !== undefined) {
    const mode = string(rawSystemPromptMode, "systemPromptMode");
    if (mode !== "append" && mode !== "replace") {
      throw new Error(`harness config: unknown systemPromptMode ${JSON.stringify(mode)}`);
    }
    if (mode === "replace" && kind !== "omp" && kind !== "strands") {
      throw new Error(`harness config: systemPromptMode "replace" is only supported by the omp and strands harnesses, not ${kind}`);
    }
    if (mode === "replace" && systemPrompt === undefined) {
      throw new Error('harness config: systemPromptMode "replace" requires systemPrompt');
    }
    systemPromptMode = mode;
  }
  const rawTimezone = harness["timezone"];
  let timezone: string | undefined;
  if (rawTimezone !== undefined) {
    const tz = string(rawTimezone, "timezone");
    if (tz.trim() === "") throw new Error("harness config: timezone must be a non-empty string");
    timezone = tz;
  }
  const rawReasoningEffort = harness["reasoningEffort"];
  let reasoningEffort: string | undefined;
  if (rawReasoningEffort !== undefined) {
    const effort = string(rawReasoningEffort, "reasoningEffort");
    if (effort.trim() === "") throw new Error("harness config: reasoningEffort must be a non-empty string");
    reasoningEffort = effort;
  }
  let models: HarnessModelSlots | undefined;
  if (harness["models"] !== undefined) {
    const slots = object(harness["models"], "models");
    const parsed: HarnessModelSlots = {};
    for (const [key, alias] of Object.entries(slots)) {
      if (!MODEL_SLOTS.includes(key as HarnessModelSlot)) {
        throw new Error(`harness config: unknown model slot ${JSON.stringify(key)}`);
      }
      parsed[key as HarnessModelSlot] = string(alias, `models.${key}`);
    }
    models = parsed;
  }
  const backgroundJobs = harness["backgroundJobs"];
  let parsedBackgroundJobs: HarnessConfig["backgroundJobs"];
  if (backgroundJobs !== undefined) {
    const setting = object(backgroundJobs, "backgroundJobs");
    if (setting["enabled"] !== true) throw new Error("harness config: backgroundJobs.enabled must be true when present");
    const budgetUsd = setting["budgetUsd"];
    if (typeof budgetUsd !== "number" || !Number.isFinite(budgetUsd) || budgetUsd <= 0) {
      throw new Error("harness config: backgroundJobs.budgetUsd must be a positive finite number");
    }
    parsedBackgroundJobs = { enabled: true, budgetUsd };
  }
  const rawDefaultSkills = harness["defaultSkills"];
  let defaultSkills: string[] | undefined;
  if (rawDefaultSkills !== undefined) {
    if (!Array.isArray(rawDefaultSkills)) {
      throw new Error("harness config: defaultSkills must be a list of strings");
    }
    defaultSkills = rawDefaultSkills.map((entry, idx) => string(entry, `defaultSkills[${idx}]`));
  }
  return {
    kind: kind as HarnessKind,
    model: string(harness["model"], "model"),
    ...(reasoningEffort !== undefined ? { reasoningEffort } : {}),
    models,
    systemPrompt: systemPrompt === undefined ? undefined : string(systemPrompt, "systemPrompt"),
    systemPromptMode,
    timezone,
    skills,
    defaultSkills,
    agents,
    backgroundJobs: parsedBackgroundJobs,
    requiredMcpServers,
    tools: {
      ...(askUser === undefined ? {} : { askUser }),
      bash: toolSetting(tools["bash"], "bash"),
      files: toolSetting(tools["files"], "files"),
      web: toolSetting(tools["web"], "web"),
    },
    maxTurns: maxTurns as number | undefined,
    operations: operations.map((raw, index) => {
      const op = object(raw, `operations[${index}]`);
      const template = op["promptTemplate"];
      const rawOpHarness = op["harness"];
      let opHarness: OperationHarnessOverride | undefined;
      if (rawOpHarness !== undefined) {
        const h = object(rawOpHarness, `operations[${index}].harness`);
        const hModel = h["model"] === undefined ? undefined : string(h["model"], `operations[${index}].harness.model`);
        const hReasoning = h["reasoningEffort"] === undefined ? undefined : string(h["reasoningEffort"], `operations[${index}].harness.reasoningEffort`);
        let hTemp: number | undefined;
        if (h["temperature"] !== undefined) {
          if (typeof h["temperature"] !== "number" || !Number.isFinite(h["temperature"]) || h["temperature"] < 0 || h["temperature"] > 2) {
            throw new Error(`harness config: operations[${index}].harness.temperature must be a finite number in [0, 2]`);
          }
          hTemp = h["temperature"];
        }
        let hMaxTurns: number | undefined;
        if (h["maxTurns"] !== undefined) {
          if (typeof h["maxTurns"] !== "number" || !Number.isInteger(h["maxTurns"]) || h["maxTurns"] < 1) {
            throw new Error(`harness config: operations[${index}].harness.maxTurns must be a positive integer`);
          }
          hMaxTurns = h["maxTurns"];
        }
        let hSkills: string[] | undefined;
        if (h["skills"] !== undefined) {
          if (!Array.isArray(h["skills"])) {
            throw new Error(`harness config: operations[${index}].harness.skills must be a list of strings`);
          }
          hSkills = h["skills"].map((s, sIdx) => string(s, `operations[${index}].harness.skills[${sIdx}]`));
        }
        opHarness = {
          ...(hModel !== undefined ? { model: hModel } : {}),
          ...(hReasoning !== undefined ? { reasoningEffort: hReasoning } : {}),
          ...(hTemp !== undefined ? { temperature: hTemp } : {}),
          ...(hMaxTurns !== undefined ? { maxTurns: hMaxTurns } : {}),
          ...(hSkills !== undefined ? { skills: hSkills } : {}),
        };
      }
      return {
        name: string(op["name"], `operations[${index}].name`),
        inputSchema: object(op["inputSchema"], `operations[${index}].inputSchema`),
        outputSchema: object(op["outputSchema"], `operations[${index}].outputSchema`),
        structured: op["structured"] === true,
        promptTemplate: template === undefined ? undefined : string(template, `operations[${index}].promptTemplate`),
        ...(opHarness !== undefined ? { harness: opHarness } : {}),
      };
    }),
  };
}

/**
 * Per-CLI drivers: how each harness kind is prepared, launched headless, and
 * read back (spec §6.3, §13.7).
 *
 * Every driver points its CLI at the sidecar's model grant (no real key
 * exists in the VM: the placeholder key below is replaced by the sidecar),
 * writes its MCP config from `DAIMYO_MCP_SERVERS`, installs the agent's
 * skills, and enables only the built-in tools the agent declared. All CLI
 * state lives under the runner's state directory inside `/workspace`, so a
 * session's native transcript survives going cold with the workspace.
 */

import { cpSync, existsSync, mkdirSync, readdirSync, rmSync, writeFileSync, type Dirent } from "node:fs";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import {
  claudeModelError,
  fromAgyStreamJson,
  fromClaudeStreamJson,
  fromPiOmp,
  isAgyQuotaError,
  piOmpModelError,
  type AdapterOutput,
} from "../adapters.ts";
import type { McpServer } from "../env.ts";
import { agyMcpConfig, claudeMcpConfig, piOmpMcpJson } from "../mcp.ts";
import { TOOL_GROUPS, resolveTools, type HarnessConfig, type HarnessKind } from "./config.ts";
import { createAgySession } from "./agy-session.ts";
import { createClaudeSession } from "./claude-session.ts";
import { createOmpSession } from "./omp-session.ts";
import type { SessionProtocol } from "./session-protocol.ts";

/**
 * The placeholder credential each CLI sends. The sidecar strips the
 * client's `Authorization` and `x-api-key` and injects the grant's key.
 */
export const PLACEHOLDER_KEY = "daimyo-sidecar";

/**
 * The sidecar's tool-decision endpoint (§9.4): the MCP server name Claude
 * Code's `--permission-prompt-tool` references, the tool that server
 * exposes, and how long a parked call may wait for a person.
 *
 * `MCP_TOOL_TIMEOUT` must outlast the approval timeout the sidecar enforces,
 * or the CLI cuts the call before the approval is resolved.
 */
export const PERMISSION_SERVER = "daimyo_permission";
export const PERMISSION_PROMPT_TOOL = `mcp__${PERMISSION_SERVER}__permission_prompt`;
export const PERMISSION_TOOL_TIMEOUT_MS = 30 * 60 * 1000;
/** Reserved native child model route; rewritten by the harness proxy. */
export const CLAUDE_SUBAGENT_MODEL_ALIAS = "daimyo-subagent";

/** What the gateway's model list says about one alias; a field the gateway does not report stays absent. */
export type ModelLimits = { contextWindow?: number; maxOutputTokens?: number; reasoning?: boolean };

/** What the runner knows when it builds a driver. */
export type DriverContext = {
  config: HarnessConfig;
  /** Runner state root; each CLI keeps its home under it. */
  stateDir: string;
  /** The CLI's working directory, `DAIMYO_WORKSPACE`. */
  workspace: string;
  /** The sidecar's OpenAI-compatible base URL, `DAIMYO_MODEL_BASE_URL` (ends in `/v1`). */
  modelBaseUrl: string;
  mcpServers: McpServer[];
  /** The environment the CLI inherits (secret-free, §13.3). */
  env: Record<string, string | undefined>;
  /**
   * Context and output limits the gateway reports per model alias (`GET /models`), read by the
   * runner before the driver is built. An alias with no entry has unknown limits.
   */
  modelLimits?: ReadonlyMap<string, ModelLimits>;
  /** Override for the CLI executable (tests, dev shells). */
  binary?: string;
};

/** One turn to run. */
export type Turn = {
  prompt: string;
  /** A native session/thread id to resume. */
  resume?: string;
  /** Keep the native session for later turns (session agents). */
  persist: boolean;
  /** The output schema of a structured operation. */
  outputSchema?: Record<string, unknown>;
  /** Effective model alias for this turn (`agent <- op <- task`), defaulting to `config.model`. */
  model?: string;
  /** Effective reasoning effort for this turn (`agent <- op <- task`), defaulting to `config.reasoningEffort`. */
  reasoningEffort?: string;
  /** Effective max turns for this turn (`agent <- op`), defaulting to `config.maxTurns`. */
  maxTurns?: number;
  /** The sidecar's tool-decision base URL when the turn's policies need it (§9.4); absent means no permission hook. */
  permissionUrl?: string;
  /** Trusted native SDK hooks; never installed from workspace scripts. */
  nativeHook?: (input: Record<string, unknown>) => Promise<Record<string, unknown>>;
};

/** A ready-to-spawn process. */
export type Invocation = {
  argv: string[];
  env: Record<string, string>;
  cwd: string;
  /** Written to stdin, then stdin closes. */
  stdin: string;
};

/** What a driver learns from the raw stream beyond the vocabulary events. */
export type Observation = {
  /** The CLI's native session/thread id. */
  sessionId?: string;
  /** A terminal failure the CLI reported. */
  error?: string;
  /** A structured result the CLI validated natively. */
  structured?: unknown;
  /** Model calls started so far; counted only by drivers without a native turn limit. */
  turns: number;
  /** Model calls that failed in a row (a successful one resets it), and the latest failure. */
  modelErrors: number;
  modelError?: string;
  /** The last structured answer submitted to the CLI's own schema check. */
  attempt?: { id: string; output: unknown };
  /** How many structured answers the CLI's schema check has rejected; {@link attempt} is the last of them. */
  rejections: number;
  /**
   * The CLI printed its terminal record (Claude Code's `result`): the turn's
   * answer is complete, whether or not the process exits.
   */
  answered?: boolean;
};

/** A fresh {@link Observation} for one CLI run. */
export function newObservation(): Observation {
  return { turns: 0, modelErrors: 0, rejections: 0 };
}

/** How long a CLI's stream may stay silent mid-turn before the runner treats it as stalled. */
export type StreamIdleLimits = {
  /** With no tool call open: the CLI is waiting on its model. */
  idleMs: number;
  /** With a tool call open, which may legitimately print nothing until it ends. */
  toolMs: number;
};

/**
 * agy's limits. `toolMs` outlasts the 1-hour approval wait a tool call may
 * sit in, as the strands runner's MCP timeout does.
 */
export const AGY_STREAM_IDLE: StreamIdleLimits = { idleMs: 10 * 60_000, toolMs: 65 * 60_000 };

/** One harness kind. */
export type HarnessDriver = {
  readonly kind: HarnessKind;
  /**
   * Whether the prompt must spell out a structured operation's output
   * schema. Claude Code and agy enforce it via `--json-schema`; omp's prompt
   * carries the schema.
   */
  readonly schemaInPrompt: boolean;
  /**
   * Whether the runner performs a one-shot schema repair turn when a structured
   * operation's answer fails validation (defaults to `schemaInPrompt`).
   */
  readonly schemaRepair?: boolean;
  /** Whether the CLI enforces `maxTurns` itself; otherwise the runner stops it from {@link Observation.turns}. */
  readonly nativeMaxTurns: boolean;
  /** Silence that marks the CLI's stream as stalled; absent means the runner never judges silence. */
  readonly streamIdle?: StreamIdleLimits;
  /** Writes skills, MCP config, and instructions. Idempotent. */
  prepare(): void;
  invocation(turn: Turn): Invocation;
  /** Resolves a path-based native resume token; returns undefined for session ids. */
  resumePath?(native: string): string | undefined;
  /** A bidirectional session protocol; absent drivers retain one process per turn. */
  sessionProtocol?(turn: Turn): SessionProtocol;
  /** Maps raw JSON lines to vocabulary events and the final text. */
  adapt(lines: AsyncIterable<unknown>): AsyncGenerator<AdapterOutput>;
  /** Records session ids, failures, turns, model errors, and structured output from one raw line. */
  observe(line: Record<string, unknown>, into: Observation): void;
};

/** Builds the driver for `ctx.config.kind`. */
export function createDriver(ctx: DriverContext): HarnessDriver {
  if (ctx.config.kind === "strands") {
    throw new Error('harness kind "strands" runs in-process via harness/strands, not a CLI driver');
  }
  if (ctx.config.kind === "agy") {
    const driver = agyDriver(ctx);
    driver.sessionProtocol = (turn) => createAgySession(driver.invocation(turn), turn);
    return driver;
  }
  const driver = ctx.config.kind === "claude-code" ? claudeDriver(ctx) : ompDriver(ctx);
  driver.sessionProtocol = (turn) => ctx.config.kind === "claude-code"
    ? createClaudeSession(driver.invocation(turn), turn, ctx.config.backgroundJobs?.enabled === true)
    : createOmpSession(driver.invocation(turn), turn);
  return driver;
}

/** Writes `files` (relative path → text) under `root`. */
function writeTree(root: string, files: Record<string, string>): void {
  for (const [path, text] of Object.entries(files)) {
    const target = join(root, path);
    mkdirSync(dirname(target), { recursive: true });
    writeFileSync(target, text);
  }
}

/**
 * Writes the bundle's omp agent definitions as `<root>/<name>.md`. A user
 * agent overrides a bundled one of the same name; omp finds user agents
 * under `$PI_CODING_AGENT_DIR/agents` (since 18.18.8; 18.14.1 read
 * `$HOME/.omp/agent/agents`). `root` is rebuilt, so an agent dropped from
 * the spec disappears.
 */
export function installAgents(root: string, config: HarnessConfig): void {
  rmSync(root, { recursive: true, force: true });
  const agents = Object.entries(config.agents);
  if (agents.length === 0) return;
  writeTree(root, Object.fromEntries(agents.map(([name, text]) => [`${name}.md`, text])));
}

/** Where a harness image ships its own skills (§6.3). */
export const IMAGE_SKILLS_DIR = "/opt/daimyo/skills";

/**
 * Installs the image's skills — every `<name>/` under `imageDir` holding a
 * `SKILL.md` — as `<root>/<name>/…`, then the bundle's; a bundle skill of
 * the same name replaces the image's directory. Returns whether any skill
 * was installed. Idempotent.
 */
export function installSkills(
  root: string,
  config: HarnessConfig,
  imageDir = IMAGE_SKILLS_DIR,
  onlySkills?: readonly string[],
): boolean {
  let installed = false;
  let entries: Dirent[] = [];
  try {
    entries = readdirSync(imageDir, { withFileTypes: true });
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }
  const allowed = onlySkills === undefined ? undefined : new Set(onlySkills);
  for (const entry of entries) {
    if (!entry.isDirectory()) continue;
    if (allowed !== undefined && !allowed.has(entry.name)) continue;
    const from = join(imageDir, entry.name);
    if (!existsSync(join(from, "SKILL.md"))) continue;
    const to = join(root, entry.name);
    rmSync(to, { recursive: true, force: true });
    cpSync(from, to, { recursive: true });
    installed = true;
  }
  for (const [name, files] of Object.entries(config.skills)) {
    if (allowed !== undefined && !allowed.has(name)) continue;
    const to = join(root, name);
    rmSync(to, { recursive: true, force: true });
    writeTree(to, files);
    installed = true;
  }
  return installed;
}
/** Skills load as a plugin because writable user settings are disabled. */
const SKILL_PLUGIN = "daimyo-skills";

export function definedEnv(env: Record<string, string | undefined>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [key, value] of Object.entries(env)) if (value !== undefined) out[key] = value;
  return out;
}

/** The content blocks of a Claude Code `assistant`/`user` line. */
function contentBlocks(line: Record<string, unknown>): Array<Record<string, unknown>> {
  const message = line["message"];
  if (typeof message !== "object" || message === null) return [];
  const content = (message as Record<string, unknown>)["content"];
  if (!Array.isArray(content)) return [];
  return content.filter((block): block is Record<string, unknown> => typeof block === "object" && block !== null);
}

/** Claude Code built-in tools per declared group (§6.3), as Claude Code 2.1 names them. */
export const CLAUDE_TOOL_GROUPS = {
  bash: ["Bash", "TaskOutput", "TaskStop"],
  files: ["Read", "Write", "Edit", "Glob", "Grep", "NotebookEdit"],
  web: ["WebFetch", "WebSearch"],
} as const;

/**
 * The built-ins every Claude Code harness gets: `Agent` (the only way to
 * delegate; its subagents inherit `--tools` and the permission mode, so they
 * can call only what the parent allows) and `TodoWrite`, plus `Skill` when
 * skills are installed from the image or the bundle.
 */
export function claudeAlwaysTools(hasSkills: boolean): string[] {
  return hasSkills ? ["Agent", "TodoWrite", "Skill"] : ["Agent", "TodoWrite"];
}

/** The enabled groups' Claude Code tool names; a denied group contributes
 * none, so the model never sees a tool its policy refuses (§9.4). */
export function claudeGroupTools(config: HarnessConfig): string[] {
  const resolved = resolveTools(config.tools);
  return TOOL_GROUPS.filter((group) => resolved[group].enabled).flatMap((group) => [
    ...CLAUDE_TOOL_GROUPS[group],
  ]);
}

/**
 * Claude Code: `claude -p --output-format stream-json --verbose`, the
 * prompt on stdin.
 *
 * - Model: `ANTHROPIC_BASE_URL` is the sidecar's model port (LiteLLM's
 *   Anthropic `/v1/messages`), and a placeholder `ANTHROPIC_AUTH_TOKEN` the
 *   sidecar replaces. The main alias is `--model` (and the opus/sonnet
 *   defaults); the `small` slot is `ANTHROPIC_SMALL_FAST_MODEL` and
 *   `ANTHROPIC_DEFAULT_HAIKU_MODEL`, which Claude Code 2.1.123 reads for
 *   its lightweight calls, and the `subagent` slot is
 *   `CLAUDE_CODE_SUBAGENT_MODEL`; an unset slot stays on the main alias.
 *   Claude Code has no compaction-model dial, and admission refuses the
 *   `compaction` slot (§6.3).
 * - Tools: `--tools` limits the built-in set, `--allowedTools` pre-approves
 *   it plus every granted MCP server (`mcp__<grant>`), and
 *   `--permission-mode dontAsk` denies anything else without prompting.
 * - Config: writable user settings can bypass the permission prompt through
 *   hooks and custom agents. Load no settings sources; inline settings disable
 *   hooks. Skills load through a session plugin, whose agents cannot set a mode.
 *   `--strict-mcp-config` admits only granted servers. The system prompt goes
 *   in a file so the agent's own `pkill -f <word>` cannot match its process.
 * - Sessions: `--resume <session_id>`; one-shot tasks run with
 *   `--no-session-persistence`.
 * - Limits: `--max-turns` natively. A structured answer goes through the
 *   `StructuredOutput` tool; its rejections are counted, so the model can
 *   correct an answer the check sent back and the runner still ends a task
 *   whose answers keep missing (failing the engine's `schema` check)
 *   instead of letting the model loop until `error_max_turns`.
 */
function claudeDriver(ctx: DriverContext): HarnessDriver {
  const home = join(ctx.stateDir, "claude");
  const mcpPath = join(ctx.stateDir, "claude-mcp.json");
  const systemPromptPath = join(ctx.stateDir, "claude-system-prompt.md");
  if (ctx.config.backgroundJobs?.enabled === true && [ctx.config.model, ...Object.values(ctx.config.models ?? {})].includes(CLAUDE_SUBAGENT_MODEL_ALIAS)) {
    throw new Error("reserved Claude background subagent model alias cannot be configured as a model");
  }
  const baseUrl = ctx.modelBaseUrl.replace(/\/+$/, "").replace(/\/v1$/, "");
  let skillsInstalled = false;
  return {
    kind: "claude-code",
    schemaInPrompt: false,
    nativeMaxTurns: true,
    prepare() {
      mkdirSync(home, { recursive: true });
      rmSync(join(home, "skills"), { recursive: true, force: true });
      const plugin = join(ctx.stateDir, SKILL_PLUGIN);
      skillsInstalled = installSkills(join(plugin, "skills"), ctx.config);
      if (skillsInstalled) {
        const manifest = join(plugin, ".claude-plugin");
        mkdirSync(manifest, { recursive: true });
        writeFileSync(join(manifest, "plugin.json"), JSON.stringify({ name: SKILL_PLUGIN, version: "0.0.0" }));
      }
    },
    invocation(turn) {
      // With the sidecar's decision endpoint, every enabled group goes through
      // Claude Code's permission prompt tool instead of being pre-approved: an
      // org-level policy can ask for a group the agent allows, and only the
      // sidecar's engine sees both levels (§9.4). The granted MCP servers stay
      // pre-approved — the sidecar enforces their policies on the proxied call.
      const hooked = turn.permissionUrl !== undefined && claudeGroupTools(ctx.config).length > 0;
      const servers: McpServer[] = hooked
        ? [...ctx.mcpServers, { name: PERMISSION_SERVER, url: `${turn.permissionUrl}/mcp` }]
        : ctx.mcpServers;
      if (servers.length > 0) writeFileSync(mcpPath, claudeMcpConfig(servers));
      // `--json-schema` answers through the synthetic `StructuredOutput` tool,
      // which `--tools` would otherwise filter out.
      const always = claudeAlwaysTools(skillsInstalled);
      const builtins = [...always, ...claudeGroupTools(ctx.config)];
      if (turn.outputSchema !== undefined) {
        builtins.push("StructuredOutput");
        always.push("StructuredOutput");
      }
      const allowed = [...(hooked ? always : builtins), ...ctx.mcpServers.map((server) => `mcp__${server.name}`)];
      const model = turn.model ?? ctx.config.model;
      const reasoningEffort = turn.reasoningEffort ?? ctx.config.reasoningEffort;
      const maxTurns = turn.maxTurns ?? ctx.config.maxTurns;
      const argv = [
        ctx.binary ?? "claude",
        "-p",
        "--output-format",
        "stream-json",
        "--verbose",
        "--include-partial-messages",
        "--model",
        model,
        // `dontAsk` refuses anything not pre-approved without asking, which
        // is exactly what a permission hook must not do.
        ...(hooked
          ? ["--permission-prompt-tool", PERMISSION_PROMPT_TOOL]
          : ["--permission-mode", "dontAsk"]),
        // User hooks and custom agents can bypass the permission prompt.
        // Inline settings cannot be rewritten through the writable workspace.
        "--setting-sources",
        "",
        "--settings",
        JSON.stringify({ disableAllHooks: ctx.config.backgroundJobs?.enabled !== true, enableAllProjectMcpServers: false, permissions: { defaultMode: "default" } }),
        "--tools",
        builtins.join(","),
        "--allowedTools",
        allowed.join(","),
      ];
      if (skillsInstalled) argv.push("--plugin-dir", join(ctx.stateDir, SKILL_PLUGIN));
      if (servers.length > 0) argv.push("--strict-mcp-config", "--mcp-config", mcpPath);
      else argv.push("--strict-mcp-config");
      if (ctx.config.systemPrompt !== undefined) {
        writeFileSync(systemPromptPath, ctx.config.systemPrompt);
        argv.push("--append-system-prompt-file", systemPromptPath);
      }
      if (maxTurns !== undefined) argv.push("--max-turns", String(maxTurns));
      if (reasoningEffort !== undefined) argv.push("--effort", reasoningEffort);
      if (turn.outputSchema !== undefined) argv.push("--json-schema", JSON.stringify(turn.outputSchema));
      if (turn.resume !== undefined) argv.push("--resume", turn.resume);
      else if (!turn.persist) argv.push("--no-session-persistence");
      return {
        argv,
        cwd: ctx.workspace,
        stdin: turn.prompt,
        env: definedEnv({
          ...ctx.env,
          ANTHROPIC_API_KEY: undefined,
          ANTHROPIC_BASE_URL: baseUrl,
          ANTHROPIC_AUTH_TOKEN: PLACEHOLDER_KEY,
          ANTHROPIC_MODEL: model,
          ANTHROPIC_DEFAULT_OPUS_MODEL: model,
          ANTHROPIC_DEFAULT_SONNET_MODEL: model,
          ANTHROPIC_DEFAULT_HAIKU_MODEL: ctx.config.models?.small ?? model,
          ANTHROPIC_SMALL_FAST_MODEL: ctx.config.models?.small ?? model,
          CLAUDE_CODE_SUBAGENT_MODEL: ctx.config.backgroundJobs?.enabled === true
            ? CLAUDE_SUBAGENT_MODEL_ALIAS
            : ctx.config.models?.subagent ?? model,
          CLAUDE_CONFIG_DIR: home,
          CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: "1",
          DISABLE_AUTOUPDATER: "1",
          DISABLE_TELEMETRY: "1",
          DISABLE_ERROR_REPORTING: "1",
          ...(ctx.config.timezone !== undefined ? { TZ: ctx.config.timezone } : {}),
          // A parked call waits for a person; the CLI must not cut it first.
          MCP_TOOL_TIMEOUT: hooked ? String(PERMISSION_TOOL_TIMEOUT_MS) : undefined,
        }),
      };
    },
    adapt: fromClaudeStreamJson,
    observe(line, into) {
      if (typeof line["session_id"] === "string" && line["type"] === "system") into.sessionId = line["session_id"];
      if (line["type"] === "result") into.answered = true;
      const failure = claudeModelError(line);
      if (failure !== undefined) {
        into.modelErrors += 1;
        into.modelError = failure;
        return;
      }
      if (line["type"] === "assistant") {
        into.modelErrors = 0;
        for (const block of contentBlocks(line)) {
          if (block["type"] === "tool_use" && block["name"] === "StructuredOutput" && typeof block["id"] === "string") {
            into.attempt = { id: block["id"], output: block["input"] ?? {} };
          }
        }
        return;
      }
      if (line["type"] === "user") {
        for (const block of contentBlocks(line)) {
          if (block["type"] === "tool_result" && block["is_error"] === true && block["tool_use_id"] === into.attempt?.id) {
            into.rejections += 1;
          }
        }
        return;
      }
      if (line["type"] !== "result") return;
      if (typeof line["session_id"] === "string") into.sessionId = line["session_id"];
      if (line["is_error"] === true || (line["subtype"] !== undefined && line["subtype"] !== "success")) {
        const text = typeof line["result"] === "string" && line["result"] ? line["result"] : String(line["subtype"]);
        into.error = `claude: ${text}`;
      }
      if (line["structured_output"] !== undefined && line["structured_output"] !== null) {
        into.structured = line["structured_output"];
      }
    },
  };
}

/**
 * omp built-in tools per declared group (§6.3), as omp 18.22 names them in `--tools`.
 * `eval` (persistent JavaScript cells that can call every enabled tool, MCP tools included, as
 * `tool.<name>(args)`) is not a group of its own: a cell is arbitrary code in the same sandbox as
 * `bash`, so it rides the `bash` group and the permission extension treats an `eval` call exactly
 * like a `bash` call (`permission-extension.ts` GROUPS).
 */
export const OMP_TOOL_GROUPS = {
  bash: ["bash", "eval"],
  files: ["read", "write", "edit", "glob", "grep"],
  web: ["web_search"],
} as const;

/** Output tokens omp asks of every granted alias (the Moira tier members accept 65,536). */
export const OMP_MAX_OUTPUT_TOKENS = 65_536;

/**
 * Images omp keeps in one request to a granted alias. omp has no catalog rule for the `daimyo`
 * provider, so it fell back to 5 and evicted the oldest image on every new screenshot: each
 * browser step rewrote the transcript about 20 messages back and the gateway's prompt cache fell
 * back to the system prompt (Orion 2026-11-18: 131 of 470 calls rewrote ~63,000 tokens each).
 * The patched omp evicts in chunks of half this budget, so the request prefix changes once per
 * 5 screenshots and 6 to 10 stay in view.
 */
export const OMP_IMAGE_COUNT_BUDGET = 10;

/**
 * How long omp waits for the granted MCP servers' tool lists before the first model prompt (omp's
 * default is 250 ms). omp answers no RPC command until this wait ends, and the engine's pre-turn job
 * reconcile asks the live CLI for its inventory under a 30 s unary timeout: the cap plus the CLI's
 * boot has to stay under that, or a first turn dispatched as the pod starts times out and retries.
 */
export const OMP_MCP_STARTUP_TIMEOUT_MS = 20_000;

/**
 * Tokens kept free below an alias's window beyond the output reservation, so omp's compaction
 * fires before a call can exceed the window. omp tests the context only between model calls, from
 * an estimate (characters / 4, which undercounts code and JSON), and one tool result lands before
 * the next test. omp truncates a tool result at 50 KiB: about 12,800 tokens by its estimate, up to
 * ~20,000 real tokens at 2.5 bytes per token. 24,576 covers that result plus ~4,000 tokens of
 * estimate drift; the price is compacting 24,576 tokens earlier than strictly needed.
 */
export const OMP_COMPACTION_MARGIN = 24_576;

/**
 * The context size at which omp compacts an alias. omp's default reserve is 15% of the window
 * (min 16,384), which with a 65,536-token output budget still admits input + output > window
 * (incident: 199,817 + 65,536 > 262,144); a fixed trigger of window - maxTokens - margin cannot.
 * Floored at half the window so a window smaller than the reservation still yields the positive
 * trigger omp validates.
 */
export function ompCompactionTrigger(contextWindow: number, maxTokens: number): number {
  return Math.max(contextWindow - maxTokens - OMP_COMPACTION_MARGIN, Math.floor(contextWindow / 2));
}

/**
 * omp: invocation converted to subscribed RPC by the runner for every task.
 *
 * `PI_CODING_AGENT_DIR` under the state dir holds `models.yml` (a `daimyo`
 * provider on the sidecar's OpenAI-compatible chat completions API with
 * the agent's alias plus one entry per distinct model-slot alias and a
 * placeholder key), `config.yml` (the `modelRoles` for the slots: `smol`
 * is the `small` slot and `task` the `subagent` slot §6.3), `mcp.json`
 * (the granted servers), `skills/` and `agents/<name>.md`, the bundle's
 * task-agent definitions, where omp finds user agents (they
 * override bundled agents of the same name). `--tools` enables the declared
 * groups, `--append-system-prompt` names a file holding the system prompt
 * (kept off the command line, as for Claude Code), and persisted sessions
 * live in `--session-dir`; RPC discovers the transcript file with
 * `get_state` and resumes with `--resume <session file>`.
 *
 * omp has no turn limit: the runner counts model calls (`turn_start`; a
 * failed call that omp retries is not a turn) and stops it past `maxTurns`.
 * A failed call is an assistant message with `stopReason: "error"`.
 */
/**
 * Minimal omp runtime template for `systemPromptMode: "replace"` agents.
 *
 * Places the agent's own `systemPrompt` (supplied via `--append-system-prompt`,
 * so literal `{{` / `}}` inside the prompt are never parsed as Handlebars) at
 * position 0 in block 0, followed only by omp's runtime mechanics (`skill://`,
 * internal URLs, `xd://` tool devices, tool inventory, batching, and subagent
 * handoff). Coding-assistant persona, engineering/test workflows, Auto-QA, and
 * `project-prompt.md`'s coding `<critical>` block are omitted.
 */
const OMP_REPLACE_SYSTEM_PROMPT_TEMPLATE = `{{appendPrompt}}

⁂ Runtime
{{#ifAny skills.length alwaysApplyRules.length rules.length}}
# Skills & Rules
{{/ifAny}}
{{#if skills.length}}
When a task matches a skill below, read \`skill://<name>\` first.
<skills>
{{#each skills}}
- {{name}}: {{description}}
{{/each}}
</skills>
{{/if}}
{{#if alwaysApplyRules.length}}
<generic-rules>
{{#each alwaysApplyRules}}
{{content}}
{{/each}}
</generic-rules>
{{/if}}
{{#if rules.length}}
<domain-rules>
{{#each rules}}
- {{name}} ({{#list globs join=", "}}{{this}}{{/list}}): {{description}}
{{/each}}
</domain-rules>
{{/if}}

# Internal URLs
Most file and shell tools resolve these; path selectors: \`read\` docs.{{#has tools "read"}} Further sub-paths, queries, limits: \`xd://read/urls\`.{{/has}}
{{#each internalUrls}}
- {{this}}
{{/each}}
{{#has tools "read"}}{{else}}
{{#each internalUrlReference}}
- {{this}}
{{/each}}
{{/has}}

{{#if toolInfo.length}}
{{#if toolListMode}}
# Tool Inventory
{{#each toolInfo}}{{name}}{{#unless @last}}, {{/unless}}{{/each}}
{{else}}
{{toolInventory}}
{{/if}}
{{/if}}

{{#if xdevTools.length}}
# xd:// Tool Devices
Write JSON args as \`content\` to \`xd://<tool>\` via \`{{toolRefs.write}}\`. Invalid args return the schema in the error — fix and retry.
{{xdevDocs}}
{{/if}}

{{#has tools "think"}}
⁂ Scratchpad
\`{{toolRefs.think}}\`: private scratchpad, not shown to the user.
{{/has}}

# Execution Mechanics
- Every turn costs seconds: batch independent reads, searches, and tool calls into one turn.
- Prefer relative paths inside the workspace.
{{#if intentTracing}}- Most tools take \`{{intentField}}\`: {{#if intentGuidance}}{{intentGuidance}}{{else}}short 2–6-word present-participle intent (e.g. "Checking Japan eVISA emails").{{/if}}{{/if}}
{{#if secretsEnabled}}- \`$$HASH$$\`, \`$$HASH:CASE$$\`, \`$$NAME_HASH:CASE$$\` tokens are intentional redactions; treat them as opaque strings.{{/if}}
{{#if resultShaping}}
{{resultShaping}}
{{/if}}
- XML system tags (\`<system-reminder>\`, etc.) are runtime-authored; user content is sanitized.
{{#has tools "task"}}
- Subagents (\`{{toolRefs.task}}\`) lack your conversation history: supply full task requirements and constraints. Fan independent slices in one parallel batch; don't delegate a single quick lookup.
{{/has}}
`;

function ompDriver(ctx: DriverContext): HarnessDriver {
  const agentDir = join(ctx.stateDir, "omp");
  const userAgentsDir = join(agentDir, "agents");
  const systemPromptPath = join(ctx.stateDir, "omp-system-prompt.md");
  const systemPromptTemplatePath = join(ctx.stateDir, "omp-system-prompt-template.md");
  const replaceSystemPrompt = ctx.config.systemPromptMode === "replace";
  const sessionDir = join(agentDir, "sessions");
  // The extension ships with the SDK, so omp loads it straight from the
  // image; it reads the endpoint from `DAIMYO_PERMISSION_URL`.
  const permissionExtension = fileURLToPath(new URL("./permission-extension.ts", import.meta.url));
  const registeredAliases = new Set<string>();
  const reasoningEnabledAliases = new Set<string>();
  const writeOmpModelConfig = (extraAliases: readonly string[] = [], reasoningAliases: readonly string[] = []) => {
    const model = ctx.config.model;
    const small = ctx.config.models?.small ?? model;
    const subagent = ctx.config.models?.subagent ?? model;
    const compaction = ctx.config.models?.compaction ?? model;
    const opModels = ctx.config.operations
      .map((op) => op.harness?.model)
      .filter((m): m is string => m !== undefined);
    const aliases = [...new Set([...registeredAliases, model, small, subagent, compaction, ...opModels, ...extraAliases])];
    for (const alias of aliases) registeredAliases.add(alias);
    if (ctx.config.reasoningEffort !== undefined) reasoningEnabledAliases.add(model);
    for (const op of ctx.config.operations) {
      if (op.harness?.reasoningEffort !== undefined) {
        reasoningEnabledAliases.add(op.harness.model ?? model);
      }
    }
    for (const alias of reasoningAliases) reasoningEnabledAliases.add(alias);
    const limits = new Map(aliases.map((alias) => {
      const reported = ctx.modelLimits?.get(alias);
      const maxTokens = Math.min(OMP_MAX_OUTPUT_TOKENS, reported?.maxOutputTokens ?? OMP_MAX_OUTPUT_TOKENS);
      const reasoning = reasoningEnabledAliases.has(alias) && (reported?.reasoning ?? true);
      return [alias, { maxTokens, contextWindow: reported?.contextWindow, reasoning }] as const;
    }));
    const models = [
      "providers:",
      "  daimyo:",
      `    baseUrl: ${JSON.stringify(ctx.modelBaseUrl)}`,
      "    apiKey: DAIMYO_MODEL_API_KEY",
      "    api: openai-completions",
      "    models:",
      ...aliases.flatMap((alias) => [
        `      - id: ${JSON.stringify(alias)}`,
        `        name: ${JSON.stringify(alias)}`,
        "        input: [text, image]",
        `        imageCountBudget: ${OMP_IMAGE_COUNT_BUDGET}`,
        `        reasoning: ${limits.get(alias)!.reasoning ? "true" : "false"}`,
        ...(limits.get(alias)!.contextWindow === undefined ? [] : [`        contextWindow: ${limits.get(alias)!.contextWindow}`]),
        `        maxTokens: ${limits.get(alias)!.maxTokens}`,
        ...(alias === model ? [`        compactionModel: ${JSON.stringify(`daimyo/${compaction}`)}`] : []),
      ]),
      "",
    ];
    writeFileSync(join(agentDir, "models.yml"), models.join("\n"));
    const thresholds = aliases.flatMap((alias) => {
      const { maxTokens, contextWindow } = limits.get(alias)!;
      return contextWindow === undefined ? [] : [`    ${JSON.stringify(`daimyo/${alias}`)}: "f${ompCompactionTrigger(contextWindow, maxTokens)}"`];
    });
    const config = [
      "modelRoles:",
      `  smol: ${JSON.stringify(`daimyo/${small}`)}`,
      `  task: ${JSON.stringify(`daimyo/${subagent}`)}`,
      "task:",
      "  structured: true",
      "  speculativeLaunch: false",
      "  workerThreads: 0",
      ...(replaceSystemPrompt
        ? [
            "  disabledAgents:",
            '    - "reviewer"',
            '    - "security-reviewer"',
            "personality: none",
            "encourageEdits: false",
            "dev:",
            "  autoqa: false",
          ]
        : []),
      "eval:",
      "  py: false",
      "  tools:",
      "    enabled: false",
      "browser:",
      "  enabled: false",
      "archive:",
      "  enabled: false",
      "commit:",
      "  enabled: false",
      "disassembler:",
      "  backend: none",
      "mcp:",
      `  startupTimeoutMs: ${OMP_MCP_STARTUP_TIMEOUT_MS}`,
      ...(thresholds.length === 0 ? [] : ["compaction:", "  modelThresholds:", ...thresholds]),
      "",
    ];
    writeFileSync(join(agentDir, "config.yml"), config.join("\n"));
  };
  return {
    kind: "omp",
    schemaInPrompt: true,
    nativeMaxTurns: false,
    // RPC reports transcript paths; one-shot JSON mode reports opaque session ids.
    resumePath: (native) => isAbsolute(native) || native.endsWith(".jsonl") ? resolve(sessionDir, native) : undefined,
    prepare() {
      mkdirSync(sessionDir, { recursive: true });
      writeOmpModelConfig();
      writeFileSync(join(agentDir, "mcp.json"), piOmpMcpJson(ctx.mcpServers));
      installSkills(join(agentDir, "skills"), ctx.config);
      installAgents(userAgentsDir, ctx.config);
    },
    invocation(turn) {
      const activeModel = turn.model ?? ctx.config.model;
      const reasoningEffort = turn.reasoningEffort ?? ctx.config.reasoningEffort;
      const needsReasoningRewrite = reasoningEffort !== undefined && !reasoningEnabledAliases.has(activeModel);
      if (!registeredAliases.has(activeModel) || needsReasoningRewrite) {
        mkdirSync(sessionDir, { recursive: true });
        writeOmpModelConfig([activeModel], reasoningEffort !== undefined ? [activeModel] : []);
      }
      const resolved = resolveTools(ctx.config.tools);
      const tools: string[] = ["task", "wait"];
      for (const group of TOOL_GROUPS) {
        if (resolved[group].enabled) tools.push(...OMP_TOOL_GROUPS[group]);
      }
      const argv = [
        ctx.binary ?? "omp",
        "-p",
        "--mode",
        "json",
        "--model",
        `daimyo/${activeModel}`,
        "--no-title",
        "--cwd",
        ctx.workspace,
      ];
      if (reasoningEffort !== undefined) argv.push("--thinking", reasoningEffort);
      argv.push("--tools", tools.join(","));
      if (ctx.config.systemPrompt !== undefined) {
        writeFileSync(systemPromptPath, ctx.config.systemPrompt);
        if (replaceSystemPrompt) {
          writeFileSync(systemPromptTemplatePath, OMP_REPLACE_SYSTEM_PROMPT_TEMPLATE);
          argv.push(`--system-prompt-template=${systemPromptTemplatePath}`);
        }
        argv.push(`--append-system-prompt=${systemPromptPath}`);
      }
      // Native children choose tools from their own agent definition. Inherit
      // this guard even without a sidecar approval endpoint (allow/deny only).
      argv.push("--extension", permissionExtension);
      if (turn.resume !== undefined) argv.push("--session-dir", sessionDir, "--resume", turn.resume);
      else if (turn.persist) argv.push("--session-dir", sessionDir);
      else argv.push("--no-session");
      return {
        argv,
        cwd: ctx.workspace,
        stdin: turn.prompt,
        env: definedEnv({
          ...ctx.env,
          PI_CODING_AGENT_DIR: agentDir,
          ...(replaceSystemPrompt ? { PI_AUTO_QA: "0" } : {}),
          ...(ctx.config.timezone !== undefined ? { TZ: ctx.config.timezone } : {}),
          DAIMYO_MODEL_API_KEY: PLACEHOLDER_KEY,
          DAIMYO_PERMISSION_URL: turn.permissionUrl,
          DAIMYO_TOOL_POLICY: JSON.stringify(resolved),
          // Only an opted-in engine root may defer native completions.
          DAIMYO_JOB_GENERATION: turn.persist && ctx.config.backgroundJobs?.enabled === true ? ctx.env?.["DAIMYO_JOB_GENERATION"] : undefined,
        }),
      };
    },
    adapt: fromPiOmp,
    observe(line, into) {
      if (line["type"] === "session" && typeof line["id"] === "string") into.sessionId = line["id"];
      if (line["type"] === "error" && typeof line["message"] === "string") into.error = `omp: ${line["message"]}`;
      if (line["type"] === "turn_start") into.turns += 1;
      const message = line["message"];
      if (line["type"] !== "message_end" || typeof message !== "object" || message === null) return;
      const record = message as Record<string, unknown>;
      if (record["role"] !== "assistant") return;
      const failure = piOmpModelError(record);
      if (failure !== undefined) {
        into.modelErrors += 1;
        into.modelError = failure;
      } else if (record["stopReason"] !== "aborted") {
        into.modelErrors = 0;
      }
      // A call that never completed is retried in a new `turn_start`.
      if (failure !== undefined || record["stopReason"] === "aborted") into.turns -= 1;
    },
  };
}

/**
 * Antigravity CLI (`agy 1.6.1`) built-in tools per declared group (§6.3).
 *
 * Disabled groups are denied via `permissions.deny` in the inline settings file
 * passed to `--settings`, so an agent configured for hands-in-sandbox (all
 * local groups false) can execute tools only through its granted MCP servers.
 */
export const AGY_TOOL_GROUPS = {
  bash: ["run_command", "command_status", "send_command_input"],
  files: [
    "view_file",
    "write_to_file",
    "replace_file_content",
    "multi_replace_file_content",
    "sed_file",
    "list_dir",
    "find_by_name",
    "grep_search",
    "notebook_edit",
    "notebook_execution",
  ],
  web: [
    "search_web",
    "read_url_content",
    "open_browser_url",
    "browser_subagent",
    "browser_click_element",
    "browser_drag_pixel_to_pixel",
    "browser_get_dom",
    "browser_get_network_request",
    "browser_input",
    "browser_list_network_requests",
    "browser_mouse_down",
    "browser_mouse_up",
    "browser_move_mouse",
    "browser_press_key",
    "browser_refresh_page",
    "browser_resize_window",
    "browser_scroll",
    "browser_scroll_dom",
    "browser_select_option",
    "capture_browser_console_logs",
    "capture_browser_screenshot",
    "click_browser_pixel",
    "execute_browser_javascript",
    "list_browser_pages",
    "read_browser_page",
  ],
} as const;

/** `permissions.deny` patterns for every built-in group the agent disabled. */
export function agyDeniedTools(config: HarnessConfig): string[] {
  const resolved = resolveTools(config.tools);
  return TOOL_GROUPS
    .filter((group) => !resolved[group].enabled)
    .flatMap((group) => AGY_TOOL_GROUPS[group].map((name) => `${name}(*)`));
}

/**
 * Google Antigravity CLI (`agy --no-server --input-format stream-json --output-format stream-json`).
 *
 * - Auth: uses the operator's personal Google Antigravity CLI subscription
 *   directly (never routed through LiteLLM). If a read-only auth directory
 *   is mounted (default `/mnt/agy-auth` or `DAIMYO_AGY_AUTH_DIR`), `prepare()`
 *   seeds the pod's writable `$HOME/.gemini/antigravity-cli` once at boot.
 * - MCP: writes `$HOME/.gemini/config/mcp_config.json` from `DAIMYO_MCP_SERVERS`.
 * - Tools: denies disabled built-in groups via `--settings` `permissions.deny`.
 * - Sessions: keeps the stream-json worker warm across turns and resumes
 *   across restarts via `--conversation <conversation_id>`.
 */
function agyDriver(ctx: DriverContext): HarnessDriver {
  const home = join(ctx.stateDir, "agy-home");
  const geminiDir = join(home, ".gemini");
  const configDir = join(geminiDir, "config");
  const cliDir = join(geminiDir, "antigravity-cli");
  const mcpPath = join(configDir, "mcp_config.json");
  const settingsPath = join(ctx.stateDir, "agy-settings.json");

  return {
    kind: "agy",
    schemaInPrompt: false,
    schemaRepair: true,
    nativeMaxTurns: false,
    streamIdle: AGY_STREAM_IDLE,
    prepare() {
      mkdirSync(configDir, { recursive: true });
      mkdirSync(cliDir, { recursive: true });
      // Seed personal OAuth state from a read-only mount into writable workspace
      // home once so concurrent pods never contend on SQLite WAL/locks.
      const authSeed = ctx.env["DAIMYO_AGY_AUTH_DIR"] ?? "/mnt/agy-auth";
      if (authSeed && existsSync(authSeed)) {
        for (const entry of readdirSync(authSeed, { withFileTypes: true })) {
          const src = join(authSeed, entry.name);
          const dst = join(cliDir, entry.name);
          if (!existsSync(dst)) {
            cpSync(src, dst, { recursive: true });
          }
        }
      }
      installSkills(join(configDir, "skills"), ctx.config);
      if (ctx.config.systemPrompt !== undefined) {
        writeFileSync(join(geminiDir, "GEMINI.md"), ctx.config.systemPrompt);
      }
    },
    invocation(turn) {
      writeFileSync(mcpPath, agyMcpConfig(ctx.mcpServers));
      const deny = agyDeniedTools(ctx.config);
      writeFileSync(
        settingsPath,
        JSON.stringify({
          trustedWorkspaces: [ctx.workspace],
          ...(deny.length > 0 ? { permissions: { deny } } : {}),
        }, null, 2),
      );
      const model = turn.model ?? ctx.config.model;
      const reasoningEffort = turn.reasoningEffort ?? ctx.config.reasoningEffort;
      const argv = [
        ctx.binary ?? "agy",
        "--no-server",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--model",
        model,
        "--dangerously-skip-permissions",
        "--settings",
        settingsPath,
      ];
      if (reasoningEffort !== undefined) argv.push("--effort", reasoningEffort);
      if (turn.outputSchema !== undefined) argv.push("--json-schema", JSON.stringify(turn.outputSchema));
      if (turn.resume !== undefined) argv.push("--conversation", turn.resume);
      return {
        argv,
        cwd: ctx.workspace,
        stdin: JSON.stringify({ event: "user", message: { content: turn.prompt } }) + "\n",
        env: definedEnv({
          ...ctx.env,
          HOME: home,
          XDG_CONFIG_HOME: join(home, ".config"),
          XDG_CACHE_HOME: join(home, ".cache"),
          ...(ctx.config.timezone !== undefined ? { TZ: ctx.config.timezone } : {}),
        }),
      };
    },
    adapt: fromAgyStreamJson,
    observe(line, into) {
      const event = line["event"];
      if (event === "init" && typeof line["conversation_id"] === "string") {
        into.sessionId = line["conversation_id"];
      }
      if (event === "step_update") {
        const step = line["step_update"];
        if (typeof step === "object" && step !== null) {
          const rec = step as Record<string, unknown>;
          if (typeof rec["conversation_id"] === "string") into.sessionId = rec["conversation_id"];
          if (rec["step_type"] === "agent_response" && rec["state"] === "DONE") into.turns += 1;
        }
        return;
      }
      if (event !== "result") return;
      into.answered = true;
      const res = line["result"];
      if (typeof res !== "object" || res === null) return;
      const rec = res as Record<string, unknown>;
      if (typeof rec["conversation_id"] === "string") into.sessionId = rec["conversation_id"];
      if (rec["structured_output"] !== undefined && rec["structured_output"] !== null) {
        into.structured = rec["structured_output"];
      }
      const status = typeof rec["status"] === "string" ? rec["status"] : "ERROR";
      if (status !== "SUCCESS") {
        const detail = typeof rec["error"] === "string" && rec["error"].trim()
          ? rec["error"]
          : status;
        into.error = isAgyQuotaError(detail) ? `quota_exhausted: agy: ${detail}` : `agy: ${detail}`;
      }
    },
  };
}

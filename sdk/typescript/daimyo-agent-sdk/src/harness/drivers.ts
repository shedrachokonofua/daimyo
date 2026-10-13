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

import { mkdirSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import {
  claudeModelError,
  codexError,
  fromClaudeStreamJson,
  fromCodexExecJson,
  fromPiOmp,
  piOmpModelError,
  type AdapterOutput,
} from "../adapters.ts";
import type { McpServer } from "../env.ts";
import { claudeMcpConfig, codexMcpToml, piOmpMcpJson } from "../mcp.ts";
import { TOOL_GROUPS, resolveTools, type HarnessConfig, type HarnessKind } from "./config.ts";
import { createClaudeSession } from "./claude-session.ts";
import { createCodexSession } from "./codex-session.ts";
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
export const PERMISSION_SERVER = "daimyo";
export const PERMISSION_PROMPT_TOOL = `mcp__${PERMISSION_SERVER}__permission_prompt`;
export const PERMISSION_TOOL_TIMEOUT_MS = 30 * 60 * 1000;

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
  /** The sidecar's tool-decision base URL when the turn's policies need it (§9.4); absent means no permission hook. */
  permissionUrl?: string;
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
  /** The CLI's schema check rejected {@link attempt}. */
  rejected: boolean;
  /** The text of the last agent message a Codex run emitted: its answer if the run ends now. */
  lastMessage?: string;
  /**
   * The CLI printed its terminal record (Claude Code's `result`): the turn's
   * answer is complete, whether or not the process exits.
   */
  answered?: boolean;
};

/** A fresh {@link Observation} for one CLI run. */
export function newObservation(): Observation {
  return { turns: 0, modelErrors: 0, rejected: false };
}

/** One harness kind. */
export type HarnessDriver = {
  readonly kind: HarnessKind;
  /**
   * Whether the prompt must spell out a structured operation's output
   * schema. Only Claude Code enforces it by itself (its `StructuredOutput`
   * tool); Codex's `--output-schema` is a response format the model grant's
   * provider may drop, so its prompt carries the schema too.
   */
  readonly schemaInPrompt: boolean;
  /** Whether the CLI enforces `maxTurns` itself; otherwise the runner stops it from {@link Observation.turns}. */
  readonly nativeMaxTurns: boolean;
  /** Writes skills, MCP config, and instructions. Idempotent. */
  prepare(): void;
  invocation(turn: Turn): Invocation;
  /** A bidirectional session protocol; absent drivers retain one process per turn. */
  sessionProtocol?(turn: Turn): SessionProtocol;
  /** Maps raw JSON lines to vocabulary events and the final text. */
  adapt(lines: AsyncIterable<unknown>): AsyncGenerator<AdapterOutput>;
  /** Records session ids, failures, turns, model errors, and structured output from one raw line. */
  observe(line: Record<string, unknown>, into: Observation): void;
};

/** Builds the driver for `ctx.config.kind`. */
export function createDriver(ctx: DriverContext): HarnessDriver {
  const driver = ctx.config.kind === "claude-code" ? claudeDriver(ctx) : ctx.config.kind === "codex" ? codexDriver(ctx) : ompDriver(ctx);
  const factory = ctx.config.kind === "claude-code" ? createClaudeSession : ctx.config.kind === "codex" ? createCodexSession : createOmpSession;
  driver.sessionProtocol = (turn) => factory(driver.invocation(turn), turn);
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

/** Installs every skill as `<root>/<name>/<path>`. */
function writeSkills(root: string, config: HarnessConfig): void {
  for (const [name, files] of Object.entries(config.skills)) writeTree(join(root, name), files);
}

function definedEnv(env: Record<string, string | undefined>): Record<string, string> {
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

/** Claude Code built-ins enabled for `config`, always with `TodoWrite` and, with skills, `Skill`. */
export function claudeBuiltins(config: HarnessConfig): string[] {
  return [...claudeAlwaysTools(config), ...claudeGroupTools(config)];
}

/** The built-ins Claude Code always gets: `TodoWrite` and, with skills, `Skill`. */
export function claudeAlwaysTools(config: HarnessConfig): string[] {
  const tools: string[] = ["TodoWrite"];
  if (Object.keys(config.skills).length > 0) tools.push("Skill");
  return tools;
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
 * - Config: `CLAUDE_CONFIG_DIR` under the state dir (skills in its
 *   `skills/`, sessions in its `projects/`), `--setting-sources user` so a
 *   repository's `.claude/settings.json` cannot widen permissions, and
 *   `--strict-mcp-config` with only the granted servers. The system prompt
 *   goes in a file (`--append-system-prompt-file`), never on the command
 *   line, where the agent's own `pkill -f <word>` could match and kill it.
 * - Sessions: `--resume <session_id>`; one-shot tasks run with
 *   `--no-session-persistence`.
 * - Limits: `--max-turns` natively. A structured answer goes through the
 *   `StructuredOutput` tool; its first rejection is recorded so the runner
 *   ends the task with that answer (failing the engine's `schema` check)
 *   instead of letting the model loop until `error_max_turns`.
 */
function claudeDriver(ctx: DriverContext): HarnessDriver {
  const home = join(ctx.stateDir, "claude");
  const mcpPath = join(ctx.stateDir, "claude-mcp.json");
  const systemPromptPath = join(ctx.stateDir, "claude-system-prompt.md");
  const baseUrl = ctx.modelBaseUrl.replace(/\/+$/, "").replace(/\/v1$/, "");
  return {
    kind: "claude-code",
    schemaInPrompt: false,
    nativeMaxTurns: true,
    prepare() {
      mkdirSync(home, { recursive: true });
      writeSkills(join(home, "skills"), ctx.config);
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
      const always = claudeAlwaysTools(ctx.config);
      const builtins = [...always, ...claudeGroupTools(ctx.config)];
      if (turn.outputSchema !== undefined) {
        builtins.push("StructuredOutput");
        always.push("StructuredOutput");
      }
      const allowed = [...(hooked ? always : builtins), ...ctx.mcpServers.map((server) => `mcp__${server.name}`)];
      const argv = [
        ctx.binary ?? "claude",
        "-p",
        "--output-format",
        "stream-json",
        "--verbose",
        "--include-partial-messages",
        "--model",
        ctx.config.model,
        // `dontAsk` refuses anything not pre-approved without asking, which
        // is exactly what a permission hook must not do.
        ...(hooked
          ? ["--permission-prompt-tool", PERMISSION_PROMPT_TOOL]
          : ["--permission-mode", "dontAsk"]),
        "--setting-sources",
        "user",
        "--tools",
        builtins.join(","),
        "--allowedTools",
        allowed.join(","),
      ];
      if (servers.length > 0) argv.push("--strict-mcp-config", "--mcp-config", mcpPath);
      else argv.push("--strict-mcp-config");
      if (ctx.config.systemPrompt !== undefined) {
        writeFileSync(systemPromptPath, ctx.config.systemPrompt);
        argv.push("--append-system-prompt-file", systemPromptPath);
      }
      if (ctx.config.maxTurns !== undefined) argv.push("--max-turns", String(ctx.config.maxTurns));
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
          ANTHROPIC_MODEL: ctx.config.model,
          ANTHROPIC_DEFAULT_OPUS_MODEL: ctx.config.model,
          ANTHROPIC_DEFAULT_SONNET_MODEL: ctx.config.model,
          ANTHROPIC_DEFAULT_HAIKU_MODEL: ctx.config.models?.small ?? ctx.config.model,
          ANTHROPIC_SMALL_FAST_MODEL: ctx.config.models?.small ?? ctx.config.model,
          CLAUDE_CODE_SUBAGENT_MODEL: ctx.config.models?.subagent ?? ctx.config.model,
          CLAUDE_CONFIG_DIR: home,
          CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: "1",
          DISABLE_AUTOUPDATER: "1",
          DISABLE_TELEMETRY: "1",
          DISABLE_ERROR_REPORTING: "1",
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
            into.rejected = true;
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
 * A one-entry Codex model catalog whose slug no model alias starts with.
 * Codex matches the model against its catalog by prefix (ignoring a
 * `provider/` part), and a matched entry such as `gpt-5.2` brings an
 * `apply_patch` tool no flag removes; with this catalog every alias gets
 * Codex's fallback model settings, which have none.
 */
export const CODEX_NO_MATCH_CATALOG = {
  models: [
    {
      slug: "daimyo-no-catalog-match",
      display_name: "daimyo-no-catalog-match",
      supported_reasoning_levels: [],
      shell_type: "default",
      visibility: "hide",
      supported_in_api: true,
      priority: 0,
      base_instructions: "",
      supports_reasoning_summaries: false,
      support_verbosity: false,
      truncation_policy: { mode: "tokens", limit: 10000 },
      supports_parallel_tool_calls: false,
      experimental_supported_tools: [],
    },
  ],
};

/** Codex items that are tool calls; Codex makes one per model call (`parallel_tool_calls: false`). */
const CODEX_TOOL_ITEMS: Record<string, true> = { command_execution: true, file_change: true, mcp_tool_call: true, web_search: true };

/**
 * Codex: `codex exec --json`, the prompt on stdin (`-`).
 *
 * `CODEX_HOME` under the state dir holds `config.toml` (a `daimyo` model
 * provider on the sidecar's OpenAI-compatible Responses API with a
 * placeholder key, the granted MCP servers, web search per `tools.web`),
 * `AGENTS.md` (the system prompt), and `skills/`. Codex 0.125.0's config
 * schema has no small, sub-agent or compaction model dial, so admission
 * refuses every model slot on a codex agent (§6.3).
 *
 * Tools: without `bash` the shell tools are switched off (features
 * `shell_tool` and `unified_exec`); without `files` so is `apply_patch`
 * (`include_apply_patch_tool`, feature `apply_patch_freeform`, and
 * {@link CODEX_NO_MATCH_CATALOG}). With `bash` or `files` Codex runs without
 * its own sandbox (the Kata VM is the sandbox), otherwise in its read-only
 * sandbox as well. The granted MCP servers are approved in `config.toml`
 * (`codexMcpToml`): Codex's approval gate would otherwise cancel their calls.
 *
 * Codex has no turn limit: the runner counts model calls (the first, then
 * one after each tool call) and stops it past `maxTurns`. `--output-schema`
 * passes the output schema as the response format, and the prompt spells
 * it out too for providers that drop the format. Sessions resume with
 * `codex exec resume <thread_id>`.
 *
 * `--json` is final-only: the pinned Codex 0.125.0 exec vocabulary is eight
 * `ThreadEvent`s (thread/turn/item lifecycle plus `error`) with no delta
 * variant, and its processor drops the app-server's delta notifications
 * (`item/agentMessage/delta`, `item/commandExecution/outputDelta`). A
 * 0.125.0 probe with a Responses endpoint streaming `output_text` deltas
 * still emits each message once, complete, in `item.completed`. Live
 * streaming would need the long-lived app-server protocol (later task).
 */
function codexDriver(ctx: DriverContext): HarnessDriver {
  const home = join(ctx.stateDir, "codex");
  const schemaPath = join(ctx.stateDir, "codex-output-schema.json");
  const catalogPath = join(home, "daimyo-model-catalog.json");
  return {
    kind: "codex",
    schemaInPrompt: true,
    nativeMaxTurns: false,
    prepare() {
      mkdirSync(home, { recursive: true });
      // Codex exec has no approval channel a headless run can answer, so an
      // `ask` or `auto` group cannot park: it is switched off, the same as a
      // denied one (§9.4).
      const tools = resolveTools(ctx.config.tools);
      const bash = tools.bash.enabled && tools.bash.policy === "allow";
      const files = tools.files.enabled && tools.files.policy === "allow";
      const web = tools.web.enabled && tools.web.policy === "allow";
      const config = [
        `model = ${JSON.stringify(ctx.config.model)}`,
        `model_provider = "daimyo"`,
        `approval_policy = "never"`,
        `web_search = ${JSON.stringify(web ? "live" : "disabled")}`,
      ];
      if (!files) {
        writeFileSync(catalogPath, JSON.stringify(CODEX_NO_MATCH_CATALOG));
        config.push("include_apply_patch_tool = false", `model_catalog_json = ${JSON.stringify(catalogPath)}`);
      }
      const features = [
        ...(bash ? [] : ["shell_tool = false", "unified_exec = false"]),
        ...(files ? [] : ["apply_patch_freeform = false"]),
      ];
      if (features.length > 0) config.push("", "[features]", ...features);
      config.push(
        "",
        "[model_providers.daimyo]",
        `name = "Daimyo model grant"`,
        `base_url = ${JSON.stringify(ctx.modelBaseUrl)}`,
        `env_key = "DAIMYO_MODEL_API_KEY"`,
        `wire_api = "responses"`,
        "",
        codexMcpToml(ctx.mcpServers),
      );
      writeFileSync(join(home, "config.toml"), config.join("\n"));
      if (ctx.config.systemPrompt !== undefined) writeFileSync(join(home, "AGENTS.md"), ctx.config.systemPrompt);
      writeSkills(join(home, "skills"), ctx.config);
    },
    invocation(turn) {
      const argv = [ctx.binary ?? "codex", "exec", "--json", "--skip-git-repo-check", "--cd", ctx.workspace];
      const tools = resolveTools(ctx.config.tools);
      if (
        (tools.bash.enabled && tools.bash.policy === "allow") ||
        (tools.files.enabled && tools.files.policy === "allow")
      ) {
        argv.push("--dangerously-bypass-approvals-and-sandbox");
      } else {
        argv.push("--sandbox", "read-only");
      }
      if (turn.outputSchema !== undefined) {
        writeFileSync(schemaPath, JSON.stringify(turn.outputSchema));
        argv.push("--output-schema", schemaPath);
      }
      if (!turn.persist && turn.resume === undefined) argv.push("--ephemeral");
      if (turn.resume !== undefined) argv.push("resume", turn.resume);
      argv.push("-");
      return {
        argv,
        cwd: ctx.workspace,
        stdin: turn.prompt,
        env: definedEnv({ ...ctx.env, CODEX_HOME: home, DAIMYO_MODEL_API_KEY: PLACEHOLDER_KEY }),
      };
    },
    adapt: fromCodexExecJson,
    observe(line, into) {
      const type = line["type"];
      if (type === "thread.started" && typeof line["thread_id"] === "string") into.sessionId = line["thread_id"];
      if (type === "turn.started") into.turns += 1;
      if (type === "turn.completed") into.error = undefined;
      if (type === "item.completed") {
        into.modelErrors = 0;
        const item = line["item"];
        const itemType = typeof item === "object" && item !== null ? (item as Record<string, unknown>)["type"] : undefined;
        if (typeof itemType === "string" && CODEX_TOOL_ITEMS[itemType] === true) into.turns += 1;
        const text = typeof item === "object" && item !== null ? (item as Record<string, unknown>)["text"] : undefined;
        if (itemType === "agent_message" && typeof text === "string") into.lastMessage = text;
      }
      const failure = codexError(line);
      if (failure === undefined) return;
      into.error = `codex: ${failure}`;
      if (type === "error") {
        into.modelErrors += 1;
        into.modelError = failure;
      }
    },
  };
}

/** omp built-in tools per declared group (§6.3), as omp 18.8 names them. */
export const OMP_TOOL_GROUPS = {
  bash: ["bash"],
  files: ["read", "write", "edit", "glob", "grep"],
  web: ["web_search"],
} as const;

/**
 * omp: `omp -p --mode json`, the prompt on stdin.
 *
 * `PI_CODING_AGENT_DIR` under the state dir holds `models.yml` (a `daimyo`
 * provider on the sidecar's OpenAI-compatible chat completions API with
 * the agent's alias plus one entry per distinct model-slot alias and a
 * placeholder key), `config.yml` (the `modelRoles` for the slots: `smol`
 * is the `small` slot and `task` the `subagent` slot §6.3), `mcp.json`
 * (the granted servers), and `skills/`. `--tools` enables the declared
 * groups, `--append-system-prompt` names a file holding the system prompt
 * (kept off the command line, as for Claude Code), and
 * sessions live in `--session-dir`; persistent RPC discovers the transcript
 * file with `get_state` and resumes with `--resume <session file>`.
 *
 * omp has no turn limit: the runner counts model calls (`turn_start`; a
 * failed call that omp retries is not a turn) and stops it past `maxTurns`.
 * A failed call is an assistant message with `stopReason: "error"`.
 */
function ompDriver(ctx: DriverContext): HarnessDriver {
  const agentDir = join(ctx.stateDir, "omp");
  const systemPromptPath = join(ctx.stateDir, "omp-system-prompt.md");
  const sessionDir = join(agentDir, "sessions");
  // The extension ships with the SDK, so omp loads it straight from the
  // image; it reads the endpoint from `DAIMYO_PERMISSION_URL`.
  const permissionExtension = fileURLToPath(new URL("./permission-extension.ts", import.meta.url));
  return {
    kind: "omp",
    schemaInPrompt: true,
    nativeMaxTurns: false,
    prepare() {
      mkdirSync(sessionDir, { recursive: true });
      const model = ctx.config.model;
      // Unset slots stay on the main alias (§6.3).
      const small = ctx.config.models?.small ?? model;
      const subagent = ctx.config.models?.subagent ?? model;
      const compaction = ctx.config.models?.compaction ?? model;
      // Roles resolve `daimyo/<alias>` against this registry, so every
      // distinct slot alias needs its own entry; the main entry also gets
      // the `compactionModel` the pinned omp reads first (§6.3).
      const aliases = [...new Set([model, small, subagent, compaction])];
      // Image input is declared: the granted model accepts images (LiteLLM `supports_vision`), and
      // Claude Code and Codex send an MCP screenshot's image to it. Without this line omp replaces the image
      // with "[image omitted: the active model does not support image input]" (R3-01).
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
          ...(alias === model ? [`        compactionModel: ${JSON.stringify(`daimyo/${compaction}`)}`] : []),
        ]),
        "",
      ];
      writeFileSync(join(agentDir, "models.yml"), models.join("\n"));
      // Assigned roles keep the slots from omp's own role defaults, which
      // name catalog models the grant never covers (§6.3).
      const config = [
        "modelRoles:",
        `  smol: ${JSON.stringify(`daimyo/${small}`)}`,
        `  task: ${JSON.stringify(`daimyo/${subagent}`)}`,
        "",
      ];
      writeFileSync(join(agentDir, "config.yml"), config.join("\n"));
      writeFileSync(join(agentDir, "mcp.json"), piOmpMcpJson(ctx.mcpServers));
      writeSkills(join(agentDir, "skills"), ctx.config);
    },
    invocation(turn) {
      const resolved = resolveTools(ctx.config.tools);
      const tools: string[] = [];
      for (const group of TOOL_GROUPS) {
        if (resolved[group].enabled) tools.push(...OMP_TOOL_GROUPS[group]);
      }
      const argv = [
        ctx.binary ?? "omp",
        "-p",
        "--mode",
        "json",
        "--model",
        `daimyo/${ctx.config.model}`,
        "--no-title",
        "--cwd",
        ctx.workspace,
      ];
      argv.push(...(tools.length > 0 ? ["--tools", tools.join(",")] : ["--no-tools"]));
      if (ctx.config.systemPrompt !== undefined) {
        writeFileSync(systemPromptPath, ctx.config.systemPrompt);
        argv.push(`--append-system-prompt=${systemPromptPath}`);
      }
      // The permission extension decides every built-in call through the
      // sidecar's endpoint, so omp's own approval prompts never appear (§9.4).
      if (turn.permissionUrl !== undefined && tools.length > 0) argv.push("--extension", permissionExtension);
      else argv.push("--auto-approve");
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
          DAIMYO_MODEL_API_KEY: PLACEHOLDER_KEY,
          DAIMYO_PERMISSION_URL: turn.permissionUrl,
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

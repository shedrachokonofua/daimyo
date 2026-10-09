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
import { fromClaudeStreamJson, fromCodexExecJson, fromPiOmp, type AdapterOutput } from "../adapters.ts";
import type { McpServer } from "../env.ts";
import { claudeMcpConfig, codexMcpToml, piOmpMcpJson } from "../mcp.ts";
import type { HarnessConfig, HarnessKind } from "./config.ts";

/**
 * The placeholder credential each CLI sends. The sidecar strips the
 * client's `Authorization` and `x-api-key` and injects the grant's key.
 */
export const PLACEHOLDER_KEY = "daimyo-sidecar";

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
};

/** One harness kind. */
export type HarnessDriver = {
  readonly kind: HarnessKind;
  /** Whether the CLI enforces an output schema itself. */
  readonly nativeSchema: boolean;
  /** Writes skills, MCP config, and instructions. Idempotent. */
  prepare(): void;
  invocation(turn: Turn): Invocation;
  /** Maps raw JSON lines to vocabulary events and the final text. */
  adapt(lines: AsyncIterable<unknown>): AsyncGenerator<AdapterOutput>;
  /** Records session ids, failures, and structured output from one raw line. */
  observe(line: Record<string, unknown>, into: Observation): void;
};

/** Builds the driver for `ctx.config.kind`. */
export function createDriver(ctx: DriverContext): HarnessDriver {
  switch (ctx.config.kind) {
    case "claude-code":
      return claudeDriver(ctx);
    case "codex":
      return codexDriver(ctx);
    case "omp":
      return ompDriver(ctx);
  }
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

/** Claude Code built-in tools per declared group (§6.3), as Claude Code 2.1 names them. */
export const CLAUDE_TOOL_GROUPS = {
  bash: ["Bash", "TaskOutput", "TaskStop"],
  files: ["Read", "Write", "Edit", "Glob", "Grep", "NotebookEdit"],
  web: ["WebFetch", "WebSearch"],
} as const;

/** Claude Code built-ins enabled for `config`, always with `TodoWrite` and, with skills, `Skill`. */
export function claudeBuiltins(config: HarnessConfig): string[] {
  const tools: string[] = ["TodoWrite"];
  if (Object.keys(config.skills).length > 0) tools.push("Skill");
  for (const group of ["bash", "files", "web"] as const) {
    if (config.tools[group]) tools.push(...CLAUDE_TOOL_GROUPS[group]);
  }
  return tools;
}

/**
 * Claude Code: `claude -p --output-format stream-json --verbose`, the
 * prompt on stdin.
 *
 * - Model: `ANTHROPIC_BASE_URL` is the sidecar's model port (LiteLLM's
 *   Anthropic `/v1/messages`), every model slot (`--model`, the haiku/
 *   sonnet/opus defaults, subagents) is the agent's alias, and a
 *   placeholder `ANTHROPIC_AUTH_TOKEN` the sidecar replaces.
 * - Tools: `--tools` limits the built-in set, `--allowedTools` pre-approves
 *   it plus every granted MCP server (`mcp__<grant>`), and
 *   `--permission-mode dontAsk` denies anything else without prompting.
 * - Config: `CLAUDE_CONFIG_DIR` under the state dir (skills in its
 *   `skills/`, sessions in its `projects/`), `--setting-sources user` so a
 *   repository's `.claude/settings.json` cannot widen permissions, and
 *   `--strict-mcp-config` with only the granted servers.
 * - Sessions: `--resume <session_id>`; one-shot tasks run with
 *   `--no-session-persistence`.
 */
function claudeDriver(ctx: DriverContext): HarnessDriver {
  const home = join(ctx.stateDir, "claude");
  const mcpPath = join(ctx.stateDir, "claude-mcp.json");
  const baseUrl = ctx.modelBaseUrl.replace(/\/+$/, "").replace(/\/v1$/, "");
  return {
    kind: "claude-code",
    nativeSchema: true,
    prepare() {
      mkdirSync(home, { recursive: true });
      writeSkills(join(home, "skills"), ctx.config);
      if (ctx.mcpServers.length > 0) writeFileSync(mcpPath, claudeMcpConfig(ctx.mcpServers));
    },
    invocation(turn) {
      // `--json-schema` answers through the synthetic `StructuredOutput` tool,
      // which `--tools` would otherwise filter out.
      const builtins = claudeBuiltins(ctx.config);
      if (turn.outputSchema !== undefined) builtins.push("StructuredOutput");
      const allowed = [...builtins, ...ctx.mcpServers.map((server) => `mcp__${server.name}`)];
      const argv = [
        ctx.binary ?? "claude",
        "-p",
        "--output-format",
        "stream-json",
        "--verbose",
        "--model",
        ctx.config.model,
        "--permission-mode",
        "dontAsk",
        "--setting-sources",
        "user",
        "--tools",
        builtins.join(","),
        "--allowedTools",
        allowed.join(","),
      ];
      if (ctx.mcpServers.length > 0) argv.push("--strict-mcp-config", "--mcp-config", mcpPath);
      else argv.push("--strict-mcp-config");
      if (ctx.config.systemPrompt !== undefined) argv.push("--append-system-prompt", ctx.config.systemPrompt);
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
          ANTHROPIC_DEFAULT_HAIKU_MODEL: ctx.config.model,
          ANTHROPIC_SMALL_FAST_MODEL: ctx.config.model,
          CLAUDE_CODE_SUBAGENT_MODEL: ctx.config.model,
          CLAUDE_CONFIG_DIR: home,
          CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: "1",
          DISABLE_AUTOUPDATER: "1",
          DISABLE_TELEMETRY: "1",
          DISABLE_ERROR_REPORTING: "1",
        }),
      };
    },
    adapt: fromClaudeStreamJson,
    observe(line, into) {
      if (typeof line["session_id"] === "string" && line["type"] === "system") into.sessionId = line["session_id"];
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
 * Codex: `codex exec --json`, the prompt on stdin (`-`).
 *
 * `CODEX_HOME` under the state dir holds `config.toml` (a `daimyo` model
 * provider on the sidecar's OpenAI-compatible Responses API with a
 * placeholder key, the granted MCP servers, web search per `tools.web`),
 * `AGENTS.md` (the system prompt), and `skills/`. Codex has no per-tool
 * switches: with `bash` or `files` it runs without its own sandbox (the
 * Kata VM is the sandbox), otherwise in its read-only sandbox. `maxTurns`
 * has no Codex equivalent. Sessions resume with `codex exec resume <thread_id>`.
 */
function codexDriver(ctx: DriverContext): HarnessDriver {
  const home = join(ctx.stateDir, "codex");
  const schemaPath = join(ctx.stateDir, "codex-output-schema.json");
  return {
    kind: "codex",
    nativeSchema: true,
    prepare() {
      mkdirSync(home, { recursive: true });
      const config = [
        `model = ${JSON.stringify(ctx.config.model)}`,
        `model_provider = "daimyo"`,
        `approval_policy = "never"`,
        `web_search = ${JSON.stringify(ctx.config.tools.web ? "live" : "disabled")}`,
        "",
        "[model_providers.daimyo]",
        `name = "Daimyo model grant"`,
        `base_url = ${JSON.stringify(ctx.modelBaseUrl)}`,
        `env_key = "DAIMYO_MODEL_API_KEY"`,
        `wire_api = "responses"`,
        "",
        codexMcpToml(ctx.mcpServers),
      ];
      writeFileSync(join(home, "config.toml"), config.join("\n"));
      if (ctx.config.systemPrompt !== undefined) writeFileSync(join(home, "AGENTS.md"), ctx.config.systemPrompt);
      writeSkills(join(home, "skills"), ctx.config);
    },
    invocation(turn) {
      const argv = [ctx.binary ?? "codex", "exec", "--json", "--skip-git-repo-check", "--cd", ctx.workspace];
      if (ctx.config.tools.bash || ctx.config.tools.files) argv.push("--dangerously-bypass-approvals-and-sandbox");
      else argv.push("--sandbox", "read-only");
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
      if (line["type"] === "thread.started" && typeof line["thread_id"] === "string") into.sessionId = line["thread_id"];
      if (line["type"] === "turn.failed" || line["type"] === "error") {
        const error = line["error"];
        const message =
          typeof line["message"] === "string"
            ? line["message"]
            : typeof error === "object" && error !== null && typeof (error as Record<string, unknown>)["message"] === "string"
              ? ((error as Record<string, unknown>)["message"] as string)
              : "failed";
        into.error = `codex: ${message}`;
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
 * the agent's alias as its one model and a placeholder key), `mcp.json`
 * (the granted servers), and `skills/`. `--tools` enables the declared
 * groups, `--append-system-prompt` carries the system prompt, and
 * sessions live in `--session-dir` and resume with `--resume <id>`.
 */
function ompDriver(ctx: DriverContext): HarnessDriver {
  const agentDir = join(ctx.stateDir, "omp");
  const sessionDir = join(agentDir, "sessions");
  return {
    kind: "omp",
    nativeSchema: false,
    prepare() {
      mkdirSync(sessionDir, { recursive: true });
      const models = [
        "providers:",
        "  daimyo:",
        `    baseUrl: ${JSON.stringify(ctx.modelBaseUrl)}`,
        "    apiKey: DAIMYO_MODEL_API_KEY",
        "    api: openai-completions",
        "    models:",
        `      - id: ${JSON.stringify(ctx.config.model)}`,
        `        name: ${JSON.stringify(ctx.config.model)}`,
        "",
      ];
      writeFileSync(join(agentDir, "models.yml"), models.join("\n"));
      writeFileSync(join(agentDir, "mcp.json"), piOmpMcpJson(ctx.mcpServers));
      writeSkills(join(agentDir, "skills"), ctx.config);
    },
    invocation(turn) {
      const tools: string[] = [];
      for (const group of ["bash", "files", "web"] as const) {
        if (ctx.config.tools[group]) tools.push(...OMP_TOOL_GROUPS[group]);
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
      if (ctx.config.systemPrompt !== undefined) argv.push("--append-system-prompt", ctx.config.systemPrompt);
      if (turn.resume !== undefined) argv.push("--session-dir", sessionDir, "--resume", turn.resume);
      else if (turn.persist) argv.push("--session-dir", sessionDir);
      else argv.push("--no-session");
      return {
        argv,
        cwd: ctx.workspace,
        stdin: turn.prompt,
        env: definedEnv({ ...ctx.env, PI_CODING_AGENT_DIR: agentDir, DAIMYO_MODEL_API_KEY: PLACEHOLDER_KEY }),
      };
    },
    adapt: fromPiOmp,
    observe(line, into) {
      if (line["type"] === "session" && typeof line["id"] === "string") into.sessionId = line["id"];
      if (line["type"] === "error" && typeof line["message"] === "string") into.error = `omp: ${line["message"]}`;
    },
  };
}

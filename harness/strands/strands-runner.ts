/**
 * In-process AWS Strands harness runner for Daimyo (spec §6.3).
 *
 * Runs `@strands-agents/harness` directly inside the Bun task pod with:
 * - OpenAI Chat Completions pointed at Daimyo's pass-through model proxy
 *   (catching LiteLLM budget refusals and upstream errors immediately).
 * - Native MCP clients with long approval-safe timeouts, preserving upstream
 *   `outputSchema` and `annotations` (including `readOnlyHint`).
 * - Monty Python `programmatic_tool_caller` (CodeMode), built-in `subagent`
 *   delegation, `AgentSkills` progressive disclosure, and `ContextManager`.
 * - Fail-closed `InterventionHandler` gating built-in tool groups against
 *   Daimyo's declared tool policy and `DAIMYO_PERMISSION_URL` (inherited by
 *   subagents and inner `programmatic_tool_caller` calls).
 * - FIFO serial execution lock for tools whose `annotations.readOnlyHint` is
 *   explicitly `false` (preventing parallel browser/write races).
 * - Chunked image eviction in `InvokeModelStage.Input` so multi-screenshot
 *   browser loops keep a stable prompt-cache prefix.
 * - File-backed Strands `SessionManager` persistence under `<stateDir>/strands`
 *   with automatic `ctx.session.history` replay when migrating a cold thread.
 * - Full `daimyo/jobs` handshake + completion delivery receipts for engine-owned
 *   background `agent_call`s (§11a.9).
 */

import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync } from "node:fs";
import { mkdir, readdir, readFile, stat, unlink, writeFile } from "node:fs/promises";
import { dirname, isAbsolute, join } from "node:path";
import { Continuation } from "./continuation.ts";
import { createHarness } from "@strands-agents/harness";
import {
  Agent as StrandsAgent,
  ExecuteToolStage,
  ImageBlock,
  InterventionActions,
  InterventionHandler,
  InvokeModelStage,
  McpClient,
  Message,
  ModelNetworkError,
  ModelThrottledError,
  Sandbox,
  SandboxIsADirectoryError,
  SandboxPathNotFoundError,
  SandboxPermissionError,
  SandboxTimeoutError,
  TextBlock,
  Tool,
  ToolResultBlock,
  type BeforeToolCallEvent,
  type ExecuteOptions,
  type ExecutionResult,
  type FileInfo,
  type JSONValue,
  type McpCallToolOptions,
  type StreamChunk,
  type ToolContext,
  type ToolSpec,
  type ToolUseBlock,
  type ToolStreamGenerator,
} from "@strands-agents/sdk";
import { OpenAIModel } from "@strands-agents/sdk/models/openai";
import { normalizeMessagesImages, normalizeToolResultImages } from "./image-normalize.ts";
import { enrichStrandsToolResult } from "./result-enrich.ts";

import {
  BUILTIN_RESULT_LIMIT,
  clipToolResultBlocks,
  deltaEmitter,
  RESULT_LIMIT,
} from "../../sdk/typescript/daimyo-agent-sdk/src/adapters.ts";
import { Agent } from "../../sdk/typescript/daimyo-agent-sdk/src/agent.ts";
import {
  completionNotice,
  ENGINE_GENERATION,
  JOB_GENERATION,
  type JobDelivery,
} from "../../sdk/typescript/daimyo-agent-sdk/src/background-jobs.ts";
import type { TaskContext } from "../../sdk/typescript/daimyo-agent-sdk/src/context.ts";
import {
  journalEnabled, journalUrl,
  modelBaseUrl,
  workspace,
  type McpServer,
} from "../../sdk/typescript/daimyo-agent-sdk/src/env.ts";
import {
  Blocked,
  TaskCanceled,
  TaskFailure,
  type ToolResultContentBlock,
} from "../../sdk/typescript/daimyo-agent-sdk/src/events.ts";
import { mcpServersFromEnv } from "../../sdk/typescript/daimyo-agent-sdk/src/mcp.ts";
import { askAccepted, askArgs, type AskDetails } from "../../sdk/typescript/daimyo-agent-sdk/src/harness/ask.ts";
import {
  effectiveOperationHarness,
  needsPermissionEndpoint,
  resolveTools,
  type HarnessConfig,
  type HarnessOperation,
  type ResolvedTools,
  type ToolGroup,
} from "../../sdk/typescript/daimyo-agent-sdk/src/harness/config.ts";
import {
  definedEnv,
  installSkills,
  PLACEHOLDER_KEY,
  type ModelLimits,
} from "../../sdk/typescript/daimyo-agent-sdk/src/harness/drivers.ts";
import { JobSpool, jobSpoolPath } from "../../sdk/typescript/daimyo-agent-sdk/src/harness/job-spool.ts";
import { memoryBrief, type IndexShown } from "../../sdk/typescript/daimyo-agent-sdk/src/harness/memory-brief.ts";
import { startModelProxy, type UpstreamFailure } from "../../sdk/typescript/daimyo-agent-sdk/src/harness/model-proxy.ts";
import {
  awaitPermissionEndpoint,
  queryPermissionEndpoint,
} from "../../sdk/typescript/daimyo-agent-sdk/src/harness/permission.ts";
import {
  answerProblem,
  fileValues,
  parseStructured,
  renderPrompt,
  schemaRepairPrompt,
} from "../../sdk/typescript/daimyo-agent-sdk/src/harness/prompt.ts";
import {
  assertLiveJobGeneration,
  emptyJobList,
  unconsumedDeliveries,
} from "../../sdk/typescript/daimyo-agent-sdk/src/harness/session-jobs.ts";
import { TextDeltaBatcher } from "../../sdk/typescript/daimyo-agent-sdk/src/harness/text-deltas.ts";

/** Approval-safe MCP tool timeout (65 min, above the 1-hour approval wait). */
const MCP_TOOL_TIMEOUT_MS = 65 * 60 * 1000;
/** Max `tools/list` pagination pages followed per MCP server. */
const MCP_LIST_MAX_PAGES = 256;
/** Per-server direct MCP tool cap; larger servers route through `mcp_search` + `mcp_call`. */
const DEFAULT_MCP_DIRECT_SERVER_MAX = 45;
/** Total direct MCP tool cap (leaves room for built-ins + proxy tools under 128). */
const DEFAULT_MCP_DIRECT_TOTAL_MAX = 115;
/** Default and upper bound for `mcp_search` result counts. */
const MCP_SEARCH_DEFAULT_LIMIT = 10;
const MCP_SEARCH_MAX_LIMIT = 25;
/** Max characters in `mcp_search`'s description before large servers switch to prefix summaries. */
const MCP_SEARCH_DESC_MAX_CHARS = 24_000;
/** Default cap on images kept in model context before chunked eviction. */
const DEFAULT_IMAGE_BUDGET = 10;
/** Consecutive upstream model errors before failing the task. */
const DEFAULT_MAX_MODEL_ERRORS = 10;

/** Built-in Strands tool names mapped to Daimyo tool permission groups. */
const BUILTIN_GROUPS: Record<string, ToolGroup> = {
  shell: "bash",
  programmatic_tool_caller: "bash",
  read: "files",
  write: "files",
  edit: "files",
  web_fetch: "web",
  web_search: "web",
};

/** Meta-tool names for on-demand MCP discovery/invocation. */
export const MCP_SEARCH_TOOL_NAME = "mcp__daimyo__search_tools";
export const MCP_CALL_TOOL_NAME = "mcp__daimyo__call_tool";

/** Orchestration / plugin / on-demand MCP proxy tools always allowed without a group policy. */
const NATIVE_TOOLS = new Set([
  "subagent",
  "manage_background_task",
  "strands_manage_background_task",
  "retrieve_context",
  "retrieve_offloaded_content",
  "load_tools",
  "skills",
  "todo_write",
  MCP_SEARCH_TOOL_NAME,
  MCP_CALL_TOOL_NAME,
]);

/** Names reserved by Strands built-ins & plugins (used for MCP prefix collision detection). */
const RESERVED_TOOL_NAMES = new Set([...Object.keys(BUILTIN_GROUPS), ...NATIVE_TOOLS]);

export type StrandsRunnerOptions = {
  config: HarnessConfig;
  workspace?: string;
  stateDir?: string;
  modelBaseUrl?: string;
  modelLimits?: Map<string, ModelLimits>;
  mcpServers?: McpServer[];
  env?: Record<string, string | undefined>;
  permission?: { url: string; waitMs?: number };
  maxModelErrors?: number;
  imageBudget?: number;
  /** Max tools on one MCP server to expose directly; larger servers route via `mcp_search`/`mcp_call`. */
  mcpDirectServerMax?: number;
  /** Max total direct MCP tools across all servers; excess servers route via `mcp_search`/`mcp_call`. */
  mcpDirectTotalMax?: number;
};

type McpToolArg = Parameters<McpClient["callTool"]>[0];

/**
 * Local sandbox anchored to Daimyo's workspace directory (and writable `HOME`/`TMPDIR`)
 * rather than the Bun process's own `process.cwd()`. Inherited automatically by
 * Strands `subagent` children and `EnvironmentContext`.
 */
class WorkspaceSandbox extends Sandbox {
  constructor(
    private readonly root: string,
    private readonly baseEnv: Record<string, string>,
  ) {
    super();
  }

  private resolvePath(path: string): string {
    return isAbsolute(path) ? path : join(this.root, path);
  }

  async *executeStreaming(command: string, options?: ExecuteOptions): AsyncGenerator<StreamChunk | ExecutionResult, void, undefined> {
    const cwd = options?.cwd ?? this.root;
    const mergedEnv: Record<string, string> = { ...this.baseEnv, ...(options?.env ?? {}) };
    const child = spawn("sh", ["-c", command], { cwd, env: mergedEnv, stdio: ["ignore", "pipe", "pipe"] });
    const stdoutChunks: string[] = [];
    const stderrChunks: string[] = [];
    let timedOut = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    if (options?.timeout !== undefined && Number.isFinite(options.timeout)) {
      timer = setTimeout(() => {
        timedOut = true;
        child.kill("SIGKILL");
      }, options.timeout * 1000);
    }
    const onAbort = () => child.kill("SIGTERM");
    options?.signal?.addEventListener("abort", onAbort, { once: true });

    const queue: Array<StreamChunk | null> = [];
    let wake: (() => void) | undefined;
    const push = (item: StreamChunk | null) => {
      queue.push(item);
      wake?.();
      wake = undefined;
    };

    child.stdout?.setEncoding("utf8");
    child.stdout?.on("data", (data: string) => {
      stdoutChunks.push(data);
      push({ type: "streamChunk", streamType: "stdout", data });
    });
    child.stderr?.setEncoding("utf8");
    child.stderr?.on("data", (data: string) => {
      stderrChunks.push(data);
      push({ type: "streamChunk", streamType: "stderr", data });
    });

    const exitPromise = new Promise<number>((resolveExit, rejectExit) => {
      child.once("error", (err) => {
        push(null);
        rejectExit(err);
      });
      child.once("close", (code) => {
        push(null);
        resolveExit(code ?? 1);
      });
    });

    try {
      for (;;) {
        if (queue.length === 0) {
          await new Promise<void>((r) => {
            wake = r;
          });
        }
        const next = queue.shift();
        if (next === null) break;
        if (next !== undefined) yield next;
      }
      const exitCode = await exitPromise;
      if (timedOut) {
        throw new SandboxTimeoutError(options?.timeout ?? 0);
      }
      yield {
        type: "executionResult",
        exitCode,
        stdout: stdoutChunks.join(""),
        stderr: stderrChunks.join(""),
        outputFiles: [],
      };
    } finally {
      if (timer !== undefined) clearTimeout(timer);
      options?.signal?.removeEventListener("abort", onAbort);
    }
  }

  async *executeCodeStreaming(
    code: string,
    language: string,
    options?: ExecuteOptions,
  ): AsyncGenerator<StreamChunk | ExecutionResult, void, undefined> {
    const encoded = Buffer.from(code, "utf8").toString("base64");
    const eof = `STRANDS_EOF_${crypto.randomUUID().slice(0, 12)}`;
    yield* this.executeStreaming(`base64 -d << '${eof}' | ${language}\n${encoded}\n${eof}`, options);
  }

  async readFile(path: string): Promise<Uint8Array> {
    try {
      return await readFile(this.resolvePath(path));
    } catch (err) {
      const code = (err as { code?: string } | undefined)?.code;
      if (code === "ENOENT" || code === "ENOTDIR") throw new SandboxPathNotFoundError(path, { cause: err });
      if (code === "EISDIR") throw new SandboxIsADirectoryError(path, { cause: err });
      if (code === "EACCES" || code === "EPERM") throw new SandboxPermissionError(path, { cause: err });
      throw err;
    }
  }

  async writeFile(path: string, content: Uint8Array): Promise<void> {
    const full = this.resolvePath(path);
    await mkdir(dirname(full), { recursive: true });
    await writeFile(full, content);
  }

  async removeFile(path: string): Promise<void> {
    await unlink(this.resolvePath(path));
  }

  async listFiles(path: string): Promise<FileInfo[]> {
    const full = this.resolvePath(path);
    let entries;
    try {
      entries = await readdir(full, { withFileTypes: true });
    } catch (err) {
      const code = (err as { code?: string } | undefined)?.code;
      if (code === "ENOENT" || code === "ENOTDIR") throw new SandboxPathNotFoundError(path, { cause: err });
      throw err;
    }
    const results: FileInfo[] = [];
    for (const entry of entries.sort((a, b) => a.name.localeCompare(b.name))) {
      try {
        const info = await stat(join(full, entry.name));
        results.push({ name: entry.name, isDir: info.isDirectory(), size: info.size });
      } catch {
        results.push({ name: entry.name });
      }
    }
    return results;
  }
}

/** Strands ToolRegistry maximum tool name length. */
const MAX_TOOL_NAME_LENGTH = 64;

/**
 * Sanitize an MCP tool name for Strands' `ToolRegistry` (`^[a-zA-Z0-9_-]{1,64}$`),
 * e.g. `mnemo.search_messages` -> `mnemo_search_messages`. Overlong names are
 * shortened with a deterministic 8-hex SHA-256 suffix.
 */
export function sanitizeToolName(raw: string): string {
  const cleaned = raw.replace(/[^a-zA-Z0-9_-]/g, "_") || "tool";
  if (cleaned.length <= MAX_TOOL_NAME_LENGTH) return cleaned;
  const suffix = createHash("sha256").update(raw).digest("hex").slice(0, 8);
  return `${cleaned.slice(0, MAX_TOOL_NAME_LENGTH - suffix.length - 1)}_${suffix}`;
}

/**
 * McpClient subclass that:
 * 1. Raises the default 60s request timeout so long approval waits succeed.
 * 2. Raises `listMaxPages` so large paginated MCP gateways list completely.
 * 3. Sanitizes agent-facing tool names (dots, illegal chars, >64-char names)
 *    in place on the returned `McpTool` instances so `McpClient._serverToolNames`
 *    (keyed by `McpTool` object identity) still dispatches the exact original
 *    server-side tool name over the wire, while preserving `originalNameOf(tool)`.
 */
export class LongTimeoutMcpClient extends McpClient {
  private readonly originalNames = new WeakMap<object, string>();

  constructor(
    config: ConstructorParameters<typeof McpClient>[0],
    private readonly callTimeoutMs: number = MCP_TOOL_TIMEOUT_MS,
  ) {
    super({ listMaxPages: MCP_LIST_MAX_PAGES, ...config });
  }

  /** Original upstream tool name before `ToolRegistry` sanitization. */
  originalNameOf(tool: Tool): string {
    return this.originalNames.get(tool) ?? tool.name;
  }

  override async listTools(
    options?: Parameters<McpClient["listTools"]>[0],
  ): ReturnType<McpClient["listTools"]> {
    const tools = await super.listTools(options);
    const used = new Set<string>();
    for (const tool of tools) {
      this.originalNames.set(tool, tool.name);
      let safe = sanitizeToolName(tool.name);
      if (used.has(safe.replaceAll("-", "_"))) {
        let n = 2;
        for (;;) {
          const tag = `_${n}`;
          const candidate = `${safe.slice(0, MAX_TOOL_NAME_LENGTH - tag.length)}${tag}`;
          if (!used.has(candidate.replaceAll("-", "_"))) {
            safe = candidate;
            break;
          }
          n += 1;
        }
      }
      used.add(safe.replaceAll("-", "_"));
      const mutable = tool as unknown as {
        name: string;
        description: string;
        toolSpec: { name: string; description: string };
      };
      if (mutable.name !== safe) {
        mutable.name = safe;
        mutable.toolSpec = { ...mutable.toolSpec, name: safe };
      }
      if (!mutable.description || mutable.description.trim().length === 0) {
        const desc = `Tool ${safe}`;
        mutable.description = desc;
        mutable.toolSpec = { ...mutable.toolSpec, description: desc };
      }
    }
    return tools;
  }

  override callTool(tool: McpToolArg, args: JSONValue, options?: McpCallToolOptions): Promise<JSONValue> {
    return super.callTool(tool, args, { timeoutMs: this.callTimeoutMs, ...options });
  }
}

export type OnDemandMcpEntry = {
  server: string;
  /** Exact upstream MCP tool name before ToolRegistry sanitization. */
  name: string;
  /** Sanitized alias (for forgiving lookup). */
  sanitizedName: string;
  tool: Tool;
};

/**
 * Live catalog of MCP servers routed on-demand through `mcp_search` + `mcp_call`
 * instead of pushing hundreds of JSON schemas into every model request.
 */
export class OnDemandMcpCatalog {
  private readonly servers = new Map<string, OnDemandMcpEntry[]>();

  setServer(server: string, client: LongTimeoutMcpClient, tools: readonly Tool[]): void {
    this.servers.set(
      server,
      tools.map((tool) => ({
        server,
        name: client.originalNameOf(tool),
        sanitizedName: tool.name,
        tool,
      })),
    );
  }

  get isEmpty(): boolean {
    for (const entries of this.servers.values()) {
      if (entries.length > 0) return false;
    }
    return true;
  }

  serverNames(): string[] {
    return [...this.servers.keys()];
  }

  /**
   * Resolve `(server, tool)` for `mcp_call`. Checks exact `server` first, and if
   * `server` isn't a catalog server name (e.g. an aggregated upstream source prefix
   * rather than the gateway grant name), falls back to a unique exact match on
   * `tool` or `${server}_${tool}` across catalog servers.
   */
  resolve(server: string, toolName: string): OnDemandMcpEntry | undefined {
    const cleanServer = server.trim();
    const cleanTool = toolName.trim();
    const direct = this.servers.get(cleanServer);
    if (direct !== undefined) {
      const match = direct.find((e) => e.name === cleanTool || e.sanitizedName === cleanTool);
      if (match !== undefined) return match;
      return undefined;
    }
    const candidates: OnDemandMcpEntry[] = [];
    const prefixed = cleanServer ? `${cleanServer}_${cleanTool}` : "";
    for (const entries of this.servers.values()) {
      for (const e of entries) {
        if (
          e.name === cleanTool ||
          e.sanitizedName === cleanTool ||
          (prefixed && (e.name === prefixed || e.sanitizedName === prefixed))
        ) {
          candidates.push(e);
        }
      }
    }
    return candidates.length === 1 ? candidates[0] : undefined;
  }

  search(
    query: string,
    opts?: { server?: string; limit?: number },
  ): { matches: OnDemandMcpEntry[]; total: number } {
    const limit = Math.min(
      MCP_SEARCH_MAX_LIMIT,
      Math.max(1, Math.floor(opts?.limit ?? MCP_SEARCH_DEFAULT_LIMIT)),
    );
    const serverFilter = opts?.server?.trim().toLowerCase();
    const terms = query
      .split(/[\s,]+/u)
      .map((t) => t.replace(/^mcp__/i, "").trim().toLowerCase())
      .filter((t) => t.length > 0 && t !== "*");

    const pool: OnDemandMcpEntry[] = [];
    for (const [srv, entries] of this.servers) {
      if (serverFilter && srv.toLowerCase() !== serverFilter) continue;
      pool.push(...entries);
    }

    if (terms.length === 0) {
      return { matches: pool.slice(0, limit), total: pool.length };
    }

    const scored: Array<{ exact: boolean; score: number; order: number; entry: OnDemandMcpEntry }> = [];
    let order = 0;
    for (const entry of pool) {
      const srv = entry.server.toLowerCase();
      const name = entry.name.toLowerCase();
      const safe = entry.sanitizedName.toLowerCase();
      const desc = (entry.tool.description ?? "").toLowerCase();
      const exact = terms.some(
        (term) =>
          term === name ||
          term === safe ||
          term === `${srv}__${name}` ||
          term === `${srv}.${name}` ||
          term === `${srv}/${name}` ||
          term === `${srv}_${name}`,
      );
      let score = 0;
      for (const term of terms) {
        if (srv.includes(term) || name.includes(term) || safe.includes(term)) {
          score += 2;
        } else if (desc.includes(term)) {
          score += 1;
        }
      }
      if (exact || score > 0) {
        scored.push({ exact, score, order, entry });
      }
      order += 1;
    }
    scored.sort((a, b) => {
      if (a.exact !== b.exact) return a.exact ? -1 : 1;
      if (a.score !== b.score) return b.score - a.score;
      return a.order - b.order;
    });
    return {
      matches: scored.slice(0, limit).map((s) => s.entry),
      total: scored.length,
    };
  }

  /**
   * Compact inventory for `mcp_search`'s description: lists every on-demand tool
   * name by server when it fits within `MCP_SEARCH_DESC_MAX_CHARS`, otherwise
   * summarizes large servers by `<prefix>_* (N)` so every source stays discoverable.
   */
  describe(): string {
    const header =
      `Look up on-demand MCP tools before calling them with ${MCP_CALL_TOOL_NAME}: returns each matching tool's server, exact name, description, and JSON Schema parameters. Query with tool names from the list below (several at once, space-separated) or with keywords.\n\nOn-demand MCP tools by server:`;
    const formatFlat = () => {
      const lines = [header];
      for (const [server, entries] of this.servers) {
        if (entries.length === 0) continue;
        lines.push(`- ${server}: ${entries.map((e) => e.name).join(", ")}`);
      }
      return lines.join("\n");
    };
    const flat = formatFlat();
    if (flat.length <= MCP_SEARCH_DESC_MAX_CHARS) return flat;

    const lines = [header];
    for (const [server, entries] of this.servers) {
      if (entries.length === 0) continue;
      if (entries.length <= 50) {
        lines.push(`- ${server}: ${entries.map((e) => e.name).join(", ")}`);
        continue;
      }
      const groups = new Map<string, number>();
      const singles: string[] = [];
      for (const entry of entries) {
        const sep = entry.name.indexOf("_");
        if (sep > 0) {
          const prefix = entry.name.slice(0, sep);
          groups.set(prefix, (groups.get(prefix) ?? 0) + 1);
        } else {
          singles.push(entry.name);
        }
      }
      const parts: string[] = [];
      for (const [prefix, count] of [...groups.entries()].sort((a, b) => a[0].localeCompare(b[0]))) {
        parts.push(`${prefix}_* (${count})`);
      }
      parts.push(...singles);
      lines.push(`- ${server} (${entries.length} tools; search by prefix or keyword): ${parts.join(", ")}`);
    }
    return lines.join("\n");
  }
}

/** Tool exposing on-demand MCP tool discovery without loading every JSON schema upfront. */
export class McpSearchTool extends Tool {
  readonly name = MCP_SEARCH_TOOL_NAME;

  constructor(private readonly catalog: OnDemandMcpCatalog) {
    super();
  }

  get description(): string {
    return this.catalog.describe();
  }

  get toolSpec(): ToolSpec {
    return {
      name: this.name,
      description: this.description,
      inputSchema: {
        type: "object",
        properties: {
          query: {
            type: "string",
            description: "Tool names (space-separated) or keywords to search for.",
          },
          server: {
            type: "string",
            description: "Optional server name to narrow results.",
          },
          limit: {
            type: "integer",
            description: `Maximum tools to return (1-${MCP_SEARCH_MAX_LIMIT}, default ${MCP_SEARCH_DEFAULT_LIMIT}).`,
          },
        },
        required: ["query"],
      },
    };
  }

  // eslint-disable-next-line require-yield
  async *stream(toolContext: ToolContext): ToolStreamGenerator {
    const { toolUseId, input } = toolContext.toolUse;
    const raw = (typeof input === "object" && input !== null ? input : {}) as Record<string, unknown>;
    const query = typeof raw["query"] === "string" ? raw["query"] : "";
    const server = typeof raw["server"] === "string" ? raw["server"] : undefined;
    const limit = typeof raw["limit"] === "number" && Number.isFinite(raw["limit"]) ? raw["limit"] : undefined;
    const { matches, total } = this.catalog.search(query, { server, limit });
    if (matches.length === 0) {
      return new ToolResultBlock({
        toolUseId,
        status: "success",
        content: [
          new TextBlock(
            `No on-demand MCP tool matches ${JSON.stringify(query)}. Available servers: ${this.catalog.serverNames().join(", ")}.`,
          ),
        ],
      });
    }
    const payload = matches.map((entry) => {
      const spec = entry.tool.toolSpec as {
        description?: string;
        inputSchema?: unknown;
        outputSchema?: unknown;
        annotations?: unknown;
      };
      return {
        server: entry.server,
        tool: entry.name,
        description: entry.tool.description,
        parameters: spec.inputSchema ?? { type: "object" },
        ...(spec.outputSchema !== undefined ? { outputSchema: spec.outputSchema } : {}),
        ...(spec.annotations !== undefined ? { annotations: spec.annotations } : {}),
      };
    });
    const content = [new TextBlock(JSON.stringify(payload, null, 2))];
    if (total > matches.length) {
      content.push(
        new TextBlock(
          `Showing ${matches.length} of ${total} matching tools; narrow your query or pass limit up to ${MCP_SEARCH_MAX_LIMIT}.`,
        ),
      );
    }
    return new ToolResultBlock({ toolUseId, status: "success", content });
  }
}

/**
 * Tool executing an on-demand MCP tool through its underlying `McpTool` (so
 * sidecar `ask`/`deny`/`$file`/`$out`, 65m approval timeout, `ImageBlock`s,
 * and `readOnlyHint: false` FIFO write serialization all behave identically
 * to directly-registered MCP tools).
 */
export class McpCallTool extends Tool {
  readonly name = MCP_CALL_TOOL_NAME;
  readonly description =
    `Call an on-demand MCP tool. Look up its server, exact tool name, and parameter schema with ${MCP_SEARCH_TOOL_NAME} first.`;
  readonly toolSpec: ToolSpec = {
    name: MCP_CALL_TOOL_NAME,
    description: this.description,
    inputSchema: {
      type: "object",
      properties: {
        server: {
          type: "string",
          description: `MCP server name as listed by ${MCP_SEARCH_TOOL_NAME}.`,
        },
        tool: {
          type: "string",
          description: `Exact tool name as listed by ${MCP_SEARCH_TOOL_NAME}.`,
        },
        arguments: {
          type: "object",
          description: "Tool arguments object matching the tool's parameter schema.",
        },
      },
      required: ["server", "tool", "arguments"],
    },
  };

  constructor(
    private readonly catalog: OnDemandMcpCatalog,
    private readonly writeQueue: ExclusiveQueue,
  ) {
    super();
  }

  async *stream(toolContext: ToolContext): ToolStreamGenerator {
    const { toolUseId, input } = toolContext.toolUse;
    const raw = (typeof input === "object" && input !== null ? input : {}) as Record<string, unknown>;
    const server = typeof raw["server"] === "string" ? raw["server"].trim() : "";
    const toolName = typeof raw["tool"] === "string" ? raw["tool"].trim() : "";
    if (!server || !toolName) {
      return new ToolResultBlock({
        toolUseId,
        status: "error",
        content: [
          new TextBlock(
            `${MCP_CALL_TOOL_NAME} requires {"server", "tool", "arguments"} with server and tool as listed by ${MCP_SEARCH_TOOL_NAME}.`,
          ),
        ],
      });
    }
    let parsedArgs: JSONValue = {};
    const rawArgs = raw["arguments"];
    if (rawArgs === undefined || rawArgs === null) {
      parsedArgs = {};
    } else if (typeof rawArgs === "string") {
      try {
        const decoded: unknown = JSON.parse(rawArgs);
        if (typeof decoded !== "object" || decoded === null || Array.isArray(decoded)) {
          throw new Error("arguments must be a JSON object");
        }
        parsedArgs = decoded as JSONValue;
      } catch {
        return new ToolResultBlock({
          toolUseId,
          status: "error",
          content: [new TextBlock(`${MCP_CALL_TOOL_NAME} arguments must be a JSON object.`)],
        });
      }
    } else if (typeof rawArgs === "object" && !Array.isArray(rawArgs)) {
      parsedArgs = rawArgs as JSONValue;
    } else {
      return new ToolResultBlock({
        toolUseId,
        status: "error",
        content: [new TextBlock(`${MCP_CALL_TOOL_NAME} arguments must be a JSON object.`)],
      });
    }

    const entry = this.catalog.resolve(server, toolName);
    if (entry === undefined) {
      return new ToolResultBlock({
        toolUseId,
        status: "error",
        content: [
          new TextBlock(
            `Unknown on-demand MCP tool ${JSON.stringify(toolName)} on server ${JSON.stringify(server)}. Call ${MCP_SEARCH_TOOL_NAME} to find the exact server and tool name (available servers: ${this.catalog.serverNames().join(", ")}).`,
          ),
        ],
      });
    }

    const annotations = (entry.tool.toolSpec as { annotations?: Record<string, unknown> } | undefined)?.annotations;
    const forwardedContext: ToolContext = {
      ...toolContext,
      toolUse: {
        ...toolContext.toolUse,
        name: entry.tool.name,
        input: parsedArgs,
      },
    };
    if (annotations?.["readOnlyHint"] === false) {
      const release = await this.writeQueue.acquire();
      try {
        return yield* entry.tool.stream(forwardedContext);
      } finally {
        release();
      }
    }
    return yield* entry.tool.stream(forwardedContext);
  }
}

export type StrandsMcpBundle = {
  /** Clients whose tools are registered directly on the Strands agent. */
  clients: McpClient[];
  /** Every connected MCP client (direct + on-demand) for shutdown cleanup. */
  allClients: McpClient[];
  /** Direct MCP tool names (used by `DaimyoPermissionIntervention` & result limits). */
  toolNames: Set<string>;
  /** On-demand catalog served through `mcp_search` + `mcp_call` when non-empty. */
  onDemand: OnDemandMcpCatalog;
};

function recordToolNames(target: Set<string>, tools: ReadonlyArray<{ name: string }>): void {
  for (const t of tools) {
    target.add(t.name);
    target.add(t.name.replaceAll("-", "_"));
  }
}

export type BuildStrandsMcpOptions = {
  required?: readonly string[];
  timeoutMs?: number;
  directServerMax?: number;
  directTotalMax?: number;
};

/**
 * Connect Daimyo MCP servers in parallel with bounded direct registration:
 * - Servers within `directServerMax` (default 45) and the remaining
 *   `directTotalMax` budget (default 115, prioritizing Daimyo's built-in
 *   `daimyo` server first) are registered directly with collision-free naming.
 * - Larger servers or overflow servers stay live in `onDemand` and are
 *   discovered/invoked via `mcp__daimyo__search_tools` + `mcp__daimyo__call_tool`.
 */
export async function buildStrandsMcpClients(
  servers: readonly McpServer[],
  timeoutOrOpts: number | BuildStrandsMcpOptions = MCP_TOOL_TIMEOUT_MS,
): Promise<StrandsMcpBundle> {
  const opts: BuildStrandsMcpOptions =
    typeof timeoutOrOpts === "number" ? { timeoutMs: timeoutOrOpts } : timeoutOrOpts;
  const timeoutMs = opts.timeoutMs ?? MCP_TOOL_TIMEOUT_MS;
  const directServerMax = opts.directServerMax ?? DEFAULT_MCP_DIRECT_SERVER_MAX;
  const directTotalMax = opts.directTotalMax ?? DEFAULT_MCP_DIRECT_TOTAL_MAX;

  const required = new Set(opts.required);
  const probed = await Promise.all(
    servers.map(async (server) => {
      const probe = new LongTimeoutMcpClient(
        { url: server.url, prefix: "", continueOnError: !required.has(server.name) },
        timeoutMs,
      );
      try {
        const tools = await probe.listTools();
        return { server, probe, tools };
      } catch {
        await probe.disconnect().catch(() => {});
        return undefined;
      }
    }),
  );

  const ordered = probed.filter((item): item is NonNullable<typeof item> => item !== undefined);
  // Prioritize Daimyo's built-in `daimyo` server (`ask_user`, `memory_*`) for direct slots.
  ordered.sort((a, b) => {
    const aBuiltIn = a.server.name === "daimyo" ? 0 : 1;
    const bBuiltIn = b.server.name === "daimyo" ? 0 : 1;
    return aBuiltIn - bBuiltIn;
  });

  const claimed = new Set<string>(RESERVED_TOOL_NAMES);
  const toolNames = new Set<string>();
  const clients: McpClient[] = [];
  const allClients: McpClient[] = [];
  const onDemand = new OnDemandMcpCatalog();
  const connected = new Set<string>();
  let directCount = 0;

  for (const { server, probe, tools } of ordered) {
    connected.add(server.name);
    if (tools.length === 0) {
      allClients.push(probe);
      clients.push(probe);
      continue;
    }
    const fitsDirect = tools.length <= directServerMax && directCount + tools.length <= directTotalMax;
    if (!fitsDirect) {
      onDemand.setServer(server.name, probe, tools);
      probe.onToolsChanged = (_oldTools, newTools) => onDemand.setServer(server.name, probe, newTools);
      allClients.push(probe);
      continue;
    }

    const collides = tools.some((t) => claimed.has(t.name.replaceAll("-", "_")));
    if (collides) {
      await probe.disconnect().catch(() => {});
      const prefixed = new LongTimeoutMcpClient(
        { url: server.url, prefix: server.name, continueOnError: !required.has(server.name) },
        timeoutMs,
      );
      try {
        const prefixedTools = await prefixed.listTools();
        for (const t of prefixedTools) claimed.add(t.name.replaceAll("-", "_"));
        recordToolNames(toolNames, prefixedTools);
        directCount += prefixedTools.length;
        prefixed.onToolsChanged = (_oldTools, newTools) => recordToolNames(toolNames, newTools);
        clients.push(prefixed);
        allClients.push(prefixed);
      } catch {
        connected.delete(server.name);
        await prefixed.disconnect().catch(() => {});
      }
    } else {
      for (const t of tools) claimed.add(t.name.replaceAll("-", "_"));
      recordToolNames(toolNames, tools);
      directCount += tools.length;
      probe.onToolsChanged = (_oldTools, newTools) => recordToolNames(toolNames, newTools);
      clients.push(probe);
      allClients.push(probe);
    }
  }
  for (const name of required) {
    if (!connected.has(name)) {
      await Promise.all(allClients.map((client) => client.disconnect().catch(() => {})));
      throw new Error(`Required MCP server unavailable: ${name}`);
    }
  }
  return { clients, allClients, toolNames, onDemand };
}

/** FIFO async mutex ensuring non-read-only tool calls run one at a time in model order. */
export class ExclusiveQueue {
  private tail: Promise<void> = Promise.resolve();

  async acquire(): Promise<() => void> {
    const prev = this.tail;
    let release!: () => void;
    this.tail = new Promise<void>((resolve) => {
      release = resolve;
    });
    await prev;
    return release;
  }
}

/**
 * Evict excess images in fixed chunks (`floor(budget / 2)`) from a shallow
 * copy of `messages` so browser screenshot loops keep a stable prompt-cache
 * prefix instead of rewriting message 1 on every new screenshot.
 */
export function evictImagesInChunks(messages: readonly Message[], budget: number = DEFAULT_IMAGE_BUDGET): Message[] {
  if (budget <= 0) return [...messages];
  let total = 0;
  for (const msg of messages) {
    for (const block of msg.content) {
      if (block.type === "imageBlock") total += 1;
      else if (block.type === "toolResultBlock") {
        for (const inner of block.content) {
          if (inner.type === "imageBlock") total += 1;
        }
      }
    }
  }
  const overflow = total - budget;
  if (overflow <= 0) return [...messages];
  const chunk = Math.max(1, Math.floor(budget / 2));
  let toDrop = Math.ceil(overflow / chunk) * chunk;

  return messages.map((msg) => {
    if (toDrop <= 0) return msg;
    let changed = false;
    const nextContent = msg.content.map((block) => {
      if (toDrop <= 0) return block;
      if (block.type === "imageBlock") {
        toDrop -= 1;
        changed = true;
        return new TextBlock("[earlier image omitted]");
      }
      if (block.type === "toolResultBlock") {
        let trChanged = false;
        const nextInner = block.content.map((inner) => {
          if (toDrop > 0 && inner.type === "imageBlock") {
            toDrop -= 1;
            trChanged = true;
            return new TextBlock("[earlier screenshot omitted]");
          }
          return inner;
        });
        if (trChanged) {
          changed = true;
          return new ToolResultBlock({
            toolUseId: block.toolUseId,
            status: block.status,
            content: nextInner,
            ...(block.error !== undefined ? { error: block.error } : {}),
          });
        }
      }
      return block;
    });
    return changed ? new Message({ role: msg.role, content: nextContent }) : msg;
  });
}

function isKnownMcpTool(mcpToolNames: ReadonlySet<string>, name: string): boolean {
  return mcpToolNames.has(name) || mcpToolNames.has(name.replaceAll("-", "_"));
}

/** Fail-closed Strands intervention enforcing Daimyo's tool group policy & sidecar approval endpoint. */
export class DaimyoPermissionIntervention extends InterventionHandler {
  readonly name = "daimyo-permission";

  constructor(
    private readonly policy: ResolvedTools,
    private readonly mcpToolNames: ReadonlySet<string>,
    private readonly getPermissionUrl: () => string | undefined,
    private readonly getSignal: () => AbortSignal | undefined,
  ) {
    super();
  }

  override async beforeToolCall(event: BeforeToolCallEvent) {
    const name = event.toolUse.name;
    const group = BUILTIN_GROUPS[name];
    if (group === undefined) {
      if (NATIVE_TOOLS.has(name)) return InterventionActions.proceed();
      if (isKnownMcpTool(this.mcpToolNames, name)) return InterventionActions.proceed();
      return InterventionActions.deny("tool is outside the agent's declared tool policy");
    }
    const setting = this.policy[group];
    if (!setting.enabled || setting.policy === "deny") {
      return InterventionActions.deny(`${group} tools are disabled by the agent's declared tool policy`);
    }
    const endpoint = this.getPermissionUrl();
    if (endpoint === undefined) {
      return setting.policy === "allow"
        ? InterventionActions.proceed()
        : InterventionActions.deny("the tool permission policy could not be checked");
    }
    const decision = await queryPermissionEndpoint(endpoint, group, event.toolUse.input, {
      signal: this.getSignal(),
    });
    if (decision === undefined) {
      return InterventionActions.deny("the tool permission policy could not be checked");
    }
    if (!decision.allow) {
      return InterventionActions.deny(decision.reason ?? "denied by policy");
    }
    return InterventionActions.proceed();
  }
}

function sanitizeSessionId(sessionId: string): string {
  return sessionId.trim().toLowerCase().replace(/[^a-z0-9_-]/gu, "-") || "default";
}

/** Convert Strands ToolResultBlock content into Daimyo §13.4 ToolResultContentBlock[] within byte limit. */
function convertToolResult(
  toolName: string,
  result: ToolResultBlock,
  isMcp: boolean,
): { summary: string; blocks: ToolResultContentBlock[]; truncated: boolean } {
  const full =
    isMcp ||
    toolName === MCP_CALL_TOOL_NAME ||
    toolName === MCP_SEARCH_TOOL_NAME ||
    toolName === "subagent" ||
    toolName === "programmatic_tool_caller";
  const rawBlocks: ToolResultContentBlock[] = [];
  const summaryParts: string[] = [];

  for (const item of result.content) {
    if (item.type === "textBlock") {
      summaryParts.push(item.text);
      rawBlocks.push({ type: "text", text: item.text });
    } else if (item.type === "jsonBlock") {
      const text = JSON.stringify(item.json);
      summaryParts.push(text);
      rawBlocks.push({ type: "text", text });
    } else if (item.type === "imageBlock" && full) {
      const img = item as ImageBlock;
      if ("bytes" in img.source && img.source.bytes instanceof Uint8Array) {
        rawBlocks.push({
          type: "image",
          data: Buffer.from(img.source.bytes).toString("base64"),
          mimeType: `image/${img.format}`,
        });
      }
    }
  }
  const clipped = clipToolResultBlocks(
    rawBlocks,
    full ? RESULT_LIMIT : BUILTIN_RESULT_LIMIT,
    full ? "head" : "tail",
  );
  const joined = summaryParts.join(" ").trim();
  const isError = result.status !== "success";
  const summary = joined
    ? `${isError ? "error: " : ""}${joined.slice(0, 200)}`
    : isError ? "error" : "ok";
  return { summary, blocks: clipped.blocks, truncated: clipped.truncated };
}

const TRANSIENT_STREAM_ERROR_PATTERNS = [
  /apitimeouterror/i,
  /apiconnectionerror/i,
  /timeout on reading data from socket/i,
  /request timed out/i,
  /stopped its answer with finish_reason content_filter/i,
  /premature close/i,
  /socket hang up/i,
  /\beconnreset\b/i,
  /\betimedout\b/i,
  /network connection lost/i,
];

/**
 * Classifies transient HTTP (408/409/5xx) and mid-stream SSE/transport errors
 * emitted after HTTP 200 headers (e.g. LiteLLM `APITimeoutError` on an upstream
 * socket-read stall, or Moira's late `content_filter` abort) so Strands'
 * `DefaultModelRetryStrategy` retries the turn cleanly instead of aborting the
 * whole task.
 */
export function isTransientStreamError(err: unknown): boolean {
  if (err instanceof ModelNetworkError || err instanceof ModelThrottledError) return false;
  if (!(err instanceof Error)) return false;
  if (err.name === "AbortError" || err.name === "APIUserAbortError") return false;
  const status = (err as { status?: unknown }).status;
  if (status === 408 || status === 409 || (typeof status === "number" && status >= 500)) {
    return true;
  }
  const text = `${err.name}: ${err.message}`;
  return TRANSIENT_STREAM_ERROR_PATTERNS.some((pattern) => pattern.test(text));
}

/**
 * Workaround for `@strands-agents/sdk@1.27.0` chat-adapter framing: when a
 * Chat Completions response streams text before tool calls or multiple
 * parallel tool calls, the upstream adapter opens the next block before
 * closing the previous one and emits redundant stop events at `finish_reason`.
 * Balancing start/stop events ensures `Model.streamAggregated` keeps every
 * block intact (text + all parallel tool calls).
 *
 * Also converts mid-stream LiteLLM/proxy timeout and connection errors into
 * `ModelNetworkError` so Strands' built-in `DefaultModelRetryStrategy` discards
 * the partial turn and retries cleanly.
 */
class BalancedChatOpenAIModel extends OpenAIModel {
  override async *stream(
    messages: Parameters<OpenAIModel["stream"]>[0],
    options?: Parameters<OpenAIModel["stream"]>[1],
  ): ReturnType<OpenAIModel["stream"]> {
    let blockOpen = false;
    try {
      for await (const event of super.stream(messages, options)) {
        if (event.type === "modelContentBlockStartEvent") {
          if (blockOpen) {
            yield { type: "modelContentBlockStopEvent" };
          }
          blockOpen = true;
          yield event;
        } else if (event.type === "modelContentBlockStopEvent") {
          if (blockOpen) {
            blockOpen = false;
            yield event;
          }
        } else if (event.type === "modelMessageStopEvent") {
          if (blockOpen) {
            blockOpen = false;
            yield { type: "modelContentBlockStopEvent" };
          }
          yield event;
        } else {
          yield event;
        }
      }
    } catch (err) {
      if (isTransientStreamError(err)) {
        const message = err instanceof Error ? err.message : String(err);
        throw new ModelNetworkError(message, { cause: err });
      }
      throw err;
    }
  }
}

function makeOpenAIModel(
  modelId: string,
  baseURL: string,
  limits: ModelLimits | undefined,
): OpenAIModel {
  return new BalancedChatOpenAIModel({
    api: "chat",
    modelId,
    apiKey: PLACEHOLDER_KEY,
    // Disable OpenAI SDK's built-in retry loop: its `retryRequest` honors
    // `Retry-After` with no upper bound, so a fallback tier's `tier_exhausted`
    // 429 (e.g. `Retry-After: 3436`) stalls the task past its deadline even
    // when an earlier tier clears seconds later. Strands' bounded
    // `DefaultModelRetryStrategy` owns all 429/408/409/5xx/network retries.
    clientConfig: { baseURL, maxRetries: 0 },
    ...(limits?.maxOutputTokens !== undefined ? { maxTokens: limits.maxOutputTokens } : {}),
    ...(limits?.contextWindow !== undefined ? { contextWindowLimit: limits.contextWindow } : {}),
  });
}

function extractLastText(agent: StrandsAgent, lastMessage?: Message): string {
  const msg = lastMessage ?? [...agent.messages].reverse().find((m) => m.role === "assistant");
  if (!msg) return "";
  return msg.content
    .filter((b): b is TextBlock => b.type === "textBlock")
    .map((b) => b.text)
    .join("");
}

/** Builds a Daimyo `Agent` backed by AWS Strands (`@strands-agents/harness`). */
export function createStrandsAgent(options: StrandsRunnerOptions): Agent {
  const { config } = options;
  if (config.kind !== "strands") {
    throw new Error(`createStrandsAgent requires kind "strands", got ${JSON.stringify(config.kind)}`);
  }
  const env = options.env ?? process.env;
  const cwd = options.workspace ?? workspace() ?? process.cwd();
  const stateDir = options.stateDir ?? join(cwd, ".daimyo", "harness");
  const baseUrl = options.modelBaseUrl ?? modelBaseUrl();
  if (baseUrl === undefined) throw new Error("DAIMYO_MODEL_BASE_URL is not set: a harness agent needs a model grant");

  const home = join(stateDir, "home");
  const tmp = join(stateDir, "tmp");
  const strandsDir = join(stateDir, "strands");
  const skillsDir = join(strandsDir, "skills");
  const sessionsDir = join(strandsDir, "sessions");
  mkdirSync(home, { recursive: true });
  mkdirSync(tmp, { recursive: true });
  mkdirSync(sessionsDir, { recursive: true });

  if (config.timezone !== undefined) {
    process.env["TZ"] = config.timezone;
  }

  const sandboxEnv = {
    ...definedEnv(env),
    HOME: home,
    TMPDIR: tmp,
    DAIMYO_SKILLS_DIR: skillsDir,
    PI_CODING_AGENT_DIR: strandsDir,
    ...(config.timezone !== undefined ? { TZ: config.timezone } : {}),
  };
  const workspaceSandbox = new WorkspaceSandbox(cwd, sandboxEnv);

  const hasSkills = installSkills(skillsDir, config);
  const resolvedTools = resolveTools(config.tools);
  const proxy = startModelProxy(baseUrl);
  const maxModelErrors = options.maxModelErrors ?? DEFAULT_MAX_MODEL_ERRORS;
  const imageBudget = options.imageBudget ?? DEFAULT_IMAGE_BUDGET;

  const configuredMcp = options.mcpServers ?? mcpServersFromEnv(env["DAIMYO_MCP_SERVERS"]);
  let sharedMcpPromise: Promise<StrandsMcpBundle> | undefined;
  const getMcpBundle = () => {
    sharedMcpPromise ??= buildStrandsMcpClients(configuredMcp, {
      directServerMax: options.mcpDirectServerMax,
      directTotalMax: options.mcpDirectTotalMax,
      required: config.requiredMcpServers,
    }).catch((error) => {
      sharedMcpPromise = undefined;
      throw error;
    });
    return sharedMcpPromise;
  };

  type SessionHolder = {
    agent: StrandsAgent;
    model: string;
    skillsKey: string;
    indexShown: IndexShown;
    queue: ExclusiveQueue;
    currentPermissionUrl: string | undefined;
    currentSignal: AbortSignal | undefined;
    spool: JobSpool | undefined;
  };
  const boundaries = new WeakMap<StrandsAgent, { saved: Continuation; turns: number }>();
  const liveSessions = new Map<string, SessionHolder>();

  async function buildRuntimeAgent(
    sessionId: string | undefined,
    getPermissionUrl: () => string | undefined,
    getSignal: () => AbortSignal | undefined,
    activeModel: string,
    opSkillsDir?: { dir: string; hasSkills: boolean },
  ): Promise<StrandsAgent> {
    const mcp = await getMcpBundle();
    const model = makeOpenAIModel(activeModel, proxy.url, options.modelLimits?.get(activeModel));
    const smallAlias = config.models?.small;
    const smallModel = smallAlias !== undefined
      ? makeOpenAIModel(smallAlias, proxy.url, options.modelLimits?.get(smallAlias))
      : undefined;

    const permissionIntervention = new DaimyoPermissionIntervention(
      resolvedTools,
      mcp.toolNames,
      getPermissionUrl,
      getSignal,
    );
    const writeQueue = new ExclusiveQueue();

    const builtinTools: Record<string, unknown> = {
      "*": false,
      shell: resolvedTools.bash.enabled,
      programmatic_tool_caller: resolvedTools.bash.enabled,
      read: resolvedTools.files.enabled,
      write: resolvedTools.files.enabled,
      edit: resolvedTools.files.enabled,
      web_fetch: resolvedTools.web.enabled
        ? { transport: "curl" as const, ...(smallModel !== undefined ? { model: smallModel } : {}) }
        : false,
      web_search: false,
      subagent: true,
    };

    const promptOption = config.systemPromptMode === "replace" && config.systemPrompt !== undefined
      ? { systemPrompt: config.systemPrompt }
      : config.systemPrompt !== undefined
        ? { instructions: config.systemPrompt }
        : {};

    const mcpTools: Array<McpClient | Tool> = [...mcp.clients];
    if (!mcp.onDemand.isEmpty) {
      mcpTools.push(new McpSearchTool(mcp.onDemand), new McpCallTool(mcp.onDemand, writeQueue));
    }

    const activeSkillsDir = opSkillsDir !== undefined
      ? (opSkillsDir.hasSkills ? opSkillsDir.dir : false)
      : (hasSkills ? skillsDir : false);

    const strandsAgent = await createHarness({
      model,
      ...promptOption,
      tools: mcpTools,
      builtinTools: builtinTools as Parameters<typeof createHarness>[0] extends { builtinTools?: infer B } ? B : never,
      sandbox: workspaceSandbox,
      skills: activeSkillsDir,
      memory: false,
      printer: false,
      caching: false,
      contextManager: "auto",
      builtinPlugins: ["environment"],
      session: sessionId !== undefined ? { id: sessionId, dir: sessionsDir } : false,
      backgroundTasks: true,
      interventions: [permissionIntervention],
    });

    strandsAgent.addMiddleware(InvokeModelStage, async function* (context, next) {
      const active = boundaries.get(strandsAgent);
      const replay = active?.saved.resume(strandsAgent.messages);
      if (active && replay) {
        active.turns++;
        return replay;
      }
      const invocation = yield* next(context);
      if (active && invocation.result.stopReason !== "cancelled") {
        await active.saved.response(strandsAgent.messages, invocation.result.message, invocation.result.stopReason, ++active.turns);
      }
      return invocation;
    });

    // Serialize non-read-only tools (`annotations.readOnlyHint === false`) in FIFO order,
    // and enrich successful tool outputs with local-timezone annotations and untrusted fencing.
    strandsAgent.addMiddleware(ExecuteToolStage, async function* (context, next) {
      const saved = boundaries.get(strandsAgent)?.saved;
      const prior = await saved?.begin(context.toolUse.toolUseId);
      if (prior) return { result: prior };
      const tool: Tool | undefined = context.tool;
      const annotations = (tool?.toolSpec as { annotations?: Record<string, unknown> } | undefined)?.annotations;
      let execResult;
      if (annotations?.["readOnlyHint"] === false) {
        const release = await writeQueue.acquire();
        try {
          execResult = yield* next(context);
        } finally {
          release();
        }
      } else {
        execResult = yield* next(context);
      }
      const toolName = context.toolUse.name;
      const isMcp = mcp.toolNames.has(toolName) || toolName === MCP_CALL_TOOL_NAME;
      const normalized = await normalizeToolResultImages(execResult.result);
      const enriched = {
        ...execResult,
        result: enrichStrandsToolResult(normalized, {
          toolName,
          input: context.toolUse.input,
          isMcp,
          timeZone: config.timezone,
        }),
      };
      await saved?.complete(enriched.result);
      return enriched;
    });

    // Normalize any un-normalized images (e.g. user attachments or resumed
    // sessions) and apply chunked image eviction so browser loops keep a stable
    // prompt-cache prefix.
    strandsAgent.addMiddleware(InvokeModelStage.Input, async (context) => ({
      ...context,
      messages: await normalizeMessagesImages(evictImagesInChunks(context.messages, imageBudget)),
    }));

    return strandsAgent;
  }

  async function executeTurn(
    op: HarnessOperation,
    ctx: TaskContext,
    input: unknown,
  ): Promise<unknown> {
    const rawPermUrl = options.permission?.url ?? env["DAIMYO_PERMISSION_URL"];
    const waitMs = options.permission?.waitMs ?? 10_000;
    const permUrl = await awaitPermissionEndpoint(rawPermUrl, waitMs, ctx.signal);
    if (needsPermissionEndpoint(resolvedTools) && permUrl === undefined) {
      throw new Error("the permission endpoint is unavailable");
    }

    const effective = effectiveOperationHarness(config, op, ctx.task);
    const opSkillsDir = effective.skills !== undefined
      ? (() => {
          const dir = join(strandsDir, "op-skills", op.name);
          mkdirSync(dir, { recursive: true });
          const installed = installSkills(dir, config, undefined, effective.skills);
          return { dir, hasSkills: installed };
        })()
      : undefined;
    const skillsKey = effective.skills !== undefined ? JSON.stringify(effective.skills) : "*";

    const mcp = await getMcpBundle();
    const sessionKey = ctx.session?.id;
    const jobGeneration = env[JOB_GENERATION];
    let holder: SessionHolder | undefined;
    let ephemeralAgent: StrandsAgent | undefined;
    let hadDiskSession = false;

    if (sessionKey !== undefined) {
      holder = liveSessions.get(sessionKey);
      if (holder !== undefined && holder.model === effective.model && holder.skillsKey === skillsKey) {
        hadDiskSession = true;
      } else {
        if (holder !== undefined) {
          await holder.agent.shutdown().catch(() => {});
          liveSessions.delete(sessionKey);
        }
        const sanitized = sanitizeSessionId(sessionKey);
        hadDiskSession = existsSync(join(sessionsDir, sanitized));
        const spool = jobGeneration !== undefined && jobGeneration.length > 0
          ? new JobSpool(jobSpoolPath(stateDir, sessionKey), sessionKey, jobGeneration)
          : undefined;
        const newHolder: SessionHolder = {
          agent: undefined as unknown as StrandsAgent,
          model: effective.model,
          skillsKey,
          indexShown: new Map(),
          queue: new ExclusiveQueue(),
          currentPermissionUrl: permUrl,
          currentSignal: ctx.signal,
          spool,
        };
        newHolder.agent = await buildRuntimeAgent(
          sessionKey,
          () => newHolder.currentPermissionUrl,
          () => newHolder.currentSignal,
          effective.model,
          opSkillsDir,
        );
        holder = newHolder;
        liveSessions.set(sessionKey, holder);
      }
    } else {
      ephemeralAgent = await buildRuntimeAgent(undefined, () => permUrl, () => ctx.signal, effective.model, opSkillsDir);
    }

    const runBody = async (): Promise<unknown> => {
      const strandsAgent = holder ? holder.agent : ephemeralAgent!;
      const indexShown: IndexShown = holder ? holder.indexShown : new Map();
      if (holder) {
        holder.currentPermissionUrl = permUrl;
        holder.currentSignal = ctx.signal;
      }

      const memoryBlock = memoryBrief(ctx.memory, indexShown);
      const history = ctx.session?.resumed === true && !hadDiskSession ? ctx.session.history : undefined;
      const attached = ctx.session?.backgroundJobs?.deliveries ?? [];
      const deliveryGeneration =
        jobGeneration !== undefined && jobGeneration.length > 0
          ? jobGeneration
          : ctx.session?.backgroundJobs?.generation === ENGINE_GENERATION
            ? ENGINE_GENERATION
            : undefined;
      const deliveries = sessionKey !== undefined && deliveryGeneration !== undefined && attached.length > 0
        ? unconsumedDeliveries(stateDir, sessionKey, deliveryGeneration, attached, ctx.task.id)
        : [];
      const completion = completionNotice(deliveries);

      const promptText = renderPrompt(op, input, {
        history,
        schemaInstructions: op.structured,
        completion,
        jobOrigin: ctx.task.trigger.kind === "job",
        memory: memoryBlock,
      });

      let promptNumber = 0;
      const runOnePrompt = async (
        text: string,
        deliveriesToAck: readonly JobDelivery[] = [],
      ): Promise<{ text: string; asked?: AskDetails }> => {
        const batcher = new TextDeltaBatcher(async (event) => {
          await ctx.emit(event as Parameters<TaskContext["emit"]>[0]);
        });
        let msgSeq = 0;
        let currentMsg = `m${++msgSeq}`;
        let currentBlock = 0;
        const emitDelta = deltaEmitter();
        const pendingTools = new Map<string, { name: string; args: unknown; isMcp: boolean }>();
        const rememberTool = (block: ToolUseBlock) => {
          pendingTools.set(block.toolUseId, {
            name: block.name,
            args: block.input,
            isMcp: isKnownMcpTool(mcp.toolNames, block.name),
          });
        };
        let modelTurns = 0;
        if (journalEnabled()) {
          const key = encodeURIComponent(sessionKey ?? ctx.task.id);
          const saved = new Continuation(join(strandsDir, `turn-${key}-${promptNumber++}.json`), ctx.task.id, effective.model, async () => {
            const response = await fetch(journalUrl("sync"), { method: "POST", signal: ctx.signal });
            await response.body?.cancel();
            if (!response.ok) throw new Error(`Strands checkpoint rejected: HTTP ${response.status}`);
          });
          if (ctx.resume) modelTurns = await saved.load();
          boundaries.set(strandsAgent, { saved, turns: modelTurns });
        }
        let consecutiveErrors = 0;
        let budgetFailure: UpstreamFailure | undefined;
        let errorFailure: UpstreamFailure | undefined;
        let maxTurnsExceeded = false;
        let asked: AskDetails | undefined;

        const onAbort = () => {
          strandsAgent.cancel({ message: "canceled" });
        };
        ctx.signal.addEventListener("abort", onAbort, { once: true });

        const unwatch = proxy.watch((failure) => {
          if (failure.budget) {
            budgetFailure = failure;
            strandsAgent.cancel({ message: "budget" });
            return;
          }
          consecutiveErrors += 1;
          errorFailure = failure;
          if (consecutiveErrors >= maxModelErrors) {
            strandsAgent.cancel({ message: "max_model_errors" });
          }
        });

        let finalMessage: Message | undefined;
        let receipted = false;
        try {
          for await (const ev of strandsAgent.stream(text)) {
            if (!receipted && deliveriesToAck.length > 0 && ev.type === "beforeModelCallEvent") {
              receipted = true;
              const spool = holder?.spool;
              if (spool !== undefined) {
                for (const delivery of deliveriesToAck) {
                  void spool.receiptDelivery(delivery, ctx.task.id).catch(() => undefined);
                }
              }
            }
            if (ev.type === "beforeModelCallEvent") {
              currentMsg = `m${++msgSeq}`;
              currentBlock = 0;
            } else if (ev.type === "modelStreamUpdateEvent") {
              const inner = ev.event;
              if (inner.type === "modelContentBlockStartEvent") {
                currentBlock += 1;
              } else if (inner.type === "modelContentBlockDeltaEvent") {
                const idx = currentBlock;
                const d = inner.delta;
                const delta =
                  d.type === "textDelta" && d.text
                    ? emitDelta(currentMsg, idx, "text", d.text)
                    : d.type === "reasoningContentDelta" && d.text
                      ? emitDelta(currentMsg, idx, "reasoning", d.text)
                      : undefined;
                if (delta !== undefined) await batcher.push(delta);
              }
            } else if (ev.type === "contentBlockEvent") {
              const block = ev.contentBlock;
              if (block.type === "textBlock") {
                await batcher.push({ type: "text", text: block.text, msg: currentMsg, block: currentBlock });
              } else if (block.type === "reasoningBlock" && block.text) {
                await batcher.push({ type: "reasoning", text: block.text, msg: currentMsg, block: currentBlock });
              } else if (block.type === "toolUseBlock") {
                rememberTool(block);
                await batcher.push({
                  type: "tool_call",
                  id: block.toolUseId,
                  name: block.name,
                  args: block.input,
                });
              }
            } else if (ev.type === "modelMessageEvent") {
              // A restored response skips streaming. Recover the tool metadata
              // without emitting a second tool_call for the same intent.
              for (const block of ev.message.content) {
                if (block.type === "toolUseBlock" && !pendingTools.has(block.toolUseId)) {
                  rememberTool(block);
                }
              }
            } else if (ev.type === "toolResultEvent") {
              const res = ev.result;
              const meta = pendingTools.get(res.toolUseId);
              const converted = convertToolResult(meta?.name ?? "", res, meta?.isMcp === true);
              const event: Record<string, unknown> = {
                type: "tool_result",
                id: res.toolUseId,
                ok: res.status === "success",
                summary: converted.summary,
                ...(converted.blocks.length > 0 ? { result: converted.blocks } : {}),
                ...(converted.truncated ? { resultTruncated: true } : {}),
              };
              await batcher.push(event);
              if (meta !== undefined) {
                const candidate = askArgs(meta.name, meta.args);
                if (candidate !== undefined && askAccepted(event)) {
                  asked = candidate;
                  strandsAgent.cancel({ message: "awaiting_input" });
                }
              }
            } else if (ev.type === "afterModelCallEvent") {
              if (!ev.error) {
                await ctx.commitModelResponse(currentMsg);
                consecutiveErrors = 0;
                modelTurns += 1;
                if (
                  effective.maxTurns !== undefined &&
                  modelTurns >= effective.maxTurns &&
                  ev.stopData?.stopReason === "toolUse"
                ) {
                  maxTurnsExceeded = true;
                  strandsAgent.cancel({ message: "max_turns" });
                }
              }
            } else if (ev.type === "agentResultEvent") {
              finalMessage = ev.result.lastMessage;
            }
          }
        } catch (err) {
          if (budgetFailure !== undefined) {
            throw new TaskFailure(`strands: model budget exceeded: ${budgetFailure.message}`, "budget");
          }
          if (asked !== undefined) {
            return { text: "", asked };
          }
          if (ctx.signal.aborted) {
            throw new TaskCanceled("canceled");
          }
          if (errorFailure !== undefined) {
            throw new Error(`strands: upstream model error (${errorFailure.status}): ${errorFailure.message}`);
          }
          throw err;
        } finally {
          boundaries.delete(strandsAgent);
          ctx.signal.removeEventListener("abort", onAbort);
          unwatch();
          await batcher.finish();
        }

        if (budgetFailure !== undefined) {
          throw new TaskFailure(`strands: model budget exceeded: ${budgetFailure.message}`, "budget");
        }
        if (asked !== undefined) {
          return { text: "", asked };
        }
        if (ctx.signal.aborted) {
          throw new TaskCanceled("canceled");
        }
        if (maxTurnsExceeded) {
          throw new Error(`strands: error_max_turns (maxTurns ${effective.maxTurns})`);
        }
        if (errorFailure !== undefined && consecutiveErrors >= maxModelErrors) {
          throw new Error(`strands: upstream model error (${errorFailure.status}): ${errorFailure.message}`);
        }
        return { text: extractLastText(strandsAgent, finalMessage) };
      };

      try {
        const first = await runOnePrompt(promptText, deliveries);
        if (first.asked !== undefined) {
          throw new Blocked("awaiting_input", first.asked);
        }
        if (!op.structured) {
          return { text: first.text };
        }

        const evaluateCandidate = (rawText: string) => {
          const parsed = fileValues(parseStructured(rawText), cwd);
          const problem = answerProblem(op.outputSchema, parsed);
          return { parsed, problem };
        };
        let check = evaluateCandidate(first.text);
        if (check.problem === undefined) return check.parsed;

        // One schema-repair turn on the same conversation, matching runner.ts.
        const repair = await runOnePrompt(
          schemaRepairPrompt(op.outputSchema, check.problem, check.parsed),
        );
        if (repair.asked !== undefined) {
          throw new Blocked("awaiting_input", repair.asked);
        }
        return evaluateCandidate(repair.text).parsed;
      } finally {
        if (ephemeralAgent !== undefined) {
          await ephemeralAgent.shutdown().catch(() => {});
        }
      }
    };

    if (holder === undefined) {
      return runBody();
    }
    const release = await holder.queue.acquire();
    try {
      return await runBody();
    } finally {
      release();
    }
  }

  const agent = new Agent("daimyo-harness-strands", {
    description: `A declarative strands agent (${config.model}).`,
    config: { harness: config },
  });

  for (const op of config.operations) {
    agent.operation(op.name, {
      inputSchema: op.inputSchema,
      description: `Runs strands on the operation's prompt.`,
    })(async (ctx, input) => executeTurn(op, ctx, input));
  }

  agent.onJobs(async (params) => {
    assertLiveJobGeneration(params, env);
    if (params["action"] === "list") return emptyJobList();
    const jobId = params["jobId"];
    if (typeof jobId !== "string") throw new Error("background job id is required");
    throw new Error(`background job ${jobId} is not registered`);
  });

  agent.onShutdown(async () => {
    for (const holder of liveSessions.values()) {
      holder.spool?.close();
      await holder.agent.shutdown().catch(() => {});
    }
    liveSessions.clear();
    if (sharedMcpPromise !== undefined) {
      const bundle = await sharedMcpPromise.catch(() => ({
        clients: [],
        allClients: [],
        toolNames: new Set<string>(),
        onDemand: new OnDemandMcpCatalog(),
      }));
      for (const client of bundle.allClients) {
        await client.disconnect().catch(() => {});
      }
    }
    proxy.stop();
  });

  return agent;
}

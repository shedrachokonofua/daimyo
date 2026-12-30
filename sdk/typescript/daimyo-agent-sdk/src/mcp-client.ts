/** Streamable HTTP client shared by the tool CLI and the coding harnesses. */
const PROTOCOL = "2025-06-18";
const DISCOVERY_TIMEOUT_MS = 30_000;
const DISCOVERY_MAX_ATTEMPTS = 3;
const DISCOVERY_BASE_DELAYS_MS = [200, 600] as const;
const HEADER_STAGE = "x-daimyo-mcp-stage";
const HEADER_CAUSE = "x-daimyo-mcp-cause";
const SAFE_TOKEN_RE = /^[a-z0-9_]{1,40}$/;

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
export type Server = { name: string; url: string };
export type Tool = { name: string; description?: string; inputSchema?: Json };

export type McpDiscoveryStage =
  | "config"
  | "connect"
  | "initialize"
  | "list_tools"
  | "redirect"
  | "auth"
  | "timeout"
  | "upstream_5xx";

export type McpDiscoveryOperation = "initialize" | "list_tools";

export type McpCheckOptions = {
  timeoutMs?: number;
  maxAttempts?: number;
  baseDelaysMs?: readonly number[];
  random?: () => number;
};

type DiscoveryFailureDetails = {
  operation?: McpDiscoveryOperation;
  status?: number;
  attempts?: number;
  retryable: boolean;
  lastCause?: string;
};

function formatDiscoveryMessage(
  server: string,
  stage: McpDiscoveryStage,
  causeCode: string,
  details: DiscoveryFailureDetails,
): string {
  const fields = [`stage=${stage}`];
  if (details.operation) fields.push(`operation=${details.operation}`);
  fields.push(`cause=${causeCode}`);
  if (details.status !== undefined) fields.push(`status=${details.status}`);
  if (details.attempts !== undefined) fields.push(`attempts=${details.attempts}`);
  if (details.lastCause) fields.push(`last_cause=${details.lastCause}`);
  return `Required MCP server unavailable: ${server} (${fields.join(", ")})`;
}

/** Structured, secret-free failure produced by MCP discovery requests. */
export class McpDiscoveryError extends Error {
  readonly server: string;
  readonly stage: McpDiscoveryStage;
  readonly operation?: McpDiscoveryOperation;
  readonly causeCode: string;
  readonly status?: number;
  readonly attempts: number;
  readonly retryable: boolean;
  readonly lastCause?: string;

  constructor(
    server: string,
    stage: McpDiscoveryStage,
    causeCode: string,
    details: DiscoveryFailureDetails,
  ) {
    super(formatDiscoveryMessage(server, stage, causeCode, details));
    this.name = "McpDiscoveryError";
    this.server = server;
    this.stage = stage;
    this.operation = details.operation;
    this.causeCode = causeCode;
    this.status = details.status;
    this.attempts = details.attempts ?? 1;
    this.retryable = details.retryable;
    this.lastCause = details.lastCause;
  }

  withAttempts(attempts: number, lastCause?: string): McpDiscoveryError {
    return new McpDiscoveryError(this.server, this.stage, this.causeCode, {
      operation: this.operation,
      status: this.status,
      attempts,
      retryable: this.retryable,
      lastCause,
    });
  }
}

function fail(message: string): never {
  throw new Error(message);
}

function isDiscoveryStage(value: string): value is McpDiscoveryStage {
  return (
    value === "config" ||
    value === "connect" ||
    value === "initialize" ||
    value === "list_tools" ||
    value === "redirect" ||
    value === "auth" ||
    value === "timeout" ||
    value === "upstream_5xx"
  );
}

function safeToken(raw: string | null): string | undefined {
  if (!raw) return undefined;
  const trimmed = raw.trim().toLowerCase();
  return SAFE_TOKEN_RE.test(trimmed) ? trimmed : undefined;
}

function validateServerUrl(server: Server): McpDiscoveryError | null {
  if (!server.url || typeof server.url !== "string") {
    return new McpDiscoveryError(server.name, "config", "invalid_url", {
      attempts: 0,
      retryable: false,
    });
  }
  try {
    const parsed = new URL(server.url);
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
      return new McpDiscoveryError(server.name, "config", "invalid_url", {
        attempts: 0,
        retryable: false,
      });
    }
  } catch {
    return new McpDiscoveryError(server.name, "config", "invalid_url", {
      attempts: 0,
      retryable: false,
    });
  }
  return null;
}

function isTransientHttpStatus(status: number): boolean {
  return status === 502 || status === 503 || status === 504;
}

function classifyHttpFailure(
  server: string,
  operation: McpDiscoveryOperation,
  res: Response,
): McpDiscoveryError {
  const status = res.status;
  const sidecarStage = safeToken(res.headers.get(HEADER_STAGE));
  const sidecarCause = safeToken(res.headers.get(HEADER_CAUSE));
  if (sidecarStage && isDiscoveryStage(sidecarStage)) {
    const causeCode = sidecarCause ?? sidecarStage;
    const retryable =
      (sidecarStage === "upstream_5xx" && isTransientHttpStatus(status)) ||
      (sidecarStage === "connect" &&
        causeCode !== "tls_error" &&
        causeCode !== "dns_not_found" &&
        causeCode !== "transport_error") ||
      (sidecarStage === "timeout" && causeCode === "connect_timeout");
    return new McpDiscoveryError(server, sidecarStage, causeCode, {
      operation,
      status,
      retryable,
    });
  }
  if (status >= 300 && status < 400) {
    return new McpDiscoveryError(server, "redirect", `http_${status}`, {
      operation,
      status,
      retryable: false,
    });
  }
  if (status === 401 || status === 403) {
    return new McpDiscoveryError(server, "auth", `http_${status}`, {
      operation,
      status,
      retryable: false,
    });
  }
  if (status >= 500 && status <= 599) {
    return new McpDiscoveryError(server, "upstream_5xx", `http_${status}`, {
      operation,
      status,
      retryable: isTransientHttpStatus(status),
    });
  }
  return new McpDiscoveryError(server, operation, `http_${status}`, {
    operation,
    status,
    retryable: false,
  });
}

function collectErrorHints(error: unknown): { names: string[]; codes: string[]; text: string } {
  const names: string[] = [];
  const codes: string[] = [];
  const parts: string[] = [];
  let current: unknown = error;
  for (let depth = 0; depth < 4 && current && typeof current === "object"; depth++) {
    const rec = current as { name?: unknown; code?: unknown; message?: unknown; cause?: unknown };
    if (typeof rec.name === "string") names.push(rec.name.toLowerCase());
    if (typeof rec.code === "string") codes.push(rec.code.toLowerCase());
    if (typeof rec.message === "string") parts.push(rec.message.toLowerCase());
    current = rec.cause;
  }
  return { names, codes, text: parts.join(" ") };
}

function classifyTransportError(
  server: string,
  operation: McpDiscoveryOperation,
  error: unknown,
  callerSignal?: AbortSignal,
  requestSignal?: AbortSignal,
): McpDiscoveryError {
  if (callerSignal?.aborted) {
    callerSignal.throwIfAborted();
  }
  const { names, codes, text } = collectErrorHints(error);
  const isAbort = names.includes("aborterror") || names.includes("timeouterror");
  if (requestSignal?.aborted || isAbort) {
    return new McpDiscoveryError(server, "timeout", "deadline_exceeded", {
      operation,
      retryable: false,
    });
  }
  if (codes.includes("err_invalid_url") || text.includes("invalid url")) {
    return new McpDiscoveryError(server, "config", "invalid_url", {
      operation,
      retryable: false,
    });
  }
  if (
    codes.some((c) => c.startsWith("cert_") || c.startsWith("unable_to_verify_") || c.startsWith("err_tls_") || c === "depth_zero_self_signed_cert") ||
    text.includes("certificate")
  ) {
    return new McpDiscoveryError(server, "connect", "tls_error", {
      operation,
      retryable: false,
    });
  }
  if (codes.includes("etimedout") || codes.includes("und_err_connect_timeout") || text.includes("timed out")) {
    return new McpDiscoveryError(server, "timeout", "connect_timeout", {
      operation,
      retryable: true,
    });
  }
  if (
    codes.includes("econnrefused") ||
    codes.includes("connectionrefused") ||
    text.includes("connection refused") ||
    text.includes("unable to connect")
  ) {
    return new McpDiscoveryError(server, "connect", "connection_refused", {
      operation,
      retryable: true,
    });
  }
  if (codes.includes("econnreset") || text.includes("connection reset")) {
    return new McpDiscoveryError(server, "connect", "connection_reset", {
      operation,
      retryable: true,
    });
  }
  if (codes.includes("epipe") || text.includes("broken pipe")) {
    return new McpDiscoveryError(server, "connect", "broken_pipe", {
      operation,
      retryable: true,
    });
  }
  if (
    codes.includes("und_err_socket") ||
    codes.includes("connectionclosed") ||
    text.includes("unexpected eof") ||
    text.includes("other side closed") ||
    text.includes("closed unexpectedly") ||
    text.includes("connection closed")
  ) {
    return new McpDiscoveryError(server, "connect", "connection_closed", {
      operation,
      retryable: true,
    });
  }
  if (codes.includes("eai_again")) {
    return new McpDiscoveryError(server, "connect", "dns_temp_failure", {
      operation,
      retryable: true,
    });
  }
  if (codes.includes("enotfound")) {
    return new McpDiscoveryError(server, "connect", "dns_not_found", {
      operation,
      retryable: false,
    });
  }
  if (codes.includes("failedtoopensocket")) {
    return new McpDiscoveryError(server, "connect", "connect_error", {
      operation,
      retryable: true,
    });
  }
  return new McpDiscoveryError(server, "connect", "transport_error", {
    operation,
    retryable: false,
  });
}

function jitteredDelayMs(baseMs: number, random: () => number): number {
  const factor = Math.min(1, Math.max(0, random()));
  return Math.max(0, Math.round(baseMs * (0.5 + 0.5 * factor)));
}

function sleepAbortable(ms: number, signal: AbortSignal): Promise<void> {
  if (ms <= 0 || signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

/** The JSON-RPC message answering `id`, from a JSON body or an SSE stream. */
async function rpcReply(
  res: Response,
  id: number,
  server?: string,
  operation?: McpDiscoveryOperation,
  callerSignal?: AbortSignal,
  requestSignal?: AbortSignal,
): Promise<Record<string, Json>> {
  const safe = server !== undefined && operation !== undefined;
  const type = res.headers.get("content-type") ?? "";
  try {
    if (!type.includes("text/event-stream")) {
      const body = await res.text();
      try {
        const parsed = JSON.parse(body) as Record<string, Json> | Record<string, Json>[];
        const list = Array.isArray(parsed) ? parsed : [parsed];
        const reply = list.find((entry) => entry && typeof entry === "object" && entry["id"] === id);
        if (reply) return reply;
      } catch {
        // Reported below.
      }
      if (safe) {
        throw new McpDiscoveryError(server, operation, "invalid_jsonrpc", {
          operation,
          status: res.status,
          retryable: false,
        });
      }
      fail(`The server answered ${res.status} with something that is not JSON-RPC: ${body.slice(0, 300)}`);
    }
    const decoder = new TextDecoder();
    let buffer = "";
    for await (const chunk of res.body as unknown as AsyncIterable<Uint8Array>) {
      buffer += decoder.decode(chunk, { stream: true }).replace(/\r\n/g, "\n");
      let end: number;
      while ((end = buffer.indexOf("\n\n")) !== -1) {
        const frame = buffer.slice(0, end);
        buffer = buffer.slice(end + 2);
        const data = frame
          .split("\n")
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).replace(/^ /, ""))
          .join("\n");
        if (!data) continue;
        try {
          const message = JSON.parse(data) as Record<string, Json>;
          if (message["id"] === id) return message;
        } catch {
          // Not a JSON-RPC frame (a keep-alive or a progress note): skip it.
        }
      }
    }
  } catch (error) {
    if (error instanceof McpDiscoveryError) throw error;
    if (safe) {
      const classified = classifyTransportError(server, operation, error, callerSignal, requestSignal);
      if (classified.stage === "connect" && classified.causeCode === "transport_error") {
        throw new McpDiscoveryError(server, operation, "incomplete_response", {
          operation,
          status: res.status,
          retryable: true,
        });
      }
      throw classified;
    }
    throw error;
  }
  if (safe) {
    throw new McpDiscoveryError(server, operation, "stream_eof", {
      operation,
      status: res.status,
      retryable: false,
    });
  }
  fail(
    "The stream ended without an answer. The result may be too large for the gateway: ask for less, or save it with --to when the tool offers that.",
  );
}

type McpOptions = {
  /** Emit redacted `McpDiscoveryError` diagnostics without reading error bodies. */
  discovery?: boolean;
  /** Caller signal for distinguishing user cancellation from discovery deadline timeout. */
  callerSignal?: AbortSignal;
};

export class Mcp {
  private session: string | null = null;
  private next = 1;
  private readonly discovery: boolean;
  private readonly callerSignal?: AbortSignal;
  constructor(
    private readonly target: Server,
    private readonly timeoutMs: number,
    private readonly signal?: AbortSignal,
    options?: McpOptions,
  ) {
    this.discovery = options?.discovery ?? false;
    this.callerSignal = options?.callerSignal;
  }

  private async post(
    body: Json,
    id: number | null,
    operation?: McpDiscoveryOperation,
  ): Promise<Record<string, Json> | null> {
    const headers: Record<string, string> = {
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
      "mcp-protocol-version": PROTOCOL,
    };
    if (this.session) headers["mcp-session-id"] = this.session;
    const text = JSON.stringify(body);
    if (text.length > 4_000_000) {
      fail(
        "These arguments are over the 4 MiB limit of one tool call. A file goes by path (key=@path) on a tool that takes one; see `tool describe`.",
      );
    }
    const requestSignal = this.signal ?? (this.timeoutMs > 0 ? AbortSignal.timeout(this.timeoutMs) : undefined);
    const res = await fetch(this.target.url, {
      method: "POST",
      headers,
      body: text,
      redirect: "manual",
      signal: requestSignal,
    }).catch((error: unknown) => {
      if (this.discovery && operation) {
        throw classifyTransportError(this.target.name, operation, error, this.callerSignal, requestSignal);
      }
      const message = error instanceof Error ? error.message : String(error);
      fail(`${this.target.name}: ${message}`);
    });
    const session = res.headers.get("mcp-session-id");
    if (session) this.session = session;
    if (res.status >= 300 && res.status < 400) {
      await res.body?.cancel();
      if (this.discovery && operation) {
        throw classifyHttpFailure(this.target.name, operation, res);
      }
      fail(`${this.target.name} redirected with status ${res.status}`);
    }
    if (!res.ok && (this.discovery || id === null)) {
      await res.body?.cancel();
      if (this.discovery && operation) {
        throw classifyHttpFailure(this.target.name, operation, res);
      }
      fail(`${this.target.name} answered ${res.status}`);
    }
    if (id === null) {
      await res.body?.cancel();
      return null;
    }
    if (!res.ok && !(res.headers.get("content-type") ?? "").includes("json")) {
      fail(`${this.target.name} answered ${res.status}: ${(await res.text()).slice(0, 300)}`);
    }
    const reply = await rpcReply(
      res,
      id,
      this.discovery ? this.target.name : undefined,
      this.discovery ? operation : undefined,
      this.callerSignal,
      requestSignal,
    );
    if (!res.ok && !reply["error"]) fail(`${this.target.name} answered ${res.status}`);
    return reply;
  }

  async request(method: string, params: Json, operation?: McpDiscoveryOperation): Promise<Json> {
    const id = this.next++;
    const reply = await this.post({ jsonrpc: "2.0", id, method, params }, id, operation);
    const error = reply?.["error"] as { code?: number; message?: string } | undefined;
    if (error) {
      if (this.discovery && operation) {
        const code = typeof error.code === "number" && Number.isInteger(error.code) ? `rpc_error_${error.code}` : "rpc_error";
        throw new McpDiscoveryError(this.target.name, operation, code, {
          operation,
          retryable: false,
        });
      }
      fail(`${this.target.name}: ${error.message ?? JSON.stringify(error)}`);
    }
    return (reply?.["result"] ?? null) as Json;
  }

  async open(): Promise<void> {
    const init = await this.request(
      "initialize",
      {
        protocolVersion: PROTOCOL,
        capabilities: {},
        clientInfo: { name: "daimyo-tool", version: "1" },
      },
      "initialize",
    );
    if (!init || typeof init !== "object" || Array.isArray(init) || typeof init["protocolVersion"] !== "string") {
      if (this.discovery) {
        throw new McpDiscoveryError(this.target.name, "initialize", "invalid_init_reply", {
          operation: "initialize",
          retryable: false,
        });
      }
      fail("Invalid MCP initialization reply");
    }
    await this.post({ jsonrpc: "2.0", method: "notifications/initialized" }, null, "initialize");
  }

  async close(): Promise<void> {
    if (!this.session) return;
    const closeSignal = this.signal
      ? AbortSignal.any([this.signal, AbortSignal.timeout(1_000)])
      : AbortSignal.timeout(1_000);
    const res = await fetch(this.target.url, {
      method: "DELETE",
      redirect: "manual",
      headers: { "mcp-session-id": this.session, "mcp-protocol-version": PROTOCOL },
      signal: closeSignal,
    });
    await res.body?.cancel();
  }

  async tools(): Promise<Tool[]> {
    const all: Tool[] = [];
    let cursor: string | undefined;
    do {
      const page = (await this.request("tools/list", cursor ? { cursor } : {}, "list_tools")) as {
        tools?: Tool[];
        nextCursor?: string;
      };
      if (!Array.isArray(page?.tools)) {
        if (this.discovery) {
          throw new McpDiscoveryError(this.target.name, "list_tools", "invalid_tools_reply", {
            operation: "list_tools",
            retryable: false,
          });
        }
        fail("Invalid MCP tools/list reply");
      }
      all.push(...page.tools);
      cursor = page.nextCursor;
    } while (cursor);
    return all;
  }
}

async function checkOneServer(
  server: Server | undefined,
  name: string,
  callerSignal: AbortSignal,
  deadline: AbortSignal,
  deadlineAt: number,
  maxAttempts: number,
  baseDelaysMs: readonly number[],
  random: () => number,
): Promise<void> {
  if (!server) {
    throw new McpDiscoveryError(name, "config", "missing_config", {
      attempts: 0,
      retryable: false,
    });
  }
  const invalid = validateServerUrl(server);
  if (invalid) throw invalid;

  let lastCause: string | undefined;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    callerSignal.throwIfAborted();
    if (deadline.aborted || Date.now() >= deadlineAt) {
      throw new McpDiscoveryError(name, "timeout", "deadline_exceeded", {
        attempts: attempt - 1,
        retryable: false,
        lastCause,
      });
    }
    const client = new Mcp(server, 0, deadline, { discovery: true, callerSignal });
    try {
      await client.open();
      await client.tools();
      return;
    } catch (error) {
      callerSignal.throwIfAborted();
      const classified =
        error instanceof McpDiscoveryError
          ? error
          : classifyTransportError(name, "initialize", error, callerSignal, deadline);
      if (deadline.aborted && classified.stage !== "timeout") {
        throw new McpDiscoveryError(name, "timeout", "deadline_exceeded", {
          operation: classified.operation,
          attempts: attempt,
          retryable: false,
          lastCause: classified.causeCode,
        });
      }
      if (classified.stage === "timeout" && classified.causeCode === "deadline_exceeded") {
        throw classified.withAttempts(attempt, lastCause);
      }
      const baseDelay = baseDelaysMs[attempt - 1] ?? baseDelaysMs[baseDelaysMs.length - 1] ?? 0;
      const delay = jitteredDelayMs(baseDelay, random);
      const remaining = deadlineAt - Date.now();
      if (!classified.retryable || attempt >= maxAttempts || remaining <= delay) {
        throw classified.withAttempts(attempt, lastCause);
      }
      lastCause = classified.causeCode;
      await sleepAbortable(delay, deadline);
    } finally {
      if (!deadline.aborted) {
        await client.close().catch(() => {});
      }
    }
  }
}

/** Check the local sidecar endpoints before handing a prompt to a CLI. */
export async function checkMcpServers(
  servers: Server[],
  required: readonly string[],
  signal: AbortSignal,
  options?: McpCheckOptions,
): Promise<void> {
  if (!required.length) return;
  const timeoutMs = options?.timeoutMs ?? DISCOVERY_TIMEOUT_MS;
  const maxAttempts = Math.max(1, options?.maxAttempts ?? DISCOVERY_MAX_ATTEMPTS);
  const baseDelaysMs = options?.baseDelaysMs ?? DISCOVERY_BASE_DELAYS_MS;
  const random = options?.random ?? Math.random;
  const deadlineAt = Date.now() + timeoutMs;
  const deadline = AbortSignal.any([signal, AbortSignal.timeout(timeoutMs)]);
  await Promise.all(
    required.map((name) =>
      checkOneServer(
        servers.find((s) => s.name === name),
        name,
        signal,
        deadline,
        deadlineAt,
        maxAttempts,
        baseDelaysMs,
        random,
      ),
    ),
  );
}

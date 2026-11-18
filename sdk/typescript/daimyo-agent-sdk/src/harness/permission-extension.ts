/**
 * Loaded explicitly by the harness and rebound by omp 18.22.2 into native
 * children through its effective extension roots/preloaded factories.
 * Child agent definitions choose their own tools, so parent argv is not a
 * security boundary. Local deny applies even without a permission endpoint;
 * allowed groups still use the sidecar's existing org/ask decision path.
 */
type Block = { block: boolean; reason: string };
type PermissionExtensionApi = {
  on(event: "tool_call", handler: (call: { toolName: string; input: unknown; nativeJobId?: string; nativeJobGeneration?: string }) => Promise<Block | undefined>): void;
  getAllTools(): Array<{ name: string; sourceInfo?: { source: string } }>;
};

// `eval` is a cell of arbitrary JavaScript in the same sandbox as `bash`, so it is governed by the
// bash group: disabled, denied, asked or auto-decided exactly as a `bash` call. Its input is
// `{language, code}`, not `{command}`; it goes to the sidecar unchanged, so an `auto` rule that
// reads `args.command` fails to evaluate and denies (fail-closed) instead of matching cell code.
// Tools a cell calls through omp's bridge (`tool.bash(...)`, `tool.write(...)`, MCP tools) are
// dispatched through the same wrapped registry and raise their own `tool_call`, so each is
// checked here again on its own group (a nested `tool.eval(...)` is checked as bash too).
const GROUPS: Record<string, string> = {
  bash: "bash",
  eval: "bash",
  read: "files",
  write: "files",
  edit: "files",
  glob: "files",
  grep: "files",
  web_search: "web",
};
type Policy = Record<string, { enabled: boolean; policy: string }>;
const NATIVE_TOOLS: Record<string, true> = { task: true, wait: true, yield: true };
type Decision = { decision?: string; reason?: string };

function readPolicy(): Policy | undefined {
  let value: unknown;
  try { value = JSON.parse(process.env["DAIMYO_TOOL_POLICY"] ?? "null"); } catch { return undefined; }
  if (typeof value !== "object" || value === null || Array.isArray(value)) return undefined;
  for (const group of ["bash", "files", "web"]) {
    const setting = (value as Record<string, unknown>)[group];
    if (typeof setting !== "object" || setting === null || Array.isArray(setting)) return undefined;
    const record = setting as Record<string, unknown>;
    if (typeof record["enabled"] !== "boolean" || typeof record["policy"] !== "string" || !["allow", "deny", "ask", "auto"].includes(record["policy"])) return undefined;
  }
  return value as Policy;
}

export default function permissionExtension(pi: PermissionExtensionApi): void {
  const policy = readPolicy();
  const generation = process.env["DAIMYO_JOB_GENERATION"];
  pi.on("tool_call", async (event) => {
    const group = GROUPS[event.toolName];
    if (group === undefined) {
      if (Object.hasOwn(NATIVE_TOOLS, event.toolName)) return undefined;
      // Native MCP transport carries the same immutable job origin in its
      // per-request header to the grant-enforcing sidecar.
      // Do not let child-only builtins (exec, etc.) bypass group policy.
      if (pi.getAllTools().some((tool) => tool.name === event.toolName && tool.sourceInfo?.source === "mcp")) return undefined;
      return { block: true, reason: "tool is outside the parent's declared tool policy" };
    }
    const setting = policy?.[group];
    if (setting?.enabled !== true || setting.policy === "deny") {
      return { block: true, reason: `${group} tools are disabled by the parent's declared tool policy` };
    }
    const endpoint = process.env["DAIMYO_PERMISSION_URL"];
    if (endpoint === undefined) {
      return setting.policy === "allow" ? undefined : { block: true, reason: "the tool permission policy could not be checked" };
    }
    const nativeId = event.nativeJobId;
    const jobGeneration = event.nativeJobGeneration ?? generation;
    const backgroundJob = jobGeneration !== undefined && jobGeneration.length > 0 && nativeId !== undefined && nativeId.length > 0
      ? { id: nativeId, generation: jobGeneration }
      : undefined;
    const response = await fetch(`${endpoint}/permission`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ tool: group, args: event.input, ...(backgroundJob === undefined ? {} : { backgroundJob }) }),
    }).catch(() => undefined);
    if (response === undefined || !response.ok) {
      return { block: true, reason: "the tool permission policy could not be checked" };
    }
    const decision = (await response.json().catch(() => undefined)) as Decision | undefined;
    if (decision?.decision === "deny") return { block: true, reason: decision.reason ?? "denied by policy" };
    return undefined;
  });
}

/**
 * The omp permission extension the harness runner loads with `--extension`
 * when the task carries tool permission policies (spec §9.4).
 *
 * omp has no approval channel a headless run can answer, but an extension's
 * `tool_call` handler may block a call before it runs. This one asks the
 * sidecar's decision endpoint (`POST /permission`) and returns
 * `{block: true, reason}` on a denial, so the agent sees the refusal instead
 * of the tool running. An `ask` decision holds the request open until a
 * person resolves the approval, which is exactly the wait the hook needs.
 *
 * The endpoint URL comes from `DAIMYO_PERMISSION_URL`, which the runner sets
 * only when the sidecar binds the endpoint. A call the endpoint cannot
 * answer is blocked: a policy that cannot be checked must not run the tool.
 *
 * The built-in groups map onto omp's tool names: `bash` → `bash`, `files` →
 * `read`/`write`/`edit`/`glob`/`grep`, `web` → `web_search`. Anything else
 * (an MCP tool, omp's own tools) is left to the sidecar's MCP enforcement or
 * to omp itself.
 */

/**
 * The slice of omp's extension API this hook uses. Declared here rather than
 * imported: the SDK does not depend on omp, and the runner only ever loads
 * this file inside an omp process, which provides the real type.
 */
type PermissionExtensionApi = {
  on(
    event: "tool_call",
    handler: (call: { toolName: string; input: unknown }) => Promise<{ block: boolean; reason: string } | undefined>,
  ): void;
};

/** The built-in group an omp tool name belongs to (§6.3). */
const GROUPS: Record<string, string> = {
  bash: "bash",
  read: "files",
  write: "files",
  edit: "files",
  glob: "files",
  grep: "files",
  web_search: "web",
};

/** What the sidecar's decision endpoint answers (§9.4). */
type Decision = { decision?: string; reason?: string };

export default function permissionExtension(pi: PermissionExtensionApi): void {
  pi.on("tool_call", async (event) => {
    const group = GROUPS[event.toolName];
    const endpoint = process.env["DAIMYO_PERMISSION_URL"];
    if (group === undefined || endpoint === undefined) return undefined;
    const response = await fetch(`${endpoint}/permission`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ tool: group, args: event.input }),
    }).catch(() => undefined);
    if (response === undefined || !response.ok) {
      return { block: true, reason: "the tool permission policy could not be checked" };
    }
    const decision = (await response.json().catch(() => undefined)) as Decision | undefined;
    if (decision?.decision === "deny") {
      return { block: true, reason: decision.reason ?? "denied by policy" };
    }
    return undefined;
  });
}

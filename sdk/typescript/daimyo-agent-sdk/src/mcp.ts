/**
 * MCP config writers for the coding-agent harnesses the adapters support
 * (spec §13.7): Claude Code (`--mcp-config`) and pi/omp (`mcp.json`).
 *
 * Each writer takes the granted servers (parsed from `DAIMYO_MCP_SERVERS`
 * with {@link mcpServersFromEnv}) and returns the harness's config in its
 * documented shape — all three formats are remote Streamable HTTP entries
 * pointing at the sidecar's localhost endpoints, so servers never need
 * credentials the sidecar already injects.
 */

import { MCP_SERVERS, type McpServer } from "./env.ts";

/**
 * Header a native child's MCP requests carry so the sidecar can resolve the
 * registered job. Value is `<generation> <nativeChildId>`. Absent on the
 * parent turn. The child does not choose an origin task.
 */
export const JOB_IDENTITY_HEADER = "X-Daimyo-Background-Job";

function jobHeaders(generation: string | undefined, nativeId: string | undefined): Record<string, string> | undefined {
  if (
    generation === undefined || generation.length === 0 || nativeId === undefined || nativeId.length === 0 ||
    generation.includes(" ") || nativeId.includes(" ") || generation.includes("\n") || nativeId.includes("\n")
  ) return undefined;
  return { [JOB_IDENTITY_HEADER]: `${generation} ${nativeId}` };
}

/**
 * The granted MCP servers from `DAIMYO_MCP_SERVERS`, or `[]` when the
 * variable is absent. Throws when the variable is present but malformed.
 */
export function mcpServersFromEnv(raw: string | undefined = process.env[MCP_SERVERS]): McpServer[] {
  if (raw === undefined) return [];
  const parsed: unknown = JSON.parse(raw);
  if (
    !Array.isArray(parsed) ||
    parsed.some(
      (entry) =>
        typeof entry !== "object" ||
        entry === null ||
        typeof (entry as Record<string, unknown>)["name"] !== "string" ||
        typeof (entry as Record<string, unknown>)["url"] !== "string",
    )
  ) {
    throw new Error(`${MCP_SERVERS} must be a JSON list of {"name", "url"} objects`);
  }
  return parsed as McpServer[];
}

/**
 * Claude Code `--mcp-config` JSON: `{"mcpServers": {name: {type, url}}}`.
 *
 * `type: "http"` is required — an entry with a `url` but no `type` is read
 * as stdio and never loads. A native child adds `X-Daimyo-Background-Job`
 * so the sidecar can resolve its registered job; the parent turn does not.
 */
export function claudeMcpConfig(servers: McpServer[], generation?: string, nativeId?: string): string {
  const headers = jobHeaders(generation, nativeId);
  const mcpServers: Record<string, { type: "http"; url: string; headers?: Record<string, string> }> = {};
  for (const server of servers) {
    mcpServers[server.name] = { type: "http", url: server.url, ...(headers === undefined ? {} : { headers }) };
  }
  return JSON.stringify({ mcpServers }, null, 2);
}


/**
 * pi (`--mcp-config`, `.mcp.json`) and omp (`mcp.json`) config JSON:
 * `{"mcpServers": {name: {type, url, timeout}}}`.
 *
 * Both read the standard mcpServers shape with Streamable HTTP `url`
 * entries; `type: "http"` is what omp itself writes.
 *
 * `timeout: 0` turns off omp's 30 s client-side MCP request deadline. A
 * granted tool may legitimately run long (Cicada's `ci_exec` builds for tens
 * of minutes), and every call is already bounded server-side: the sidecar's
 * approval timeout, the tool's own limits and the task deadline. With the
 * default, every long call failed at 30 s and the agent fell back to
 * building in its own container.
 */
export function piOmpMcpJson(servers: McpServer[], generation?: string, nativeId?: string): string {
  const headers = jobHeaders(generation, nativeId);
  const mcpServers: Record<string, { type: "http"; url: string; timeout: number; headers?: Record<string, string> }> = {};
  for (const server of servers) {
    mcpServers[server.name] = { type: "http", url: server.url, timeout: 0, ...(headers === undefined ? {} : { headers }) };
  }
  return JSON.stringify({ mcpServers }, null, 2);
}

/**
 * Antigravity CLI (`~/.gemini/config/mcp_config.json`) config JSON:
 * `{"mcpServers": {name: {serverUrl, timeoutSeconds}}}`.
 *
 * Points at the sidecar's localhost Streamable HTTP endpoints; credentials
 * remain in the sidecar.
 */
export function agyMcpConfig(servers: McpServer[]): string {
  const mcpServers: Record<string, { serverUrl: string; timeoutSeconds: number }> = {};
  for (const server of servers) {
    mcpServers[server.name] = { serverUrl: server.url, timeoutSeconds: 1800 };
  }
  return JSON.stringify({ mcpServers }, null, 2);
}

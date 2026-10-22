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
 * as stdio and never loads. The sidecar proxies the localhost URL, so no
 * headers are needed.
 */
export function claudeMcpConfig(servers: McpServer[]): string {
  const mcpServers: Record<string, { type: "http"; url: string }> = {};
  for (const server of servers) {
    mcpServers[server.name] = { type: "http", url: server.url };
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
export function piOmpMcpJson(servers: McpServer[]): string {
  const mcpServers: Record<string, { type: "http"; url: string; timeout: number }> = {};
  for (const server of servers) {
    mcpServers[server.name] = { type: "http", url: server.url, timeout: 0 };
  }
  return JSON.stringify({ mcpServers }, null, 2);
}

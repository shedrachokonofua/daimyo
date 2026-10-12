/**
 * MCP config writers for the coding-agent harnesses the adapters support
 * (spec §13.7): Claude Code (`--mcp-config`), Codex (`config.toml`), and
 * pi/omp (`mcp.json`).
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
 * Codex `config.toml` fragment: `[mcp_servers.<name>] url = "..."`.
 *
 * Names that are not bare TOML keys are quoted; URLs are basic strings.
 * The harness runner writes the fragment into `$CODEX_HOME/config.toml`.
 *
 * Each server's tools are approved (`default_tools_approval_mode = "approve"`,
 * Codex 0.125.0). A headless `codex exec` runs with `approval_policy = "never"`
 * and has no approval channel, so Codex's own gate cancels every MCP call whose
 * tool lacks a `readOnlyHint` annotation ("user cancelled MCP tool call"). The
 * sidecar is the gate for granted tools: it enforces their policy (allow, deny,
 * ask) before forwarding (§9.4). Codex's shell sandbox is separate and unaffected.
 */
export function codexMcpToml(servers: McpServer[]): string {
  const out: string[] = [];
  for (const server of servers) {
    const name = /^[A-Za-z0-9_-]+$/.test(server.name) ? server.name : JSON.stringify(server.name);
    out.push(
      `[mcp_servers.${name}]`,
      `url = ${JSON.stringify(server.url)}`,
      `default_tools_approval_mode = "approve"`,
      "",
    );
  }
  return out.join("\n");
}

/**
 * pi (`--mcp-config`, `.mcp.json`) and omp (`mcp.json`) config JSON:
 * `{"mcpServers": {name: {type, url}}}`.
 *
 * Both read the standard mcpServers shape with Streamable HTTP `url`
 * entries; `type: "http"` is what omp itself writes.
 */
export function piOmpMcpJson(servers: McpServer[]): string {
  const mcpServers: Record<string, { type: "http"; url: string }> = {};
  for (const server of servers) {
    mcpServers[server.name] = { type: "http", url: server.url };
  }
  return JSON.stringify({ mcpServers }, null, 2);
}

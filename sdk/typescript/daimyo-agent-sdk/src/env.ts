/** Environment variables every agent container receives (spec §13.3, §11c.3). */

export const TASK_ID = "DAIMYO_TASK_ID";
/** The session a session pod serves; absent on task pods. The harness
 * pre-spawns that session's CLI process at pod start (`:warm`). */
export const SESSION_ID = "DAIMYO_SESSION_ID";
export const MODEL_BASE_URL = "DAIMYO_MODEL_BASE_URL";
export const GIT_BASE_URL = "DAIMYO_GIT_BASE_URL";
export const API_URL = "DAIMYO_API_URL";
export const WORKSPACE = "DAIMYO_WORKSPACE";
export const CONFIG = "DAIMYO_CONFIG";
export const TRACEPARENT = "TRACEPARENT";
/** The task's local MCP endpoints (spec §13.3). */
export const MCP_SERVERS = "DAIMYO_MCP_SERVERS";
/** The task's mounted memory stores (spec §11c.3). */
export const MEMORY = "DAIMYO_MEMORY";

/** The claims mounted under `/mnt` (spec §11c.4). */
export const MOUNTS = "DAIMYO_MOUNTS";

/** One entry of `DAIMYO_MCP_SERVERS`: `{"name", "url"}`. */
export type McpServer = { name: string; url: string };
/** What an agent may do with a mounted store (spec §11c.3). */
export type MemoryAccess = "read" | "write";
/** Whether a mounted store is one directory or one per caller (spec §11c.3). */
export type MemoryScope = "shared" | "perUser";

/**
 * One entry of `DAIMYO_MEMORY`: a memory store mounted in the pod (§11c.3).
 *
 * `path` is the directory the store is mounted at, `/memory/<store>`. Its
 * contents are versioned, and written back at the end of the task or turn
 * when `access` is `write`.
 */
export type MemoryMount = {
  store: string;
  path: string;
  access: MemoryAccess;
  /** Always `shared`: a mount is a whole store (SPEC-0004). */
  scope: MemoryScope;
  /** What the store holds, as the store says. */
  description?: string;
  /** How to use the store in this task or session, as whoever attached it says. */
  instructions?: string;
};
/**
 * One entry of `DAIMYO_MOUNTS`: a PersistentVolumeClaim mounted in the pod
 * (§11c.4). `path` is `/mnt/<name>`; it is outside the workspace, so it is
 * not saved with it.
 */
export type Mount = { name: string; path: string; readOnly: boolean };
/** The current task's ID, or `undefined` outside a task. */
export function taskId(): string | undefined {
  return process.env[TASK_ID];
}

/** The sidecar model endpoint (`DAIMYO_MODEL_BASE_URL`). */
export function modelBaseUrl(): string | undefined {
  return process.env[MODEL_BASE_URL];
}

/** The sidecar git endpoint (`DAIMYO_GIT_BASE_URL`). */
export function gitBaseUrl(): string | undefined {
  return process.env[GIT_BASE_URL];
}

/** The sidecar Daimyo API endpoint (`DAIMYO_API_URL`). */
export function apiUrl(): string | undefined {
  return process.env[API_URL];
}

/** The workspace directory (`DAIMYO_WORKSPACE`). */
export function workspace(): string | undefined {
  return process.env[WORKSPACE];
}

/** Path of the resolved config bundle (`DAIMYO_CONFIG`). */
export function configPath(): string | undefined {
  return process.env[CONFIG];
}

/** W3C trace context of the task's root span. */
export function traceparent(): string | undefined {
  return process.env[TRACEPARENT];
}

/**
 * The sidecar URL of one `http` grant (`DAIMYO_HTTP_<GRANT>_URL`).
 *
 * `name` is the grant name; hyphens become underscores and the result is
 * uppercased, matching `daimyo_types::env::http_grant_url`.
 */
export function httpGrantUrl(name: string): string | undefined {
  return process.env[`DAIMYO_HTTP_${name.toUpperCase().replaceAll("-", "_")}_URL`];
}

/**
 * The task's MCP servers from `DAIMYO_MCP_SERVERS` (spec §13.3).
 *
 * Returns `undefined` when the variable is absent, and throws when it is
 * present but not a JSON list of `{"name", "url"}` objects.
 */
export function mcpServers(): McpServer[] | undefined {
  const raw = process.env[MCP_SERVERS];
  if (raw === undefined) return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (error) {
    throw new Error(`${MCP_SERVERS} is not valid JSON: ${String(error)}`);
  }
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

/** `1` when the pod journals its progress to the sidecar (spec §8.7). */
export const JOURNAL = "DAIMYO_JOURNAL";

/** Whether this pod journals (§8.7): the engine sets `DAIMYO_JOURNAL=1`. */
export function journalEnabled(): boolean {
  return process.env[JOURNAL] === "1";
}

/** The sidecar's journal endpoints on the readiness port (§8.7). */
export function journalUrl(route: "events" | "turn" | "sync" = "events"): string {
  return `http://127.0.0.1:15000/journal/${route}`;
}

/**
 * The task's mounted memory stores from `DAIMYO_MEMORY` (spec §11c.3).
 *
 * Returns `undefined` when the variable is absent, and when it holds anything
 * other than a JSON list of mounts: unlike {@link mcpServers}, a value this
 * SDK cannot read is dropped rather than thrown, so memory never fails the
 * task it was mounted for.
 */
export function memory(): MemoryMount[] | undefined {
  const raw = process.env[MEMORY];
  if (raw === undefined) return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return undefined;
  }
  if (
    !Array.isArray(parsed) ||
    parsed.some((entry) => {
      const mount = entry as Record<string, unknown> | null;
      return (
        typeof mount !== "object" ||
        mount === null ||
        typeof mount["store"] !== "string" ||
        typeof mount["path"] !== "string" ||
        (mount["access"] !== "read" && mount["access"] !== "write") ||
        (mount["scope"] !== "shared" && mount["scope"] !== "perUser") ||
        (mount["description"] !== undefined && typeof mount["description"] !== "string") ||
        (mount["instructions"] !== undefined && typeof mount["instructions"] !== "string")
      );
    })
  ) {
    return undefined;
  }
  return parsed as MemoryMount[];
}

/**
 * The pod's mounted claims from `DAIMYO_MOUNTS` (spec §11c.4).
 *
 * Returns `undefined` when the variable is absent or is not a JSON list of
 * mounts: like {@link memory}, a value this SDK cannot read is dropped
 * rather than thrown.
 */
export function mounts(): Mount[] | undefined {
  const raw = process.env[MOUNTS];
  if (raw === undefined) return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return undefined;
  }
  if (
    !Array.isArray(parsed) ||
    parsed.some((entry) => {
      const mount = entry as Record<string, unknown> | null;
      return (
        typeof mount !== "object" ||
        mount === null ||
        typeof mount["name"] !== "string" ||
        typeof mount["path"] !== "string" ||
        typeof mount["readOnly"] !== "boolean"
      );
    })
  ) {
    return undefined;
  }
  return parsed as Mount[];
}

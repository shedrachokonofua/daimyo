/** Environment variables every agent container receives (spec §13.3). */

export const RUN_ID = "DAIMYO_RUN_ID";
export const MODEL_BASE_URL = "DAIMYO_MODEL_BASE_URL";
export const GIT_BASE_URL = "DAIMYO_GIT_BASE_URL";
export const API_URL = "DAIMYO_API_URL";
export const WORKSPACE = "DAIMYO_WORKSPACE";
export const CONFIG = "DAIMYO_CONFIG";
export const TRACEPARENT = "TRACEPARENT";

/** The current run's ID, or `undefined` outside a run. */
export function runId(): string | undefined {
  return process.env[RUN_ID];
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

/** W3C trace context of the run's root span. */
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

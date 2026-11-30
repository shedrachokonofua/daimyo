/**
 * Shared client for the sidecar's tool-decision endpoint (§9.4, port 15008).
 *
 * Used by all declarative harness wrappers (Claude Code, OMP/Pi, Strands) so
 * readiness probing and fail-closed `POST /permission` decisions live in one
 * place.
 */

/** The sidecar's tool-decision port (§9.4): `ports::DECISION`. */
export const PERMISSION_PORT = 15008;

/** The sidecar's tool-decision endpoint on loopback (§9.4). */
export const PERMISSION_BASE_URL = `http://127.0.0.1:${PERMISSION_PORT}`;

/** How long a turn that needs the decision endpoint waits for it before it fails (§9.4). */
export const PERMISSION_WAIT_MS = 60_000;

/** Outcome of one `POST /permission` decision from the sidecar. */
export type PermissionDecision = {
  allow: boolean;
  reason?: string;
};

/**
 * The decision endpoint's base URL once its `/readyz` answers 200, else
 * `undefined`. Probed until it answers, `waitMs` elapses, or `signal` aborts
 * (and at least once when `waitMs` is 0).
 */
export async function awaitPermissionEndpoint(
  base: string | undefined,
  waitMs: number,
  signal?: AbortSignal,
): Promise<string | undefined> {
  if (base === undefined) return undefined;
  const deadline = Date.now() + waitMs;
  for (;;) {
    if (signal?.aborted) return undefined;
    const probeSignal = signal !== undefined
      ? AbortSignal.any([signal, AbortSignal.timeout(1_500)])
      : AbortSignal.timeout(1_500);
    const response = await fetch(`${base}/readyz`, { signal: probeSignal }).catch(() => undefined);
    if (response?.ok === true) return base;
    if (Date.now() >= deadline) return undefined;
    const remaining = Math.min(250, Math.max(0, deadline - Date.now()));
    const { promise, resolve } = Promise.withResolvers<void>();
    setTimeout(resolve, remaining);
    await promise;
  }
}

/**
 * Queries `POST ${endpoint}/permission` for one built-in tool call.
 *
 * Returns `undefined` when the endpoint cannot be reached or answers non-2xx
 * or malformed JSON, letting callers fail closed according to their harness
 * contract.
 */
export async function queryPermissionEndpoint(
  endpoint: string,
  tool: string,
  args: unknown,
  options: {
    backgroundJob?: { id: string; generation: string };
    signal?: AbortSignal;
  } = {},
): Promise<PermissionDecision | undefined> {
  const response = await fetch(`${endpoint}/permission`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      tool,
      args,
      ...(options.backgroundJob === undefined ? {} : { backgroundJob: options.backgroundJob }),
    }),
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  }).catch(() => undefined);
  if (response === undefined || !response.ok) return undefined;
  const body = (await response.json().catch(() => undefined)) as
    | { decision?: unknown; block?: unknown; reason?: unknown }
    | undefined;
  if (body === undefined || typeof body !== "object" || body === null) return undefined;
  const reason = typeof body.reason === "string" ? body.reason : undefined;
  if (body.block === true || body.decision === "deny") {
    return { allow: false, reason };
  }
  if (body.decision === "allow" || body.decision === "auto" || body.decision === undefined) {
    return { allow: true, reason };
  }
  return { allow: false, reason };
}

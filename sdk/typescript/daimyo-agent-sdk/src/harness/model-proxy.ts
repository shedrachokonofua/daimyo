/**
 * A pass-through HTTP proxy between the harness CLI and the sidecar's model
 * port (spec §6.3), so the runner sees every upstream model failure itself.
 *
 * The CLIs report a failed model call in their streams without the
 * upstream's answer (Claude Code: only `429 rate_limit`), which hides why the
 * call failed. Every response with status
 * 400 or more is read here, and its message passed to the watchers: the
 * runner fails a task at once when LiteLLM says the grant's budget is
 * spent (`budget`, §8.6), and names the upstream message when it fails a
 * task after repeated model errors. Requests and successful responses
 * (including SSE streams) pass through unchanged.
 */

/** One upstream model call that failed. */
export type UpstreamFailure = {
  status: number;
  /** The upstream's error message (`error.message` of a JSON body), else the body text. */
  message: string;
  /** LiteLLM refused the call because a budget is spent. */
  budget: boolean;
};

export type ModelRequestBody = Record<string, unknown>;
export type ModelHoldMatch = (request: ModelRequestBody, headers: Headers) => boolean;
export type ModelProxyOptions = { subagentModel?: { alias: string; target: string } };

export type ModelProxy = {
  /** The base URL to give the CLI in place of the upstream's; same path as the upstream's. */
  url: string;
  /**
   * Gate model calls until `gate` settles. The CLI may wake itself (Claude's
   * task notification, omp's awaited async work) without a Daimyo turn; a
   * held call must not reach the upstream model before an admitted prompt
   * releases it. Returns a token for {@link release}.
   */
  hold(gate: Promise<void>, match?: ModelHoldMatch): symbol;
  /** Discard waiting requests without forwarding their pre-admission bodies. */
  discard(token: symbol): void;
  /** Release a hold; a call waiting on it may continue. */
  release(token: symbol): void;
  /** Calls `watcher` for every failed model call until the returned function is called. */
  watch(watcher: (failure: UpstreamFailure) => void): () => void;
  stop(): void;
};

/** LiteLLM's budget refusals: `BudgetExceededError` ("Budget has been exceeded! …") and key/team budget checks. */
const BUDGET_EXCEEDED = /budget has been exceeded|exceeded(token)?budget|budget_exceeded/i;

/** Hop-by-hop and length headers the proxy recomputes. */
const DROPPED_HEADERS = ["connection", "content-length", "content-encoding", "host", "keep-alive", "transfer-encoding"];

/** The message of an upstream error body. */
export function upstreamMessage(body: string): string {
  try {
    const parsed: unknown = JSON.parse(body);
    if (typeof parsed === "object" && parsed !== null) {
      const record = parsed as Record<string, unknown>;
      const error = record["error"];
      if (typeof error === "object" && error !== null && typeof (error as Record<string, unknown>)["message"] === "string") {
        return (error as Record<string, unknown>)["message"] as string;
      }
      if (typeof error === "string") return error;
      if (typeof record["message"] === "string") return record["message"];
    }
  } catch {
    // not JSON: the text itself
  }
  return body.trim().slice(0, 2000) || "no response body";
}

function forwardHeaders(headers: Headers): Headers {
  const out = new Headers(headers);
  for (const name of DROPPED_HEADERS) out.delete(name);
  return out;
}
/** Starts the proxy on an ephemeral loopback port in front of `upstream` (e.g. `http://127.0.0.1:15001/v1`). */
export function startModelProxy(upstream: string, options: ModelProxyOptions = {}): ModelProxy {
  const target = new URL(upstream);
  const watchers = new Set<(failure: UpstreamFailure) => void>();
  type Hold = { gate: Promise<void>; wake: () => void; discarded: boolean; match?: ModelHoldMatch };
  const holds = new Map<symbol, Hold>();
  /**
   * Wait for every hold installed before this request. A request that
   * arrives while the session is idle has no admitted turn to attribute a
   * model call to, so it waits; an aborted request never reaches upstream.
   */
  const waitForHolds = async (signal: AbortSignal, headers: Headers, body?: ModelRequestBody): Promise<boolean> => {
    for (;;) {
      if (signal.aborted) return false;
      const matching = [...holds.values()].filter((hold) => hold.match === undefined || hold.match(body ?? {}, headers));
      if (matching.length === 0) return true;
      const gates = matching.map((hold) => hold.gate);
      const aborted = Promise.withResolvers<void>();
      const onAbort = () => aborted.resolve();
      signal.addEventListener("abort", onAbort, { once: true });
      try {
        await Promise.race([Promise.allSettled(gates), aborted.promise]);
      } finally {
        signal.removeEventListener("abort", onAbort);
      }
      if (matching.some((hold) => hold.discarded)) return false;
    }
  };
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    // Model calls stream for minutes; the CLI's own timeouts apply.
    idleTimeout: 0,
    async fetch(req) {
      const raw = req.method === "GET" || req.method === "HEAD" ? undefined : await req.arrayBuffer();
      let request: ModelRequestBody | undefined;
      if (raw !== undefined) {
        try {
          const value: unknown = JSON.parse(new TextDecoder().decode(raw));
          if (typeof value === "object" && value !== null && !Array.isArray(value)) request = value as ModelRequestBody;
        } catch { /* Preserve non-JSON request bytes unchanged. */ }
      }
      if (!await waitForHolds(req.signal, req.headers, request)) {
        return Response.json(
          { type: "error", error: { type: "invalid_request_error", message: "model call was not admitted by the session" } },
          { status: 400 },
        );
      }
      const url = new URL(req.url);
      const headers = forwardHeaders(req.headers);
      headers.delete("accept-encoding");
      let body: ArrayBuffer | string | undefined = raw;
      const route = options.subagentModel;
      if (route !== undefined && request?.["model"] === route.alias) {
        request["model"] = route.target;
        body = JSON.stringify(request);
      }
      let res: Response;
      try {
        res = await fetch(`${target.origin}${url.pathname}${url.search}`, { method: req.method, headers, body, redirect: "manual" });
      } catch (error) {
        const failure = { status: 502, message: `model port unreachable: ${error instanceof Error ? error.message : String(error)}`, budget: false };
        for (const watcher of watchers) watcher(failure);
        return Response.json({ error: { message: failure.message } }, { status: 502 });
      }
      const responseHeaders = forwardHeaders(res.headers);
      if (res.status < 400) return new Response(res.body, { status: res.status, headers: responseHeaders });
      const text = await res.text();
      const message = upstreamMessage(text);
      const failure = { status: res.status, message, budget: BUDGET_EXCEEDED.test(message) };
      for (const watcher of watchers) watcher(failure);
      return new Response(text, { status: res.status, headers: responseHeaders });
    },
  });
  server.unref();
  const path = target.pathname.replace(/\/+$/, "");
  return {
    url: `http://127.0.0.1:${server.port}${path}`,
    watch(watcher) {
      watchers.add(watcher);
      return () => watchers.delete(watcher);
    },
    hold(gate, match) {
      const token = Symbol("model-hold");
      const ready = Promise.withResolvers<void>();
      const held: Hold = { gate: ready.promise, wake: ready.resolve, discarded: false, match };
      holds.set(token, held);
      void gate.then(() => {
        if (holds.get(token) === held) holds.delete(token);
        held.wake();
      }, () => {
        // Refused registration must also fence retries from the native child.
        held.discarded = true;
        held.wake();
      });
      return token;
    },
    release(token) {
      const held = holds.get(token);
      holds.delete(token);
      held?.wake();
    },
    discard(token) {
      const held = holds.get(token);
      if (held === undefined) return;
      // Keep rejecting retries until the native abort is drained. The
      // admitted prompt write releases this fence explicitly.
      held.discarded = true;
      held.wake();
    },
    stop() {
      for (const held of holds.values()) { held.discarded = true; held.wake(); }
      holds.clear();
      server.stop(true);
    },
  };
}

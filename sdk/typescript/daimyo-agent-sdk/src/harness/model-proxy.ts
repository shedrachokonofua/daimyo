/**
 * A pass-through HTTP proxy between the harness CLI and the sidecar's model
 * port (spec §6.3), so the runner sees every upstream model failure itself.
 *
 * The CLIs report a failed model call in their streams without the
 * upstream's answer (Claude Code: only `429 rate_limit`; Codex: only the
 * status), which hides why the call failed. Every response with status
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

export type ModelProxy = {
  /** The base URL to give the CLI in place of the upstream's; same path as the upstream's. */
  url: string;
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
export function startModelProxy(upstream: string): ModelProxy {
  const target = new URL(upstream);
  const watchers = new Set<(failure: UpstreamFailure) => void>();
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    // Model calls stream for minutes; the CLI's own timeouts apply.
    idleTimeout: 0,
    async fetch(req) {
      const url = new URL(req.url);
      const headers = forwardHeaders(req.headers);
      // Uncompressed upstream bodies pass through byte for byte.
      headers.delete("accept-encoding");
      const body = req.method === "GET" || req.method === "HEAD" ? undefined : await req.arrayBuffer();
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
    stop: () => void server.stop(true),
  };
}

/**
 * A fake OpenAI-compatible endpoint for harness tests: what the sidecar's
 * model port looks like to omp (chat completions, `/v1/chat/completions`).
 *
 * Each model call is answered by a {@link Script}: a text message, one tool
 * call, or an HTTP error (e.g. the upstream 429s of a paused model). Every
 * request is recorded so tests can assert what the CLI offered the model
 * (its tools, its output format).
 */

export type Reply =
  | { kind: "text"; text: string }
  | { kind: "tool"; name: string; args: Record<string, unknown> }
  | { kind: "error"; status: number; message: string };

/** One model call: its 1-based index among model calls and the request body. */
export type Call = { n: number; body: Record<string, unknown> };

export type Script = (call: Call) => Reply;

export type RecordedRequest = { path: string; body: Record<string, unknown> };

export type FakeOpenAI = {
  /** Base URL to use as `DAIMYO_MODEL_BASE_URL` (ends in `/v1`). */
  url: string;
  requests: RecordedRequest[];
  /** The model calls only (chat completions requests). */
  calls(): RecordedRequest[];
  stop(): void;
};

function sse(data: Record<string, unknown>, event?: string): string {
  return `${event === undefined ? "" : `event: ${event}\n`}data: ${JSON.stringify(data)}\n\n`;
}

function chat(n: number, model: string, reply: Exclude<Reply, { kind: "error" }>): string {
  const chunk = (delta: Record<string, unknown>, finish: string | null, extra: Record<string, unknown> = {}) =>
    sse({ id: `chatcmpl_${n}`, object: "chat.completion.chunk", created: 0, model, choices: [{ index: 0, delta, finish_reason: finish }], ...extra });
  const usage = { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 };
  let out = chunk({ role: "assistant", content: "" }, null);
  if (reply.kind === "text") {
    out += chunk({ content: reply.text }, null) + chunk({}, "stop", { usage });
  } else {
    const call = { index: 0, id: `call_${n}`, type: "function", function: { name: reply.name, arguments: JSON.stringify(reply.args) } };
    out += chunk({ tool_calls: [call] }, null) + chunk({}, "tool_calls", { usage });
  }
  return `${out}data: [DONE]\n\n`;
}

/** Starts the endpoint on an ephemeral port. */
export function startFakeOpenAI(script: Script): FakeOpenAI {
  const requests: RecordedRequest[] = [];
  let n = 0;
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      const body = (await req.json().catch(() => ({}))) as Record<string, unknown>;
      requests.push({ path: url.pathname, body });
      if (!url.pathname.endsWith("/chat/completions")) return new Response("not found", { status: 404 });
      n += 1;
      const reply = script({ n, body });
      if (reply.kind === "error") {
        return Response.json({ error: { message: reply.message, type: "rate_limit_error", code: String(reply.status) } }, { status: reply.status });
      }
      const model = typeof body["model"] === "string" ? body["model"] : "unknown";
      const text = chat(n, model, reply);
      return new Response(text, { headers: { "content-type": "text/event-stream" } });
    },
  });
  return {
    url: `http://127.0.0.1:${server.port}/v1`,
    requests,
    calls: () => requests.filter((request) => request.path.endsWith("/chat/completions")),
    stop: () => void server.stop(true),
  };
}

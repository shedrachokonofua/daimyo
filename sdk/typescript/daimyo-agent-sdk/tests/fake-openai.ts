/**
 * A fake OpenAI-compatible endpoint for harness tests: what the sidecar's
 * model port looks like to Codex (Responses API, `/v1/responses`) and omp
 * (chat completions, `/v1/chat/completions`).
 *
 * Each model call is answered by a {@link Script}: a text message, one tool
 * call, or an HTTP error (e.g. the upstream 429s of a paused model). Every
 * request is recorded so tests can assert what the CLI offered the model
 * (its tools, its output format).
 */

export type Reply =
  | { kind: "text"; text: string }
  | { kind: "tool"; name: string; args: Record<string, unknown>; namespace?: string }
  | { kind: "error"; status: number; message: string };

/** One model call: which API, its 1-based index among model calls, the request body. */
export type Call = { api: "responses" | "chat"; n: number; body: Record<string, unknown> };

export type Script = (call: Call) => Reply;

export type RecordedRequest = { path: string; body: Record<string, unknown> };

export type FakeOpenAI = {
  /** Base URL to use as `DAIMYO_MODEL_BASE_URL` (ends in `/v1`). */
  url: string;
  requests: RecordedRequest[];
  /** The model calls only (Responses or chat completions requests). */
  calls(): RecordedRequest[];
  stop(): void;
};

function sse(data: Record<string, unknown>, event?: string): string {
  return `${event === undefined ? "" : `event: ${event}\n`}data: ${JSON.stringify(data)}\n\n`;
}

function responses(n: number, reply: Exclude<Reply, { kind: "error" }>): string {
  const id = `resp_${n}`;
  const item =
    reply.kind === "text"
      ? { type: "message", role: "assistant", id: `msg_${n}`, content: [{ type: "output_text", text: reply.text }] }
      : {
          type: "function_call",
          id: `fc_${n}`,
          call_id: `call_${n}`,
          name: reply.name,
          ...(reply.namespace === undefined ? {} : { namespace: reply.namespace }),
          arguments: JSON.stringify(reply.args),
        };
  const usage = { input_tokens: 10, input_tokens_details: null, output_tokens: 5, output_tokens_details: null, total_tokens: 15 };
  return (
    sse({ type: "response.created", response: { id } }, "response.created") +
    sse({ type: "response.output_item.done", item }, "response.output_item.done") +
    sse({ type: "response.completed", response: { id, usage } }, "response.completed")
  );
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
      const api = url.pathname.endsWith("/responses") ? "responses" : url.pathname.endsWith("/chat/completions") ? "chat" : null;
      if (api === null) return new Response("not found", { status: 404 });
      n += 1;
      const reply = script({ api, n, body });
      if (reply.kind === "error") {
        return Response.json({ error: { message: reply.message, type: "rate_limit_error", code: String(reply.status) } }, { status: reply.status });
      }
      const model = typeof body["model"] === "string" ? body["model"] : "unknown";
      const text = api === "responses" ? responses(n, reply) : chat(n, model, reply);
      return new Response(text, { headers: { "content-type": "text/event-stream" } });
    },
  });
  return {
    url: `http://127.0.0.1:${server.port}/v1`,
    requests,
    calls: () => requests.filter((request) => /\/(responses|chat\/completions)$/.test(request.path)),
    stop: () => void server.stop(true),
  };
}

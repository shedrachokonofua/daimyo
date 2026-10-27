/**
 * A fake Anthropic Messages endpoint for harness tests: what the sidecar's
 * model port looks like to Claude Code (LiteLLM's `/v1/messages`).
 *
 * The main agent loop (a request offering a `Bash` tool) is scripted: the
 * first call runs `Bash` with {@link TOOL_COMMAND}; when Claude Code offers
 * `StructuredOutput` (`--json-schema`), the next call submits
 * {@link STRUCTURED}; the last call answers with {@link FINAL_TEXT} plus the
 * command's output. `structured` replaces the submitted object (e.g. one
 * that violates the schema). Every other request (titles, summaries, token counts)
 * gets a short text. `commands` replaces the command of the first new user
 * messages, one each (e.g. a `sleep` to interrupt). Requests are recorded
 * so tests can assert the model alias, the placeholder credential and the
 * conversation.
 */

export const TOOL_COMMAND = "echo hello-from-the-harness";
export const FINAL_TEXT = "The command printed:";
export const STRUCTURED = { severity: "high", evidence: "hello-from-the-harness" };

export type RecordedRequest = {
  path: string;
  headers: Record<string, string>;
  body: Record<string, unknown>;
};

export type FakeAnthropic = {
  /** Base URL to use as `DAIMYO_MODEL_BASE_URL` (ends in `/v1`). */
  url: string;
  requests: RecordedRequest[];
  stop(): void;
};

type Block =
  | { type: "text"; text: string }
  | { type: "tool_use"; id: string; name: string; input: Record<string, unknown> };

function sse(event: string, data: unknown): string {
  return `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
}

/** Every `tool_result` in the conversation, oldest first: `[tool_use_id, text]`. */
function toolResults(body: Record<string, unknown>): Array<[string, string]> {
  const messages = Array.isArray(body["messages"]) ? (body["messages"] as Array<Record<string, unknown>>) : [];
  const results: Array<[string, string]> = [];
  for (const message of messages) {
    if (!Array.isArray(message["content"])) continue;
    for (const block of message["content"] as Array<Record<string, unknown>>) {
      if (block["type"] !== "tool_result") continue;
      const content = block["content"];
      const text = typeof content === "string"
        ? content
        : Array.isArray(content)
          ? (content as Array<Record<string, unknown>>).map((part) => (typeof part["text"] === "string" ? part["text"] : "")).join("")
          : "";
      results.push([String(block["tool_use_id"]), text]);
    }
  }
  return results;
}

export type FakeAnthropicOptions = {
  /** What the model submits through `StructuredOutput`; {@link STRUCTURED} by default. */
  structured?: Record<string, unknown>;
  /** The `Bash` commands of the first new user messages, in order; then {@link TOOL_COMMAND}. */
  commands?: string[];
  /** The first tool call instead of Bash, for real CLI policy and skill checks. */
  toolCall?: { name: string; input: Record<string, unknown> };
  /** A background Agent: the first parent prompt launches it; its child request answers with `result`. */
  backgroundAgent?: { prompt: string; result: string };
};

type FakeState = { backgroundStarted: boolean };

function lastUserText(body: Record<string, unknown>): string {
  const messages = Array.isArray(body["messages"]) ? (body["messages"] as Array<Record<string, unknown>>) : [];
  const last = messages[messages.length - 1];
  if (!Array.isArray(last?.["content"])) return "";
  return (last["content"] as Array<Record<string, unknown>>)
    .map((block) => (typeof block["text"] === "string" ? block["text"] : ""))
    .join("");
}

function reply(body: Record<string, unknown>, opts: FakeAnthropicOptions, commands: string[], state: FakeState): { blocks: Block[]; stop: string } {
  const tools = Array.isArray(body["tools"]) ? (body["tools"] as Array<Record<string, unknown>>) : [];
  const messages = Array.isArray(body["messages"]) ? (body["messages"] as Array<Record<string, unknown>>) : [];
  const last = messages[messages.length - 1];
  const answersTool =
    Array.isArray(last?.["content"]) &&
    (last["content"] as Array<Record<string, unknown>>).some((block) => block["type"] === "tool_result");
  const results = toolResults(body);
  if (opts.backgroundAgent !== undefined && !tools.some((tool) => tool["name"] === "Agent") &&
      lastUserText(body).includes(opts.backgroundAgent.prompt)) {
    return { blocks: [{ type: "text", text: opts.backgroundAgent.result }], stop: "end_turn" };
  }
  if (opts.backgroundAgent !== undefined && tools.some((tool) => tool["name"] === "Agent")) {
    if (!state.backgroundStarted && !answersTool) {
      state.backgroundStarted = true;
      return {
        blocks: [{
          type: "tool_use",
          id: `toolu_agent_${messages.length}`,
          name: "Agent",
          input: {
            description: "background child",
            prompt: opts.backgroundAgent.prompt,
            subagent_type: "general-purpose",
            run_in_background: true,
          },
        }],
        stop: "tool_use",
      };
    }
    if (answersTool && results.some(([id]) => id.startsWith("toolu_agent_"))) {
      return { blocks: [{ type: "text", text: "Background agent started." }], stop: "end_turn" };
    }
    return { blocks: [{ type: "text", text: "Admitted answer." }], stop: "end_turn" };
  }
  if (!tools.some((tool) => tool["name"] === "Bash")) return { blocks: [{ type: "text", text: "ok" }], stop: "end_turn" };
  // A new user message: the first turn, or a resumed session's next one.
  if (!answersTool) {
    const command = commands.shift() ?? TOOL_COMMAND;
    return {
      blocks: [
        { type: "text", text: "Let me run it." },
        { type: "tool_use", id: `toolu_bash_${messages.length}`, name: opts.toolCall?.name ?? "Bash", input: opts.toolCall?.input ?? { command, description: "Print a greeting" } },
      ],
      stop: "tool_use",
    };
  }
  const bash = results.filter(([id]) => id.startsWith("toolu_bash_"));
  const output = (bash[bash.length - 1]?.[1] ?? "").trim();
  const lastResult = results[results.length - 1]?.[0] ?? "";
  if (tools.some((tool) => tool["name"] === "StructuredOutput") && lastResult.startsWith("toolu_bash_")) {
    const input = opts.structured ?? STRUCTURED;
    return {
      blocks: [{ type: "tool_use", id: `toolu_structured_${messages.length}`, name: "StructuredOutput", input }],
      stop: "tool_use",
    };
  }
  return { blocks: [{ type: "text", text: `${FINAL_TEXT} ${output}` }], stop: "end_turn" };
}

/** Starts the endpoint on an ephemeral port. */
export function startFakeAnthropic(opts: FakeAnthropicOptions = {}): FakeAnthropic {
  const requests: RecordedRequest[] = [];
  const commands = [...(opts.commands ?? [])];
  const state: FakeState = { backgroundStarted: false };
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      const body = (await req.json().catch(() => ({}))) as Record<string, unknown>;
      requests.push({ path: url.pathname + url.search, headers: Object.fromEntries(req.headers.entries()), body });
      if (url.pathname === "/v1/messages/count_tokens") return Response.json({ input_tokens: 42 });
      if (url.pathname !== "/v1/messages") return new Response("not found", { status: 404 });
      const model = typeof body["model"] === "string" ? body["model"] : "unknown";
      const { blocks, stop } = reply(body, opts, commands, state);
      const usage = { input_tokens: 25, output_tokens: 10, cache_creation_input_tokens: 0, cache_read_input_tokens: 0 };
      const id = `msg_fake_${requests.length}`;
      if (body["stream"] !== true) {
        return Response.json({ id, type: "message", role: "assistant", model, content: blocks, stop_reason: stop, stop_sequence: null, usage });
      }
      let out = sse("message_start", {
        type: "message_start",
        message: { id, type: "message", role: "assistant", model, content: [], stop_reason: null, stop_sequence: null, usage: { ...usage, output_tokens: 1 } },
      });
      blocks.forEach((block, index) => {
        if (block.type === "text") {
          out += sse("content_block_start", { type: "content_block_start", index, content_block: { type: "text", text: "" } });
          out += sse("content_block_delta", { type: "content_block_delta", index, delta: { type: "text_delta", text: block.text } });
        } else {
          out += sse("content_block_start", {
            type: "content_block_start",
            index,
            content_block: { type: "tool_use", id: block.id, name: block.name, input: {} },
          });
          out += sse("content_block_delta", {
            type: "content_block_delta",
            index,
            delta: { type: "input_json_delta", partial_json: JSON.stringify(block.input) },
          });
        }
        out += sse("content_block_stop", { type: "content_block_stop", index });
      });
      out += sse("message_delta", { type: "message_delta", delta: { stop_reason: stop, stop_sequence: null }, usage: { output_tokens: 10 } });
      out += sse("message_stop", { type: "message_stop" });
      return new Response(out, { headers: { "content-type": "text/event-stream" } });
    },
  });
  return { url: `http://127.0.0.1:${server.port}/v1`, requests, stop: () => void server.stop(true) };
}

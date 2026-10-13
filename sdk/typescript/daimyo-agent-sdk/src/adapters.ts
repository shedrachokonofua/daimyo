/**
 * Adapters: async iterables of JSON lines from coding-agent CLIs mapped to
 * the §13.4 vocabulary, plus a final result.
 *
 * - `fromPiOmp`: pi `pi --mode json` / omp `--mode rpc` session events.
 * - `fromCodexExecJson`: Codex `codex exec --json` thread/item events.
 * - `fromClaudeStreamJson`: Claude Code `--output-format stream-json`.
 */

/** What one adapter yields: vocabulary events, then exactly one result. */
export type AdapterOutput =
  | { frame: "event"; event: Record<string, unknown> }
  | { frame: "result"; result: unknown };

type JsonRecord = Record<string, unknown>;

function record(value: unknown): JsonRecord | null {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return null;
  return value as JsonRecord;
}

function stringField(obj: JsonRecord, key: string): string | undefined {
  const value = obj[key];
  return typeof value === "string" ? value : undefined;
}

type DeltaKind = "text" | "reasoning" | "tool_args" | "tool_output";

function codepoints(text: string): number {
  let count = 0;
  for (const _ of text) count++;
  return count;
}

function blockIndex(value: unknown): number | undefined {
  return typeof value === "number" && Number.isInteger(value) && value >= 0 && value <= 0xffffffff ? value : undefined;
}

function deltaEmitter(): (msg: string, block: number, kind: DeltaKind, text: string) => JsonRecord | undefined {
  const offsets = new Map<string, number>();
  return (msg, block, kind, text) => {
    if (!text) return undefined;
    const key = JSON.stringify([msg, block, kind]);
    const offset = offsets.get(key) ?? 0;
    offsets.set(key, offset + codepoints(text));
    return { type: "text_delta", msg, block, kind, offset, text };
  };
}

function snapshotTail(previous: string, text: string): string {
  if (text.startsWith(previous)) return text.slice(previous.length);
  if (!text) return "";
  // KMP finds the longest scalar-aligned suffix/prefix overlap in linear time.
  const pattern = Array.from(text);
  const fallback = new Array<number>(pattern.length).fill(0);
  for (let index = 1, matched = 0; index < pattern.length; index++) {
    while (matched > 0 && pattern[index] !== pattern[matched]) matched = fallback[matched - 1]!;
    if (pattern[index] === pattern[matched]) matched++;
    fallback[index] = matched;
  }
  let matched = 0;
  for (const scalar of previous) {
    while (matched > 0 && (matched === pattern.length || scalar !== pattern[matched])) matched = fallback[matched - 1]!;
    if (scalar === pattern[matched]) matched++;
  }
  let units = 0;
  for (let index = 0; index < matched; index++) units += pattern[index]!.length;
  return text.slice(units);
}

function summarizeToolResult(content: unknown, isError: boolean): string {
  if (typeof content === "string") return content.slice(0, 200);
  if (Array.isArray(content)) {
    const text = content
      .map((block) => {
        const b = record(block);
        if (b && b["type"] === "text" && typeof b["text"] === "string") return b["text"] as string;
        return "";
      })
      .join(" ");
    return (isError ? "error: " : "") + text.slice(0, 200);
  }
  return isError ? "error" : "ok";
}

/** Accepts each distinct model-error text once: a retrying CLI repeats the same upstream failure. */
function distinctErrors(): (text: string) => boolean {
  const seen = new Set<string>();
  return (text) => {
    if (seen.has(text)) return false;
    seen.add(text);
    return true;
  };
}

/**
 * The failure of one Claude Code model call: a `system`/`api_retry` line
 * (Claude Code retries a failed request up to 10 times), or `undefined`.
 */
export function claudeModelError(line: JsonRecord): string | undefined {
  if (line["type"] !== "system" || line["subtype"] !== "api_retry") return undefined;
  const status = line["error_status"];
  const error = stringField(line, "error") ?? "error";
  return typeof status === "number" ? `model API error ${status}: ${error}` : `model API error: ${error}`;
}

/** The failure of one pi/omp model call: an assistant message that stopped with `error`, or `undefined`. */
export function piOmpModelError(message: JsonRecord): string | undefined {
  if (stringField(message, "role") !== "assistant" || stringField(message, "stopReason") !== "error") return undefined;
  return (stringField(message, "errorMessage") ?? "model error").slice(0, 2000);
}

/** The failure a Codex `error` / `turn.failed` line reports, or `undefined`. */
export function codexError(line: JsonRecord): string | undefined {
  const type = line["type"];
  if (type !== "error" && type !== "turn.failed") return undefined;
  const err = record(line["error"]);
  return stringField(line, "message") ?? (err ? stringField(err, "message") : undefined) ?? "failed";
}

/**
 * pi `pi --mode json` / omp `--mode rpc` session events.
 *
 * Both CLIs share the `AgentSessionEvent` vocabulary (`agent_start`,
 * `turn_start`, `message_start`/`message_update`/`message_end`, `turn_end`,
 * `tool_execution_*`, `agent_end`, `agent_settled`). Final message
 * records remain authoritative; message_update deltas provide live text,
 * reasoning and tool arguments, while tool_execution_update snapshots
 * provide growing tool output. Finals retain the same message/block identity.
 * A tool call and result may each appear twice and are emitted once by id.
 * The task ends at agent_settled with the last assistant text as its result.
 * Retried model errors are reported once per distinct upstream error.
 */
export async function* fromPiOmp(lines: AsyncIterable<unknown>): AsyncGenerator<AdapterOutput> {
  let lastAssistantText: string | null = null;
  const calls = new Set<string>();
  const results = new Set<string>();
  const fresh = distinctErrors();
  const delta = deltaEmitter();
  let assistantId: string | undefined;
  const toolOutput = new Map<string, string>();
  for await (const line of lines) {
    const event = record(line);
    if (!event) continue;
    const type = stringField(event, "type");
    if (type === "message_start") {
      const message = record(event["message"]);
      if (message && message["role"] === "assistant") {
        assistantId = stringField(message, "id") ?? stringField(message, "responseId") ?? crypto.randomUUID();
      }
    } else if (type === "message_update") {
      const update = record(event["assistantMessageEvent"]);
      if (!update) continue;
      const kind = update["type"] === "text_delta" ? "text"
        : update["type"] === "thinking_delta" ? "reasoning"
        : update["type"] === "toolcall_delta" ? "tool_args" : undefined;
      const block = blockIndex(update["contentIndex"]);
      const text = stringField(update, "delta");
      if (kind && block !== undefined && text !== undefined) {
        assistantId ??= crypto.randomUUID();
        const emitted = delta(assistantId, block, kind, text);
        if (emitted) yield { frame: "event", event: emitted };
      }
    } else if (type === "tool_execution_update") {
      const msg = stringField(event, "toolCallId");
      if (!msg) continue;
      const content = resultContent(event["partialResult"]);
      const blocks = typeof content === "string" ? [{ type: "text", text: content }] : content;
      if (!Array.isArray(blocks)) continue;
      for (const [block, value] of blocks.entries()) {
        const item = record(value);
        const text = item && item["type"] === "text" ? stringField(item, "text") : undefined;
        if (text === undefined) continue;
        const key = JSON.stringify([msg, block]);
        const previous = toolOutput.get(key) ?? "";
        // Snapshots grow or slide over capped output; send only the new tail.
        if (text !== previous) {
          toolOutput.set(key, text);
          const emitted = delta(msg, block, "tool_output", snapshotTail(previous, text));
          if (emitted) yield { frame: "event", event: emitted };
        }
      }
    } else if (type === "message_end") {
      const message = record(event["message"]);
      if (!message) continue;
      if (stringField(message, "role") === "assistant") {
        const failure = piOmpModelError(message);
        if (failure !== undefined && fresh(failure)) {
          yield { frame: "event", event: { type: "reasoning", text: `omp error: ${failure}` } };
        }
        const msg = assistantId ?? stringField(message, "id") ?? stringField(message, "responseId") ?? crypto.randomUUID();
        for (const emitted of messageToEvents(message, msg)) {
          if (emitted["type"] === "text" && typeof emitted["text"] === "string") {
            lastAssistantText = emitted["text"] as string;
          }
          if (emitted["type"] === "tool_call") {
            if (calls.has(emitted["id"] as string)) continue;
            calls.add(emitted["id"] as string);
          }
          yield { frame: "event", event: emitted };
        }
        assistantId = undefined;
      } else if (stringField(message, "role") === "toolResult") {
        const callId = stringField(message, "toolCallId") ?? "unknown";
        if (results.has(callId)) continue;
        results.add(callId);
        const isError = message["isError"] === true;
        yield {
          frame: "event",
          event: { type: "tool_result", id: callId, ok: !isError, summary: summarizeToolResult(message["content"], isError) },
        };
      }
    } else if (type === "tool_execution_start") {
      const callId = stringField(event, "toolCallId") ?? crypto.randomUUID();
      if (calls.has(callId)) continue;
      calls.add(callId);
      const toolName = stringField(event, "toolName") ?? "tool";
      yield {
        frame: "event",
        event: { type: "tool_call", id: callId, name: toolName, args: event["args"] ?? {} },
      };
    } else if (type === "tool_execution_end") {
      const callId = stringField(event, "toolCallId") ?? "unknown";
      if (results.has(callId)) continue;
      results.add(callId);
      const isError = event["isError"] === true;
      yield {
        frame: "event",
        event: { type: "tool_result", id: callId, ok: !isError, summary: summarizeToolResult(resultContent(event["result"]), isError) },
      };
    } else if (type === "agent_settled") {
      break;
    }
    // Deliberately ignored: session header, agent/turn lifecycle,
    // queue/compaction/retry bookkeeping and non-delta message updates.
  }
  yield { frame: "result", result: lastAssistantText ?? "" };
}

function messageToEvents(message: Record<string, unknown>, msg: string): Array<Record<string, unknown>> {
  const events: Array<Record<string, unknown>> = [];
  const content = message["content"];
  if (typeof content === "string") {
    if (content) events.push({ type: "text", text: content, msg, block: 0 });
    return events;
  }
  if (!Array.isArray(content)) return events;
  for (const [block, value] of content.entries()) {
    const b = record(value);
    if (!b) continue;
    const kind = stringField(b, "type");
    if (kind === "text" && typeof b["text"] === "string") {
      events.push({ type: "text", text: b["text"] as string, msg, block });
    } else if (kind === "thinking" && typeof b["thinking"] === "string" && b["thinking"]) {
      events.push({ type: "reasoning", text: b["thinking"] as string, msg, block });
    } else if (kind === "toolCall") {
      events.push({
        type: "tool_call",
        id: stringField(b, "id") ?? crypto.randomUUID(),
        name: stringField(b, "name") ?? "tool",
        args: b["arguments"] ?? {},
      });
    }
  }
  return events;
}

function resultContent(result: unknown): unknown {
  const r = record(result);
  if (r && "content" in r) return r["content"];
  return result;
}

/**
 * Codex `codex exec --json` thread/item events (`thread.started`,
 * `turn.started`, `turn.completed`, `turn.failed`, `item.started`,
 * `item.updated`, `item.completed`, `error`).
 *
 * Only `item.completed` items are mapped (started/updated are progress
 * noise); the final result is the last `agent_message` text. Errors
 * (`error`, then usually `turn.failed` with the same message) are reported
 * once per distinct text as `reasoning`.
 */
export async function* fromCodexExecJson(lines: AsyncIterable<unknown>): AsyncGenerator<AdapterOutput> {
  let lastMessage: string | null = null;
  const fresh = distinctErrors();
  for await (const line of lines) {
    const event = record(line);
    if (!event) continue;
    const type = stringField(event, "type");
    if (type === "_text_delta") {
      yield { frame: "event", event: { type: "text_delta", msg: event["msg"], block: event["block"], kind: event["kind"], offset: event["offset"], text: event["delta"] } };
      continue;
    }
    if (type === "item.completed") {
      const item = record(event["item"]);
      if (!item) continue;
      const itemType = stringField(item, "type");
      const address = typeof item["msg"] === "string" && typeof item["block"] === "number"
        ? { msg: item["msg"], block: item["block"] } : {};
      if (itemType === "agent_message") {
        const text = stringField(item, "text") ?? "";
        lastMessage = text;
        if (text) yield { frame: "event", event: { type: "text", text, ...address } };
      } else if (itemType === "reasoning") {
        const text = stringField(item, "text") ?? "";
        if (text) yield { frame: "event", event: { type: "reasoning", text, ...address } };
      } else if (itemType === "command_execution") {
        const id = stringField(item, "id") ?? crypto.randomUUID();
        const command = stringField(item, "command") ?? "";
        yield { frame: "event", event: { type: "tool_call", id, name: "exec", args: { command } } };
        const status = stringField(item, "status");
        const output = stringField(item, "aggregated_output") ?? "";
        yield {
          frame: "event",
          event: {
            type: "tool_result",
            id,
            ok: status === "completed",
            summary: output.slice(0, 200) || `exit ${stringField(item, "exit_code") ?? "?"}`,
            ...address,
          },
        };
      } else if (itemType === "file_change") {
        const changes = Array.isArray(item["changes"]) ? (item["changes"] as unknown[]) : [];
        for (const change of changes) {
          const c = record(change);
          if (!c) continue;
          const path = stringField(c, "path");
          if (!path) continue;
          const kind = stringField(c, "kind");
          yield {
            frame: "event",
            event: { type: "file_change", path, kind: codexFileKind(kind) },
          };
        }
      } else if (itemType === "mcp_tool_call") {
        const id = stringField(item, "id") ?? crypto.randomUUID();
        const server = stringField(item, "server") ?? "";
        const tool = stringField(item, "tool") ?? "tool";
        yield {
          frame: "event",
          event: { type: "tool_call", id, name: server ? `${server}/${tool}` : tool, args: item["arguments"] ?? {} },
        };
        const status = stringField(item, "status");
        const err = record(item["error"]);
        yield {
          frame: "event",
          event: {
            type: "tool_result",
            id,
            ok: status === "completed",
            summary: (err ? stringField(err, "message") : undefined) ?? (status === "completed" ? "ok" : status ?? "failed"),
          },
        };
      } else if (itemType === "web_search") {
        const id = stringField(item, "id") ?? crypto.randomUUID();
        const query = stringField(item, "query") ?? "";
        yield { frame: "event", event: { type: "tool_call", id, name: "web_search", args: { query } } };
        yield { frame: "event", event: { type: "tool_result", id, ok: true, summary: query.slice(0, 200) } };
      } else if (itemType === "error") {
        const text = stringField(item, "message") ?? "error";
        if (fresh(text)) yield { frame: "event", event: { type: "reasoning", text: `codex error: ${text}` } };
      }
      // todo_list items are plan bookkeeping; turns carry no extra signal.
    } else {
      const text = codexError(event);
      if (text !== undefined && fresh(text)) yield { frame: "event", event: { type: "reasoning", text: `codex error: ${text}` } };
    }
  }
  yield { frame: "result", result: lastMessage ?? "" };
}

function codexFileKind(kind: string | undefined): "create" | "modify" | "delete" {
  if (kind === "add") return "create";
  if (kind === "delete") return "delete";
  return "modify";
}

/**
 * Claude Code `claude -p --output-format stream-json --verbose` events:
 * `system`, `assistant`, `user`, `stream_event` (live deltas),
 * `result` (terminal).
 *
 * Assistant `tool_use` blocks map to `tool_call`; the matching user-side
 * `tool_result` blocks map to `tool_result`. The final `result` message
 * (subtype `success`) carries the task's result text. Empty thinking blocks
 * are dropped, and a failed model call Claude Code retries (`api_retry`) is
 * reported once per distinct error as `reasoning`.
 * Stream message IDs and content block indices are retained on authoritative
 * text/reasoning finals, including Claude's one-block assistant records.
 */
export async function* fromClaudeStreamJson(lines: AsyncIterable<unknown>): AsyncGenerator<AdapterOutput> {
  let finalResult: unknown = "";
  const fresh = distinctErrors();
  const delta = deltaEmitter();
  let assistantId: string | undefined;
  const streamedBlocks = new Map<string, Map<number, { kind: string; finalized: boolean }>>();
  for await (const line of lines) {
    const event = record(line);
    if (!event) continue;
    const type = stringField(event, "type");
    const failure = claudeModelError(event);
    if (failure !== undefined) {
      if (fresh(failure)) yield { frame: "event", event: { type: "reasoning", text: `claude error: ${failure}` } };
    } else if (type === "stream_event") {
      const stream = record(event["event"]);
      if (!stream) continue;
      if (stream["type"] === "message_start") {
        const message = record(stream["message"]);
        assistantId = (message ? stringField(message, "id") : undefined) ?? crypto.randomUUID();
        streamedBlocks.set(assistantId, new Map());
      } else if (stream["type"] === "content_block_start" || stream["type"] === "content_block_delta") {
        const block = blockIndex(stream["index"]);
        if (block === undefined) continue;
        assistantId ??= crypto.randomUUID();
        let blocks = streamedBlocks.get(assistantId);
        if (!blocks) {
          blocks = new Map();
          streamedBlocks.set(assistantId, blocks);
        }
        if (stream["type"] === "content_block_start") {
          const content = record(stream["content_block"]);
          const kind = content ? stringField(content, "type") : undefined;
          if (kind) blocks.set(block, { kind, finalized: false });
          continue;
        }
        const change = record(stream["delta"]);
        if (!change) continue;
        const kind = change["type"] === "text_delta" ? "text"
          : change["type"] === "thinking_delta" ? "reasoning"
          : change["type"] === "input_json_delta" ? "tool_args" : undefined;
        const text = kind === "text" ? stringField(change, "text")
          : kind === "reasoning" ? stringField(change, "thinking")
          : kind === "tool_args" ? stringField(change, "partial_json") : undefined;
        if (kind && text !== undefined) {
          if (!blocks.has(block)) blocks.set(block, { kind: kind === "reasoning" ? "thinking" : kind === "tool_args" ? "tool_use" : "text", finalized: false });
          const emitted = delta(assistantId, block, kind, text);
          if (emitted) yield { frame: "event", event: emitted };
        }
      }
    } else if (type === "assistant") {
      const message = record(event["message"]);
      const blocks = message ? message["content"] : undefined;
      if (!Array.isArray(blocks)) continue;
      const msg = (message ? stringField(message, "id") : undefined) ?? assistantId ?? crypto.randomUUID();
      const streamed = streamedBlocks.get(msg);
      for (const [index, value] of blocks.entries()) {
        const b = record(value);
        if (!b) continue;
        const kind = stringField(b, "type");
        let block = index;
        // Claude can emit one assistant record per completed streamed block.
        if (streamed) {
          for (const [candidate, state] of streamed) {
            if (state.kind === kind && !state.finalized) {
              block = candidate;
              state.finalized = true;
              break;
            }
          }
        }
        if (kind === "text" && typeof b["text"] === "string") {
          const text = b["text"] as string;
          if (text) yield { frame: "event", event: { type: "text", text, msg, block } };
        } else if (kind === "thinking" && typeof b["thinking"] === "string" && b["thinking"]) {
          yield { frame: "event", event: { type: "reasoning", text: b["thinking"] as string, msg, block } };
        } else if (kind === "tool_use") {
          const id = stringField(b, "id") ?? crypto.randomUUID();
          const name = stringField(b, "name") ?? "tool";
          yield { frame: "event", event: { type: "tool_call", id, name, args: b["input"] ?? {} } };
        }
      }
    } else if (type === "user") {
      const message = record(event["message"]);
      const blocks = message ? message["content"] : undefined;
      if (!Array.isArray(blocks)) continue;
      for (const block of blocks) {
        const b = record(block);
        if (!b) continue;
        if (stringField(b, "type") !== "tool_result") continue;
        const id = stringField(b, "tool_use_id") ?? "unknown";
        const isError = b["is_error"] === true;
        yield {
          frame: "event",
          event: { type: "tool_result", id, ok: !isError, summary: summarizeToolResult(b["content"], isError) },
        };
      }
    } else if (type === "result") {
      const subtype = stringField(event, "subtype") ?? "success";
      if (subtype !== "success") {
        const text = stringField(event, "error") ?? stringField(event, "message") ?? subtype;
        yield { frame: "event", event: { type: "reasoning", text: `claude error: ${text}` } };
        finalResult = "";
      } else {
        finalResult = typeof event["result"] === "string" ? (event["result"] as string) : "";
      }
      break;
    }
    // Deliberately ignored: system/init and other system notices,
    // signature deltas, stream lifecycle notices and file-history snapshots.
  }
  yield { frame: "result", result: finalResult };
}


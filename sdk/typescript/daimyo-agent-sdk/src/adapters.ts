/**
 * Adapters: async iterables of JSON lines from coding-agent CLIs mapped to
 * the §13.4 vocabulary, plus a final result.
 *
 * - `fromPiOmp`: pi `pi --mode json` / omp `--mode rpc` session events.
 * - `fromClaudeStreamJson`: Claude Code `--output-format stream-json`.
 */

import type { ToolResultContentBlock } from "./events.ts";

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

export function deltaEmitter(): (msg: string, block: number, kind: DeltaKind, text: string) => JsonRecord | undefined {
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

type ToolCall = { name: string; args: unknown };
/** Byte limit for preserved MCP and subagent tool results (§13.4). */
export const RESULT_LIMIT = 256 * 1024;
/** Built-in tools (eval, bash, read, ...) keep a smaller result; summary alone loses their evidence. */
export const BUILTIN_RESULT_LIMIT = 16 * 1024;

/**
 * Clips `blocks` in place so their JSON-serialized UTF-8 length fits within
 * `limit` bytes, dropping trailing images first and then binary-searching the
 * trailing text block on a valid UTF-16 surrogate boundary.
 */
export function clipToolResultBlocks(
  blocks: ToolResultContentBlock[],
  limit: number,
  mode: "head" | "tail" = "head",
): { blocks: ToolResultContentBlock[]; truncated: boolean } {
  const encoder = new TextEncoder();
  const size = () => encoder.encode(JSON.stringify(blocks)).byteLength;
  let truncated = false;
  if (size() > limit) {
    for (let index = blocks.length - 1; index >= 0 && size() > limit; index--) {
      if (blocks[index]!.type === "image") {
        blocks.splice(index, 1);
        truncated = true;
      }
    }
    while (size() > limit) {
      const last = blocks[blocks.length - 1];
      if (!last || last.type !== "text") break;
      const original = last.text;
      last.text = "";
      if (size() > limit) {
        blocks.pop();
      } else {
        const sliceFor = (len: number): string => {
          if (mode === "head") {
            let cut = len;
            if (cut > 0 && /[\uD800-\uDBFF]/.test(original[cut - 1]!)) cut--;
            return original.slice(0, cut);
          }
          let start = original.length - len;
          if (start < original.length && /[\uDC00-\uDFFF]/.test(original[start]!)) start++;
          return original.slice(start);
        };
        let low = 0;
        let high = original.length;
        while (low < high) {
          const mid = Math.ceil((low + high) / 2);
          last.text = sliceFor(mid);
          if (size() <= limit) low = mid;
          else high = mid - 1;
        }
        last.text = sliceFor(low);
      }
      truncated = true;
    }
  }
  return { blocks, truncated };
}

/** Preserve tool result content within a bound: MCP and native delegation get the full limit, built-ins a smaller one. */
function fullToolResult(call: ToolCall | undefined, content: unknown, details?: unknown): JsonRecord {
  const path = call ? record(call.args)?.["path"] : undefined;
  const full = !!call && (call.name === "task" || call.name === "wait" || call.name === "Agent" || call.name === "Task" || call.name === "subagent" || call.name.startsWith("mcp__") ||
    ((call.name === "read" || call.name === "write") && typeof path === "string" && path.startsWith("xd://mcp__")));
  const limit = full ? RESULT_LIMIT : BUILTIN_RESULT_LIMIT;
  if (full) {
    // omp's MCP bridge renders images as text but retains the original blocks
    // in details.rawContent (nested under xdev.inner for read/write dispatch).
    const metadata = record(details);
    const inner = record(record(metadata?.["xdev"])?.["inner"]);
    const raw = metadata?.["rawContent"] ?? inner?.["rawContent"];
    if (Array.isArray(raw)) content = raw;
  }
  const result: ToolResultContentBlock[] = [];
  const blocks = typeof content === "string" ? [{ type: "text", text: content }] : content;
  if (Array.isArray(blocks)) {
    for (const value of blocks) {
      const block = record(value);
      if (block?.["type"] === "text" && typeof block["text"] === "string") {
        result.push({ type: "text", text: block["text"] });
      } else if (block?.["type"] === "image") {
        // Claude uses a base64 source; omp/MCP use data and mimeType directly.
        const source = record(block["source"]);
        const data = block["data"] ?? (source?.["type"] === "base64" ? source["data"] : undefined);
        const mimeType = block["mimeType"] ?? source?.["media_type"];
        if (typeof data === "string" && typeof mimeType === "string") result.push({ type: "image", data, mimeType });
      }
    }
  }
  const clipped = clipToolResultBlocks(result, limit, "head");
  return { result: clipped.blocks, ...(clipped.truncated ? { resultTruncated: true } : {}) };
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

/** One accepted `yield` result in a child transcript; rejected submissions are `isError`. */
type YieldResult = {
  status: "success" | "aborted";
  data: unknown;
  error?: string;
  type?: string | string[];
  useLastTurn: boolean;
};

/** One yield's contribution after omp's last-turn resolution. */
type YieldPayload = { value: unknown; fromLastAssistantText: boolean; missingData: boolean };

function contentBlocks(message: JsonRecord): unknown[] | undefined {
  const content = message["content"];
  if (typeof content === "string") return [{ type: "text", text: content }];
  return Array.isArray(content) ? content : undefined;
}

/** Non-empty text blocks joined the way omp joins one assistant turn. */
function textBlocks(blocks: readonly unknown[]): string | undefined {
  const text: string[] = [];
  for (const value of blocks) {
    const block = record(value);
    if (block?.["type"] === "text" && typeof block["text"] === "string" && block["text"].length > 0) {
      text.push(block["text"]);
    }
  }
  return text.length > 0 ? text.join("\n") : undefined;
}

function acceptedYield(message: JsonRecord): YieldResult | undefined {
  if (message["role"] !== "toolResult" || message["toolName"] !== "yield" || message["isError"] === true) return undefined;
  const details = record(message["details"]);
  if (!details) return undefined;
  const status: YieldResult["status"] | undefined = details["status"] === "success" ? "success"
    : details["status"] === "aborted" ? "aborted" : undefined;
  if (status === undefined) return undefined;
  const type = details["type"];
  const labelled = typeof type === "string" ||
    (Array.isArray(type) && type.every((label) => typeof label === "string"));
  return {
    status,
    data: details["data"],
    error: stringField(details, "error"),
    ...(labelled ? { type: type as string | string[] } : {}),
    useLastTurn: details["useLastTurn"] === true,
  };
}

/**
 * omp's `lastReportTurnText`: the latest assistant turn that carried text and
 * started no work beyond `yield`. A turn that called another tool clears it,
 * so stale narration cannot become the finalize result.
 */
function lastReportText(messages: readonly unknown[]): string | undefined {
  let report: string | undefined;
  for (const value of messages) {
    const message = record(value);
    if (!message || message["role"] !== "assistant") continue;
    const blocks = contentBlocks(message) ?? [];
    let startedMoreWork = false;
    for (const block of blocks) {
      const b = record(block);
      if (b?.["type"] !== "toolCall" || typeof b["name"] !== "string") continue;
      if (b["name"] !== "yield") {
        startedMoreWork = true;
        break;
      }
    }
    const text = textBlocks(blocks);
    if (startedMoreWork) report = undefined;
    else if (text !== undefined && text.trim().length > 0) report = text;
  }
  return report;
}

function yieldLabels(type: string | string[] | undefined): string[] {
  const values = typeof type === "string" ? [type] : Array.isArray(type) ? type : [];
  return values.map((label) => label.trim()).filter((label) => label.length > 0);
}

/** A section only exists for a non-empty array type; a string type is a terminal marker. */
function yieldSectionLabels(type: string | string[] | undefined): string[] | undefined {
  return Array.isArray(type) && type.length > 0 ? yieldLabels(type) : undefined;
}

/** omp's `resolveYieldPayload`: a data-less labelled yield reads the report turn. */
function yieldPayload(result: YieldResult, report: string | undefined, labels: readonly string[]): YieldPayload {
  const shouldUseLastTurn = result.useLastTurn || (labels.length > 0 && result.data === undefined);
  if (shouldUseLastTurn && report !== undefined) {
    return { value: report, fromLastAssistantText: true, missingData: report.length === 0 };
  }
  return {
    value: result.data,
    fromLastAssistantText: false,
    missingData: result.data === undefined || result.data === null,
  };
}

/** Only JSON objects/arrays encoded as strings are decoded, as omp's finalizer does. */
function parseYieldData(value: unknown): unknown {
  if (typeof value !== "string") return value;
  const trimmed = value.trim();
  if (!trimmed.startsWith("{") && !trimmed.startsWith("[")) return value;
  try {
    return JSON.parse(trimmed);
  } catch {
    return value;
  }
}

/** Finalized child text: a report turn verbatim, everything else JSON pretty. */
function finalizedYieldOutput(value: unknown, rawText: boolean): string {
  const complete = rawText ? value : parseYieldData(value);
  if (rawText && typeof complete === "string") return complete;
  return JSON.stringify(complete, null, 2) ?? "null";
}

/** A resolved yield's final text, or `undefined` when omp would warn instead. */
function resolvedYieldOutput(payload: YieldPayload): string | undefined {
  if (payload.missingData) return undefined;
  return finalizedYieldOutput(payload.value, payload.fromLastAssistantText && typeof payload.value === "string");
}

/**
 * Fold accepted yields as omp's finalizer does: an aborted last yield wins
 * with its abort payload; a terminal yield carrying data is used verbatim;
 * array-typed sections accumulate (first value, then a list); a data-less
 * finalize keeps the sections, else resolves the last report turn. A
 * transcript has no output schema, so every label accumulates undeclared.
 */
function yieldedResult(messages: readonly unknown[], yields: readonly YieldResult[]): string | undefined {
  const last = yields[yields.length - 1];
  if (!last) return undefined;
  if (last.status === "aborted") {
    const aborted: JsonRecord = { aborted: true };
    if (last.error !== undefined) aborted["error"] = last.error;
    return JSON.stringify(aborted, null, 2) ?? "null";
  }
  const report = lastReportText(messages);
  let terminal: YieldResult | undefined;
  for (let index = yields.length - 1; index >= 0; index--) {
    const candidate = yields[index]!;
    // Only a non-empty array type is an incremental section; string types
    // (e.g. `"result"`) are terminal markers, never section labels.
    if (yieldSectionLabels(candidate.type) === undefined) {
      terminal = candidate;
      break;
    }
  }
  const sections: JsonRecord = {};
  const counts = new Map<string, number>();
  let missingData = false;
  let hasSections = false;
  for (const result of yields) {
    if (result.status === "aborted") continue;
    const labels = yieldSectionLabels(result.type);
    if (labels === undefined) continue;
    const resolved = yieldPayload(result, report, labels);
    missingData ||= resolved.missingData;
    if (labels.length === 0) continue;
    for (const label of labels) {
      const count = counts.get(label) ?? 0;
      const existing = sections[label];
      if (count === 0) sections[label] = resolved.value;
      else if (Array.isArray(existing)) existing.push(resolved.value);
      else sections[label] = [existing, resolved.value];
      counts.set(label, count + 1);
      hasSections = true;
    }
  }
  if (terminal && terminal.data !== undefined) return resolvedYieldOutput(yieldPayload(terminal, report, []));
  if (hasSections) {
    // omp warns and falls back to streamed text when a section resolved to
    // nothing; a transcript cannot recover that text, so leave it unset.
    if (missingData) return undefined;
    return finalizedYieldOutput(sections, false);
  }
  if (!terminal) return undefined;
  return resolvedYieldOutput(yieldPayload(terminal, report, yieldLabels(terminal.type)));
}

/** Only progress/lifecycle metadata crosses this boundary; child messages never do. */
class NativeChildren {
  private children = new Map<string, JsonRecord>();
  private emitted = new Map<string, string>();
  private outputs = new Map<string, JsonRecord>();
  /** Children whose output came from omp's finalized `details.results` payload. */
  private authoritative = new Set<string>();

  *update(id: string, parentToolCallId: string, agent: string, fields: JsonRecord): Generator<JsonRecord> {
    const previous = this.children.get(id);
    if (previous && previous["parentToolCallId"] !== parentToolCallId) return;
    if (previous && previous["status"] !== "running" && fields["status"] === "running") return;
    const args: JsonRecord = { ...previous, subagentId: id, parentToolCallId, agent, ...fields };
    this.children.set(id, args);
    const serialized = JSON.stringify(args);
    if (this.emitted.get(id) !== serialized) {
      this.emitted.set(id, serialized);
      yield { type: "tool_call", id: `subagent:${id}`, name: "subagent", args };
    }
    if (args["status"] !== "running") yield* this.finish(id);
  }

  private *finish(id: string): Generator<JsonRecord> {
    const args = this.children.get(id);
    if (!args || args["status"] === "running") return;
    const output = this.outputs.get(id);
    const event = { type: "tool_result", id: `subagent:${id}`, ok: args["status"] === "completed",
      summary: output?.["summary"] ?? args["status"], ...output };
    const key = `result:${id}`;
    const serialized = JSON.stringify(event);
    if (this.emitted.get(key) === serialized) return;
    this.emitted.set(key, serialized);
    yield event;
  }

  *output(id: string, content: unknown, truncated = false, authoritative = false): Generator<JsonRecord> {
    const args = this.children.get(id);
    if (!args) return;
    // details.results carries omp's finished yield payload; a transcript fetched
    // before or after it holds narration and rejected submissions, never the
    // result, so it must not replace the finalized output in either order.
    if (this.authoritative.has(id) && !authoritative) return;
    if (authoritative) this.authoritative.add(id);
    const isError = args["status"] === "failed" || args["status"] === "aborted";
    this.outputs.set(id, { summary: summarizeToolResult(content, isError),
      ...fullToolResult({ name: "subagent", args: {} }, content), ...(truncated ? { resultTruncated: true } : {}) });
    yield* this.finish(id);
  }

  *rpc(type: string, payload: JsonRecord): Generator<JsonRecord> {
    const progress = type === "subagent_progress" ? record(payload["progress"]) : undefined;
    const id = stringField(progress ?? payload, "id");
    if (!id) return;
    const previous = this.children.get(id);
    const parent = stringField(payload, "parentToolCallId") ?? (previous ? stringField(previous, "parentToolCallId") : undefined);
    const agent = stringField(payload, "agent");
    const nativeStatus = (progress ?? payload)["status"];
    const status = type === "subagent_lifecycle" && nativeStatus === "started" ? "running"
      : nativeStatus === "killed" ? "aborted" : nativeStatus;
    if (!parent || !agent || (status !== "running" && status !== "completed" && status !== "failed" && status !== "aborted")) return;
    const fields: JsonRecord = { status };
    if (progress) {
      for (const key of ["task", "currentTool", "currentToolIntent", "requests"]) {
        const value = key === "task" ? payload[key] : progress[key];
        if (typeof value === "string" || (key === "requests" && typeof value === "number")) fields[key] = value;
      }
      // OMP names its cumulative token counter `tokens`, not `totalTokens`.
      if (typeof progress["tokens"] === "number") fields["totalTokens"] = progress["tokens"];
      // Clear activity when a tool finishes rather than retaining stale metadata.
      fields["currentTool"] = stringField(progress, "currentTool");
      fields["currentToolIntent"] = stringField(progress, "currentToolIntent");
    }
    yield* this.update(id, parent, agent, fields);
  }

  *details(details: unknown): Generator<JsonRecord> {
    const results = record(details)?.["results"];
    if (!Array.isArray(results)) return;
    for (const value of results) {
      const result = record(value);
      if (!result) continue;
      const id = stringField(result, "id");
      if (!id || !this.children.has(id)) continue;
      // SingleResult is keyed by native child id, never by fanout index/name.
      const args = this.children.get(id)!;
      if (typeof result["exitCode"] === "number") {
        const status = result["aborted"] === true ? "aborted"
          : result["exitCode"] !== 0 || result["error"] !== undefined ? "failed" : "completed";
        // Store the final output before emitting terminal metadata/result.
        const content = stringField(result, "output");
        if (content !== undefined) yield* this.output(id, content, result["truncated"] === true, true);
        yield* this.update(id, args["parentToolCallId"] as string, args["agent"] as string, { status,
          ...(typeof result["requests"] === "number" ? { requests: result["requests"] } : {}),
          ...(typeof result["tokens"] === "number" ? { totalTokens: result["tokens"] } : {}) });
      }
    }
  }

  *transcript(event: JsonRecord): Generator<JsonRecord> {
    const id = stringField(event, "id");
    const messages = event["messages"];
    if (!id || !this.children.has(id) || !Array.isArray(messages)) return;
    // get_subagent_messages returns AgentMessage[], not session-entry wrappers.
    // A child reports through `yield`; its toolResult details carry the accepted
    // payload. Rejected schema attempts are isError results and never count.
    const yields: YieldResult[] = [];
    for (const value of messages) {
      const message = record(value);
      if (!message) continue;
      const accepted = acceptedYield(message);
      if (accepted) yields.push(accepted);
    }
    // Accepted yields decide the result even when they resolve to nothing:
    // omp warns on missing data, so prose salvage here would surface stale
    // tool-work narration the child never submitted.
    if (yields.length > 0) {
      const text = yieldedResult(messages, yields);
      if (text !== undefined) yield* this.output(id, text, event["truncated"] === true);
      return;
    }
    // No accepted yield: a child that answered in prose finalizes to its last
    // assistant text; on abort retain that text as the salvage result.
    for (let index = messages.length - 1; index >= 0; index--) {
      const message = record(messages[index]);
      if (!message || message["role"] !== "assistant") continue;
      const blocks = contentBlocks(message);
      if (!blocks) continue;
      const text = textBlocks(blocks);
      if (text === undefined) continue;
      yield* this.output(id, text, event["truncated"] === true);
      return;
    }
  }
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
 * The task ends at the terminal `agent_end` (or, when the reply only awaits
 * background work, at that non-terminal end) with the last assistant text.
 * Retried model errors are reported once per distinct upstream error.
 */
export async function* fromPiOmp(lines: AsyncIterable<unknown>): AsyncGenerator<AdapterOutput> {
  let lastAssistantText: string | null = null;
  const calls = new Set<string>();
  const results = new Set<string>();
  const toolCalls = new Map<string, ToolCall>();
  const fresh = distinctErrors();
  const delta = deltaEmitter();
  let assistantId: string | undefined;
  const toolOutput = new Map<string, string>();
  const children = new NativeChildren();
  for await (const line of lines) {
    const event = record(line);
    if (!event) continue;
    const type = stringField(event, "type");
    if (type === "subagent_result") {
      for (const emitted of children.transcript(event)) yield { frame: "event", event: emitted };
    } else if (type === "subagent_lifecycle" || type === "subagent_progress") {
      const payload = record(event["payload"]);
      if (payload) for (const emitted of children.rpc(type, payload)) yield { frame: "event", event: emitted };
    } else if (type === "message_start") {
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
      for (const emitted of children.details(record(event["partialResult"])?.["details"])) yield { frame: "event", event: emitted };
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
            toolCalls.set(emitted["id"] as string, { name: emitted["name"] as string, args: emitted["args"] });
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
        for (const emitted of children.details(message["details"])) yield { frame: "event", event: emitted };
        yield {
          frame: "event",
          event: { type: "tool_result", id: callId, ok: !isError, summary: summarizeToolResult(message["content"], isError), ...fullToolResult(toolCalls.get(callId), message["content"], message["details"]) },
        };
      }
    } else if (type === "tool_execution_start") {
      const callId = stringField(event, "toolCallId") ?? crypto.randomUUID();
      const toolName = stringField(event, "toolName") ?? "tool";
      toolCalls.set(callId, { name: toolName, args: event["args"] ?? {} });
      if (calls.has(callId)) continue;
      calls.add(callId);
      yield {
        frame: "event",
        event: {
          type: "tool_call",
          id: callId,
          name: toolName,
          args: event["args"] ?? {},
          ...(assistantId ? { msg: assistantId } : {}),
        },
      };
    } else if (type === "tool_execution_end") {
      const callId = stringField(event, "toolCallId") ?? "unknown";
      if (results.has(callId)) continue;
      results.add(callId);
      const isError = event["isError"] === true;
      for (const emitted of children.details(record(event["result"])?.["details"])) yield { frame: "event", event: emitted };
      yield {
        frame: "event",
        event: { type: "tool_result", id: callId, ok: !isError, summary: summarizeToolResult(resultContent(event["result"]), isError), ...fullToolResult(toolCalls.get(callId), resultContent(event["result"]), record(event["result"])?.["details"]) },
      };
    } else if (type === "agent_end") {
      // omp settles a reply at its terminal `agent_end`; a
      // non-terminal end only pauses scheduling (retries, async wakes), and
      // an end awaiting background work closes this reply while the session
      // keeps its jobs. omp 18.21 split the session event into `agent_pause`
      // and `agent_end` but kept this per-loop wire shape (`loop-end-wire.ts`).
      if (event["awaitingAsyncWork"] === true) break;
      if (event["isTerminal"] === false) continue;
      break;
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
        msg,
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
  const toolCalls = new Map<string, ToolCall>();
  const children = new NativeChildren();
  const delta = deltaEmitter();
  let assistantId: string | undefined;
  const streamedBlocks = new Map<string, Map<number, { kind: string; finalized: boolean }>>();
  for await (const line of lines) {
    const event = record(line);
    if (!event) continue;
    // Subagent frames share this stream, including deltas, retries and results.
    // Filter before touching parent message state or the terminal result.
    if (typeof event["parent_tool_use_id"] === "string") continue;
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
          toolCalls.set(id, { name, args: b["input"] ?? {} });
          yield { frame: "event", event: { type: "tool_call", id, name, args: b["input"] ?? {}, msg } };
          if (name === "Agent" || name === "Task") {
            const input = record(b["input"]);
            const agent = input ? stringField(input, "subagent_type") ?? name : name;
            for (const emitted of children.update(id, id, agent, { status: "running",
              ...(typeof input?.["prompt"] === "string" ? { task: input["prompt"] } : {}) })) {
              yield { frame: "event", event: emitted };
            }
          }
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
        const call = toolCalls.get(id);
        if (call?.name === "Agent" || call?.name === "Task") {
          for (const emitted of children.output(id, b["content"])) yield { frame: "event", event: emitted };
          const input = record(call.args);
          // A background Agent result acknowledges launch, not child completion.
          if (isError || input?.["run_in_background"] !== true) {
            for (const emitted of children.update(id, id, input ? stringField(input, "subagent_type") ?? call.name : call.name,
              { status: isError ? "failed" : "completed" })) yield { frame: "event", event: emitted };
          }
        }
        yield {
          frame: "event",
          event: { type: "tool_result", id, ok: !isError, summary: summarizeToolResult(b["content"], isError), ...fullToolResult(toolCalls.get(id), b["content"]) },
        };
      }
    } else if (type === "daimyo_reply_end") {
      finalResult = typeof event["result"] === "string" ? event["result"] : "";
      break;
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

const AGY_QUOTA_RE = /resource_exhausted|quota[ _-]?exhausted|usage limit|rate[ _-]?limit|too many requests|\b429\b/i;

/** Whether an Antigravity CLI error message indicates quota/rate-limit exhaustion. */
export function isAgyQuotaError(message: string): boolean {
  return AGY_QUOTA_RE.test(message);
}

/**
 * Adapter for Google Antigravity CLI (`agy --output-format stream-json`).
 *
 * Maps `init`, `step_update` (`agent_response`, `tool`, `checkpoint`), and
 * terminal `result` NDJSON frames to Daimyo's §13.4 vocabulary events.
 */
export async function* fromAgyStreamJson(lines: AsyncIterable<unknown>): AsyncGenerator<AdapterOutput> {
  let finalResult: unknown = "";
  const delta = deltaEmitter();
  const openedTools = new Set<string>();
  const toolCalls = new Map<string, ToolCall>();
  const msgIds = new Map<number, string>();
  const responseText = new Map<number, string>();

  for await (const line of lines) {
    const frame = record(line);
    if (!frame) continue;
    const event = stringField(frame, "event");

    if (event === "step_update") {
      const step = record(frame["step_update"]);
      if (!step) continue;
      const stepType = stringField(step, "step_type");
      const state = stringField(step, "state");
      const stepIndex = typeof step["step_index"] === "number" ? step["step_index"] : 0;

      if (stepType === "agent_response") {
        let msg = msgIds.get(stepIndex);
        if (msg === undefined) {
          msg = crypto.randomUUID();
          msgIds.set(stepIndex, msg);
        }
        const chunk = stringField(step, "text_delta") ?? "";
        if (chunk) {
          responseText.set(stepIndex, (responseText.get(stepIndex) ?? "") + chunk);
          const emitted = delta(msg, 0, "text", chunk);
          if (emitted) yield { frame: "event", event: emitted };
        }
        if (state === "DONE") {
          const text = responseText.get(stepIndex) ?? "";
          if (text) yield { frame: "event", event: { type: "text", text, msg, block: 0 } };
        }
      } else if (stepType === "tool") {
        const name = stringField(step, "tool_name") ?? "tool";
        const id = `agy-step-${stepIndex}`;
        const info = record(step["tool_info"]);
        const args = info?.["args"] ?? info?.["input"] ?? {};
        if (!openedTools.has(id)) {
          openedTools.add(id);
          toolCalls.set(id, { name, args });
          yield { frame: "event", event: { type: "tool_call", id, name, args } };
        }
        if (state === "DONE") {
          const isError = info?.["is_error"] === true || info?.["error"] !== undefined;
          const output = info?.["output"] ?? info?.["result"] ?? info?.["error"] ?? "";
          yield {
            frame: "event",
            event: {
              type: "tool_result",
              id,
              ok: !isError,
              summary: summarizeToolResult(output, isError),
              ...fullToolResult(toolCalls.get(id), output),
            },
          };
        }
      }
    } else if (event === "result") {
      const res = record(frame["result"]);
      if (!res) break;
      const status = stringField(res, "status") ?? "ERROR";
      if (status !== "SUCCESS") {
        const err = stringField(res, "error") ?? status;
        yield { frame: "event", event: { type: "reasoning", text: `agy error: ${err}` } };
        finalResult = "";
      } else if (res["structured_output"] !== undefined && res["structured_output"] !== null) {
        finalResult = res["structured_output"];
      } else {
        finalResult = typeof res["response"] === "string" ? res["response"] : "";
      }
      break;
    }
  }
  yield { frame: "result", result: finalResult };
}


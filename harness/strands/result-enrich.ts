/**
 * Generic LLM-facing tool result enrichment for the Strands harness:
 *
 * 1. `localResultTimes`: scans text/JSON tool outputs for valid RFC-3339
 *    timestamps with explicit offsets or `Z` and prepends a compact
 *    `Local times in <TZ>: {...}` map in the harness's configured timezone.
 * 2. `enrichToolResult`: wraps external MCP tool results in
 *    `<untrusted_tool_result source="...">...</untrusted_tool_result>` with
 *    case-insensitive tag-breakout neutralization while preserving multimodal
 *    image blocks intact.
 */

import { JsonBlock, TextBlock, ToolResultBlock, type ToolResultContent } from "@strands-agents/sdk";

const MAX_TIMESTAMPS = 32;
const MAX_JSON_NODES = 10_000;
const FENCE_REGEX = /untrusted_tool_result/gi;
const ISO_TS_REGEX =
  /(?<![A-Za-z0-9])\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:[Zz]|[+-]\d{2}:\d{2})(?![A-Za-z0-9])/g;

const TRUSTED_DAIMYO_TOOLS = new Set([
  "ask_user",
  "daimyo_ask_user",
  "mcp__daimyo__ask_user",
  "memory_search",
  "daimyo_memory_search",
  "mcp__daimyo__memory_search",
  "recall_search",
  "daimyo_recall_search",
  "mcp__daimyo__recall_search",
  "upload_artifact",
  "daimyo_upload_artifact",
  "mcp__daimyo__upload_artifact",
  "mcp__daimyo__search_tools",
  "mcp__daimyo__mcp_skills",
  "mcp__daimyo__mcp_tasks",
  "mcp__daimyo__mcp_events",
]);

export function sanitizeUntrustedText(text: string): string {
  return text.replace(FENCE_REGEX, "untrusted-tool-result");
}

export function sanitizeSourceAttr(source: string): string {
  return sanitizeUntrustedText(source).replace(/["<>\r\n]/g, "");
}

function isValidCalendarTimestamp(raw: string): Date | null {
  const match = /^(\d{4})-(\d{2})-(\d{2})[Tt](\d{2}):(\d{2}):(\d{2})/.exec(raw);
  if (!match) return null;
  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  if (month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 60) {
    return null;
  }
  // Reject overflowed calendar dates such as 2026-02-30.
  const check = new Date(Date.UTC(year, month - 1, day));
  if (
    check.getUTCFullYear() !== year ||
    check.getUTCMonth() !== month - 1 ||
    check.getUTCDate() !== day
  ) {
    return null;
  }
  const parsed = new Date(raw);
  return Number.isNaN(parsed.getTime()) ? null : parsed;
}

function formatInTimeZone(date: Date, timeZone: string): string | null {
  try {
    const parts = new Intl.DateTimeFormat("en-US", {
      timeZone,
      weekday: "short",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      hourCycle: "h23",
      timeZoneName: "short",
    }).formatToParts(date);
    const get = (type: string) => parts.find((p) => p.type === type)?.value ?? "";
    const wd = get("weekday");
    const y = get("year");
    const m = get("month");
    const d = get("day");
    const h = get("hour");
    const min = get("minute");
    const tz = get("timeZoneName");
    return `${wd} ${y}-${m}-${d} ${h}:${min} ${tz}`.trim();
  } catch {
    return null;
  }
}

function scanText(text: string, seen: Set<string>, out: string[]): void {
  ISO_TS_REGEX.lastIndex = 0;
  let match: RegExpExecArray | null;
  while ((match = ISO_TS_REGEX.exec(text)) !== null && out.length < MAX_TIMESTAMPS) {
    const candidate = match[0];
    if (!seen.has(candidate) && isValidCalendarTimestamp(candidate) !== null) {
      seen.add(candidate);
      out.push(candidate);
    }
  }
}

function walkJson(value: unknown, state: { visited: number }, seen: Set<string>, out: string[]): void {
  if (state.visited >= MAX_JSON_NODES || out.length >= MAX_TIMESTAMPS) return;
  state.visited += 1;
  if (typeof value === "string") {
    scanText(value, seen, out);
  } else if (Array.isArray(value)) {
    for (const item of value) {
      if (state.visited >= MAX_JSON_NODES || out.length >= MAX_TIMESTAMPS) break;
      walkJson(item, state, seen, out);
    }
  } else if (value !== null && typeof value === "object") {
    for (const v of Object.values(value)) {
      if (state.visited >= MAX_JSON_NODES || out.length >= MAX_TIMESTAMPS) break;
      walkJson(v, state, seen, out);
    }
  }
}

export function localResultTimes(text: string, timeZone: string): string | null {
  if (!timeZone.trim()) return null;
  // Validate the IANA zone upfront.
  if (formatInTimeZone(new Date(0), timeZone) === null) return null;

  const seen = new Set<string>();
  const found: string[] = [];
  const state = { visited: 0 };
  const trimmed = text.trim();

  if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
    try {
      walkJson(JSON.parse(trimmed), state, seen, found);
    } catch {
      // Fall through to raw scan.
    }
  } else if (trimmed.includes("\n")) {
    for (const line of trimmed.split("\n")) {
      if (found.length >= MAX_TIMESTAMPS || state.visited >= MAX_JSON_NODES) break;
      const lt = line.trim();
      if (lt.startsWith("{") || lt.startsWith("[")) {
        try {
          walkJson(JSON.parse(lt), state, seen, found);
          continue;
        } catch {
          // Fall through to raw line scan.
        }
      }
      scanText(lt, seen, found);
    }
  }
  if (found.length < MAX_TIMESTAMPS) {
    scanText(text, seen, found);
  }
  if (found.length === 0) return null;

  const localized: Record<string, string> = {};
  for (const raw of found) {
    const dt = isValidCalendarTimestamp(raw);
    if (!dt) continue;
    const formatted = formatInTimeZone(dt, timeZone);
    if (formatted !== null) localized[raw] = formatted;
  }
  if (Object.keys(localized).length === 0) return null;
  return `Local times in ${timeZone}: ${JSON.stringify(localized)}`;
}

export function shouldFenceStrandsTool(toolName: string, isMcp: boolean): boolean {
  if (!isMcp) return false;
  if (TRUSTED_DAIMYO_TOOLS.has(toolName)) return false;
  if (toolName.startsWith("mcp__agents__")) return false;
  return true;
}

export function effectiveStrandsSource(toolName: string, input: unknown): string {
  if (toolName === "mcp__daimyo__call_tool" && input !== null && typeof input === "object") {
    const rec = input as Record<string, unknown>;
    const server = typeof rec["server"] === "string" ? rec["server"] : "";
    const tool = typeof rec["tool"] === "string" ? rec["tool"] : "";
    if (server && tool) return `${server}/${tool}`;
    const name = typeof rec["name"] === "string" ? rec["name"] : "";
    if (name) return name;
  }
  return toolName;
}

export function enrichStrandsToolResult(
  result: ToolResultBlock,
  opts: { toolName: string; input: unknown; isMcp: boolean; timeZone?: string },
): ToolResultBlock {
  if (result.status === "error") return result;

  const extractedParts: string[] = [];
  for (const item of result.content) {
    if (item.type === "textBlock") {
      extractedParts.push(item.text);
    } else if (item.type === "jsonBlock") {
      try {
        extractedParts.push(JSON.stringify(item.json));
      } catch {
        // Ignore unserializable JSON blocks.
      }
    }
  }
  const localHeader =
    opts.timeZone && extractedParts.length > 0
      ? localResultTimes(extractedParts.join("\n"), opts.timeZone)
      : null;

  const fence = shouldFenceStrandsTool(opts.toolName, opts.isMcp);
  if (!fence && localHeader === null) return result;

  if (fence) {
    const src = sanitizeSourceAttr(effectiveStrandsSource(opts.toolName, opts.input));
    const open = `<untrusted_tool_result source="${src}">`;
    const close = "</untrusted_tool_result>";
    const sanitized: ToolResultContent[] = result.content.map((item) => {
      if (item.type === "textBlock") {
        return new TextBlock(sanitizeUntrustedText(item.text));
      }
      if (item.type === "jsonBlock") {
        try {
          const text = JSON.stringify(item.json);
          if (FENCE_REGEX.test(text)) {
            FENCE_REGEX.lastIndex = 0;
            return new TextBlock(sanitizeUntrustedText(text));
          }
          FENCE_REGEX.lastIndex = 0;
        } catch {
          // Leave as-is if stringify fails.
        }
        return new JsonBlock({ json: item.json });
      }
      return item;
    });
    const headerText = localHeader !== null ? `${open}\n${localHeader}` : open;
    return new ToolResultBlock({
      toolUseId: result.toolUseId,
      status: result.status,
      content: [new TextBlock(headerText), ...sanitized, new TextBlock(close)],
    });
  }

  return new ToolResultBlock({
    toolUseId: result.toolUseId,
    status: result.status,
    content: [new TextBlock(localHeader!), ...result.content],
  });
}

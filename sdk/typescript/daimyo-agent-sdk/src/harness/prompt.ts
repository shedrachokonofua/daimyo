/**
 * Turns a task's `input` into the prompt the harness CLI receives (§6.3).
 */

import { evaluate } from "@marcbachmann/cel-js";
import type { SessionHistoryEntry } from "../context.ts";
import type { HarnessOperation } from "./config.ts";

/** The request of a turn the engine started only to deliver job completions. */
const JOB_ORIGIN_PROMPT =
  "Background work you started in this session has finished. Its completions are above; this turn was started to deliver them, and there is no new user message.";

/**
 * The prompt for one task or session turn.
 *
 * - A `promptTemplate` (CEL over `input`) must produce a string.
 * - Otherwise `input.prompt` is the prompt; a non-`ask` operation without
 *   one gets its input as JSON.
 * - `input.files` (paths, or `{path}` objects) are listed after the prompt.
 * - `input.feedback` (a grader's verdict on the previous answer, a retry after an outcome, §6.4) is appended after the files for every operation, templated or not.
 * - `history` (a cold-resumed session turn without a native session to
 *   resume) is replayed before the new message.
 * - A structured operation asks for a JSON object matching its output
 *   schema with `schemaInstructions` (every CLI whose own enforcement is
 *   absent or depends on the model provider).
 * - `completion` is the admitted turn's background-job completion notice
 *   (§11a.9), placed before the request so the model sees the result as
 *   context, never as a new user message.
 * - `jobOrigin` marks a turn the engine started to deliver completions: its
 *   input is the delivery envelope, not a request, so no template or
 *   `input.prompt` applies and the prompt says no user message arrived.
 * - `memory` is the mounted stores' file list with write times (§11c.3),
 *   placed first: what the agent remembers frames everything after it.
 */
export function renderPrompt(
  operation: HarnessOperation,
  input: unknown,
  opts: { history?: SessionHistoryEntry[]; schemaInstructions?: boolean; notice?: string; completion?: string; jobOrigin?: boolean; memory?: string } = {},
): string {
  const record = typeof input === "object" && input !== null && !Array.isArray(input)
    ? (input as Record<string, unknown>)
    : {};
  // A retry after a failed outcome grade carries the verdict as `feedback` (§6.4).
  const { feedback, ...base } = record;
  let prompt: string;
  if (opts.jobOrigin === true) {
    prompt = JOB_ORIGIN_PROMPT;
  } else if (operation.promptTemplate !== undefined) {
    const rendered: unknown = evaluate(operation.promptTemplate, { input });
    if (typeof rendered !== "string") {
      throw new Error(`promptTemplate of ${operation.name} must produce a string, got ${typeof rendered}`);
    }
    prompt = rendered;
  } else if (typeof record["prompt"] === "string") {
    prompt = record["prompt"];
  } else {
    prompt = JSON.stringify(feedback === undefined ? input : base);
  }

  if (opts.completion !== undefined) {
    prompt = `${opts.completion}\n\n${prompt}`;
  }
  if (opts.notice !== undefined) {
    prompt = `${opts.notice}\n\n${prompt}`;
  }
  if (opts.memory !== undefined) {
    prompt = `${opts.memory}\n\n${prompt}`;
  }

  const files = Array.isArray(record["files"]) ? record["files"] : [];
  const paths = files
    .map((file) => {
      if (typeof file === "string") return file;
      if (typeof file === "object" && file !== null && typeof (file as Record<string, unknown>)["path"] === "string") {
        return (file as Record<string, unknown>)["path"] as string;
      }
      return undefined;
    })
    .filter((path): path is string => path !== undefined);
  if (paths.length > 0) {
    prompt += `\n\nFiles for this request (paths relative to the working directory):\n${paths.map((p) => `- ${p}`).join("\n")}`;
  }
  if (feedback !== undefined) {
    prompt += `\n\nGrader feedback on your previous answer (it did not meet the rubric; revise it and answer again):\n${JSON.stringify(feedback)}`;
  }

  if (operation.structured && opts.schemaInstructions === true) {
    prompt +=
      "\n\nWhen you are done, reply with only a JSON object (no prose, no code fence) matching this JSON Schema:\n" +
      JSON.stringify(operation.outputSchema);
  }

  const history = opts.history ?? [];
  if (history.length === 0) return prompt;
  const transcript = history
    .map((entry) => {
      const body = entry.role === "user" ? entry.input : entry.result;
      return `[turn ${entry.turn}] ${entry.role === "user" ? "User" : "You"}: ${turnText(body)}`;
    })
    .join("\n\n");
  return (
    "This conversation was restored after a restart; your earlier turns are below.\n\n" +
    `${transcript}\n\n[new message] User: ${prompt}`
  );
}

/** The readable text of one history entry: a prompt or result `text`, else JSON. */
function turnText(body: unknown): string {
  if (typeof body === "object" && body !== null && !Array.isArray(body)) {
    const record = body as Record<string, unknown>;
    if (typeof record["prompt"] === "string") return record["prompt"];
    if (typeof record["text"] === "string") return record["text"];
  }
  return JSON.stringify(body ?? null);
}

/**
 * Parses a structured answer: the whole text as JSON, else the last fenced
 * or bare `{...}` block. Returns the text itself when nothing parses, so the
 * runner's repair turn, and then the engine's output-schema check, see it
 * (§6.3).
 */
export function parseStructured(text: string): unknown {
  const candidates = [text.trim()];
  const fenced = [...text.matchAll(/```(?:json)?\s*\n([\s\S]*?)```/g)].map((match) => match[1] ?? "");
  candidates.push(...fenced.reverse());
  const start = text.indexOf("{");
  const end = text.lastIndexOf("}");
  if (start !== -1 && end > start) candidates.push(text.slice(start, end + 1));
  for (const candidate of candidates) {
    try {
      const parsed: unknown = JSON.parse(candidate);
      if (typeof parsed === "object" && parsed !== null) return parsed;
    } catch {
      // try the next candidate
    }
  }
  return text;
}

/** The longest previous answer a schema repair prompt quotes. */
const REPAIR_QUOTE_CHARS = 32_000;

/**
 * The follow-up turn for a structured answer that does not match its
 * schema: the validation error, the schema, and the answer itself, so the
 * model can restate it even in a CLI that does not remember it.
 */
export function schemaRepairPrompt(schema: Record<string, unknown>, problem: string, answer: unknown): string {
  const previous = typeof answer === "string" ? answer : JSON.stringify(answer);
  const quoted = previous.length > REPAIR_QUOTE_CHARS ? `${previous.slice(0, REPAIR_QUOTE_CHARS)}\n[truncated]` : previous;
  return (
    `Your final reply is not the JSON object this task must return: ${problem}.\n\n` +
    "Reply now with only that JSON object (no prose, no code fence), matching this JSON Schema:\n" +
    `${JSON.stringify(schema)}\n\n` +
    "Keep what your reply said; change only its form. Escape every double quote inside a string value. " +
    `Your reply was:\n${quoted}`
  );
}

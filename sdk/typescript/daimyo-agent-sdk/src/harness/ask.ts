/** Recognize the built-in ask_user tool in Claude and omp tool events. */
const DEVICE = "xd://mcp__daimyo_ask_user";

/** The sidecar's reply to an accepted ask. */
export const ASK_REPLY = "Recorded. End your turn now; the user's answer arrives as the next message.";

export type AskDetails = { question: string; choices?: string[]; context?: string; on_behalf_of?: string };

function record(value: unknown): Record<string, unknown> | undefined {
  return typeof value === "object" && value !== null && !Array.isArray(value) ? (value as Record<string, unknown>) : undefined;
}

function details(raw: unknown): AskDetails | undefined {
  const r = record(raw);
  if (r === undefined || typeof r["question"] !== "string") return undefined;
  const out: AskDetails = { question: r["question"] };
  const choices = r["choices"];
  if (Array.isArray(choices) && choices.every((choice) => typeof choice === "string")) out.choices = choices as string[];
  if (typeof r["context"] === "string") out.context = r["context"];
  if (typeof r["on_behalf_of"] === "string") out.on_behalf_of = r["on_behalf_of"];
  return out;
}

export function askArgs(name: string, args: unknown): AskDetails | undefined {
  if (name === "mcp__daimyo__ask_user" || name === "mcp__daimyo_ask_user" || name === "daimyo_ask_user" || name === "ask_user") return details(args);
  const r = record(args);
  if (name !== "write" || r?.["path"] !== DEVICE) return undefined;
  const content = r["content"];
  if (typeof content !== "string") return details(content);
  try {
    return details(JSON.parse(content));
  } catch {
    return undefined;
  }
}

export function askAccepted(event: Record<string, unknown>): boolean {
  if (event["ok"] !== true) return false;
  const blocks = Array.isArray(event["result"]) ? event["result"] : [];
  const text = blocks.map((block) => (record(block)?.["type"] === "text" ? String(record(block)?.["text"] ?? "") : "")).join("\n");
  return text.includes(ASK_REPLY) || String(event["summary"] ?? "").includes(ASK_REPLY);
}

/**
 * Echo agent: operation `say` emits one text event and returns the input.
 * `sleepMs` delays completion; the sleep takes `ctx.signal`, so
 * `tasks/cancel` ends it at once and the task ends canceled.
 */

import { setTimeout as sleep } from "node:timers/promises";
import { Agent, Text, loadConfig } from "daimyo-agent-sdk";

export const agent = new Agent("echo", {
  description: "Echoes its input.",
  version: "0.1.0",
  url: "http://127.0.0.1:8080/",
  config: loadConfig(),
});

agent.operation(
  "say",
  {
    inputSchema: { type: "object" },
    outputSchema: {
      type: "object",
      required: ["echo"],
      properties: { echo: { type: "object" } },
    },
    description: "Echo the input back as the result.",
  },
)(async (ctx, payload) => {
  const input = payload as Record<string, unknown>;
  await ctx.emit(Text({ text: String(input["text"] ?? "") }));
  const delay = input["sleepMs"];
  if (typeof delay === "number" && delay > 0) {
    await sleep(delay, undefined, { signal: ctx.signal });
  }
  return { echo: payload };
});

const entrypoint = process.argv[1] ?? "";
if (entrypoint.endsWith("agent.ts") || entrypoint.endsWith("agent.js")) {
  await agent.serve("0.0.0.0", 8080);
}


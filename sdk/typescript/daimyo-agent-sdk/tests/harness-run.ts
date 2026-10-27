/**
 * Runs one task through a harness agent the way the engine does
 * (`message/stream`), for the real-CLI harness tests.
 */

import type { Agent } from "../src/agent.ts";
import { resultOf, statusDataOf, statusOf, type Frame } from "./frames.ts";

export const TASK = {
  id: "01J9Z8ABCDEFGHJKMNPQRSTVW",
  org: "personal",
  project: "personal",
  agent: "researcher",
  revision: "r-1",
  configVersion: 0,
  deadline: new Date(Date.now() + 120_000).toISOString(),
  trigger: { kind: "api", by: "user:shdrch" },
};

export type TaskOutcome = { state: unknown; events: Array<Record<string, unknown>>; terminal: unknown };

/** Runs `operation` on `input` to completion: the progress events and the terminal data part. */
export async function runTask(agent: Agent, operation: string, input: unknown): Promise<TaskOutcome> {
  const res = await agent.fetch(
    new Request("http://agent/", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "message/stream",
        params: {
          message: { kind: "message", role: "user", messageId: "m", parts: [{ kind: "data", data: { operation, input, task: { ...TASK, deadline: new Date(Date.now() + 120_000).toISOString() } } }] },
        },
      }),
    }),
  );
  const frames: Frame[] = [];
  for (const line of (await res.text()).split("\n")) {
    if (line.startsWith("data:")) frames.push(JSON.parse(line.slice(5).trim()) as Frame);
  }
  const updates = frames.filter((frame) => resultOf(frame)["kind"] === "status-update");
  const final = updates[updates.length - 1];
  if (final === undefined) throw new Error("no status update");
  const events = updates
    .slice(0, -1)
    .filter((frame) => typeof statusOf(frame)["message"] === "object" && statusOf(frame)["message"] !== null)
    .map((frame) => statusDataOf(frame) as Record<string, unknown>);
  return { state: statusOf(final)["state"], events, terminal: statusDataOf(final) };
}

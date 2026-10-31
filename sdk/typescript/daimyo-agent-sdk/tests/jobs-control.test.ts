import { describe, expect, test } from "bun:test";
import { Agent } from "../src/agent.ts";

async function call(agent: Agent, params: unknown): Promise<{ status: number; body: Record<string, unknown> }> {
  const res = await agent.fetch(new Request("http://agent/", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 7, method: "daimyo/jobs", params }),
  }));
  return { status: res.status, body: await res.json() as Record<string, unknown> };
}

describe("daimyo/jobs dispatch", () => {
  test("list returns the capability handshake and jobs without opening a turn", async () => {
    const agent = new Agent("jobs-test");
    agent.onJobs(async (params) => {
      expect(params["action"]).toBe("list");
      return { backgroundJobs: { supported: true, kinds: ["subagent", "command"] }, jobs: [] };
    });
    const { body } = await call(agent, { action: "list", generation: "gen-1" });
    const result = body["result"] as Record<string, unknown>;
    expect(result["backgroundJobs"]).toEqual({ supported: true, kinds: ["subagent", "command"] });
    expect(result["jobs"]).toEqual([]);
  });

  test("an unregistered handler is method-not-found, not a silent empty list", async () => {
    const agent = new Agent("jobs-none");
    const { body } = await call(agent, { action: "list", generation: "gen-1" });
    expect((body["error"] as Record<string, unknown>)["code"]).toBe(-32601);
  });

  test("malformed actions fail closed as invalid params", async () => {
    const agent = new Agent("jobs-bad");
    agent.onJobs(async () => ({ backgroundJobs: { supported: false, kinds: [] }, jobs: [] }));
    for (const params of [{ action: "spawn", generation: "g" }, { action: "list" }, { action: "output", generation: "g" }]) {
      const { body } = await call(agent, params);
      expect((body["error"] as Record<string, unknown>)["code"]).toBe(-32602);
    }
  });

  test("an unknown job id maps to task-not-found", async () => {
    const agent = new Agent("jobs-missing");
    agent.onJobs(async () => { throw new Error("background job nope is not registered"); });
    const { body } = await call(agent, { action: "output", generation: "g", jobId: "nope" });
    expect((body["error"] as Record<string, unknown>)["code"]).toBe(-32001);
  });
});

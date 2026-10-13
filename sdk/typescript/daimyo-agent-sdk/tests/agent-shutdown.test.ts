import { expect, test } from "bun:test";
import { Agent } from "../src/agent.ts";

function request(deadline: string) {
  return new Request("http://agent/", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: 1,
      method: "message/stream",
      params: {
        message: {
          kind: "message",
          role: "user",
          parts: [{ kind: "data", data: {
            operation: "turn",
            input: {},
            task: {
              id: "task-1", org: "org", project: "project", agent: "agent",
              revision: "r-1", configVersion: 1, deadline,
              trigger: { kind: "api", by: "user" },
            },
          } }],
        },
      },
    }),
  });
}

test("shutdown rejects new turns, drains the current terminal, then cleans up once", async () => {
  const agent = new Agent("agent");
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const order: string[] = [];
  agent.operation("turn")(async () => {
    started.resolve();
    await release.promise;
    order.push("handler");
    return { answer: 42 };
  });
  const response = await agent.fetch(request(new Date(Date.now() + 5_000).toISOString()));
  const body = response.text();
  await started.promise;
  const hook = async () => {
    expect(await body).toContain('"answer":42');
    expect(await body).toContain('"final":true');
    order.push("cleanup");
  };
  expect(agent.onShutdown(hook)).toBe(hook);
  const draining = agent.shutdown();
  expect(agent.shutdown()).toBe(draining);
  const rejected = await agent.fetch(request(new Date(Date.now() + 5_000).toISOString()));
  expect(rejected.status).toBe(503);
  expect(await rejected.text()).toContain("shutting down");
  expect((await agent.fetch(new Request("http://agent/readyz"))).status).toBe(503);
  expect(order).toEqual([]);
  release.resolve();
  await draining;
  expect(order).toEqual(["handler", "cleanup"]);
});

test("shutdown uses the task deadline and cancellation grace for an uncooperative turn", async () => {
  const agent = new Agent("agent", { cancelGrace: 0.01 });
  const started = Promise.withResolvers<void>();
  let aborted = false;
  let cleaned = false;
  agent.operation("turn")(async (ctx) => {
    ctx.signal.addEventListener("abort", () => { aborted = true; }, { once: true });
    started.resolve();
    await new Promise<void>(() => {});
  });
  agent.onShutdown(() => { cleaned = true; });
  const response = await agent.fetch(request(new Date(Date.now() + 30).toISOString()));
  const body = response.text();
  await started.promise;
  const draining = agent.shutdown();
  expect(aborted).toBe(false);
  expect(cleaned).toBe(false);
  await draining;
  expect(aborted).toBe(true);
  expect(cleaned).toBe(true);
  expect(await body).toContain('"state":"canceled"');
  expect(await body).toContain('"final":true');
});

test("shutdown does not abort a live turn with a deadline a month away", async () => {
  const agent = new Agent("agent", { cancelGrace: 0.01 });
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  let aborted = false;
  let cleaned = false;
  agent.operation("turn")(async (ctx) => {
    ctx.signal.addEventListener("abort", () => { aborted = true; }, { once: true });
    started.resolve();
    await release.promise;
    return { answer: 42 };
  });
  agent.onShutdown(() => { cleaned = true; });
  const deadline = new Date();
  deadline.setMonth(deadline.getMonth() + 1);
  const response = await agent.fetch(request(deadline.toISOString()));
  const body = response.text();
  await started.promise;
  const draining = agent.shutdown();
  try {
    // Real timers are intentional: fake timers do not reproduce runtime delay overflow.
    await Bun.sleep(30);
    expect(aborted).toBe(false);
    expect(cleaned).toBe(false);
  } finally {
    release.resolve();
    await draining;
  }
  expect(cleaned).toBe(true);
  expect(await body).toContain('"answer":42');
  expect(await body).toContain('"final":true');
});

test("fetch-only agents and hook registration do not install process signal listeners", async () => {
  const terminate = process.listenerCount("SIGTERM");
  const interrupt = process.listenerCount("SIGINT");
  const agent = new Agent("agent");
  agent.onShutdown(() => {});
  await agent.fetch(new Request("http://agent/readyz"));
  expect(process.listenerCount("SIGTERM")).toBe(terminate);
  expect(process.listenerCount("SIGINT")).toBe(interrupt);
});

/** The harness runner's model proxy (spec §6.3): pass-through, upstream failures reported. */

import { afterAll, beforeAll, expect, test } from "bun:test";
import { startModelProxy, upstreamMessage, type ModelProxy, type UpstreamFailure } from "../src/harness/model-proxy.ts";

let upstream: ReturnType<typeof Bun.serve>;
let proxy: ModelProxy;
const seen: Array<{ path: string; body: string; auth: string | null }> = [];

beforeAll(() => {
  upstream = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      seen.push({ path: url.pathname + url.search, body: await req.text(), auth: req.headers.get("authorization") });
      if (url.pathname === "/v1/budget") {
        return Response.json({ error: { message: "Budget has been exceeded! Current cost: 1.2, Max budget: 1.0" } }, { status: 400 });
      }
      if (url.pathname === "/v1/busy") return new Response("upstream busy", { status: 503 });
      return new Response("data: {\"a\":1}\n\ndata: [DONE]\n\n", { headers: { "content-type": "text/event-stream" } });
    },
  });
  proxy = startModelProxy(`http://127.0.0.1:${upstream.port}/v1`);
});

afterAll(() => {
  proxy.stop();
  void upstream.stop(true);
});

test("forwards requests and streams successful responses unchanged", async () => {
  const failures: UpstreamFailure[] = [];
  const unwatch = proxy.watch((failure) => failures.push(failure));
  expect(proxy.url).toMatch(/^http:\/\/127\.0\.0\.1:\d+\/v1$/);
  const res = await fetch(`${proxy.url}/chat/completions?x=1`, {
    method: "POST",
    headers: { authorization: "Bearer daimyo-sidecar" },
    body: '{"model":"m"}',
  });
  expect(res.status).toBe(200);
  expect(res.headers.get("content-type")).toBe("text/event-stream");
  expect(await res.text()).toBe("data: {\"a\":1}\n\ndata: [DONE]\n\n");
  expect(seen.at(-1)).toEqual({ path: "/v1/chat/completions?x=1", body: '{"model":"m"}', auth: "Bearer daimyo-sidecar" });
  expect(failures).toEqual([]);
  unwatch();
});

test("reports failed calls with the upstream message and recognises LiteLLM budget refusals", async () => {
  const failures: UpstreamFailure[] = [];
  const unwatch = proxy.watch((failure) => failures.push(failure));
  const budget = await fetch(`${proxy.url}/budget`, { method: "POST", body: "{}" });
  expect(budget.status).toBe(400);
  expect(await budget.json()).toEqual({ error: { message: "Budget has been exceeded! Current cost: 1.2, Max budget: 1.0" } });
  const busy = await fetch(`${proxy.url}/busy`, { method: "POST", body: "{}" });
  expect(busy.status).toBe(503);
  unwatch();
  await fetch(`${proxy.url}/busy`, { method: "POST", body: "{}" });
  expect(failures).toEqual([
    { status: 400, message: "Budget has been exceeded! Current cost: 1.2, Max budget: 1.0", budget: true },
    { status: 503, message: "upstream busy", budget: false },
  ]);
});

test("upstream messages come from OpenAI- and Anthropic-style error bodies", () => {
  expect(upstreamMessage('{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}')).toBe("slow down");
  expect(upstreamMessage('{"message":"plain"}')).toBe("plain");
  expect(upstreamMessage('{"error":"ExceededTokenBudget: Current spend for token: 2; Max Budget for Token: 1"}')).toBe(
    "ExceededTokenBudget: Current spend for token: 2; Max Budget for Token: 1",
  );
  expect(upstreamMessage("")).toBe("no response body");
});

test("native child origin bypasses the idle parent hold even with the parent's model", async () => {
  const forwarded: Array<{ model: string; origin: string | null }> = [];
  const endpoint = Bun.serve({
    hostname: "127.0.0.1", port: 0,
    async fetch(req) {
      const body = await req.json() as { model: string };
      forwarded.push({ model: body.model, origin: req.headers.get("x-daimyo-background-job") });
      return Response.json({ accepted: true });
    },
  });
  const guarded = startModelProxy(`http://127.0.0.1:${endpoint.port}/v1`);
  const held = guarded.hold(new Promise<void>(() => {}), (_body, headers) => !headers.has("x-daimyo-background-job"));
  const post = (headers?: Record<string, string>) => fetch(`${guarded.url}/messages`, {
    method: "POST", headers, body: JSON.stringify({ model: "parent-model" }),
  });
  try {
    const parent = post();
    const child = await post({ "x-daimyo-background-job": "generation child-2" });
    expect(child.status).toBe(200);
    expect(forwarded).toEqual([{ model: "parent-model", origin: "generation child-2" }]);
    guarded.discard(held);
    expect((await parent).status).toBe(400);
    expect(forwarded).toEqual([{ model: "parent-model", origin: "generation child-2" }]);
    guarded.release(held);
    expect((await post()).status).toBe(200);
    expect(forwarded.at(-1)).toEqual({ model: "parent-model", origin: null });
  } finally {
    guarded.stop();
    void endpoint.stop(true);
  }
});


test("refused native registration never forwards the waiting child or its retries", async () => {
  const gate = Promise.withResolvers<void>();
  let calls = 0;
  const upstream = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch() { calls++; return Response.json({ ok: true }); } });
  const guarded = startModelProxy(`http://127.0.0.1:${upstream.port}`);
  guarded.hold(gate.promise);
  const post = () => fetch(guarded.url, { method: "POST", body: "{}" });
  try {
    const child = post();
    gate.reject(new Error("registration refused"));
    expect((await child).status).toBe(400);
    expect((await post()).status).toBe(400);
    expect(calls).toBe(0);
  } finally { guarded.stop(); upstream.stop(true); }
});

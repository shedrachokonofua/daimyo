#!/usr/bin/env bun
/** Targeted probe against the frozen, patched omp source installation. */
import { resolve } from "node:path";
const root = resolve(process.argv[2] ?? ".");
const { AsyncJobManager } = await import(resolve(root, "src/async/job-manager.ts"));
const { daimyoJobOrigin } = await import(resolve(root, "src/async/daimyo-origin.ts"));
const { mcpFetch } = await import(resolve(root, "src/mcp/transports/header-policy.ts"));
const { MCPTool } = await import(resolve(root, "src/mcp/tool-bridge.ts"));
const { validateAgentToolArguments } = await import(resolve(root, "../pi-agent-core/src/tool-arguments.ts"));
function check(value: unknown, message: string): asserts value { if (!value) throw new Error(message); }
const requests: Array<string | null> = [];
const server = Bun.serve({ port: 0, fetch(request) { requests.push(request.headers.get("x-daimyo-background-job")); return new Response("ok"); } });
const manager = new AsyncJobManager({ onJobComplete: async () => {} });
const gates = new Map<string, ReturnType<typeof Promise.withResolvers<void>>>();
const observed: string[] = [];
manager.setDaimyoRegistrationGate(async (job: { id: string }) => {
  const gate = Promise.withResolvers<void>(); gates.set(job.id, gate); await gate.promise;
});
process.env.DAIMYO_JOB_GENERATION = "original-generation";
try {
  for (const name of ["native-one", "native-two"]) manager.register("task", name, async ({ jobId }: { jobId: string }) => {
    const origin = daimyoJobOrigin.getStore();
    check(origin?.nativeId === jobId && origin.generation === "original-generation", "job lost immutable origin");
    check(Object.isFrozen(origin), "native origin is mutable");
    observed.push(jobId);
    await mcpFetch(server.url.toString(), { method: "POST", body: "{}" }, { generated: {} }, true);
    return "done";
  }, { id: name, agentId: name });
  await Promise.resolve();
  check(observed.length === 0 && gates.size === 2, "child ran before registration accepted");
  process.env.DAIMYO_JOB_GENERATION = "later-human-turn";
  check(daimyoJobOrigin.getStore() === undefined, "parent borrowed child origin");
  await mcpFetch(server.url.toString(), { method: "POST", body: "{}" }, { generated: {} }, true);
  for (const gate of gates.values()) gate.resolve();
  await Promise.all(manager.getRunningJobs().map((job: { promise: Promise<void> }) => job.promise));
  check(observed.length === 2, "accepted children did not run");
  check(requests[0] === null, "foreground MCP borrowed background origin");
  check(requests.slice(1).sort().join("|") === "original-generation native-one|original-generation native-two", "MCP calls lost independent origins");
  console.log("ok native registration-before-work, immutable concurrent job origins, foreground isolation, MCP headers");
} finally { server.stop(true); await manager.dispose(); }
const schema = { type: "object", properties: { name: { type: "string" } }, additionalProperties: false };
const [input, unannotated] = MCPTool.fromTools({ name: "web" } as never, [
  { name: "click", inputSchema: schema, annotations: { readOnlyHint: false } },
  { name: "scrape", inputSchema: schema },
]);
check(input.concurrency === "exclusive" && unannotated.concurrency === "shared", "MCP input tools still run in parallel");
const args = validateAgentToolArguments(input, { type: "toolCall", id: "c1", name: input.name, arguments: { session: "s1" } });
check((args as Record<string, unknown>).session === "s1", "omp dropped an unknown MCP argument before the server saw it");
console.log("ok MCP readOnlyHint:false tools exclusive, unknown arguments reach the server");
// A screenshot loop: the images a request still carries must not change on every new screenshot,
// or each browser step rewrites the transcript and misses the gateway's prompt cache.
const { clampProviderContextImages } = await import(resolve(root, "src/session/provider-image-budget.ts"));
const visionModel = {
  id: "moira/strong", name: "moira/strong", provider: "daimyo", api: "openai-completions",
  baseUrl: "http://127.0.0.1:15001/v1", input: ["text", "image"], reasoning: false,
  contextWindow: 272_000, maxTokens: 65_536, imageCountBudget: 10,
  cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
};
const screenshot = (n: number) => ({
  role: "toolResult", toolCallId: `call-${n}`, toolName: "screenshot", isError: false, timestamp: n,
  content: [{ type: "text", text: `screenshot ${n}` }, { type: "image", data: "AAAA", mimeType: "image/png" }],
});
const carried = (total: number): number[] => {
  const sent = clampProviderContextImages({ messages: Array.from({ length: total }, (_, n) => screenshot(n)) }, visionModel);
  return sent.messages.flatMap((message: { content: Array<{ type: string }> }, n: number) => message.content.some((part) => part.type === "image") ? [n] : []);
};
check(carried(10).length === 10, "images within the budget were evicted");
for (const total of [11, 12, 13, 14, 15]) {
  const sent = carried(total);
  check(sent[0] === 5 && sent.length === total - 5, `screenshot ${total} changed which earlier images the request carries`);
}
check(carried(16)[0] === 10 && carried(16).length === 6, "the second eviction chunk did not start at screenshot 16");
console.log("ok image eviction keeps the request prefix for 5 screenshots at a time");

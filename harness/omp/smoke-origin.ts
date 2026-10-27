#!/usr/bin/env bun
/** Targeted probe against the frozen, patched omp source installation. */
import { resolve } from "node:path";
const root = resolve(process.argv[2] ?? ".");
const { AsyncJobManager } = await import(resolve(root, "src/async/job-manager.ts"));
const { daimyoJobOrigin } = await import(resolve(root, "src/async/daimyo-origin.ts"));
const { mcpFetch } = await import(resolve(root, "src/mcp/transports/header-policy.ts"));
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

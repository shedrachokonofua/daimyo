import { afterEach, describe, expect, test } from "bun:test";
import permissionExtension from "../src/harness/permission-extension.ts";

const originalPolicy = process.env["DAIMYO_TOOL_POLICY"];
const originalUrl = process.env["DAIMYO_PERMISSION_URL"];
const originalGeneration = process.env["DAIMYO_JOB_GENERATION"];
const servers: Array<{ stop(force?: boolean): void }> = [];
afterEach(() => {
  if (originalGeneration === undefined) delete process.env["DAIMYO_JOB_GENERATION"]; else process.env["DAIMYO_JOB_GENERATION"] = originalGeneration;
  for (const server of servers.splice(0)) server.stop(true);
  if (originalPolicy === undefined) delete process.env["DAIMYO_TOOL_POLICY"]; else process.env["DAIMYO_TOOL_POLICY"] = originalPolicy;
  if (originalUrl === undefined) delete process.env["DAIMYO_PERMISSION_URL"]; else process.env["DAIMYO_PERMISSION_URL"] = originalUrl;
});
function childGuard(files: boolean, endpoint?: string, policy = "allow") {
  process.env["DAIMYO_TOOL_POLICY"] = JSON.stringify({ files: { enabled: files, policy }, bash: { enabled: false, policy: "allow" }, web: { enabled: false, policy: "deny" } });
  if (endpoint === undefined) delete process.env["DAIMYO_PERMISSION_URL"]; else process.env["DAIMYO_PERMISSION_URL"] = endpoint;
  let handler!: (call: { toolName: string; input: unknown; nativeJobId?: string }) => Promise<{ block: boolean; reason: string } | undefined>;
  permissionExtension({
    on(_event, callback) { handler = callback; },
    getAllTools: () => [{ name: "mcp_granted_search", sourceInfo: { source: "mcp" } }, { name: "eval", sourceInfo: { source: "builtin" } }],
  });
  return (toolName: string, nativeJobId?: string) => handler({ toolName, nativeJobId, input: { path: "forbidden.txt", content: "must not write" } });
}
describe("inherited omp child tool guard", () => {
  test("child-defined write and undeclared builtins cannot bypass parent deny without a sidecar endpoint", async () => {
    const call = childGuard(false);
    for (const tool of ["write", "bash", "web_search", "eval", "exec"]) expect((await call(tool))?.block).toBe(true);
    for (const tool of ["task", "wait", "yield", "mcp_granted_search"]) expect(await call(tool)).toBeUndefined();
  });
  test("local disabled group is denied before consulting even an allowing endpoint", async () => {
    let requests = 0;
    const server = Bun.serve({ port: 0, fetch() { requests++; return Response.json({ decision: "allow" }); } });
    servers.push(server);
    expect((await childGuard(false, server.url.toString())("write"))?.block).toBe(true);
    expect(requests).toBe(0);
  });
  test("allowed child tool retains the sidecar's blocking ask and denial", async () => {
    const entered = Promise.withResolvers<void>();
    const decision = Promise.withResolvers<Response>();
    const server = Bun.serve({ port: 0, async fetch(request) {
      expect(await request.json()).toEqual({ tool: "files", args: { path: "forbidden.txt", content: "must not write" } });
      entered.resolve();
      return decision.promise;
    } });
    servers.push(server);
    let settled = false;
    const result = childGuard(true, server.url.toString(), "ask")("write").then((value) => { settled = true; return value; });
    await entered.promise;
    expect(settled).toBe(false);
    decision.resolve(Response.json({ decision: "deny", reason: "human refused" }));
    expect(await result).toEqual({ block: true, reason: "human refused" });
  });
  test("allow-only children run locally; ask without an endpoint fails closed", async () => {
    expect(await childGuard(true)("write")).toBeUndefined();
    expect((await childGuard(true, undefined, "ask")("write"))?.block).toBe(true);
  });
  test("malformed inherited policy never authorizes a child builtin", async () => {
    delete process.env["DAIMYO_PERMISSION_URL"];
    for (const policy of ["null", "[]", "invalid-json", '{"files":{"enabled":true,"policy":"allow"}}', '{"files":null}']) {
      process.env["DAIMYO_TOOL_POLICY"] = policy;
      let call!: (event: { toolName: string; input: unknown }) => Promise<{ block: boolean; reason: string } | undefined>;
      permissionExtension({ on(_event, callback) { call = callback; }, getAllTools: () => [] });
      expect((await call({ toolName: "write", input: {} }))?.block).toBe(true);
    }
  });
  test("native child policy retains its own job origin after parent context changes", async () => {
    const bodies: unknown[] = [];
    const server = Bun.serve({ port: 0, async fetch(request) {
      bodies.push(await request.json());
      return Response.json({ decision: "allow" });
    } });
    servers.push(server);
    process.env["DAIMYO_JOB_GENERATION"] = "origin-generation";
    const call = childGuard(true, server.url.toString());
    process.env["DAIMYO_JOB_GENERATION"] = "later-parent-generation";
    await call("write", "native-child-one");
    await call("write", "native-child-two");
    expect(bodies).toEqual(["native-child-one", "native-child-two"].map((id) => ({
      tool: "files", args: { path: "forbidden.txt", content: "must not write" },
      backgroundJob: { id, generation: "origin-generation" },
    })));
  });

});

function bashGuard(bash: { enabled: boolean; policy: string }, endpoint?: string) {
  process.env["DAIMYO_TOOL_POLICY"] = JSON.stringify({ files: { enabled: false, policy: "allow" }, bash, web: { enabled: false, policy: "deny" } });
  if (endpoint === undefined) delete process.env["DAIMYO_PERMISSION_URL"]; else process.env["DAIMYO_PERMISSION_URL"] = endpoint;
  let handler!: (call: { toolName: string; input: unknown }) => Promise<{ block: boolean; reason: string } | undefined>;
  permissionExtension({ on(_event, callback) { handler = callback; }, getAllTools: () => [{ name: "eval", sourceInfo: { source: "builtin" } }] });
  return handler;
}
const evalCall = { toolName: "eval", input: { language: "js", code: "await tool.bash({ command: 'ls' })" } };
describe("eval follows the bash group's policy", () => {
  test("allow: runs locally without an endpoint; the sidecar is consulted as bash when there is one", async () => {
    expect(await bashGuard({ enabled: true, policy: "allow" })(evalCall)).toBeUndefined();
    const bodies: unknown[] = [];
    const server = Bun.serve({ port: 0, async fetch(request) { bodies.push(await request.json()); return Response.json({ decision: "allow" }); } });
    servers.push(server);
    expect(await bashGuard({ enabled: true, policy: "allow" }, server.url.toString())(evalCall)).toBeUndefined();
    expect(bodies).toEqual([{ tool: "bash", args: evalCall.input }]);
  });
  test("ask: fails closed without an endpoint and parks on the sidecar's human decision with one", async () => {
    expect((await bashGuard({ enabled: true, policy: "ask" })(evalCall))?.block).toBe(true);
    const entered = Promise.withResolvers<void>();
    const decision = Promise.withResolvers<Response>();
    const server = Bun.serve({ port: 0, async fetch(request) {
      expect(await request.json()).toEqual({ tool: "bash", args: evalCall.input });
      entered.resolve();
      return decision.promise;
    } });
    servers.push(server);
    let settled = false;
    const result = bashGuard({ enabled: true, policy: "ask" }, server.url.toString())(evalCall).then((value) => { settled = true; return value; });
    await entered.promise;
    expect(settled).toBe(false);
    decision.resolve(Response.json({ decision: "deny", reason: "human refused" }));
    expect(await result).toEqual({ block: true, reason: "human refused" });
  });
  test("deny and a disabled bash group block eval locally, even before an allowing endpoint", async () => {
    let requests = 0;
    const server = Bun.serve({ port: 0, fetch() { requests++; return Response.json({ decision: "allow" }); } });
    servers.push(server);
    for (const bash of [{ enabled: true, policy: "deny" }, { enabled: false, policy: "allow" }]) {
      expect((await bashGuard(bash, server.url.toString())(evalCall))?.block).toBe(true);
    }
    expect(requests).toBe(0);
  });
});

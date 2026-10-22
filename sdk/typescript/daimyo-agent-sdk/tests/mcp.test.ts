/** Harness MCP config writers (§13.7): Claude Code, pi/omp. */

import { describe, expect, test } from "bun:test";
import { TaskContext, parseTaskScope } from "../src/context.ts";
import { taskId } from "../src/env.ts";
import { claudeMcpConfig, mcpServersFromEnv, piOmpMcpJson } from "../src/mcp.ts";

const SERVERS = [
  { name: "web", url: "http://127.0.0.1:15006/web/mcp" },
  { name: "second-one", url: "http://127.0.0.1:15006/second-one/mcp" },
];

describe("mcpServersFromEnv", () => {
  test("parses the granted servers, empty when absent", () => {
    const raw = JSON.stringify(SERVERS);
    expect(mcpServersFromEnv(raw)).toEqual(SERVERS);
    expect(mcpServersFromEnv(undefined)).toEqual([]);
  });

  test("rejects malformed values", () => {
    expect(() => mcpServersFromEnv("not json")).toThrow();
    expect(() => mcpServersFromEnv('[{"name": "x"}]')).toThrow();
  });
});

describe("claudeMcpConfig", () => {
  test("writes --mcp-config JSON with type http", () => {
    const config = JSON.parse(claudeMcpConfig(SERVERS));
    expect(config).toEqual({
      mcpServers: {
        web: { type: "http", url: "http://127.0.0.1:15006/web/mcp" },
        "second-one": { type: "http", url: "http://127.0.0.1:15006/second-one/mcp" },
      },
    });
  });
});


describe("piOmpMcpJson", () => {
  test("writes the standard mcpServers shape with no client-side timeout", () => {
    const config = JSON.parse(piOmpMcpJson(SERVERS.slice(0, 1)));
    expect(config).toEqual({
      mcpServers: {
        web: { type: "http", url: "http://127.0.0.1:15006/web/mcp", timeout: 0 },
      },
    });
  });
});

describe("mcpServers context", () => {
  test("ctx.mcpServers reads the env", () => {
    process.env["DAIMYO_MCP_SERVERS"] = JSON.stringify(SERVERS);
    const task = parseTaskScope({
      id: "01J",
      org: "seven30",
      project: "marrow",
      agent: "marrow",
      revision: "r-1",
      configVersion: 7,
      deadline: "2026-10-06T21:15:00Z",
      trigger: { kind: "api", by: "user:shdrch" },
    });
    const ctx = new TaskContext({
      task,
      config: {},
      job: false,
      taskId: "t",
      emit: () => {},
      signal: new AbortController().signal,
    });
    expect(ctx.mcpServers).toEqual(SERVERS);
    delete process.env["DAIMYO_MCP_SERVERS"];
    expect(ctx.mcpServers).toBeUndefined();
    expect(taskId()).toBeUndefined();
  });
});

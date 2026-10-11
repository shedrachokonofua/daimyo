/** Mounted memory stores (§11c.3): the `DAIMYO_MEMORY` reader and `ctx.memory`. */

import { describe, expect, test } from "bun:test";
import { TaskContext, parseTaskScope } from "../src/context.ts";
import { memory } from "../src/env.ts";
import type { MemoryMount } from "../src/env.ts";

const SHARED: MemoryMount = {
  store: "notes",
  path: "/memory/notes",
  access: "write",
  scope: "shared",
  description: "What the agent has learned about marrow.",
};
const PER_USER: MemoryMount = {
  store: "policy",
  path: "/memory/policy",
  access: "read",
  scope: "perUser",
};
const MOUNTS = [SHARED, PER_USER];

describe("memory", () => {
  test("parses the mounted stores, empty when the list is empty", () => {
    process.env["DAIMYO_MEMORY"] = JSON.stringify(MOUNTS);
    expect(memory()).toEqual(MOUNTS);
    process.env["DAIMYO_MEMORY"] = "[]";
    expect(memory()).toEqual([]);
    delete process.env["DAIMYO_MEMORY"];
  });

  test("a read-only per-user mount keeps its fields", () => {
    process.env["DAIMYO_MEMORY"] = JSON.stringify([PER_USER]);
    expect(memory()).toEqual([PER_USER]);
    const [mount] = memory() ?? [];
    expect(mount?.store).toBe("policy");
    expect(mount?.path).toBe("/memory/policy");
    expect(mount?.access).toBe("read");
    expect(mount?.scope).toBe("perUser");
    expect(mount?.description).toBeUndefined();
    delete process.env["DAIMYO_MEMORY"];
  });

  test("is undefined when the variable is absent", () => {
    delete process.env["DAIMYO_MEMORY"];
    expect(memory()).toBeUndefined();
  });

  test("is undefined rather than an error when the value is malformed", () => {
    for (const raw of [
      "not json",
      '{"store": "notes"}',
      '[{"store": "notes"}]',
      '[{"store": "notes", "path": "/memory/notes", "access": "append", "scope": "shared"}]',
      '[{"store": "notes", "path": "/memory/notes", "access": "write", "scope": "everyone"}]',
      '[{"store": "notes", "path": "/memory/notes", "access": "write", "scope": "shared", "description": 7}]',
    ]) {
      process.env["DAIMYO_MEMORY"] = raw;
      expect(memory()).toBeUndefined();
    }
    delete process.env["DAIMYO_MEMORY"];
  });
});

describe("memory context", () => {
  test("ctx.memory reads the env", () => {
    process.env["DAIMYO_MEMORY"] = JSON.stringify(MOUNTS);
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
    expect(ctx.memory).toEqual(MOUNTS);
    delete process.env["DAIMYO_MEMORY"];
    expect(ctx.memory).toBeUndefined();
  });
});

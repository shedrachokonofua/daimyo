/** Mounted memory stores (§11c.3): the `DAIMYO_MEMORY` reader and `ctx.memory`. */

import { describe, expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, utimesSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { TaskContext, parseTaskScope } from "../src/context.ts";
import { memory } from "../src/env.ts";
import type { MemoryMount } from "../src/env.ts";
import { memoryBrief } from "../src/harness/memory-brief.ts";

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

describe("memory brief", () => {
  test("lists each store's files newest first with their write times, folders as one line", () => {
    const root = mkdtempSync(join(tmpdir(), "memory-brief-"));
    try {
      const notes = join(root, "notes");
      mkdirSync(join(notes, "health"), { recursive: true });
      const written = (path: string, iso: string) => {
        writeFileSync(join(notes, path), "x");
        const at = new Date(iso);
        utimesSync(join(notes, path), at, at);
      };
      written("profile.md", "2026-11-02T09:15:00Z");
      written("plans.md", "2026-11-20T18:40:00Z");
      written("health/labs.md", "2026-10-01T00:00:00Z");
      written("health/meds.md", "2026-11-19T07:05:00Z");
      writeFileSync(join(notes, ".hidden"), "x");
      const empty = join(root, "policy");
      mkdirSync(empty);
      const brief = memoryBrief([
        { ...SHARED, path: notes },
        { ...PER_USER, path: empty },
      ]);
      expect(brief?.split("\n").slice(1)).toEqual([
        `${notes}/ (you can write it):`,
        "- plans.md, written 2026-11-20 18:40 UTC",
        "- profile.md, written 2026-11-02 09:15 UTC",
        "- health/: 2 files, last written 2026-11-19 07:05 UTC",
        `${empty}/ (read-only): empty`,
      ]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test("is absent without mounts", () => {
    expect(memoryBrief(undefined)).toBeUndefined();
    expect(memoryBrief([])).toBeUndefined();
  });
});

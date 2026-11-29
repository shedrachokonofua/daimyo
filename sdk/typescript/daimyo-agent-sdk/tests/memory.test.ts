/** Mounted memory stores (§11c.3): the `DAIMYO_MEMORY` reader and `ctx.memory`. */

import { describe, expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, utimesSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { TaskContext, parseTaskScope } from "../src/context.ts";
import { memory } from "../src/env.ts";
import type { MemoryMount } from "../src/env.ts";
import { memoryBrief, type IndexShown } from "../src/harness/memory-brief.ts";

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
  instructions: "House rules. Read them before you draft.",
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
        // What the store holds and how to use it here stand under its heading:
        // a store attached to the session is named in no system prompt.
        "  What it holds: What the agent has learned about marrow.",
        "- plans.md, written 2026-11-20 18:40 UTC",
        "- profile.md, written 2026-11-02 09:15 UTC",
        "- health/: 2 files, last written 2026-11-19 07:05 UTC",
        `${empty}/ (read-only): empty`,
        "  How to use it: House rules. Read them before you draft.",
      ]);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test("gives a store's index in full when it is new to the conversation, and again when it changes", () => {
    const root = mkdtempSync(join(tmpdir(), "memory-brief-"));
    try {
      const notes = join(root, "notes");
      mkdirSync(notes);
      const written = (path: string, text: string, iso: string) => {
        writeFileSync(join(notes, path), text);
        const at = new Date(iso);
        utimesSync(join(notes, path), at, at);
      };
      written("MEMORY.md", "# Ada\n- Answers first, no preamble.\n- health.md: labs and medication.\n", "2026-11-22T09:00:00Z");
      written("health.md", "x", "2026-11-20T09:00:00Z");
      const mounts = [{ ...SHARED, path: notes }];
      const shown: IndexShown = new Map();
      const index = [
        `--- ${notes}/MEMORY.md, written 2026-11-22 09:00 UTC ---`,
        "# Ada",
        "- Answers first, no preamble.",
        "- health.md: labs and medication.",
        `--- end of ${notes}/MEMORY.md ---`,
      ];
      const files = [
        `${notes}/ (you can write it):`,
        "  What it holds: What the agent has learned about marrow.",
        "- MEMORY.md, written 2026-11-22 09:00 UTC",
        "- health.md, written 2026-11-20 09:00 UTC",
      ];
      expect(memoryBrief(mounts, shown)?.split("\n").slice(1)).toEqual([...files, ...index]);
      // The same version is not repeated on the turns that follow.
      expect(memoryBrief(mounts, shown)?.split("\n").slice(1)).toEqual(files);
      expect(memoryBrief(mounts, shown)?.split("\n").slice(1)).toEqual(files);
      // A dream rewrote it between turns.
      written("MEMORY.md", "# Ada\n- Moved to Lisbon.\n", "2026-11-23T09:00:00Z");
      expect(memoryBrief(mounts, shown)?.split("\n").slice(3)).toEqual([
        "- MEMORY.md, written 2026-11-23 09:00 UTC",
        "- health.md, written 2026-11-20 09:00 UTC",
        `--- ${notes}/MEMORY.md, written 2026-11-23 09:00 UTC ---`,
        "# Ada",
        "- Moved to Lisbon.",
        `--- end of ${notes}/MEMORY.md ---`,
      ]);
      // Unchanged, it comes back after enough turns for a summarized context to have lost it.
      const later = Array.from({ length: 30 }, () => memoryBrief(mounts, shown) ?? "");
      expect(later.slice(0, 29).every((brief) => !brief.includes("Moved to Lisbon"))).toBe(true);
      expect(later[29]).toContain("Moved to Lisbon");
      // Another conversation has seen nothing yet.
      expect(memoryBrief(mounts, new Map())).toContain("Moved to Lisbon");
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test("cuts an index that is over its size and says how much is left", () => {
    const root = mkdtempSync(join(tmpdir(), "memory-brief-"));
    try {
      writeFileSync(join(root, "MEMORY.md"), Array.from({ length: 260 }, (_, n) => `- line ${n + 1}`).join("\n"));
      const lines = (memoryBrief([{ ...SHARED, path: root }]) ?? "").split("\n");
      expect(lines).toContain("- line 200");
      expect(lines).not.toContain("- line 201");
      expect(lines).toContain("[60 more lines are not shown; open the file for them]");
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test("gives the newest journal files after the index, each once per version", () => {
    const root = mkdtempSync(join(tmpdir(), "memory-brief-"));
    try {
      mkdirSync(join(root, "journal"));
      const written = (path: string, text: string, iso: string) => {
        writeFileSync(join(root, path), text);
        const at = new Date(iso);
        utimesSync(join(root, path), at, at);
      };
      written("MEMORY.md", "# Ada\n", "2026-11-22T09:00:00Z");
      for (const day of ["19", "20", "21", "22"]) {
        written(`journal/2026-11-${day}.md`, `- 2026-11-${day} [fact] Noted on the ${day}th.\n`, `2026-11-${day}T20:00:00Z`);
      }
      const mounts = [{ ...PER_USER, path: root }];
      const shown: IndexShown = new Map();
      const first = memoryBrief(mounts, shown) ?? "";
      // The index comes first, then the three newest journal files in order.
      const headings = first.split("\n").filter((line) => line.startsWith("--- /") || line.startsWith(`--- ${root}`));
      expect(headings.filter((line) => !line.startsWith("--- end"))).toEqual([
        `--- ${root}/MEMORY.md, written 2026-11-22 09:00 UTC ---`,
        `--- ${root}/journal/2026-11-20.md, written 2026-11-20 20:00 UTC ---`,
        `--- ${root}/journal/2026-11-21.md, written 2026-11-21 20:00 UTC ---`,
        `--- ${root}/journal/2026-11-22.md, written 2026-11-22 20:00 UTC ---`,
      ]);
      expect(first).not.toContain("Noted on the 19th");
      expect(first).toContain("- journal/: 4 files, last written 2026-11-22 20:00 UTC");
      // Nothing changed: nothing is given again.
      expect(memoryBrief(mounts, shown)).not.toContain("Noted on the");
      // Another conversation ended and was noted: only that journal comes again.
      written("journal/2026-11-22.md", "- 2026-11-22 [fact] Noted on the 22th.\n- 2026-11-22 [plan] Lisbon in March.\n", "2026-11-22T21:00:00Z");
      const next = memoryBrief(mounts, shown) ?? "";
      expect(next).toContain("Lisbon in March");
      expect(next).not.toContain("Noted on the 21th");
      expect(next).not.toContain("# Ada");
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });

  test("is absent without mounts", () => {
    expect(memoryBrief(undefined)).toBeUndefined();
    expect(memoryBrief([])).toBeUndefined();
  });
});

/**
 * File values of a structured answer (spec §6.3): `{"$file": path}` is
 * replaced by the file's text, and only a file inside the workspace is read.
 */

import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileValues } from "../src/harness/prompt.ts";

let root: string;
let workspace: string;

beforeEach(() => {
  root = mkdtempSync(join(tmpdir(), "daimyo-file-values-"));
  workspace = join(root, "workspace");
  mkdirSync(join(workspace, "work", "out"), { recursive: true });
});

afterEach(() => rmSync(root, { recursive: true, force: true }));

describe("file values of a structured answer", () => {
  test("a named file becomes its text, wherever it stands in the answer", () => {
    writeFileSync(join(workspace, "work", "out", "health.md"), "# Health\n\n- Owns an Oura ring.\n");
    writeFileSync(join(workspace, "note.txt"), "why it changed");
    const answer = {
      candidates: [
        { path: "health.md", action: "write", content: { $file: "work/out/health.md" }, note: { $file: join(workspace, "note.txt") } },
        { path: "old.md", action: "delete" },
      ],
      count: 2,
    };
    expect(fileValues(answer, workspace)).toEqual({
      candidates: [
        { path: "health.md", action: "write", content: "# Health\n\n- Owns an Oura ring.\n", note: "why it changed" },
        { path: "old.md", action: "delete" },
      ],
      count: 2,
    });
  });

  test("only an object that is exactly a file value is replaced", () => {
    const answer = { a: { $file: "x", other: 1 }, b: { $file: 3 }, c: "text", d: null, e: [1, "two"] };
    expect(fileValues(answer, workspace)).toEqual(answer);
    expect(fileValues("plain text", workspace)).toBe("plain text");
  });

  test("a file outside the workspace is refused, by path or through a link", () => {
    writeFileSync(join(root, "secret.txt"), "not the agent's");
    symlinkSync(join(root, "secret.txt"), join(workspace, "link.txt"));
    for (const path of ["../secret.txt", join(root, "secret.txt"), "link.txt"]) {
      expect(() => fileValues({ content: { $file: path } }, workspace)).toThrow("outside the workspace");
    }
  });

  test("a file that is missing, not text, a directory or too large names its path", () => {
    expect(() => fileValues({ $file: "work/out/absent.md" }, workspace)).toThrow("work/out/absent.md, which does not exist");
    writeFileSync(join(workspace, "binary.bin"), Buffer.from([0xff, 0xfe, 0x00]));
    expect(() => fileValues({ $file: "binary.bin" }, workspace)).toThrow("is not UTF-8 text");
    expect(() => fileValues({ $file: "work" }, workspace)).toThrow("is not a file");
    writeFileSync(join(workspace, "big.md"), "x".repeat(512 * 1024 + 1));
    expect(() => fileValues({ $file: "big.md" }, workspace)).toThrow("over the limit");
  });
});

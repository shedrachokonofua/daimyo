/**
 * Image-skill tests (spec §6.3): a custom harness image ships skills under
 * `/opt/daimyo/skills/<name>/SKILL.md`; the runner installs each like a
 * bundle skill, and a bundle skill of the same name replaces the image's.
 */
import { afterEach, describe, expect, test } from "bun:test";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { parseHarnessConfig } from "../src/harness/config.ts";
import { installSkills } from "../src/harness/drivers.ts";

let dir: string;

afterEach(() => {
  if (dir !== undefined) rmSync(dir, { recursive: true, force: true });
});

/** A skill's files on disk, as `path -> text`. */
function skill(imageDir: string, name: string, files: Record<string, string>): void {
  for (const [path, text] of Object.entries(files)) {
    const target = join(imageDir, name, path);
    mkdirSync(join(target, ".."), { recursive: true });
    writeFileSync(target, text);
  }
}

describe("image skills", () => {
  test("installs image skills and lets a bundle skill of the same name replace one", () => {
    dir = mkdtempSync(join(tmpdir(), "daimyo-image-skills-"));
    const imageDir = join(dir, "image");
    const root = join(dir, "skills");
    skill(imageDir, "product-design", {
      "SKILL.md": "image skill",
      "refs/guide.md": "image guide",
    });
    skill(imageDir, "image-only", { "SKILL.md": "only in the image" });
    // A directory without SKILL.md is not a skill.
    skill(imageDir, "not-a-skill", { "README.md": "no entry point" });

    const config = parseHarnessConfig({
      harness: {
        kind: "claude-code",
        model: "moira/strong",
        skills: {
          "product-design": { "SKILL.md": "bundle skill" },
          "bundle-only": { "SKILL.md": "only in the bundle" },
        },
        operations: [{ name: "ask", inputSchema: {}, outputSchema: {} }],
      },
    });
    expect(installSkills(root, config, imageDir)).toBe(true);

    expect(readFileSync(join(root, "image-only", "SKILL.md"), "utf8")).toBe("only in the image");
    expect(readFileSync(join(root, "product-design", "SKILL.md"), "utf8")).toBe("bundle skill");
    expect(existsSync(join(root, "product-design", "refs", "guide.md"))).toBe(false);
    expect(readFileSync(join(root, "bundle-only", "SKILL.md"), "utf8")).toBe("only in the bundle");
    expect(existsSync(join(root, "not-a-skill"))).toBe(false);

    // A second prepare rewrites the same tree.
    expect(installSkills(root, config, imageDir)).toBe(true);
    expect(readFileSync(join(root, "product-design", "SKILL.md"), "utf8")).toBe("bundle skill");
    expect(readFileSync(join(root, "image-only", "SKILL.md"), "utf8")).toBe("only in the image");
  });

  test("an image without a skills directory installs only the bundle's", () => {
    dir = mkdtempSync(join(tmpdir(), "daimyo-image-skills-"));
    const root = join(dir, "skills");
    const config = parseHarnessConfig({
      harness: {
        kind: "omp",
        model: "moira/strong",
        skills: { bundled: { "SKILL.md": "bundle" } },
        operations: [{ name: "ask", inputSchema: {}, outputSchema: {} }],
      },
    });
    expect(installSkills(root, config, join(dir, "absent"))).toBe(true);
    expect(readFileSync(join(root, "bundled", "SKILL.md"), "utf8")).toBe("bundle");
  });

  test("reports no skills when neither the image nor the bundle has one", () => {
    dir = mkdtempSync(join(tmpdir(), "daimyo-image-skills-"));
    const config = parseHarnessConfig({
      harness: {
        kind: "claude-code",
        model: "moira/strong",
        operations: [{ name: "ask", inputSchema: {}, outputSchema: {} }],
      },
    });
    expect(installSkills(join(dir, "skills"), config, join(dir, "absent"))).toBe(false);
  });
});

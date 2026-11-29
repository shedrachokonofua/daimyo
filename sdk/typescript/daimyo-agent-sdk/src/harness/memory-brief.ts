/**
 * The memory block at the head of every turn (spec §11c.3): each mounted
 * store's files with when each was last written, and in full, when they are
 * new to the conversation, the store's index (`MEMORY.md`) and the newest
 * files of its journal (`journal/<date>.md`).
 *
 * A harness agent's memory is a directory; without a listing it has to guess
 * a word to search for, and a miss reads as "nothing is known". The dates let
 * it weigh a remembered line against a newer conversation. The sidecar keeps
 * each file's modification time at the time its version was written, both
 * when the mount is fetched and when it brings in another writer's version.
 *
 * The index is what the dreamer keeps for exactly this place: what is worth
 * knowing before any file is opened, and what each other file holds. The
 * journal is what the observer noted from conversations since: the newest
 * things known, which no document holds yet. Both are given once per
 * version, not every turn: a block repeated on every turn of a long
 * conversation would fill the context with copies of itself.
 */
import { lstatSync, readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";

import type { MemoryMount } from "../env.ts";

/** Top-level files named one by one; a larger store names the newest and counts the rest. */
const MAX_LISTED = 40;
/** Files a walk reads at most, so a store of thousands of files is not walked whole. */
const MAX_WALKED = 5000;
/** A store's index: the document the dreamer keeps to be read first (§11c.3). */
export const INDEX_FILE = "MEMORY.md";
/** How much of an index is given; a longer one is cut and said to be. */
const INDEX_MAX_LINES = 200;
const INDEX_MAX_BYTES = 25 * 1024;
/** A store's journal: one file a day of what conversations added, not yet filed (§11c.3). */
export const JOURNAL_DIR = "journal";
/** How many of the newest journal files are given, and how much of each. */
const JOURNALS_GIVEN = 3;
const JOURNAL_MAX_LINES = 150;
const JOURNAL_MAX_BYTES = 12 * 1024;
/**
 * Turns after which an unchanged file is given again: a CLI that summarizes
 * its context when it fills may have dropped the earlier copy.
 */
const GIVEN_AGAIN_AFTER_TURNS = 30;

/** One file of a mounted store, by its path inside the store. */
export type MemoryFile = { path: string; modified: Date };

/**
 * Which version of each file one conversation was last given in full, by
 * the file's path in the pod, and how many turns ago.
 */
export type IndexShown = Map<string, { modified: number; turnsAgo: number }>;

/**
 * The regular files under `dir`, by path relative to it. Dot-files, symlinks
 * and anything unreadable are skipped: the block is a guide, never a reason
 * for a turn to fail.
 */
export function memoryFiles(dir: string): MemoryFile[] {
  const files: MemoryFile[] = [];
  const pending = [""];
  while (pending.length > 0 && files.length < MAX_WALKED) {
    const relative = pending.pop() as string;
    let names: string[];
    try {
      names = readdirSync(join(dir, relative));
    } catch {
      continue;
    }
    for (const name of names) {
      if (name.startsWith(".")) continue;
      const path = relative === "" ? name : `${relative}/${name}`;
      let stat;
      try {
        stat = lstatSync(join(dir, path));
      } catch {
        continue;
      }
      if (stat.isDirectory()) pending.push(path);
      else if (stat.isFile()) files.push({ path, modified: stat.mtime });
      if (files.length >= MAX_WALKED) break;
    }
  }
  return files;
}

/** `at` as `YYYY-MM-DD HH:MM UTC`. */
function stamp(at: Date): string {
  return `${at.toISOString().slice(0, 16).replace("T", " ")} UTC`;
}

/** The lines of one store: top-level files newest first, then one line per folder. */
function storeLines(files: readonly MemoryFile[]): string[] {
  const newest = (a: MemoryFile, b: MemoryFile) => b.modified.getTime() - a.modified.getTime() || a.path.localeCompare(b.path);
  const top = files.filter((file) => !file.path.includes("/")).sort(newest);
  const folders = new Map<string, MemoryFile[]>();
  for (const file of files) {
    const slash = file.path.indexOf("/");
    if (slash < 0) continue;
    const name = file.path.slice(0, slash + 1);
    folders.set(name, [...(folders.get(name) ?? []), file]);
  }
  const lines = top.slice(0, MAX_LISTED).map((file) => `- ${file.path}, written ${stamp(file.modified)}`);
  if (top.length > MAX_LISTED) lines.push(`- ${top.length - MAX_LISTED} older files not listed`);
  for (const [name, inside] of [...folders].sort(([a], [b]) => a.localeCompare(b))) {
    const latest = [...inside].sort(newest)[0] as MemoryFile;
    lines.push(`- ${name}: ${inside.length} ${inside.length === 1 ? "file" : "files"}, last written ${stamp(latest.modified)}`);
  }
  return lines;
}

/**
 * The text of `file` cut to `maxLines` and `maxBytes`, saying how many lines
 * were left out, or `undefined` when it cannot be read.
 */
export function fileText(file: string, maxLines: number, maxBytes: number): string | undefined {
  let text: string;
  try {
    text = readFileSync(file, "utf8");
  } catch {
    return undefined;
  }
  const lines = text.replace(/\n+$/, "").split("\n");
  const kept: string[] = [];
  let bytes = 0;
  for (const line of lines) {
    bytes += Buffer.byteLength(line, "utf8") + 1;
    if (kept.length === maxLines || bytes > maxBytes) break;
    kept.push(line);
  }
  if (kept.length < lines.length) {
    kept.push(`[${lines.length - kept.length} more lines are not shown; open the file for them]`);
  }
  return kept.join("\n");
}

/**
 * The files of one mount that are given in full: its index, then the newest
 * files of its journal, oldest of them first so they read in order.
 */
function givenFiles(files: readonly MemoryFile[]): { file: MemoryFile; maxLines: number; maxBytes: number }[] {
  const given = files
    .filter((file) => file.path === INDEX_FILE)
    .map((file) => ({ file, maxLines: INDEX_MAX_LINES, maxBytes: INDEX_MAX_BYTES }));
  const journals = files
    .filter((file) => file.path.startsWith(`${JOURNAL_DIR}/`) && file.path.endsWith(".md"))
    .sort((a, b) => b.path.localeCompare(a.path))
    .slice(0, JOURNALS_GIVEN)
    .reverse();
  for (const file of journals) given.push({ file, maxLines: JOURNAL_MAX_LINES, maxBytes: JOURNAL_MAX_BYTES });
  return given;
}

/**
 * The given files of one mount that this turn shows: each on the
 * conversation's first turn, when it changed since it was shown, and again
 * after `GIVEN_AGAIN_AFTER_TURNS`. Without `shown` nothing is remembered and
 * every turn shows them.
 */
function givenSections(
  mount: MemoryMount,
  files: readonly MemoryFile[],
  shown: IndexShown | undefined,
  read: (file: string, maxLines: number, maxBytes: number) => string | undefined,
): string[] {
  const sections: string[] = [];
  for (const { file, maxLines, maxBytes } of givenFiles(files)) {
    const path = `${mount.path}/${file.path}`;
    const modified = file.modified.getTime();
    const before = shown?.get(path);
    if (before !== undefined && before.modified === modified && before.turnsAgo + 1 < GIVEN_AGAIN_AFTER_TURNS) {
      before.turnsAgo += 1;
      continue;
    }
    const text = read(path, maxLines, maxBytes);
    if (text === undefined) continue;
    shown?.set(path, { modified, turnsAgo: 0 });
    sections.push([`--- ${path}, written ${stamp(file.modified)} ---`, text, `--- end of ${path} ---`].join("\n"));
  }
  return sections;
}

/**
 * The block for the head of a turn, or `undefined` when no store is mounted.
 * An empty store is still named, so the agent knows where to write. `shown`
 * is the conversation's record of the files it has been given, updated here.
 */
export function memoryBrief(
  mounts: readonly MemoryMount[] | undefined,
  shown?: IndexShown,
  list: (dir: string) => MemoryFile[] = memoryFiles,
  read: (file: string, maxLines: number, maxBytes: number) => string | undefined = fileText,
): string | undefined {
  if (mounts === undefined || mounts.length === 0) return undefined;
  const given: string[] = [];
  const sections = mounts.map((mount) => {
    const heading = `${mount.path}/ (${mount.access === "write" ? "you can write it" : "read-only"})`;
    const files = list(mount.path);
    given.push(...givenSections(mount, files, shown, read));
    // What the store holds and how to use it here (SPEC-0004): a store attached
    // to this session is named in no system prompt, so the block says it.
    const about = [
      mount.description?.trim() ? `  What it holds: ${mount.description.trim()}` : undefined,
      mount.instructions?.trim() ? `  How to use it: ${mount.instructions.trim()}` : undefined,
    ].filter((line): line is string => line !== undefined);
    const lines = [...about, ...storeLines(files)];
    if (storeLines(files).length === 0) return [`${heading}: empty`, ...about].join("\n");
    return [`${heading}:`, ...lines].join("\n");
  });
  return [
    "[Your memory: the files in your memory stores, each with when it was last written. " +
      `A store's ${INDEX_FILE} is its index: what is worth knowing before any file is opened and what each file holds. ` +
      `Its ${JOURNAL_DIR}/ files hold what recent conversations added and no other file holds yet, the newest things known. ` +
      "Both are given in full below when they are new to this conversation. " +
      "Open the files a request touches before you answer; searching them for its words misses what they hold. " +
      "A line of memory is a claim with a date: what it says was true when it was written, which is not always now, " +
      "and a newer conversation beats an older line. Before you act on a line where a mistake would be costly, " +
      "open the file it comes from and check it, and when you find a line wrong, correct it in the same turn where you can write.]",
    ...sections,
    ...given,
  ].join("\n");
}

/**
 * The memory block at the head of every turn (spec §11c.3): each mounted
 * store's files with when each was last written, and the store's index,
 * `MEMORY.md`, in full when it is new to the conversation.
 *
 * A harness agent's memory is a directory; without a listing it has to guess
 * a word to search for, and a miss reads as "nothing is known". The dates let
 * it weigh a remembered line against a newer conversation. The sidecar keeps
 * each file's modification time at the time its version was written, both
 * when the mount is fetched and when it brings in another writer's version.
 *
 * The index is what the dreamer keeps for exactly this place: what is worth
 * knowing before any file is opened, and what each other file holds. It is
 * shown once per version, not every turn: a block repeated on every turn of
 * a long conversation would fill the context with copies of itself.
 */
import { lstatSync, readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";

import type { MemoryMount } from "../env.ts";

/** Top-level files named one by one; a larger store names the newest and counts the rest. */
const MAX_LISTED = 40;
/** Files a walk reads at most, so a store of thousands of files is not walked whole. */
const MAX_WALKED = 5000;
/** A store's index: the one file shown whole (§11c.3). */
export const INDEX_FILE = "MEMORY.md";
/** How much of an index is shown; a longer one is cut and said to be. */
const INDEX_MAX_LINES = 200;
const INDEX_MAX_BYTES = 25 * 1024;
/**
 * Turns after which an unchanged index is shown again: a CLI that summarizes
 * its context when it fills may have dropped the earlier copy.
 */
const INDEX_AGAIN_AFTER_TURNS = 30;

/** One file of a mounted store, by its path inside the store. */
export type MemoryFile = { path: string; modified: Date };

/**
 * Which version of each mount's index one conversation was last shown, by
 * mount path, and how many turns ago.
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
 * The index of the store at `dir`, cut to what is shown, or `undefined` when
 * it cannot be read.
 */
export function indexText(dir: string): string | undefined {
  let text: string;
  try {
    text = readFileSync(join(dir, INDEX_FILE), "utf8");
  } catch {
    return undefined;
  }
  const lines = text.replace(/\n+$/, "").split("\n");
  const kept: string[] = [];
  let bytes = 0;
  for (const line of lines) {
    bytes += Buffer.byteLength(line, "utf8") + 1;
    if (kept.length === INDEX_MAX_LINES || bytes > INDEX_MAX_BYTES) break;
    kept.push(line);
  }
  if (kept.length < lines.length) {
    kept.push(`[${lines.length - kept.length} more lines of ${INDEX_FILE} are not shown; open the file for them]`);
  }
  return kept.join("\n");
}

/**
 * The index of one mount when this turn shows it: on the conversation's
 * first turn, when the file changed since it was shown, and again after
 * `INDEX_AGAIN_AFTER_TURNS`. Without `shown` nothing is remembered and every
 * turn shows it.
 */
function indexSection(
  mount: MemoryMount,
  files: readonly MemoryFile[],
  shown: IndexShown | undefined,
  read: (dir: string) => string | undefined,
): string | undefined {
  const index = files.find((file) => file.path === INDEX_FILE);
  if (index === undefined) return undefined;
  const modified = index.modified.getTime();
  const before = shown?.get(mount.path);
  if (before !== undefined && before.modified === modified && before.turnsAgo + 1 < INDEX_AGAIN_AFTER_TURNS) {
    before.turnsAgo += 1;
    return undefined;
  }
  const text = read(mount.path);
  if (text === undefined) return undefined;
  shown?.set(mount.path, { modified, turnsAgo: 0 });
  return [`--- ${mount.path}/${INDEX_FILE}, written ${stamp(index.modified)} ---`, text, `--- end of ${mount.path}/${INDEX_FILE} ---`].join("\n");
}

/**
 * The block for the head of a turn, or `undefined` when no store is mounted.
 * An empty store is still named, so the agent knows where to write. `shown`
 * is the conversation's record of the indexes it has seen, updated here.
 */
export function memoryBrief(
  mounts: readonly MemoryMount[] | undefined,
  shown?: IndexShown,
  list: (dir: string) => MemoryFile[] = memoryFiles,
  read: (dir: string) => string | undefined = indexText,
): string | undefined {
  if (mounts === undefined || mounts.length === 0) return undefined;
  const indexes: string[] = [];
  const sections = mounts.map((mount) => {
    const heading = `${mount.path}/ (${mount.access === "write" ? "you can write it" : "read-only"})`;
    const files = list(mount.path);
    const index = indexSection(mount, files, shown, read);
    if (index !== undefined) indexes.push(index);
    const lines = storeLines(files);
    return lines.length === 0 ? `${heading}: empty` : [`${heading}:`, ...lines].join("\n");
  });
  return [
    "[Your memory: the files in your memory stores, each with when it was last written. " +
      `A store's ${INDEX_FILE} is its index: what is worth knowing before any file is opened and what each file holds. ` +
      "It is given in full below when it is new to this conversation. " +
      "Open the files a request touches before you answer; searching them for its words misses what they hold. " +
      "A line of memory is a claim with a date: what it says was true when it was written, which is not always now, " +
      "and a newer conversation beats an older line. Before you act on a line where a mistake would be costly, " +
      "open the file it comes from and check it, and when you find a line wrong, correct it in the same turn where you can write.]",
    ...sections,
    ...indexes,
  ].join("\n");
}

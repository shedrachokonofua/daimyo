/**
 * The memory block at the head of every turn (spec §11c.3): each mounted
 * store's files with when each was last written.
 *
 * A harness agent's memory is a directory; without a listing it has to guess
 * a word to search for, and a miss reads as "nothing is known". The dates let
 * it weigh a remembered line against a newer conversation. The sidecar keeps
 * each file's modification time at the time its version was written, both
 * when the mount is fetched and when it brings in another writer's version.
 */
import { lstatSync, readdirSync } from "node:fs";
import { join } from "node:path";

import type { MemoryMount } from "../env.ts";

/** Top-level files named one by one; a larger store names the newest and counts the rest. */
const MAX_LISTED = 40;
/** Files a walk reads at most, so a store of thousands of files is not walked whole. */
const MAX_WALKED = 5000;

/** One file of a mounted store, by its path inside the store. */
export type MemoryFile = { path: string; modified: Date };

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
 * The block for the head of a turn, or `undefined` when no store is mounted.
 * An empty store is still named, so the agent knows where to write.
 */
export function memoryBrief(
  mounts: readonly MemoryMount[] | undefined,
  list: (dir: string) => MemoryFile[] = memoryFiles,
): string | undefined {
  if (mounts === undefined || mounts.length === 0) return undefined;
  const sections = mounts.map((mount) => {
    const heading = `${mount.path}/ (${mount.access === "write" ? "you can write it" : "read-only"})`;
    const lines = storeLines(list(mount.path));
    return lines.length === 0 ? `${heading}: empty` : [`${heading}:`, ...lines].join("\n");
  });
  return [
    "[Your memory: the files in your memory stores, each with when it was last written. " +
      "Open the ones a request touches before you answer; searching them for its words misses what they hold. " +
      "What a file says was true when it was written, which is not always now, and a newer conversation beats an older line.]",
    ...sections,
  ].join("\n");
}

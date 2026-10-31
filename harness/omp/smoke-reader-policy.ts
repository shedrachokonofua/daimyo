#!/usr/bin/env bun
/** The snapcompact module omp's own session code imports excludes reasoning for daimyo readers only. */
import { join, resolve } from "node:path";
const root = resolve(process.argv[2] ?? ".");
// Runtime-selected: resolve exactly the copy the installed omp tree imports.
const { readerIncludesThinking } = await import(Bun.resolveSync("@oh-my-pi/snapcompact", join(root, "src/session")));
const reader = (provider: string) => ({ provider, api: "openai-completions", id: "moira/strong", reasoning: true });
if (readerIncludesThinking(reader("daimyo")) !== false) throw new Error("daimyo reader still archives reasoning");
if (readerIncludesThinking(reader("litellm")) !== true) throw new Error("reader policy changed outside daimyo");
console.log("reader policy: daimyo archives exclude reasoning");

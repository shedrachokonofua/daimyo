/**
 * A stand-in for a harness CLI in runner tests.
 *
 * Appends one JSON line `{argv, stdin, env}` to `$FAKE_CLI_RECORD`, prints
 * the recorded stream at `$FAKE_CLI_TRANSCRIPT`, and exits with
 * `$FAKE_CLI_EXIT` (default 0). `$FAKE_CLI_SLEEP_MS` delays before printing,
 * for cancellation tests. With `$FAKE_CLI_MODEL_CALL` it first POSTs one
 * Anthropic Messages request to `$ANTHROPIC_BASE_URL`, as Claude Code would.
 */

import { appendFileSync, readFileSync } from "node:fs";

const stdin = await Bun.stdin.text();
const record = process.env["FAKE_CLI_RECORD"];
if (record) {
  const env: Record<string, string> = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (value !== undefined && /^(ANTHROPIC_|CLAUDE_|CODEX_|PI_|DAIMYO_|DISABLE_|HOME$|TMPDIR$)/.test(key)) env[key] = value;
  }
  appendFileSync(record, `${JSON.stringify({ argv: process.argv.slice(2), stdin, cwd: process.cwd(), env })}\n`);
}
if (process.env["FAKE_CLI_MODEL_CALL"]) {
  await fetch(`${process.env["ANTHROPIC_BASE_URL"]}/v1/messages`, { method: "POST", body: JSON.stringify({ model: "m", messages: [] }) });
}
const sleep = Number(process.env["FAKE_CLI_SLEEP_MS"] ?? "0");
if (sleep > 0) await Bun.sleep(sleep);
const transcript = process.env["FAKE_CLI_TRANSCRIPT"];
if (transcript) process.stdout.write(readFileSync(transcript, "utf-8"));
process.exit(Number(process.env["FAKE_CLI_EXIT"] ?? "0"));

/**
 * A stand-in for a harness CLI in runner tests.
 *
 * Appends one JSON line `{argv, stdin, env, at}` to `$FAKE_CLI_RECORD`,
 * prints the recorded stream at `$FAKE_CLI_TRANSCRIPT`, and exits with
 * `$FAKE_CLI_EXIT` (default 0). `$FAKE_CLI_SLEEP_MS` delays before printing,
 * for cancellation tests. With `$FAKE_CLI_HOLD_MS`, a prompt containing
 * `[hold]` prints the transcript's first line (the session id) and holds that
 * long before the rest, like a CLI busy in a tool. With `$FAKE_CLI_TERM_MS`,
 * SIGTERM takes that long to exit (a CLI flushing its transcript) and then
 * appends `{exitedAt}` to `$FAKE_CLI_RECORD.exits`. With
 * `$FAKE_CLI_MODEL_CALL` it first POSTs one Anthropic Messages request to
 * `$ANTHROPIC_BASE_URL`, as Claude Code would. `$FAKE_CLI_LINGER_MS` keeps it
 * running that long after the transcript, like a CLI that has answered but
 * waits on a background shell.
 */

import { appendFileSync, readFileSync } from "node:fs";

const record = process.env["FAKE_CLI_RECORD"];
const termMs = Number(process.env["FAKE_CLI_TERM_MS"] ?? "0");
if (termMs > 0) {
  process.on("SIGTERM", () => {
    setTimeout(() => {
      if (record) appendFileSync(`${record}.exits`, `${JSON.stringify({ exitedAt: Date.now() })}\n`);
      process.exit(143);
    }, termMs);
  });
}
const stdin = await Bun.stdin.text();
if (record) {
  const env: Record<string, string> = {};
  for (const [key, value] of Object.entries(process.env)) {
    // `MCP_` covers Claude Code's `MCP_TOOL_TIMEOUT`, which the runner raises
    // so a tool call parked on an approval is not cut short (§9.4).
    if (value !== undefined && /^(ANTHROPIC_|CLAUDE_|CODEX_|MCP_|PI_|DAIMYO_|DISABLE_|HOME$|TMPDIR$)/.test(key)) env[key] = value;
  }
  appendFileSync(record, `${JSON.stringify({ argv: process.argv.slice(2), stdin, cwd: process.cwd(), env, at: Date.now() })}\n`);
}
if (process.env["FAKE_CLI_MODEL_CALL"]) {
  await fetch(`${process.env["ANTHROPIC_BASE_URL"]}/v1/messages`, { method: "POST", body: JSON.stringify({ model: "m", messages: [] }) });
}
const sleep = Number(process.env["FAKE_CLI_SLEEP_MS"] ?? "0");
if (sleep > 0) await Bun.sleep(sleep);
const transcript = process.env["FAKE_CLI_TRANSCRIPT"];
const hold = Number(process.env["FAKE_CLI_HOLD_MS"] ?? "0");
if (transcript) {
  const text = readFileSync(transcript, "utf-8");
  if (hold > 0 && stdin.includes("[hold]")) {
    const holdLines = Number(process.env["FAKE_CLI_HOLD_LINES"] ?? "1");
    const lines = text.split("\n");
    const firstPart = lines.slice(0, holdLines).join("\n") + "\n";
    const rest = lines.slice(holdLines).join("\n");
    process.stdout.write(firstPart);
    await Bun.sleep(hold);
    process.stdout.write(rest);
  } else {
    process.stdout.write(text);
  }
}
const linger = Number(process.env["FAKE_CLI_LINGER_MS"] ?? "0");
if (linger > 0) await Bun.sleep(linger);
process.exit(Number(process.env["FAKE_CLI_EXIT"] ?? "0"));

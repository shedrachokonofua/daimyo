#!/usr/bin/env bun
/**
 * Fails the image build unless the executable that ships answers Daimyo's job
 * controls. `omp --version` only proves a bundle runs; it cannot tell the
 * patched module from the stock one, so this drives a real RPC session.
 *
 * No model provider and no network: the assertions are the dispatcher's
 * answers — a job list, and a refusal for a native id it never registered.
 */
import { spawn } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";

const binary = process.argv[2] ?? "omp";
const workdir = mkdtempSync(join(tmpdir(), "omp-jobs-smoke-"));
const agentDir = join(workdir, "agent");
mkdirSync(agentDir, { recursive: true });
// Starting RPC needs a configured model even though this smoke never calls
// one: its assertions are the job controls' own answers.
writeFileSync(join(agentDir, "models.yml"), [
  "providers:",
  "  smoke:",
  '    baseUrl: "http://127.0.0.1:1/v1"',
  "    apiKey: smoke",
  "    api: openai-completions",
  "    models:",
  '      - id: "smoke"',
  '        name: "smoke"',
  "        input: [text]",
  "",
].join("\n"));
const child = spawn(binary, ["--mode", "rpc", "--model", "smoke/smoke", "--no-session", "--no-extensions", "--no-title"], {
  cwd: workdir,
  env: { ...process.env, HOME: workdir, PI_CODING_AGENT_DIR: agentDir },
  stdio: ["pipe", "pipe", "pipe"],
});

let stderr = "";
child.stderr.setEncoding("utf8");
child.stderr.on("data", chunk => (stderr += chunk));

const timeout = setTimeout(() => fail("timed out waiting for the RPC session"), 30_000);
const lines = createInterface({ input: child.stdout });
let ready = false;
let sawList = false;

function fail(reason: string): never {
  clearTimeout(timeout);
  child.kill("SIGKILL");
  rmSync(workdir, { recursive: true, force: true });
  process.stderr.write(stderr);
  console.error(`FAIL: ${reason}`);
  process.exit(1);
}

function send(message: unknown): void {
  child.stdin.write(`${JSON.stringify(message)}\n`);
}

lines.on("line", line => {
  let frame: Record<string, unknown>;
  try {
    frame = JSON.parse(line) as Record<string, unknown>;
  } catch {
    return;
  }
  if (frame["type"] === "ready") {
    ready = true;
    send({ id: "smoke-list", type: "daimyo_list_jobs" });
    return;
  }
  if (frame["type"] !== "response") return;
  if (frame["id"] === "smoke-list") {
    if (frame["success"] !== true) fail(`daimyo_list_jobs failed: ${String(frame["error"])}`);
    const data = frame["data"] as { jobs?: unknown } | undefined;
    if (!ready || !Array.isArray(data?.jobs)) fail("daimyo_list_jobs returned no job array");
    sawList = true;
    send({ id: "smoke-stop", type: "daimyo_stop_job", nativeId: "bg-smoke-unknown" });
    return;
  }
  if (frame["id"] === "smoke-stop") {
    // An id this process never registered must be refused, not invented.
    if (frame["success"] !== false) fail("daimyo_stop_job accepted an unregistered job");
    if (!String(frame["error"]).includes("not registered")) fail("daimyo_stop_job refusal is not the contract error");
    send({ id: "smoke-deliver", type: "daimyo_deliver_jobs", ids: ["bg-smoke-unknown"] });
    return;
  }
  if (frame["id"] === "smoke-deliver") {
    const data = frame["data"] as { placed?: unknown } | undefined;
    if (frame["success"] !== true || !Array.isArray(data?.placed)) fail("daimyo_deliver_jobs returned no placement");
    clearTimeout(timeout);
    child.kill("SIGKILL");
    rmSync(workdir, { recursive: true, force: true });
    if (!sawList) fail("list response was never seen");
    console.log("ok omp job controls answered");
    process.exit(0);
  }
});

child.on("exit", code => {
  if (!sawList) fail(`omp exited (${String(code)}) before answering the job controls`);
});

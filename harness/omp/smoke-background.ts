#!/usr/bin/env bun
/**
 * Drives the actual patched omp RPC process through a real managed background
 * command. A fake OpenAI-compatible endpoint stands in for the sidecar's model
 * port; no external provider or network is used.
 *
 * It proves the parts `--version` and a list call cannot:
 * - the model can start an omp-owned background bash job;
 * - a `daimyo_job` frame arrives while no turn is active, carrying the
 *   terminal result and its retained output tail;
 * - `daimyo_list_jobs` / `daimyo_job_output` / `daimyo_deliver_jobs` address
 *   that same native job.
 *
 * Run from the repository root with a patched `omp`:
 *   bun harness/omp/smoke-background.ts /path/to/omp
 */
import { spawn } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { startFakeOpenAI } from "../../sdk/typescript/daimyo-agent-sdk/tests/fake-openai.ts";

const binary = process.argv[2] ?? "omp";
const workdir = mkdtempSync(join(tmpdir(), "omp-background-smoke-"));
const agentDir = join(workdir, "agent");
mkdirSync(agentDir, { recursive: true });
const fake = startFakeOpenAI(({ n }) => n === 1
  ? {
      kind: "tool",
      name: "bash",
      args: { command: "printf 'JOB_REAL_DONE\\n'; sleep 3", async: true },
    }
  : { kind: "text", text: "background job started" });
writeFileSync(join(agentDir, "models.yml"), [
  "providers:",
  "  smoke:",
  `    baseUrl: ${JSON.stringify(fake.url)}`,
  "    apiKey: smoke",
  "    api: openai-completions",
  "    models:",
  '      - id: "smoke"',
  '        name: "smoke"',
  "        input: [text]",
  // Declared so omp does not spend the scripted replies probing the model's thinking controls.
  "        reasoning: false",
  "",
].join("\n"));

const persist = process.argv[3] === "persist";
const extension = new URL("../../sdk/typescript/daimyo-agent-sdk/src/harness/permission-extension.ts", import.meta.url).pathname;
const child = spawn(binary, ["--mode", "rpc", "--model", "smoke/smoke", ...(persist ? ["--session-dir", join(workdir, "sessions")] : ["--no-session"]), "--tools", "task,wait,bash,read,write,edit,glob,grep", "--extension", extension, "--no-title"], {
  cwd: workdir,
  env: { ...process.env, HOME: workdir, PI_CODING_AGENT_DIR: agentDir, DAIMYO_JOB_GENERATION: "smoke-generation", DAIMYO_TOOL_POLICY: JSON.stringify({ bash: { enabled: true, policy: "allow" }, files: { enabled: true, policy: "allow" }, web: { enabled: false, policy: "deny" } }) },
  stdio: ["pipe", "pipe", "pipe"],
});
let stderr = "";
child.stderr.setEncoding("utf8");
child.stderr.on("data", chunk => (stderr += chunk));

const timeout = setTimeout(() => fail("timed out waiting for the background job"), 30_000);
const lines = createInterface({ input: child.stdout });
let jobId: string | undefined;
let settledId: string | undefined;
let terminal = false;
let listed = false;

function fail(reason: string): never {
  clearTimeout(timeout);
  fake.stop();
  child.kill("SIGKILL");
  rmSync(workdir, { recursive: true, force: true });
  process.stderr.write(stderr);
  console.error(`FAIL: ${reason}`);
  process.exit(1);
}

function send(message: unknown): void {
  child.stdin.write(`${JSON.stringify(message)}\n`);
}

function pass(): never {
  clearTimeout(timeout);
  fake.stop();
  child.kill("SIGKILL");
  rmSync(workdir, { recursive: true, force: true });
  console.log("ok omp background lifecycle frames");
  process.exit(0);
}

lines.on("line", line => {
  let frame: Record<string, unknown>;
  try {
    frame = JSON.parse(line) as Record<string, unknown>;
  } catch {
    return;
  }
  if (frame["type"] === "ready") {
    send({ id: "smoke-prompt", type: "prompt", message: "Start the assigned background check." });
    return;
  }
  if (frame["type"] === "daimyo_job") {
    const job = frame["job"] as Record<string, unknown> | undefined;
    const output = frame["output"] as Record<string, unknown> | undefined;
    if (frame["registrationRequired"] === true && typeof job?.["nativeId"] === "string") {
      send({ id: `registered-${job["nativeId"]}`, type: "daimyo_job_registered", nativeId: job["nativeId"], accepted: true });
    }
    if (job?.["kind"] !== "command") return;
    if (typeof job["nativeId"] !== "string") return;
    jobId ??= job["nativeId"];
    if (job["nativeId"] !== jobId) return;
    if (job["state"] === "running") return;
    if (job["state"] !== "succeeded") fail(`job ended ${String(job["state"])}: ${String(job["summary"])}`);
    if (typeof output?.["text"] !== "string" || !output["text"].includes("JOB_REAL_DONE")) {
      fail("terminal frame did not carry the command output");
    }
    if (output["eof"] !== true) fail("terminal frame output is not final");
    terminal = true;
    settledId = job["nativeId"];
    // A deferred result must not wake the parent model before Daimyo
    // delivers it; the native CLI stays idle while the output is read.
    const callsAtTerminal = fake.calls().length;
    console.log("terminal model calls", callsAtTerminal);
    setTimeout(() => {
      if (fake.calls().length !== callsAtTerminal) {
        fail("completion woke the model before daimyo_deliver_jobs");
      }
      send({ id: "smoke-list", type: "daimyo_list_jobs" });
    }, 500);
    return;
  }
  if (frame["type"] !== "response") return;
  if (frame["id"] === "smoke-list") {
    if (!terminal) fail("list was requested before the terminal frame");
    const id = settledId;
    if (id === undefined) fail("terminal frame carried no native id");
    const data = frame["data"] as { jobs?: unknown } | undefined;
    if (frame["success"] !== true || !Array.isArray(data?.jobs)) fail("daimyo_list_jobs failed");
    const listedJob = (data?.jobs as Array<Record<string, unknown>>).find(job => job["nativeId"] === id);
    if (listedJob === undefined) fail("terminal job is missing from daimyo_list_jobs");
    listed = true;
    send({ id: "smoke-output", type: "daimyo_job_output", nativeId: id, cursor: 0 });
    return;
  }
  if (frame["id"] === "smoke-output") {
    const data = frame["data"] as { text?: unknown; eof?: unknown } | undefined;
    if (frame["success"] !== true || typeof data?.text !== "string" || !data.text.includes("JOB_REAL_DONE")) {
      fail("daimyo_job_output did not return the command output");
    }
    if (data.eof !== true) fail("daimyo_job_output did not report eof");
    const id = settledId;
    if (id === undefined) fail("terminal frame carried no native id");
    send({ id: "smoke-deliver", type: "daimyo_deliver_jobs", ids: [id] });
    return;
  }
  if (frame["id"] === "smoke-deliver") {
    if (!listed) fail("delivery was requested before the job was listed");
    const data = frame["data"] as { placed?: unknown } | undefined;
    const id = settledId;
    if (frame["success"] !== true || !Array.isArray(data?.placed) || id === undefined || !data.placed.includes(id)) {
      fail("daimyo_deliver_jobs did not place the settled job");
    }
    pass();
  }
});

child.on("exit", code => {
  if (jobId === undefined) fail(`omp exited (${String(code)}) before starting a job`);
});

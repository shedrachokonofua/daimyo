/**
 * Clients for the sidecar Daimyo API (`DAIMYO_API_URL`):
 * sandboxes (spec §10.1), artifacts (spec §13.4), and agent calls
 * (spec §14.1).
 */

import { apiUrl, runId } from "./env.ts";

function baseUrl(explicit?: string): string {
  const base = explicit ?? apiUrl();
  if (!base) throw new Error("DAIMYO_API_URL is not set");
  return base.replace(/\/+$/, "");
}

async function raiseForStatus(res: Response, what: string): Promise<Response> {
  if (res.ok) return res;
  const body = await res.text().catch(() => "");
  throw new Error(`${what} failed with ${res.status}${body ? `: ${body.slice(0, 200)}` : ""}`);
}

export type SandboxSpec = {
  class: string;
  ttl?: string;
  labels?: Record<string, string>;
  idempotencyKey?: string;
};

export type SandboxInfo = {
  id: string;
  state: string;
  [key: string]: unknown;
};

export type ExecSpec = {
  command: string[];
  cwd?: string;
  env?: Record<string, string>;
  timeoutSeconds?: number;
  stdin?: string;
};

export type ExecEvent = {
  kind: "stdout" | "stderr" | "exit";
  data?: string;
  exitCode?: number;
  timedOut?: boolean;
};

/** Sandboxes: create, exec, read/write files, delete (spec §10.1). */
export class SandboxClient {
  private readonly base: string;
  private readonly org: string;

  constructor(opts: { baseUrl?: string; org?: string } = {}) {
    this.base = baseUrl(opts.baseUrl);
    this.org = opts.org ?? "";
  }

  /** `POST /v1/orgs/{org}/sandboxes` — idempotent on `Idempotency-Key`. */
  async create(spec: SandboxSpec): Promise<SandboxInfo> {
    const headers: Record<string, string> = { "content-type": "application/json" };
    if (spec.idempotencyKey) headers["Idempotency-Key"] = spec.idempotencyKey;
    const res = await fetch(`${this.base}/v1/orgs/${encodeURIComponent(this.org)}/sandboxes`, {
      method: "POST",
      headers,
      body: JSON.stringify({ class: spec.class, ttl: spec.ttl, labels: spec.labels ?? {} }),
    });
    await raiseForStatus(res, "sandbox create");
    return (await res.json()) as SandboxInfo;
  }

  /** `GET /v1/sandboxes/{id}` — state, class, owner, expiry. */
  async get(id: string): Promise<SandboxInfo> {
    const res = await fetch(`${this.base}/v1/sandboxes/${encodeURIComponent(id)}`);
    await raiseForStatus(res, "sandbox get");
    return (await res.json()) as SandboxInfo;
  }

  /**
   * `POST /v1/sandboxes/{id}/exec` — the response is an SSE stream of
   * `stdout`, `stderr`, `exit` events (`exit` carries `exitCode` and
   * `timedOut`).
   */
  async *exec(id: string, spec: ExecSpec): AsyncGenerator<ExecEvent> {
    const res = await fetch(`${this.base}/v1/sandboxes/${encodeURIComponent(id)}/exec`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        command: spec.command,
        cwd: spec.cwd,
        env: spec.env ?? {},
        timeoutSeconds: spec.timeoutSeconds,
        stdin: spec.stdin !== undefined,
      }),
    });
    await raiseForStatus(res, "sandbox exec");
    if (!res.body) return;
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    for (;;) {
      const { done, value } = await reader.read();
      if (value) buffer += decoder.decode(value, { stream: true });
      if (done) {
        buffer += decoder.decode();
        for (const event of parseSsePayloads(buffer)) yield event;
        return;
      }
      const cut = buffer.lastIndexOf("\n\n");
      if (cut < 0) continue;
      for (const event of parseSsePayloads(buffer.slice(0, cut + 2))) yield event;
      buffer = buffer.slice(cut + 2);
    }
  }

  /** `GET /v1/sandboxes/{id}/files/{path}` — paths relative to `/workspace`. */
  async readFile(id: string, path: string): Promise<string> {
    const res = await fetch(`${this.base}/v1/sandboxes/${encodeURIComponent(id)}/files/${encodePath(path)}`);
    await raiseForStatus(res, "sandbox read file");
    return res.text();
  }

  /** `PUT /v1/sandboxes/{id}/files/{path}`. */
  async writeFile(id: string, path: string, content: string | Uint8Array): Promise<void> {
    const res = await fetch(`${this.base}/v1/sandboxes/${encodeURIComponent(id)}/files/${encodePath(path)}`, {
      method: "PUT",
      body: content,
    });
    await raiseForStatus(res, "sandbox write file");
  }

  /** `DELETE /v1/sandboxes/{id}`. */
  async delete(id: string): Promise<void> {
    const res = await fetch(`${this.base}/v1/sandboxes/${encodeURIComponent(id)}`, { method: "DELETE" });
    await raiseForStatus(res, "sandbox delete");
  }
}

function parseSsePayloads(chunk: string): ExecEvent[] {
  const events: ExecEvent[] = [];
  for (const block of chunk.split("\n\n")) {
    for (const line of block.split("\n")) {
      if (!line.startsWith("data:")) continue;
      const payload = JSON.parse(line.slice("data:".length).trim()) as Record<string, unknown>;
      const kind = payload["kind"] ?? payload["type"];
      if (kind === "stdout" || kind === "stderr") {
        events.push({ kind, data: typeof payload["data"] === "string" ? (payload["data"] as string) : "" });
      } else if (kind === "exit") {
        events.push({
          kind: "exit",
          exitCode: typeof payload["exitCode"] === "number" ? (payload["exitCode"] as number) : undefined,
          timedOut: payload["timedOut"] === true,
        });
      }
    }
  }
  return events;
}

function encodePath(path: string): string {
  return path
    .split("/")
    .map((part) => encodeURIComponent(part))
    .join("/");
}

/** Artifacts for the current run (spec §13.4). */
export class ArtifactClient {
  private readonly base: string;
  private readonly run: string;

  constructor(opts: { baseUrl?: string; runId?: string } = {}) {
    this.base = baseUrl(opts.baseUrl);
    const id = opts.runId ?? runId();
    if (!id) throw new Error("DAIMYO_RUN_ID is not set");
    this.run = id;
  }

  /** `PUT /v1/runs/{id}/artifacts/{name}` (use for bodies over 256 KiB). */
  async put(name: string, content: string | Uint8Array): Promise<void> {
    const res = await fetch(
      `${this.base}/v1/runs/${encodeURIComponent(this.run)}/artifacts/${encodeURIComponent(name)}`,
      { method: "PUT", body: content },
    );
    await raiseForStatus(res, "artifact put");
  }

  /** `GET /v1/runs/{id}/artifacts/{name}`. */
  async get(name: string): Promise<string> {
    const res = await fetch(
      `${this.base}/v1/runs/${encodeURIComponent(this.run)}/artifacts/${encodeURIComponent(name)}`,
    );
    await raiseForStatus(res, "artifact get");
    return res.text();
  }
}

/** Call another agent's operation through the Daimyo API (spec §14.1). */
export class AgentClient {
  private readonly base: string;

  constructor(opts: { baseUrl?: string } = {}) {
    this.base = baseUrl(opts.baseUrl);
  }

  /** `POST /v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/runs`. */
  async startRun(opts: {
    org: string;
    project: string;
    agent: string;
    operation: string;
    input: unknown;
    endpoint?: string;
  }): Promise<{ id: string; [key: string]: unknown }> {
    const path =
      `/v1/orgs/${encodeURIComponent(opts.org)}/projects/${encodeURIComponent(opts.project)}` +
      `/agents/${encodeURIComponent(opts.agent)}/operations/${encodeURIComponent(opts.operation)}/runs`;
    const res = await fetch(`${this.base}${path}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ input: opts.input, endpoint: opts.endpoint }),
    });
    await raiseForStatus(res, "agent run create");
    return (await res.json()) as { id: string; [key: string]: unknown };
  }

  /** `GET /v1/runs/{id}`. */
  async getRun(id: string): Promise<Record<string, unknown>> {
    const res = await fetch(`${this.base}/v1/runs/${encodeURIComponent(id)}`);
    await raiseForStatus(res, "agent run get");
    return (await res.json()) as Record<string, unknown>;
  }

  /** `POST /v1/runs/{id}:cancel`. */
  async cancelRun(id: string): Promise<void> {
    const res = await fetch(`${this.base}/v1/runs/${encodeURIComponent(id)}:cancel`, { method: "POST" });
    await raiseForStatus(res, "agent run cancel");
  }
}

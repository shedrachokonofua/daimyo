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
  /** Attaches stdin to the command. The JSON exec body carries `stdin: bool`, not bytes. */
  stdin?: boolean;
};

export type ExecEvent = {
  kind: "stdout" | "stderr" | "exit";
  data?: string;
  exitCode?: number;
  timedOut?: boolean;
};

export type RunDoc = {
  id: string;
  state: string;
  result?: unknown;
  blocked?: unknown;
  [key: string]: unknown;
};

/** Run states after which no further transition is legal (spec §8.1). */
export const TERMINAL_STATES: Record<string, true> = {
  succeeded: true,
  needs_review: true,
  failed: true,
  canceled: true,
  timed_out: true,
  lost: true,
  rejected: true,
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
    if (!this.org) throw new Error("SandboxClient needs org to create sandboxes");
    // The API requires the header, so generate one when the caller omits it.
    const headers: Record<string, string> = {
      "content-type": "application/json",
      "Idempotency-Key": spec.idempotencyKey ?? crypto.randomUUID(),
    };
    const body: Record<string, unknown> = { class: spec.class };
    if (spec.ttl !== undefined) body["ttl"] = spec.ttl;
    if (spec.labels !== undefined) body["labels"] = spec.labels;
    const res = await fetch(`${this.base}/v1/orgs/${encodeURIComponent(this.org)}/sandboxes`, {
      method: "POST",
      headers,
      body: JSON.stringify(body),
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
    const body: Record<string, unknown> = {
      command: spec.command,
      env: spec.env ?? {},
      stdin: spec.stdin === true,
    };
    if (spec.cwd !== undefined) body["cwd"] = spec.cwd;
    if (spec.timeoutSeconds !== undefined) body["timeoutSeconds"] = spec.timeoutSeconds;
    const res = await fetch(`${this.base}/v1/sandboxes/${encodeURIComponent(id)}/exec`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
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

  /** `PUT /v1/sandboxes/{id}/archive?path=` — uploads a tar stream. */
  async putArchive(id: string, data: Uint8Array, path?: string): Promise<void> {
    const query = path !== undefined ? `?path=${encodeURIComponent(path)}` : "";
    const res = await fetch(`${this.base}/v1/sandboxes/${encodeURIComponent(id)}/archive${query}`, {
      method: "PUT",
      headers: { "content-type": "application/octet-stream" },
      body: data,
    });
    await raiseForStatus(res, "sandbox put archive");
  }

  /** `GET /v1/sandboxes/{id}/archive?path=` — downloads a tar stream. */
  async getArchive(id: string, path?: string): Promise<Uint8Array> {
    const query = path !== undefined ? `?path=${encodeURIComponent(path)}` : "";
    const res = await fetch(`${this.base}/v1/sandboxes/${encodeURIComponent(id)}/archive${query}`);
    await raiseForStatus(res, "sandbox get archive");
    return new Uint8Array(await res.arrayBuffer());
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
      const raw: unknown = JSON.parse(line.slice("data:".length).trim());
      if (!raw || typeof raw !== "object") continue;
      const kind = "kind" in raw ? raw.kind : "type" in raw ? raw.type : undefined;
      const data = "data" in raw && typeof raw.data === "string" ? raw.data : "";
      if (kind === "stdout" || kind === "stderr") {
        events.push({ kind, data });
      } else if (kind === "exit") {
        const exitCode = "exitCode" in raw && typeof raw.exitCode === "number" ? raw.exitCode : undefined;
        events.push({ kind: "exit", exitCode, timedOut: "timedOut" in raw && raw.timedOut === true });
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

  /**
   * `POST /v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/runs`.
   * The API requires `Idempotency-Key`; one is generated when omitted.
   */
  async startRun(opts: {
    org: string;
    project: string;
    agent: string;
    operation: string;
    input: unknown;
    endpoint?: string;
    idempotencyKey?: string;
  }): Promise<RunDoc> {
    const path =
      `/v1/orgs/${encodeURIComponent(opts.org)}/projects/${encodeURIComponent(opts.project)}` +
      `/agents/${encodeURIComponent(opts.agent)}/operations/${encodeURIComponent(opts.operation)}/runs`;
    const res = await fetch(`${this.base}${path}`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "Idempotency-Key": opts.idempotencyKey ?? crypto.randomUUID(),
      },
      body: JSON.stringify({ input: opts.input, endpoint: opts.endpoint }),
    });
    await raiseForStatus(res, "agent run create");
    return (await res.json()) as RunDoc;
  }

  /**
   * Starts a child run for `agent` (`"org/project/name"`) and, with `wait`,
   * follows `GET /v1/runs/{id}/events` to a terminal state, returning the
   * terminal run's `result`. Rejects with an `AgentCallError` when the
   * terminal state is anything but `succeeded`.
   */
  async call(
    agent: string,
    operation: string,
    input: unknown,
    wait = true,
    opts: { endpoint?: string; idempotencyKey?: string } = {},
  ): Promise<unknown> {
    const parts = agent.split("/");
    const [org, project, name] = parts;
    if (parts.length !== 3 || !org || !project || !name) {
      throw new Error(`agent must look like 'org/project/name', got ${JSON.stringify(agent)}`);
    }
    let run = await this.startRun({ org, project, agent: name, operation, input, ...opts });
    if (!wait) return run;
    if (TERMINAL_STATES[run.state] === undefined) run = await this.followToTerminal(run.id);
    if (run.state === "succeeded") return run.result;
    throw new AgentCallError(run.state, run);
  }

  /** Follows `GET /v1/runs/{id}/events` SSE to a terminal state, then re-reads the run. */
  async followToTerminal(id: string): Promise<RunDoc> {
    const res = await fetch(`${this.base}/v1/runs/${encodeURIComponent(id)}/events`, {
      headers: { accept: "text/event-stream" },
    });
    await raiseForStatus(res, "agent run events");
    const finish = async (): Promise<RunDoc> => {
      const run = await this.getRun(id);
      if (TERMINAL_STATES[run.state] === undefined) {
        throw new Error(`event stream for run ${id} ended in state ${JSON.stringify(run.state)}`);
      }
      return run;
    };
    if (res.body) {
      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";
      let eventType = "";
      let data = "";
      for (;;) {
        const { done, value } = await reader.read();
        if (value) buffer += decoder.decode(value, { stream: true });
        if (done) buffer += decoder.decode();
        for (;;) {
          const end = buffer.indexOf("\n");
          if (end < 0) break;
          const line = buffer.slice(0, end).replace(/\r$/, "");
          buffer = buffer.slice(end + 1);
          if (line) {
            if (line.startsWith("event:")) eventType = line.slice("event:".length).trim();
            else if (line.startsWith("data:")) data += (data ? "\n" : "") + line.slice("data:".length).trimStart();
            continue;
          }
          let state: string | undefined;
          if (eventType === "daimyo.run.state.v1" && data) {
            try {
              const payload: unknown = JSON.parse(data);
              if (payload && typeof payload === "object" && "data" in payload) {
                const inner = payload.data;
                if (inner && typeof inner === "object" && "state" in inner && typeof inner.state === "string") {
                  state = inner.state;
                }
              }
            } catch {
              state = undefined;
            }
          }
          eventType = "";
          data = "";
          if (state !== undefined && TERMINAL_STATES[state] !== undefined) {
            await reader.cancel().catch(() => undefined);
            return finish();
          }
        }
        if (done) break;
      }
    }
    return finish();
  }

  /** `GET /v1/runs/{id}`. */
  async getRun(id: string): Promise<RunDoc> {
    const res = await fetch(`${this.base}/v1/runs/${encodeURIComponent(id)}`);
    await raiseForStatus(res, "agent run get");
    return (await res.json()) as RunDoc;
  }

  /** `POST /v1/runs/{id}:cancel` — returns the run document. */
  async cancelRun(id: string): Promise<RunDoc> {
    const res = await fetch(`${this.base}/v1/runs/${encodeURIComponent(id)}:cancel`, { method: "POST" });
    await raiseForStatus(res, "agent run cancel");
    return (await res.json()) as RunDoc;
  }
}

/** A waited-for agent call that ended in a non-success terminal state. */
export class AgentCallError extends Error {
  readonly state: string;
  readonly run: RunDoc;

  constructor(state: string, run: RunDoc) {
    super(`agent call ended in state ${JSON.stringify(state)}`);
    this.name = "AgentCallError";
    this.state = state;
    this.run = run;
  }
}

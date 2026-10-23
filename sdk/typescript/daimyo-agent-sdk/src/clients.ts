/**
 * Clients for the sidecar Daimyo API (`DAIMYO_API_URL`):
 * sandboxes (spec §10.1), artifacts (spec §13.4), and agent calls
 * (spec §14.1).
 */

import { apiUrl, taskId } from "./env.ts";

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
  /** Image to run (`<repository>@sha256:<64 hex>`); required for a class with `imageRepository`, refused for a fixed-image class. */
  image?: string;
  ttl?: string;
  labels?: Record<string, string>;
  idempotencyKey?: string;
};

export type SandboxInfo = {
  id: string;
  state: string;
  /** The image the sandbox's pod runs. */
  image: string;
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

export type TaskDoc = {
  id: string;
  state: string;
  result?: unknown;
  blocked?: unknown;
  [key: string]: unknown;
};

/** Task states after which no further transition is legal (spec §8.1). */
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
    if (spec.image !== undefined) body["image"] = spec.image;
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

/** Artifacts for the current task (spec §13.4). */
export class ArtifactClient {
  private readonly base: string;
  private readonly task: string;

  constructor(opts: { baseUrl?: string; taskId?: string } = {}) {
    this.base = baseUrl(opts.baseUrl);
    const id = opts.taskId ?? taskId();
    if (!id) throw new Error("DAIMYO_TASK_ID is not set");
    this.task = id;
  }

  /** `PUT /v1/tasks/{id}/artifacts/{name}` (use for bodies over 256 KiB). */
  async put(name: string, content: string | Uint8Array): Promise<void> {
    const res = await fetch(
      `${this.base}/v1/tasks/${encodeURIComponent(this.task)}/artifacts/${encodeURIComponent(name)}`,
      { method: "PUT", body: content },
    );
    await raiseForStatus(res, "artifact put");
  }

  /** `GET /v1/tasks/{id}/artifacts/{name}`. */
  async get(name: string): Promise<string> {
    const res = await fetch(
      `${this.base}/v1/tasks/${encodeURIComponent(this.task)}/artifacts/${encodeURIComponent(name)}`,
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
   * `POST /v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/tasks`.
   * The API requires `Idempotency-Key`; one is generated when omitted.
   */
  async startTask(opts: {
    org: string;
    project: string;
    agent: string;
    operation: string;
    input: unknown;
    endpoint?: string;
    idempotencyKey?: string;
  }): Promise<TaskDoc> {
    const path =
      `/v1/orgs/${encodeURIComponent(opts.org)}/projects/${encodeURIComponent(opts.project)}` +
      `/agents/${encodeURIComponent(opts.agent)}/operations/${encodeURIComponent(opts.operation)}/tasks`;
    const res = await fetch(`${this.base}${path}`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "Idempotency-Key": opts.idempotencyKey ?? crypto.randomUUID(),
      },
      body: JSON.stringify({ input: opts.input, endpoint: opts.endpoint }),
    });
    await raiseForStatus(res, "agent task create");
    return (await res.json()) as TaskDoc;
  }

  /**
   * `POST /v1/sessions/{id}:rewind` (§11a.7). `message` is the body of a
   * session message, `{input, files}`, queued as the next turn.
   */
  async rewindSession(opts: {
    session: string;
    toTurn: number;
    restore?: "both" | "conversation";
    message?: { input: unknown; files?: unknown[] };
    idempotencyKey?: string;
  }): Promise<{ session: unknown; turn?: unknown }> {
    const res = await fetch(`${this.base}/v1/sessions/${encodeURIComponent(opts.session)}:rewind`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "Idempotency-Key": opts.idempotencyKey ?? crypto.randomUUID(),
      },
      body: JSON.stringify({
        toTurn: opts.toTurn,
        restore: opts.restore ?? "both",
        message: opts.message,
      }),
    });
    await raiseForStatus(res, "session rewind");
    return (await res.json()) as { session: unknown; turn?: unknown };
  }

  /**
   * `POST /v1/sessions/{id}:fork` (§8.7, §11a.7). `message` is queued as the
   * fork's first turn.
   */
  async forkSession(opts: {
    session: string;
    atTurn?: number;
    message?: { input: unknown; files?: unknown[] };
    idempotencyKey?: string;
  }): Promise<unknown> {
    const res = await fetch(`${this.base}/v1/sessions/${encodeURIComponent(opts.session)}:fork`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        "Idempotency-Key": opts.idempotencyKey ?? crypto.randomUUID(),
      },
      body: JSON.stringify({ atTurn: opts.atTurn, message: opts.message }),
    });
    await raiseForStatus(res, "session fork");
    return (await res.json()) as unknown;
  }

  /** `GET /v1/sessions` (§11a.7). `forkedFrom` lists one session's forks. */
  async listSessions(opts: {
    org: string;
    forkedFrom?: string;
    agent?: string;
    state?: string;
  }): Promise<{ items: unknown[] }> {
    const query = new URLSearchParams({ org: opts.org });
    if (opts.forkedFrom) query.set("forkedFrom", opts.forkedFrom);
    if (opts.agent) query.set("agent", opts.agent);
    if (opts.state) query.set("state", opts.state);
    const res = await fetch(`${this.base}/v1/sessions?${query}`);
    await raiseForStatus(res, "session list");
    return (await res.json()) as { items: unknown[] };
  }

  /**
   * Starts a child task for `agent` (`"org/project/name"`) and, with `wait`,
   * follows `GET /v1/tasks/{id}/events` to a terminal state, returning the
   * terminal task's `result`. Rejects with an `AgentCallError` when the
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
    let task = await this.startTask({ org, project, agent: name, operation, input, ...opts });
    if (!wait) return task;
    if (TERMINAL_STATES[task.state] === undefined) task = await this.followToTerminal(task.id);
    if (task.state === "succeeded") return task.result;
    throw new AgentCallError(task.state, task);
  }

  /** Follows `GET /v1/tasks/{id}/events` SSE to a terminal state, then re-reads the task. */
  async followToTerminal(id: string): Promise<TaskDoc> {
    const res = await fetch(`${this.base}/v1/tasks/${encodeURIComponent(id)}/events`, {
      headers: { accept: "text/event-stream" },
    });
    await raiseForStatus(res, "agent task events");
    const finish = async (): Promise<TaskDoc> => {
      const task = await this.getTask(id);
      if (TERMINAL_STATES[task.state] === undefined) {
        throw new Error(`event stream for task ${id} ended in state ${JSON.stringify(task.state)}`);
      }
      return task;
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
          if (eventType === "daimyo.task.state.v1" && data) {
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

  /** `GET /v1/tasks/{id}`. */
  async getTask(id: string): Promise<TaskDoc> {
    const res = await fetch(`${this.base}/v1/tasks/${encodeURIComponent(id)}`);
    await raiseForStatus(res, "agent task get");
    return (await res.json()) as TaskDoc;
  }

  /** `POST /v1/tasks/{id}:cancel` — returns the task document. */
  async cancelTask(id: string): Promise<TaskDoc> {
    const res = await fetch(`${this.base}/v1/tasks/${encodeURIComponent(id)}:cancel`, { method: "POST" });
    await raiseForStatus(res, "agent task cancel");
    return (await res.json()) as TaskDoc;
  }
}

/** A waited-for agent call that ended in a non-success terminal state. */
export class AgentCallError extends Error {
  readonly state: string;
  readonly task: TaskDoc;

  constructor(state: string, task: TaskDoc) {
    super(`agent call ended in state ${JSON.stringify(state)}`);
    this.name = "AgentCallError";
    this.state = state;
    this.task = task;
  }
}

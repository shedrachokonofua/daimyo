/** Client tests: sandbox round-trip, exec SSE, archive bytes, agent call. */

import { describe, expect, test } from "bun:test";
import { AgentClient, AgentCallError, SandboxClient, TERMINAL_STATES } from "../src/clients.ts";

const SBX = {
  id: "01J9Z8ABCDEFGHJKMNPQRSTVW",
  state: "ready",
  class: "shell",
  image: "registry.example/shell@sha256:0000000000000000000000000000000000000000000000000000000000000000",
  owner: "task:seven30/marrow/echo/01J9Z8ABCDEFGHJKMNPQRSTVW",
  expiresAt: "2026-10-09T21:15:00Z",
  labels: { suite: "probe" },
};

const TASK_RUNNING = {
  id: "01KABCDEFGHJKMNPQRSTVWXYZ",
  org: "seven30",
  project: "marrow",
  agent: "echo",
  operation: "say",
  revision: "r-1",
  state: "running",
  result: null,
  createdAt: "2026-10-09T20:00:00Z",
  updatedAt: "2026-10-09T20:00:01Z",
  deadline: "2026-10-09T21:00:00Z",
};

const TASK_SUCCEEDED = { ...TASK_RUNNING, state: "succeeded", result: { echo: { text: "hi" } } };
const TASK_BLOCKED = {
  ...TASK_RUNNING,
  state: "needs_review",
  blocked: { reason: "approval", details: { ticket: "T-1" } },
};

const EXEC_SSE =
  'data: {"type": "stdout", "data": "hi\\n"}\n\n' +
  'data: {"type": "exit", "exitCode": 0, "timedOut": false}\n\n';

const STATE_SSE =
  "id: 1\nevent: daimyo.task.state.v1\n" +
  'data: {"id": "e1", "type": "daimyo.task.state.v1", "subject": "agents/echo/tasks/01KABCDEFGHJKMNPQRSTVWXYZ", "sequence": 1, "data": {"state": "running"}}\n\n' +
  "id: 2\nevent: daimyo.task.state.v1\n" +
  'data: {"id": "e2", "type": "daimyo.task.state.v1", "subject": "agents/echo/tasks/01KABCDEFGHJKMNPQRSTVWXYZ", "sequence": 2, "data": {"state": "succeeded"}}\n\n';

type Seen = { method: string; path: string; query: string; headers: Headers; body: Uint8Array };

function serve(
  terminal: Record<string, unknown> = TASK_SUCCEEDED,
  opts: { seen?: Seen[] } = {},
): { baseUrl: string; seen: Seen[]; close: () => void } {
  const seen = opts.seen ?? [];
  const server = Bun.serve({
    port: 0,
    async fetch(req) {
      const url = new URL(req.url);
      const body = new Uint8Array(await req.arrayBuffer());
      seen.push({ method: req.method, path: url.pathname, query: url.search, headers: req.headers, body });
      if (req.method === "POST" && url.pathname === "/v1/orgs/seven30/sandboxes") {
        return Response.json(SBX);
      }
      if (req.method === "GET" && url.pathname === `/v1/sandboxes/${SBX.id}`) {
        return Response.json(SBX);
      }
      if (req.method === "POST" && url.pathname === `/v1/sandboxes/${SBX.id}/exec`) {
        return new Response(EXEC_SSE, { headers: { "content-type": "text/event-stream" } });
      }
      if (url.pathname === `/v1/sandboxes/${SBX.id}/files/notes/hello.txt`) {
        if (req.method === "GET") return new Response("hello");
        if (req.method === "PUT") return new Response(null, { status: 200 });
      }
      if (url.pathname === `/v1/sandboxes/${SBX.id}/archive`) {
        if (req.method === "PUT") return new Response(null, { status: 200 });
        if (req.method === "GET") return new Response(new Uint8Array([1, 2, 3]));
      }
      if (req.method === "DELETE" && url.pathname === `/v1/sandboxes/${SBX.id}`) {
        return new Response(null, { status: 204 });
      }
      if (
        req.method === "POST" &&
        url.pathname === "/v1/orgs/seven30/projects/marrow/agents/echo/operations/say/tasks"
      ) {
        return Response.json(TASK_RUNNING);
      }
      if (req.method === "GET" && url.pathname === `/v1/tasks/${TASK_RUNNING.id}/events`) {
        return new Response(STATE_SSE, { headers: { "content-type": "text/event-stream" } });
      }
      if (req.method === "GET" && url.pathname === `/v1/tasks/${TASK_RUNNING.id}`) {
        return Response.json(terminal);
      }
      if (req.method === "POST" && url.pathname.endsWith(":rewind")) {
        return Response.json({ session: { id: "s-1" }, turn: null });
      }
      if (req.method === "POST" && url.pathname.endsWith(":fork")) {
        return Response.json({ id: "s-2", forkedFrom: "s-1" });
      }
      if (req.method === "GET" && url.pathname === "/v1/sessions") {
        return Response.json({ items: [{ id: "s-2" }] });
      }
      return new Response(JSON.stringify({ title: "not found" }), { status: 404 });
    },
  });
  return { baseUrl: `http://127.0.0.1:${server.port}`, seen, close: () => server.stop() };
}

function decode(seen: Seen): unknown {
  return JSON.parse(new TextDecoder().decode(seen.body));
}

describe("SandboxClient", () => {
  test("create/get round-trip sends class/ttl/labels with Idempotency-Key", async () => {
    const fake = serve();
    try {
      const client = new SandboxClient({ baseUrl: fake.baseUrl, org: "seven30" });
      const created = await client.create({ class: "shell", ttl: "30m", labels: { suite: "probe" } });
      expect(created.id).toBe(SBX.id);
      const first = fake.seen[0];
      if (first === undefined) throw new Error("expected a create request");
      expect(first.method).toBe("POST");
      expect(first.path).toBe("/v1/orgs/seven30/sandboxes");
      expect(decode(first)).toEqual({ class: "shell", ttl: "30m", labels: { suite: "probe" } });
      expect(first.headers.get("Idempotency-Key")).toBeTruthy();
      const fetched = await client.get(SBX.id);
      expect(fetched).toEqual(SBX);
    } finally {
      fake.close();
    }
  });

  test("create with explicit key reuses it; create without org throws", async () => {
    const fake = serve();
    try {
      const client = new SandboxClient({ baseUrl: fake.baseUrl, org: "seven30" });
      await client.create({ class: "shell", idempotencyKey: "key-1" });
      const keyed = fake.seen[0];
      if (keyed === undefined) throw new Error("expected a create request");
      expect(keyed.headers.get("Idempotency-Key")).toBe("key-1");
      const noOrg = new SandboxClient({ baseUrl: fake.baseUrl });
      await expect(noOrg.create({ class: "shell" })).rejects.toThrow("org");
    } finally {
      fake.close();
    }
  });

  test("exec parses SSE; sends env object and stdin boolean", async () => {
    const fake = serve();
    try {
      const client = new SandboxClient({ baseUrl: fake.baseUrl, org: "seven30" });
      const events: unknown[] = [];
      for await (const event of client.exec(SBX.id, { command: ["echo", "hi"], env: { A: "1" }, timeoutSeconds: 30 })) {
        events.push(event);
      }
      expect(events).toEqual([
        { kind: "stdout", data: "hi\n" },
        { kind: "exit", exitCode: 0, timedOut: false },
      ]);
      const exec = fake.seen[0];
      if (exec === undefined) throw new Error("expected an exec request");
      expect(decode(exec)).toEqual({
        command: ["echo", "hi"],
        env: { A: "1" },
        stdin: false,
        timeoutSeconds: 30,
      });
      fake.seen.length = 0;
      for await (const _drained of client.exec(SBX.id, { command: ["cat"], stdin: true })) {
        // drain the stream
      }
      const withStdin = fake.seen[0];
      if (withStdin === undefined) throw new Error("expected an exec request");
      const stdinBody: unknown = decode(withStdin);
      if (!stdinBody || typeof stdinBody !== "object" || !("stdin" in stdinBody)) {
        throw new Error("expected a stdin flag in the exec body");
      }
      expect(stdinBody.stdin).toBe(true);
    } finally {
      fake.close();
    }
  });

  test("files and archive round-trip as bytes", async () => {
    const fake = serve();
    try {
      const client = new SandboxClient({ baseUrl: fake.baseUrl, org: "seven30" });
      expect(await client.readFile(SBX.id, "notes/hello.txt")).toBe("hello");
      await client.writeFile(SBX.id, "notes/hello.txt", "hello");
      await client.putArchive(SBX.id, new Uint8Array([1, 2, 3]));
      await client.putArchive(SBX.id, new Uint8Array([1, 2, 3]), "notes");
      const plainPut = fake.seen[2];
      const pathedPut = fake.seen[3];
      if (plainPut === undefined || pathedPut === undefined) throw new Error("expected archive PUTs");
      expect(plainPut.query).toBe("");
      expect(pathedPut.query).toBe("?path=notes");
      expect(pathedPut.headers.get("content-type")).toBe("application/octet-stream");
      expect([...(await client.getArchive(SBX.id, "notes"))]).toEqual([1, 2, 3]);
      await client.delete(SBX.id);
    } finally {
      fake.close();
    }
  });

  test("missing DAIMYO_API_URL throws", async () => {
    const saved = process.env["DAIMYO_API_URL"];
    delete process.env["DAIMYO_API_URL"];
    try {
      expect(() => new SandboxClient({ org: "seven30" })).toThrow("DAIMYO_API_URL");
      expect(() => new AgentClient()).toThrow("DAIMYO_API_URL");
    } finally {
      if (saved !== undefined) process.env["DAIMYO_API_URL"] = saved;
    }
  });
});

describe("AgentClient", () => {
  test("call follows events to terminal and returns the result", async () => {
    const fake = serve();
    try {
      const client = new AgentClient({ baseUrl: fake.baseUrl });
      const result = await client.call("seven30/marrow/echo", "say", { text: "hi" });
      expect(result).toEqual({ echo: { text: "hi" } });
      const create = fake.seen.find((s) => s.method === "POST" && s.path.endsWith("/tasks"));
      if (create === undefined) throw new Error("expected a task-create request");
      expect(create.headers.get("Idempotency-Key")).toBeTruthy();
      expect(decode(create)).toEqual({ input: { text: "hi" } });
    } finally {
      fake.close();
    }
  });

  test("call with wait=false returns the running task", async () => {
    const fake = serve();
    try {
      const client = new AgentClient({ baseUrl: fake.baseUrl });
      const task: unknown = await client.call("seven30/marrow/echo", "say", { text: "hi" }, false);
      if (!task || typeof task !== "object" || !("state" in task)) {
        throw new Error("expected a task document");
      }
      expect(task.state).toBe("running");
    } finally {
      fake.close();
    }
  });

  test("call rejects blocked tasks with AgentCallError", async () => {
    const fake = serve(TASK_BLOCKED);
    try {
      const client = new AgentClient({ baseUrl: fake.baseUrl });
      const err: unknown = await client.call("seven30/marrow/echo", "say", { text: "hi" }).catch((e: unknown) => e);
      expect(err).toBeInstanceOf(AgentCallError);
      if (!(err instanceof AgentCallError)) throw new Error("expected an AgentCallError");
      expect(err.state).toBe("needs_review");
      expect(err.task.blocked).toEqual(TASK_BLOCKED.blocked);
    } finally {
      fake.close();
    }
  });

  test("call rejects malformed agent paths", async () => {
    const fake = serve();
    try {
      const client = new AgentClient({ baseUrl: fake.baseUrl });
      await expect(client.call("echo", "say", {})).rejects.toThrow("org/project/name");
    } finally {
      fake.close();
    }
  });


  test("rewind, fork and list sessions post the documented bodies", async () => {
    const fake = serve();
    try {
      const client = new AgentClient({ baseUrl: fake.baseUrl });
      await client.rewindSession({
        session: "s-1",
        toTurn: 2,
        message: { input: { n: 3 } },
        idempotencyKey: "rw-1",
      });
      await client.forkSession({
        session: "s-1",
        atTurn: 2,
        message: { input: { n: 4 } },
        idempotencyKey: "fk-1",
      });
      await client.listSessions({ org: "seven30", forkedFrom: "s-1" });
      const paths = fake.seen.map((call) => `${call.method} ${call.path}${call.query}`);
      expect(paths).toContain("POST /v1/sessions/s-1:rewind");
      expect(paths).toContain("POST /v1/sessions/s-1:fork");
      expect(paths).toContain("GET /v1/sessions?org=seven30&forkedFrom=s-1");
      const rewind = fake.seen.find((call) => call.path.endsWith(":rewind"));
      const body = JSON.parse(new TextDecoder().decode(rewind!.body));
      expect(body).toEqual({ toTurn: 2, restore: "both", message: { input: { n: 3 } } });
      expect(rewind!.headers.get("idempotency-key")).toBe("rw-1");
    } finally {
      fake.close();
    }
  });
  test("terminal states match the spec list", () => {
    expect(TERMINAL_STATES).toEqual({
      succeeded: true,
      needs_review: true,
      failed: true,
      canceled: true,
      timed_out: true,
      lost: true,
      rejected: true,
    });
  });
});

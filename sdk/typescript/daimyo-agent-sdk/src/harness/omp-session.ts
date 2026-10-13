import type { Invocation, Turn } from "./drivers.ts";
import type { SessionProtocol } from "./session-protocol.ts";

/** OMP 18.8.7's default RPC v1 is JSON-lines; do not negotiate chunked v2. */
export function createOmpSession(invocation: Invocation, initialTurn: Turn): SessionProtocol {
  const argv: string[] = [];
  for (let i = 0; i < invocation.argv.length; i += 1) {
    const arg = invocation.argv[i]!;
    if (arg === "-p" || arg === "--print") continue;
    if (arg === "--mode") { i += 1; continue; }
    if (arg.startsWith("--mode=")) continue;
    if (arg === "--resume" || arg === "-r") { i += 1; continue; }
    if (arg.startsWith("--resume=")) continue;
    argv.push(arg);
  }
  argv.push("--mode", "rpc");
  // Resume by the exact transcript path, never a UUID/prefix lookup.
  if (initialTurn.resume !== undefined) argv.push("--resume", initialTurn.resume);

  let pending: Turn | undefined;
  let ready = false;
  let stateRequested = false;
  let active = false;
  let sequence = 0;
  let promptId: string | undefined;
  let abortId: string | undefined;
  const stateId = "daimyo-state";

  const prompt = (turn: Turn, send: (message: unknown) => void) => {
    pending = undefined;
    active = true;
    abortId = undefined;
    promptId = `daimyo-prompt-${++sequence}`;
    send({ id: promptId, type: "prompt", message: turn.prompt });
  };
  const fail = (error: string) => {
    pending = undefined;
    active = false;
    promptId = undefined;
    abortId = undefined;
    return { done: true, error: `omp: ${error}` };
  };

  return {
    invocation: { ...invocation, argv, stdin: "" },
    start(turn, send) {
      if (ready) prompt(turn, send);
      else pending = turn;
    },
    receive(message, send) {
      if (message["type"] === "ready") {
        if (!stateRequested) {
          stateRequested = true;
          send({ id: stateId, type: "get_state" });
        }
        return {};
      }
      if (message["type"] === "response") {
        const id = message["id"];
        if (typeof id !== "string" || (id !== stateId && id !== promptId && id !== abortId)) return {};
        if (message["success"] === false) {
          return fail(typeof message["error"] === "string" ? message["error"] : "RPC command failed");
        }
        if (id === stateId && !ready) {
          const data = message["data"] as Record<string, unknown> | undefined;
          const file = data && typeof data === "object" ? data["sessionFile"] : undefined;
          if (initialTurn.persist && (typeof file !== "string" || file.length === 0)) {
            return fail("RPC session did not provide a resumable session file");
          }
          ready = true;
          if (pending) prompt(pending, send);
          // The runner persists this native ID in sessions.json for crash recovery.
          return typeof file === "string" && file.length > 0 ? { lines: [{ type: "session", id: file }] } : {};
        }
        const data = message["data"] as Record<string, unknown> | undefined;
        if (id === promptId && data?.["agentInvoked"] === false) {
          active = false;
          promptId = undefined;
          return { done: true };
        }
        return {};
      }
      if (message["type"] === "agent_end") {
        if (message["isTerminal"] === false) return { lines: [message] };
        const done = active;
        active = false;
        promptId = undefined;
        abortId = undefined;
        return { lines: [message], done };
      }
      return { lines: [message] };
    },
    interrupt(send) {
      if (!ready || !active) return false;
      abortId = `daimyo-abort-${sequence}`;
      send({ id: abortId, type: "abort" });
      return true;
    },
  };
}

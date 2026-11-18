import type { Invocation, Turn } from "./drivers.ts";
import type { SessionProtocol } from "./session-protocol.ts";

/** omp's default RPC v1 is JSON-lines (18.22.2 still reports `protocolVersion: 1` when ready); do not negotiate chunked v2. */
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
  if (initialTurn.resume !== undefined) argv.push("--resume", initialTurn.resume);

  let pending: Turn | undefined;
  let ready = false;
  let stateRequested = false;
  let active = false;
  let stopping = false;
  let sequence = 0;
  let commandSequence = 0;
  let promptId: string | undefined;
  let promptAccepted: (() => void) | undefined;
  let abortId: string | undefined;
  let terminal: Record<string, unknown> | undefined;
  const stateId = "daimyo-state";
  const subscriptionId = "daimyo-subagent-subscription";
  const turnChildren = new Set<string>();
  const children = new Set<string>();
  const retired = new Set<string>();
  const cancellations = new Map<string, string>();
  const resultRequests = new Map<string, string>();
  const requestedResults = new Set<string>();
  const background = new Set<string>();

  const prompt = (turn: Turn, send: (message: unknown) => void) => {
    if (active) throw new Error("omp: previous turn has not settled its children");
    pending = undefined;
    active = true;
    stopping = false;
    abortId = undefined;
    terminal = undefined;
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
  const cancel = (id: string, send: (message: unknown) => void) => {
    if ([...cancellations.values()].includes(id)) return;
    const requestId = `daimyo-child-cancel-${++commandSequence}`;
    cancellations.set(requestId, id);
    send({ id: requestId, type: "cancel_subagent", subagentId: id });
  };
  const settle = () => {
    if (!terminal || cancellations.size > 0 || resultRequests.size > 0) return {};
    const end = terminal;
    terminal = undefined;
    active = false;
    promptId = undefined;
    // Detached background jobs survive the reply: they stay tracked so a
    // later interrupt still cancels them. Foreground children are retired
    // and forgotten; their late frames can no longer enter a later turn.
    for (const id of turnChildren) {
      if (!background.has(id)) {
        retired.add(id);
        children.delete(id);
      }
    }
    turnChildren.clear();
    requestedResults.clear();
    abortId = undefined;
    return { lines: [end], done: true };
  };

  return {
    invocation: { ...invocation, argv, stdin: "" },
    start(turn, send) {
      const accepted = Promise.withResolvers<void>();
      promptAccepted = accepted.resolve;
      if (ready) prompt(turn, send);
      else pending = turn;
      return { accepted: accepted.promise };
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
        if (typeof id !== "string") return {};
        const resultChild = resultRequests.get(id);
        if (resultChild !== undefined) {
          resultRequests.delete(id);
          const data = message["data"] as Record<string, unknown> | undefined;
          const messages = data?.["messages"];
          const output = settle();
          return message["success"] === true && Array.isArray(messages)
            ? { ...output, lines: [{ type: "subagent_result", id: resultChild, messages }, ...(output.lines ?? [])] }
            : output;
        }
        const childId = cancellations.get(id);
        if (childId !== undefined) {
          if (message["success"] !== true) return fail("native child cancellation failed");
          cancellations.delete(id);
          children.delete(childId);
          return settle();
        }
        // Ids of commands this protocol itself issued are correlated above.
        // Anything else (a stale prompt answer, an unknown id) is not this
        // protocol's to fail or settle a turn with.
        if (!id.startsWith("daimyo-") && id !== stateId && id !== subscriptionId) return {};
        if (id !== promptId && id !== abortId && id !== stateId && id !== subscriptionId) return {};
        // A late answer to a command of a settled turn (or an unknown id)
        // must not fail or complete the turn now active.
        if (!active && id !== stateId && id !== subscriptionId) return {};
        if (message["success"] !== true) {
          return fail(typeof message["error"] === "string" ? message["error"] : "RPC command failed");
        }
        if (id === promptId) {
          // The runtime owns the prompt now: a completion placed in it may
          // be receipted and its queued native copy dropped.
          promptAccepted?.();
          promptAccepted = undefined;
        }
        const data = message["data"] as Record<string, unknown> | undefined;
        if (id === stateId && !ready) {
          const file = data && typeof data === "object" ? data["sessionFile"] : undefined;
          if (initialTurn.persist && (typeof file !== "string" || file.length === 0)) {
            return fail("RPC session did not provide a resumable session file");
          }
          send({ id: subscriptionId, type: "set_subagent_subscription", level: "progress" });
          return typeof file === "string" && file.length > 0 ? { lines: [{ type: "session", id: file }] } : {};
        }
        if (id === subscriptionId && !ready) {
          if (data?.["level"] !== "progress") return fail("RPC did not acknowledge subagent progress subscription");
          ready = true;
          if (pending) prompt(pending, send);
          return {};
        }
        if (id === promptId && data?.["agentInvoked"] === false) {
          terminal = { type: "agent_end", messages: [] };
          stopping = true;
          for (const child of children) cancel(child, send);
          return settle();
        }
        if (id === promptId) {
          promptAccepted?.();
          promptAccepted = undefined;
        }
        return {};
      }
      if (message["type"] === "subagent_lifecycle" || message["type"] === "subagent_progress") {
        const payload = message["payload"] as Record<string, unknown> | undefined;
        const progress = payload?.["progress"] as Record<string, unknown> | undefined;
        const id = message["type"] === "subagent_lifecycle" ? payload?.["id"] : progress?.["id"];
        if (typeof id !== "string" || retired.has(id)) return {};
        const detached = payload?.["detached"] === true || progress?.["detached"] === true;
        if (detached) background.add(id);
        if (!active && !background.has(id)) return {};
        turnChildren.add(id);
        const status = message["type"] === "subagent_lifecycle" ? payload?.["status"] : progress?.["status"];
        if (status === "completed" || status === "failed" || status === "aborted" || status === "killed") {
          children.delete(id);
          background.delete(id);
          // A detached child that settles while the parent turn is still
          // admitted has a transcript this turn can consume. A child that
          // settles after the reply is only a session job: its result is read
          // through the job controls, never injected into a later turn here.
          if (active && !requestedResults.has(id)) {
            requestedResults.add(id);
            const requestId = `daimyo-child-result-${++commandSequence}`;
            resultRequests.set(requestId, id);
            send({ id: requestId, type: "get_subagent_messages", subagentId: id });
          }
        } else {
          children.add(id);
          if (stopping && !background.has(id)) cancel(id, send);
        }
        // Idle frames for known background jobs still route: their terminal
        // transition is what the registry reports while no turn is active.
        return { lines: [message] };
      }
      if (message["type"] === "agent_end") {
        if (!active) return {};
        if (message["awaitingAsyncWork"] === true) {
          if (!initialTurn.persist || !invocation.env["DAIMYO_JOB_GENERATION"]) return {};
          // The reply closes here; background jobs keep running and the
          // session stays usable. The frame reaches the adapter (which ends
          // the reply) and the runner (which holds model calls until the
          // registrations above are flushed). Foreground children are left
          // alone: this end is a scheduling pause, not a cancellation.
          active = false;
          promptId = undefined;
          // This turn's foreground children cannot appear in a later turn;
          // retire them so a future interrupt never cancels a stale id.
          for (const id of turnChildren) {
            if (!background.has(id)) {
              retired.add(id);
              children.delete(id);
            }
          }
          turnChildren.clear();
          requestedResults.clear();
          return { lines: [message], done: true };
        }
        if (message["isTerminal"] === false) return { lines: [message] };
        // Background jobs stay registered. Only foreground children are
        // cancelled before the turn can settle.
        terminal = message;
        stopping = true;
        for (const id of children) {
          if (!background.has(id)) cancel(id, send);
        }
        return settle();
      }
      if (message["type"] === "daimyo_job") return { lines: [message] };
      if (message["type"] === "subagent_event") return {};
      return active ? { lines: [message] } : {};
    },
    interrupt(send) {
      if (!ready || !active) return false;
      stopping = true;
      // A foreground interrupt ends this turn's children; detached session
      // jobs are session-owned and keep running across it (spec §11a.9).
      for (const id of children) {
        if (!background.has(id)) cancel(id, send);
      }
      abortId = `daimyo-abort-${sequence}`;
      send({ id: abortId, type: "abort" });
      return true;
    },
  };
}

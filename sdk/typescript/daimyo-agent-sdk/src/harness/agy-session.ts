import { isAgyQuotaError } from "../adapters.ts";
import type { Invocation, Turn } from "./drivers.ts";
import type { SessionProtocol } from "./session-protocol.ts";

/**
 * Persistent bidirectional session protocol for Google Antigravity CLI
 * (`agy --no-server --input-format stream-json --output-format stream-json`).
 *
 * Each turn writes one NDJSON user event (`{"event":"user","message":{"content":...}}`)
 * to stdin and consumes `init` / `step_update` frames until the turn's
 * terminal `result` event arrives.
 */
export function createAgySession(invocation: Invocation, _initialTurn: Turn): SessionProtocol {
  let active = false;
  let accepted: PromiseWithResolvers<void> | undefined;

  const settleAccepted = (): void => {
    accepted?.resolve();
    accepted = undefined;
  };

  return {
    invocation: { ...invocation, stdin: "" },
    start(turn, send) {
      active = true;
      const receipt = Promise.withResolvers<void>();
      const written = Promise.withResolvers<void>();
      accepted = receipt;
      try {
        send({ event: "user", message: { content: turn.prompt } });
        written.resolve();
      } catch (error) {
        accepted = undefined;
        const failure = error instanceof Error ? error : new Error(String(error));
        receipt.reject(failure);
        written.reject(failure);
        throw failure;
      }
      return { accepted: receipt.promise, written: written.promise };
    },
    receive(message) {
      const event = message["event"];
      if (event === "init") {
        // `init` is emitted once at process startup; pass through so observe() records conversation_id.
        return { lines: [message] };
      }
      if (!active) return {};
      if (event === "step_update") {
        settleAccepted();
        return { lines: [message] };
      }
      if (event === "result") {
        settleAccepted();
        active = false;
        const result = typeof message["result"] === "object" && message["result"] !== null
          ? message["result"] as Record<string, unknown>
          : {};
        const status = typeof result["status"] === "string" ? result["status"] : "ERROR";
        if (status !== "SUCCESS") {
          const detail = typeof result["error"] === "string" && result["error"].trim()
            ? result["error"]
            : status;
          const prefix = isAgyQuotaError(detail) ? "quota_exhausted: agy: " : "agy: ";
          return { lines: [message], done: true, error: `${prefix}${detail}` };
        }
        return { lines: [message], done: true };
      }
      return { lines: [message] };
    },
    interrupt() {
      // Antigravity stream-json has no in-band cancel frame; returning false lets
      // SessionProcess terminate the worker cleanly and resume via --conversation.
      return false;
    },
    close(error) {
      if (accepted !== undefined) {
        accepted.reject(error);
        accepted = undefined;
      }
      active = false;
    },
  };
}

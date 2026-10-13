import type { Invocation, Turn } from "./drivers.ts";
import type { SessionProtocol } from "./session-protocol.ts";

/** Claude Code 2.1.123 keeps accepting stream-json users until stdin closes.
 * Schema, MCP permissions and system-prompt files remain launch options: the
 * owner must restart with --resume when those invocation settings change. */
export function createClaudeSession(invocation: Invocation, initialTurn: Turn): SessionProtocol {
  const argv = [...invocation.argv];
  const inputFormat = argv.indexOf("--input-format");
  if (inputFormat === -1) argv.push("--input-format", "stream-json");
  else argv[inputFormat + 1] = "stream-json";

  let sessionId = initialTurn.resume;
  let active = false;
  let interruptSequence = 0;
  let interruptId: string | undefined;

  return {
    invocation: { ...invocation, argv, stdin: "" },
    start(turn, send) {
      active = true;
      interruptId = undefined;
      send({
        type: "user",
        session_id: sessionId ?? "",
        message: { role: "user", content: [{ type: "text", text: turn.prompt }] },
        parent_tool_use_id: null,
      });
    },
    receive(message) {
      if (message["type"] === "control_response") {
        const response = message["response"];
        if (typeof response === "object" && response !== null && !Array.isArray(response)) {
          const control = response as Record<string, unknown>;
          if (control["request_id"] === interruptId && control["subtype"] === "error") {
            active = false;
            interruptId = undefined;
            return { done: true, error: `claude: ${String(control["error"] ?? "interrupt failed")}` };
          }
        }
        // Acknowledging an interrupt is not a turn boundary; its result is.
        return {};
      }
      if (typeof message["session_id"] === "string" &&
          (message["type"] === "system" || message["type"] === "result")) {
        sessionId = message["session_id"];
      }
      if (message["type"] !== "result") return { lines: [message] };
      // 2.1.123 reports a requested cancellation as an execution error with an
      // abort terminal reason. It ends this turn, not the reusable process.
      const interrupted = interruptId !== undefined && message["subtype"] === "error_during_execution" &&
        (message["terminal_reason"] === "aborted_tools" || message["terminal_reason"] === "aborted_streaming") &&
        (message["api_error_status"] === undefined || message["api_error_status"] === null);

      active = false;
      interruptId = undefined;
      const subtype = message["subtype"];
      if (!interrupted && (message["is_error"] === true || (subtype !== undefined && subtype !== "success"))) {
        const result = message["result"];
        const errors = message["errors"];
        const detail = typeof result === "string" && result
          ? result
          : Array.isArray(errors) && errors.length > 0 ? errors.join("; ") : String(subtype ?? "error");
        return { lines: [message], done: true, error: `claude: ${detail}` };
      }
      return { lines: [message], done: true };
    },
    interrupt(send) {
      if (!active) return true;
      interruptId = `claude-interrupt-${++interruptSequence}`;
      send({ type: "control_request", request_id: interruptId, request: { subtype: "interrupt" } });
      return true;
    },
  };
}

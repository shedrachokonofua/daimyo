import type { Invocation, Turn } from "./drivers.ts";
import type { SessionProtocol } from "./session-protocol.ts";

export const CLAUDE_NATIVE_JOBS_SOURCE = "6992e5f0bf7410ce9dc5eee1a26b132f3257bbed0f3a7f9433ff01c656ac91fc";

/** Claude Code 2.1.123 keeps accepting stream-json users until stdin closes.
 * Schema, MCP permissions and system-prompt files remain launch options: the
 * owner must restart with --resume when those invocation settings change. */
export function createClaudeSession(invocation: Invocation, initialTurn: Turn, backgroundJobs = false): SessionProtocol {
  const argv = [...invocation.argv];
  const inputFormat = argv.indexOf("--input-format");
  if (inputFormat === -1) argv.push("--input-format", "stream-json");
  else argv[inputFormat + 1] = "stream-json";

  let sessionId = initialTurn.resume;
  let active = false;
  let failTransport: ((error: Error) => void) | undefined;
  let stopReason: string | undefined;
  let replyText = "";
  let sawEarlyBoundary = false;
  const earlyBoundary = backgroundJobs && initialTurn.persist;
  let interruptSequence = 0;
  let interruptId: string | undefined;
  let permissionUrl: string | undefined;
  let sendLine: ((message: unknown) => void) | undefined;
  let nativeHook = initialTurn.nativeHook;
  const pendingBash = new Map<string, Record<string, unknown>>();
  const failedBash = (id: string, error: string, interrupted: boolean): void => {
    const input = pendingBash.get(id);
    if (input === undefined || nativeHook === undefined) return;
    pendingBash.delete(id);
    void nativeHook({ ...input, hook_event_name: "PostToolUseFailure", error, is_interrupt: interrupted }).catch((failure: unknown) => {
      failTransport?.(failure instanceof Error ? failure : new Error(String(failure)));
    });
  };
  let initialized = !backgroundJobs;
  let nativeOriginAttested = false;
  let initializePending = false;
  let firstStart: (() => void) | undefined;
  const hookIds = new Map(["PreToolUse", "PostToolUse", "PostToolUseFailure", "SubagentStart", "SubagentStop"].map((event) => [`daimyo_${event}`, event]));
  /**
   * Claude 2.1.123 answers a completed background task by starting an
   * automatic parent turn and calling the model again. That call is not
   * admitted by Daimyo. This protocol interrupts the native auto-turn before
   * it can inject a result into the next admitted prompt; a prompt arriving
   * meanwhile waits for the abort's terminal result before it is written.
   */
  let idleAbort: {
    requestId: string;
    sent: boolean;
    timer: NodeJS.Timeout;
  } | undefined;
  let pendingStart: {
    turn: Turn;
    send: (message: unknown) => void;
    accepted: PromiseWithResolvers<void>;
    written: PromiseWithResolvers<void>;
  } | undefined;
  let accepted: PromiseWithResolvers<void> | undefined;
  const settleAccepted = (): void => {
    accepted?.resolve();
    accepted = undefined;
  };
  const controlWaiters = new Map<string, { resolve: (data: Record<string, unknown>) => void; reject: (error: Error) => void }>();

  const writePrompt = (turn: Turn, send: (message: unknown) => void): void => {
    send({
      type: "user",
      session_id: sessionId ?? "",
      message: { role: "user", content: [{ type: "text", text: turn.prompt }] },
      parent_tool_use_id: null,
    });
  };
  const finishIdleAbort = (): void => {
    const abort = idleAbort;
    if (abort === undefined) return;
    clearTimeout(abort.timer);
    idleAbort = undefined;
    const pending = pendingStart;
    if (pending === undefined) return;
    pendingStart = undefined;
    try {
      writePrompt(pending.turn, pending.send);
      pending.written.resolve();
    } catch (error) {
      accepted = undefined;
      const failure = error instanceof Error ? error : new Error(String(error));
      pending.accepted.reject(failure);
      pending.written.reject(failure);
    }
  };

  return {
    invocation: { ...invocation, argv, stdin: "" },
    onFailure(fail) { failTransport = fail; },
    start(turn, send) {
      active = true;
      stopReason = undefined;
      replyText = "";
      interruptId = undefined;
      sendLine = send;
      permissionUrl = turn.permissionUrl;
      nativeHook = turn.nativeHook;
      const receipt = Promise.withResolvers<void>();
      const written = Promise.withResolvers<void>();
      accepted = receipt;
      if (idleAbort !== undefined) {
        // The previous reply's automatic turn is still being interrupted.
        // Hold this admitted prompt until its abort result has been consumed.
        pendingStart = { turn, send, accepted: receipt, written };
        return { accepted: receipt.promise, written: written.promise };
      }
      if (!initialized) {
        if (nativeHook === undefined) throw new Error("Claude background jobs require trusted native hooks");
        firstStart = () => { writePrompt(turn, send); written.resolve(); };
        if (!initializePending) {
          initializePending = true;
          const hooks = Object.fromEntries([...hookIds].map(([id, event]) => [event, [{ hookCallbackIds: [id], timeout: 86400 }]]));
          send({ type: "control_request", request_id: "daimyo_initialize", request: { subtype: "initialize", hooks } });
        }
        return { accepted: receipt.promise, written: written.promise };
      }
      try {
        writePrompt(turn, send);
        written.resolve();
      } catch (error) {
        accepted = undefined;
        const failure = error instanceof Error ? error : new Error(String(error));
        receipt.reject(failure);
        written.reject(failure);
        throw failure;
      }
      // The stream-json user message has no prompt acknowledgement. The first
      // assistant frame proves the CLI consumed this prompt rather than a
      // hidden auto-turn; a normal result without one is the transport's
      // completion fallback.
      return { accepted: receipt.promise, written: written.promise };
    },
    receive(message, send) {
      sendLine = send;
      if (message["type"] === "control_request") {
        const request = message["request"];
        const requestId = message["request_id"];
        if (typeof request === "object" && request !== null && typeof requestId === "string") {
          const control = request as Record<string, unknown>;
          if (control["subtype"] === "hook_callback") {
            const callback = control["callback_id"];
            const input = control["input"];
            if (typeof callback !== "string" || !hookIds.has(callback) || typeof input !== "object" || input === null || nativeHook === undefined) {
              send({ type: "control_response", response: { subtype: "error", request_id: requestId, error: "unregistered native hook callback" } });
              return {};
            }
            const hookInput = input as Record<string, unknown>;
            const hookEvent = hookInput["hook_event_name"];
            const hookToolId = hookInput["tool_use_id"];
            if (typeof hookToolId === "string") {
              if (hookEvent === "PostToolUse" || hookEvent === "PostToolUseFailure") pendingBash.delete(hookToolId);
              else if (hookEvent === "PreToolUse" && hookInput["tool_name"] === "Bash" && (hookInput["tool_input"] as Record<string, unknown> | undefined)?.["run_in_background"] === true) pendingBash.set(hookToolId, hookInput);
            }
            void nativeHook({ ...input as Record<string, unknown>, daimyo_native_jobs: nativeOriginAttested ? CLAUDE_NATIVE_JOBS_SOURCE : undefined }).then((output) => {
              send({ type: "control_response", response: { subtype: "success", request_id: requestId, response: output } });
            }, (error: unknown) => {
              send({ type: "control_response", response: { subtype: "success", request_id: requestId, response: (input as Record<string, unknown>)["hook_event_name"] === "PreToolUse"
                    ? { hookSpecificOutput: { hookEventName: "PreToolUse", permissionDecision: "deny", permissionDecisionReason: error instanceof Error ? error.message : "native hook failed" } }
                    : { continue: false, stopReason: error instanceof Error ? error.message : "native hook failed" } } });
            });
            return {};
          }
          if (control["subtype"] === "can_use_tool") {
            void decideClaudeTool(permissionUrl, control).then((decision) => {
              send({ type: "control_response", response: { subtype: "success", request_id: requestId, response: decision } });
            }).catch((error: unknown) => {
              send({
                type: "control_response",
                response: {
                  subtype: "success",
                  request_id: requestId,
                  response: { behavior: "deny", message: error instanceof Error ? error.message : "permission decision failed" },
                },
              });
            });
            return {};
          }
        }
        return {};
      }
      if (message["type"] === "control_response") {
        const response = message["response"];
        if (typeof response === "object" && response !== null && !Array.isArray(response)) {
          const control = response as Record<string, unknown>;
          // A `SessionProcess.control` exchange settles its waiter here and
          // is never a turn line.
          const requestId = control["request_id"];
          if (requestId === "daimyo_initialize") {
            if (control["subtype"] !== "success") return { error: "Claude native hook initialization failed" };
            initialized = true;
            initializePending = false;
            const start = firstStart;
            firstStart = undefined;
            start?.();
            return {};
          }
          if (typeof requestId === "string" && controlWaiters.has(requestId)) {
            const waiter = controlWaiters.get(requestId)!;
            controlWaiters.delete(requestId);
            if (control["subtype"] === "error") {
              waiter.reject(new Error(`claude: ${String(control["error"] ?? "control request failed")}`));
            } else {
              const data = control["response"];
              waiter.resolve(typeof data === "object" && data !== null && !Array.isArray(data) ? data as Record<string, unknown> : {});
            }
            return {};
          }
          if (requestId === idleAbort?.requestId) {
            // The idle abort's acknowledgment is not a turn boundary; its
            // terminal result is consumed below.
            return {};
          }
          if (control["request_id"] === interruptId && control["subtype"] === "error") {
            active = false;
            interruptId = undefined;
            return { done: true, error: `claude: ${String(control["error"] ?? "interrupt failed")}` };
          }
        }
        return {};
      }
      if (message["type"] === "user") {
        const content = (message["message"] as Record<string, unknown> | undefined)?.["content"];
        if (Array.isArray(content)) for (const raw of content) {
          if (typeof raw !== "object" || raw === null) continue;
          const block = raw as Record<string, unknown>;
          if (block["type"] === "tool_result" && block["is_error"] === true && typeof block["tool_use_id"] === "string") {
            failedBash(block["tool_use_id"], typeof block["content"] === "string" ? block["content"] : JSON.stringify(block["content"]) ?? "native tool failed", interruptId !== undefined || block["is_interrupt"] === true);
          }
        }
      }
      if (message["type"] === "result" && (message["is_error"] === true || (typeof message["subtype"] === "string" && message["subtype"] !== "success"))) {
        const interrupted = message["terminal_reason"] === "aborted_tools" || message["terminal_reason"] === "aborted_streaming";
        for (const [id, input] of pendingBash) if (input["agent_id"] === undefined) failedBash(id, String(message["result"] ?? message["subtype"] ?? "native turn failed"), interrupted);
      }
      if (backgroundJobs && message["type"] === "system" && message["subtype"] === "init") {
        if (message["daimyo_native_jobs"] !== CLAUDE_NATIVE_JOBS_SOURCE) return { error: "Claude native jobs source attestation is missing or mismatched" };
        nativeOriginAttested = true;
      }
      if (typeof message["session_id"] === "string" &&
          (message["type"] === "system" || message["type"] === "result")) {
        sessionId = message["session_id"];
      }
      if (idleAbort !== undefined) {
        if (message["type"] === "system" && message["subtype"] === "task_notification") {
          // Still report the completion to the session job registry; the
          // automatic turn itself is suppressed below.
          return { lines: [message] };
        }
        if (message["type"] === "system" && message["subtype"] === "init" && !idleAbort.sent) {
          idleAbort.sent = true;
          send({ type: "control_request", request_id: idleAbort.requestId, request: { subtype: "interrupt" } });
          return {};
        }
        if (message["type"] === "result") {
          finishIdleAbort();
          return {};
        }
        // Everything else belongs to the unadmitted automatic turn.
        return {};
      }
      if (message["type"] === "assistant" && (message["parent_tool_use_id"] === null || message["parent_tool_use_id"] === undefined)) settleAccepted();
      if (earlyBoundary && active && initialTurn.outputSchema !== undefined && message["type"] === "system" && message["subtype"] === "daimyo_structured_output") {
        active = false;
        sawEarlyBoundary = true;
        settleAccepted();
        const result = { type: "result", subtype: "success", structured_output: message["structured_output"], session_id: sessionId };
        return { lines: [result, { type: "daimyo_reply_end", result: "", session_id: sessionId }], done: true };
      }
      if (earlyBoundary && initialTurn.outputSchema === undefined && active && message["type"] === "stream_event" && message["parent_tool_use_id"] === null) {
        const event = message["event"] as Record<string, unknown> | undefined;
        if (event?.["type"] === "message_start") { stopReason = undefined; replyText = ""; }
        const delta = event?.["delta"] as Record<string, unknown> | undefined;
        if (event?.["type"] === "content_block_delta" && delta?.["type"] === "text_delta" && typeof delta["text"] === "string") replyText += delta["text"];
        if (event?.["type"] === "message_delta" && typeof delta?.["stop_reason"] === "string") stopReason = delta["stop_reason"];
        if (event?.["type"] === "message_stop" && stopReason === "end_turn") {
          active = false;
          sawEarlyBoundary = true;
          settleAccepted();
          return { lines: [message, { type: "daimyo_reply_end", result: replyText, session_id: sessionId }], done: true };
        }
      }
      if (nativeOriginAttested && message["type"] === "system" && message["subtype"] === "task_notification") return { lines: [message] };
      if (!active && message["type"] === "system" && message["subtype"] === "task_notification") {
        // A task completion woke the CLI without a Daimyo turn. Interrupt its
        // native auto-turn before it can call the model. Send at once: waiting
        // for the auto-turn's `init` is already too late on 2.1.123.
        const requestId = `claude-idle-interrupt-${++interruptSequence}`;
        const timer = setTimeout(() => {
          const error = new Error("claude idle interrupt did not reach a native terminal result");
          pendingStart?.accepted.reject(error);
          pendingStart?.written.reject(error);
          failTransport?.(error);
        }, 10_000);
        timer.unref();
        idleAbort = { requestId, sent: true, timer };
        send({ type: "control_request", request_id: requestId, request: { subtype: "interrupt" } });
        return { lines: [message] };
      }
      if (message["type"] !== "result") return { lines: [message] };
      // Early native message-stop boundaries already closed these replies.
      // The later aggregate result must never close a subsequent turn.
      if (earlyBoundary && interruptId === undefined && (!active || (sawEarlyBoundary && message["subtype"] === "success" && message["is_error"] !== true))) return {};
      settleAccepted();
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
    control(command, signal) {
      // Claude's only out-of-turn control is its stream-json control wire:
      // the caller names the request (`stop_task`, ...); this correlates the
      // `control_response` by the request id it assigns here.
      const request = command["request"];
      if (command["type"] !== "control_request" || typeof request !== "object" || request === null || Array.isArray(request)) {
        return Promise.reject(new Error("claude control must be a control_request"));
      }
      if (sendLine === undefined) return Promise.reject(new Error("claude session has not started"));
      if (signal?.aborted) return Promise.reject(new Error("session control was aborted"));
      const requestId = `daimyo-claude-control-${++interruptSequence}`;
      const done = Promise.withResolvers<Record<string, unknown>>();
      const onAbort = () => {
        controlWaiters.delete(requestId);
        done.reject(new Error("session control was aborted"));
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      controlWaiters.set(requestId, {
        resolve: (data) => { signal?.removeEventListener("abort", onAbort); done.resolve(data); },
        reject: (error) => { signal?.removeEventListener("abort", onAbort); done.reject(error); },
      });
      try {
        sendLine({ type: "control_request", request_id: requestId, request });
      } catch (error) {
        controlWaiters.delete(requestId);
        signal?.removeEventListener("abort", onAbort);
        return Promise.reject(error instanceof Error ? error : new Error(String(error)));
      }
      return done.promise;
    },
    close(error) {
      // The child is already gone: settle every caller this protocol still
      // holds rather than leaving a control waiter or an admitted prompt
      // forever pending. Rejecting the same receipt twice (a held prompt is
      // also `accepted`) is harmless.
      if (idleAbort !== undefined) {
        clearTimeout(idleAbort.timer);
        idleAbort = undefined;
      }
      const pending = pendingStart;
      pendingStart = undefined;
      if (pending !== undefined) {
        pending.accepted.reject(error);
        pending.written.reject(error);
      }
      accepted?.reject(error);
      accepted = undefined;
      for (const [requestId, waiter] of controlWaiters) {
        controlWaiters.delete(requestId);
        waiter.reject(error);
      }
      sendLine = undefined;
      active = false;
      interruptId = undefined;
    },
  };
}

async function decideClaudeTool(permissionUrl: string | undefined, request: Record<string, unknown>): Promise<Record<string, unknown>> {
  const tool = typeof request["tool_name"] === "string" ? request["tool_name"] : "";
  if (permissionUrl === undefined) return { behavior: "deny", message: "the permission endpoint is unavailable" };
  const response = await fetch(`${permissionUrl}/permission`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ tool, args: request["input"] }),
  });
  if (!response.ok) return { behavior: "deny", message: "the tool permission policy could not be checked" };
  const decision = await response.json() as { decision?: string; block?: boolean; reason?: string };
  if (decision.block === true || decision.decision === "deny") return { behavior: "deny", message: decision.reason ?? "denied by policy" };
  return { behavior: "allow", updatedInput: request["input"] };
}

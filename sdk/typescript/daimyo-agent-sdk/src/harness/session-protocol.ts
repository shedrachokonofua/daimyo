import type { Invocation, Turn } from "./drivers.ts";

/** A CLI protocol owns wire messages; the transport owns process and turn lifetimes. */
export interface SessionProtocol {
  invocation: Invocation;
  /** Install the transport failure sink for asynchronous protocol timeouts. */
  onFailure?(fail: (error: Error) => void): void;
  /**
   * Starts one turn. `accepted` resolves only when the runtime acknowledged
   * the prompt on its wire; a completion placed in that prompt may not be
   * receipted before then. `written` resolves when the prompt is actually on
   * the wire, possibly after a native auto-turn is interrupted; the runner
   * releases idle admission holds only then. Omit it when the write itself is
   * acceptance.
   */
  start(turn: Turn, send: (message: unknown) => void): { accepted?: Promise<void>; written?: Promise<void> } | void;
  receive(message: Record<string, unknown>, send: (message: unknown) => void): { lines?: Record<string, unknown>[]; done?: boolean; error?: string };
  interrupt(send: (message: unknown) => void): boolean;
  /**
   * Send one native control and resolve with its response data.
   * Absent when this runtime has no out-of-turn control. Must not start a turn.
   */
  control?(command: Record<string, unknown>, signal?: AbortSignal): Promise<Record<string, unknown>>;
  /** Reject protocol-owned exchanges when the transport closes. */
  close?(error: Error): void;
}

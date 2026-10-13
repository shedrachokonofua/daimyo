import type { Invocation, Turn } from "./drivers.ts";

/** A CLI protocol owns wire messages; the transport owns process and turn lifetimes. */
export interface SessionProtocol {
  invocation: Invocation;
  start(turn: Turn, send: (message: unknown) => void): void;
  receive(message: Record<string, unknown>, send: (message: unknown) => void): { lines?: Record<string, unknown>[]; done?: boolean; error?: string };
  interrupt(send: (message: unknown) => void): boolean;
}

/** Shared agent event vocabulary (spec §13.4). */

export type TextEvent = { type: "text"; text: string; msg?: string; block?: number };
export type ReasoningEvent = { type: "reasoning"; text: string; msg?: string; block?: number };
export type TextDeltaEvent = {
  type: "text_delta";
  msg: string;
  block: number;
  kind: "text" | "reasoning" | "tool_args" | "tool_output";
  offset: number;
  text: string;
};
export type ToolCallEvent = { type: "tool_call"; id: string; name: string; args?: unknown; msg?: string };
export type ToolResultContentBlock = { type: "text"; text: string } | { type: "image"; data: string; mimeType: string };
export type ToolResultEvent = {
  type: "tool_result"; id: string; ok: boolean; summary: string;
  result?: ToolResultContentBlock[];
  resultTruncated?: boolean;
};
export type FileChangeKind = "create" | "modify" | "delete";
export type FileChangeEvent = { type: "file_change"; path: string; kind: FileChangeKind };
export type ArtifactEvent = { type: "artifact"; name: string; uri: string };
export type CheckpointEvent = { type: "checkpoint"; label: string; state?: unknown };
export type DoneEvent = { type: "done"; result?: unknown; blocked?: { reason: string; details: unknown } };

/** One progress event. `done` is reserved for the SDK's terminal frame. */
export type AgentEvent =
  | TextEvent
  | ReasoningEvent
  | TextDeltaEvent
  | ToolCallEvent
  | ToolResultEvent
  | FileChangeEvent
  | ArtifactEvent
  | CheckpointEvent
  | DoneEvent;

/** Free-form assistant text. */
export function Text(init: Omit<TextEvent, "type">): TextEvent {
  return { type: "text", ...init };
}

/** Model reasoning trace. */
export function Reasoning(init: Omit<ReasoningEvent, "type">): ReasoningEvent {
  return { type: "reasoning", ...init };
}

/** A lossy live hint; offsets count Unicode scalar values, not UTF-16 units. */
export function TextDelta(init: Omit<TextDeltaEvent, "type">): TextDeltaEvent {
  return { type: "text_delta", ...init };
}

/** A tool call started. */
export function ToolCall(init: { id: string; name: string; args?: unknown; msg?: string }): ToolCallEvent {
  return {
    type: "tool_call",
    id: init.id,
    name: init.name,
    args: init.args,
    ...(init.msg !== undefined ? { msg: init.msg } : {}),
  };
}

/** A tool call finished. */
export function ToolResult(init: Omit<ToolResultEvent, "type">): ToolResultEvent {
  return { type: "tool_result", ...init };
}

/** A file in the workspace changed. */
export function FileChange(init: { path: string; kind: FileChangeKind }): FileChangeEvent {
  return { type: "file_change", path: init.path, kind: init.kind };
}

/** An artifact was stored. */
export function Artifact(init: { name: string; uri: string }): ArtifactEvent {
  return { type: "artifact", name: init.name, uri: init.uri };
}

/** A resumable checkpoint. */
export function Checkpoint(init: { label: string; state?: unknown }): CheckpointEvent {
  return { type: "checkpoint", label: init.label, state: init.state };
}

/** The terminal event: a result, a blocked report, or neither. */
export function Done(init: { result?: unknown; blocked?: { reason: string; details: unknown } }): DoneEvent {
  return { type: "done", result: init.result, blocked: init.blocked };
}

/** How a task was started (spec §13.2). */
export type Trigger = { kind: string; by: string };

export class Blocked extends Error {
  readonly reason: string;
  readonly details: unknown;

  constructor(reason: string, details: unknown = {}) {
    super(reason);
    this.name = "Blocked";
    this.reason = reason;
    this.details = details;
  }

  payload(): { reason: string; details: unknown } {
    return { reason: this.reason, details: this.details };
  }
}

/**
 * Thrown by a handler to fail its task with a reason the engine records
 * instead of `agent_error` (spec §8.6). The failed terminal data carries it
 * as `{"message", "reason"}`; `budget` is the one agents may report (the
 * model grant's budget is spent).
 */
export class TaskFailure extends Error {
  readonly reason: "budget";

  constructor(message: string, reason: "budget") {
    super(message);
    this.name = "TaskFailure";
    this.reason = reason;
  }
}

/**
 * Ends the task as canceled rather than failed: the handler found that the
 * work it serves was canceled under it (the workflow runner, §11.5). The SDK
 * sends the canceled terminal, as it does for an aborted handler.
 */
export class TaskCanceled extends Error {
  constructor(message: string) {
    super(message);
    this.name = "TaskCanceled";
  }
}

export function terminalData(result?: unknown, blocked?: Blocked): Record<string, unknown> {
  if (blocked) return { blocked: blocked.payload() };
  return { result };
}

export function doneEvent(result?: unknown, blocked?: Blocked): DoneEvent {
  if (blocked) return { type: "done", blocked: blocked.payload() };
  return { type: "done", result };
}

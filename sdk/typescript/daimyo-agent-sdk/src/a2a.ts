/** A2A 0.3.0 JSON-RPC frames the agent contract exchanges (spec §13.1). */

export const JSONRPC = "2.0";

export const KIND_MESSAGE = "message";
export const KIND_TASK = "task";
export const KIND_STATUS_UPDATE = "status-update";
export const KIND_ARTIFACT_UPDATE = "artifact-update";

export const METHOD_MESSAGE_STREAM = "message/stream";
export const METHOD_TASKS_GET = "tasks/get";
export const METHOD_TASKS_CANCEL = "tasks/cancel";
export const METHOD_TASKS_RESUBSCRIBE = "tasks/resubscribe";
/** Engine-to-runtime job control. It is not a model prompt and does not create a turn. */
export const METHOD_JOBS = "daimyo/jobs";

export const CODE_PARSE_ERROR = -32700;
export const CODE_INVALID_REQUEST = -32600;
export const CODE_METHOD_NOT_FOUND = -32601;
export const CODE_INVALID_PARAMS = -32602;
export const CODE_INTERNAL = -32603;
export const CODE_TASK_NOT_FOUND = -32001;
export const CODE_TASK_NOT_CANCELABLE = -32002;

export const STATE_SUBMITTED = "submitted";
export const STATE_WORKING = "working";
export const STATE_COMPLETED = "completed";
export const STATE_CANCELED = "canceled";
export const STATE_FAILED = "failed";
export const STATE_REJECTED = "rejected";


export type Json = Record<string, unknown>;

export const TERMINAL_STATES: Record<string, true> = {
  [STATE_COMPLETED]: true,
  [STATE_CANCELED]: true,
  [STATE_FAILED]: true,
  [STATE_REJECTED]: true,
};

/** An RFC 3339 timestamp with a `Z` suffix. */
export function now(): string {
  return new Date().toISOString().replace(/\.\d+Z$/, "Z");
}

/** A structured part. */
export function dataPart(data: unknown): Json {
  return { kind: "data", data };
}

/** One conversational turn. */
export function message(opts: {
  role: string;
  parts: unknown[];
  messageId: string;
  taskId?: string;
  contextId?: string;
}): Json {
  const body: Json = {
    kind: KIND_MESSAGE,
    role: opts.role,
    parts: opts.parts,
    messageId: opts.messageId,
  };
  if (opts.taskId !== undefined) body["taskId"] = opts.taskId;
  if (opts.contextId !== undefined) body["contextId"] = opts.contextId;
  return body;
}

/** A task status, timestamped now. */
export function taskStatus(state: string, statusMessage?: Json | null): Json {
  const status: Json = { state, timestamp: now() };
  if (statusMessage != null) status["message"] = statusMessage;
  return status;
}

/** A task snapshot. */
export function taskObject(opts: {
  taskId: string;
  contextId: string;
  status: Json;
  history?: Json[] | null;
  artifacts?: Json[] | null;
}): Json {
  const body: Json = {
    kind: KIND_TASK,
    id: opts.taskId,
    contextId: opts.contextId,
    status: opts.status,
  };
  if (opts.history != null) body["history"] = opts.history;
  if (opts.artifacts != null) body["artifacts"] = opts.artifacts;
  return body;
}

/** A status-update stream event. */
export function statusUpdate(opts: {
  taskId: string;
  contextId: string;
  status: Json;
  final: boolean;
}): Json {
  return {
    kind: KIND_STATUS_UPDATE,
    taskId: opts.taskId,
    contextId: opts.contextId,
    status: opts.status,
    final: opts.final,
  };
}

/** An artifact-update stream event. */
export function artifactUpdate(opts: {
  taskId: string;
  contextId: string;
  artifact: Json;
  lastChunk?: boolean;
}): Json {
  return {
    kind: KIND_ARTIFACT_UPDATE,
    taskId: opts.taskId,
    contextId: opts.contextId,
    artifact: opts.artifact,
    append: false,
    lastChunk: opts.lastChunk ?? true,
  };
}

/** The artifact carrying the terminal data part (spec §13.4). */
export function resultArtifact(taskId: string, data: unknown): Json {
  return {
    artifactId: `${taskId}-result`,
    name: "result",
    parts: [dataPart(data)],
  };
}

/** A JSON-RPC success response. */
export function success(requestId: unknown, result: unknown): Json {
  return { jsonrpc: JSONRPC, id: requestId, result };
}

/** A JSON-RPC error response. */
export function failure(requestId: unknown, code: number, messageText: string): Json {
  return {
    jsonrpc: JSONRPC,
    id: requestId,
    error: { code, message: messageText },
  };
}

/** One SSE event whose `data` is a JSON-RPC success response. */
export function sse(requestId: unknown, result: unknown): string {
  return `data: ${JSON.stringify(success(requestId, result))}\n\n`;
}

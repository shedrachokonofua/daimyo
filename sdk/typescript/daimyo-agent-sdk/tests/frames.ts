/**
 * Small typed readers for A2A frame payloads in tests.
 *
 * Frames are `unknown` JSON by nature; these helpers narrow one level at a
 * time with `in`/`typeof` checks instead of inline casts.
 */

export type Frame = { jsonrpc: string; id: unknown; result: Record<string, unknown> };

function obj(value: unknown): Record<string, unknown> | null {
  if (typeof value === "object" && value !== null && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return null;
}

/** `frame.result` as an object (every stream frame has one). */
export function resultOf(frame: Frame): Record<string, unknown> {
  const result = obj(frame.result);
  if (!result) throw new Error("frame has no result object");
  return result;
}

/** `frame.result.status` as an object (status-update frames). */
export function statusOf(frame: Frame): Record<string, unknown> {
  const status = obj(resultOf(frame)["status"]);
  if (!status) throw new Error("frame has no status object");
  return status;
}

/** The `data` of the first part of `frame.result.status.message`. */
export function statusDataOf(frame: Frame): unknown {
  const message = obj(statusOf(frame)["message"]);
  const parts = message?.["parts"];
  if (!Array.isArray(parts)) throw new Error("status message has no parts");
  const first = obj(parts[0]);
  const data = first?.["data"];
  if (data === undefined) throw new Error("status message part has no data");
  return data;
}

/** `frame.result.artifact` as an object (artifact-update frames). */
export function artifactOf(frame: Frame): Record<string, unknown> {
  const artifact = obj(resultOf(frame)["artifact"]);
  if (!artifact) throw new Error("frame has no artifact object");
  return artifact;
}

/** The `data` of the first part of an artifact-update frame. */
export function artifactDataOf(frame: Frame): unknown {
  const parts = artifactOf(frame)["parts"];
  if (!Array.isArray(parts)) throw new Error("artifact has no parts");
  const first = obj(parts[0]);
  const data = first?.["data"];
  if (data === undefined) throw new Error("artifact part has no data");
  return data;
}

/** The `error` object of a JSON-RPC error response body. */
export function errorOf(body: unknown): Record<string, unknown> {
  const error = obj(obj(body)?.["error"]);
  if (!error) throw new Error("response has no error object");
  return error;
}

/** The `result` object of a JSON-RPC success response body. */
export function successOf(body: unknown): Record<string, unknown> {
  const result = obj(obj(body)?.["result"]);
  if (!result) throw new Error("response has no result object");
  return result;
}

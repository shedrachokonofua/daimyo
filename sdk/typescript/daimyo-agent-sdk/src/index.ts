/**
 * Daimyo agent contract v1 for TypeScript agents.
 *
 * An {@link Agent} serves the A2A 0.3.0 JSON-RPC surface of spec §13.1.
 * Operation handlers receive a {@link TaskContext} and return a result,
 * or raise {@link Blocked}.
 */

export { Agent, CANCEL_GRACE_SECONDS, loadConfig } from "./agent.ts";
export type { AgentOptions, Handler, Operation, OperationOptions, ResumeHook } from "./agent.ts";
export {
  CODE_INVALID_PARAMS,
  CODE_INVALID_REQUEST,
  CODE_INTERNAL,
  CODE_METHOD_NOT_FOUND,
  CODE_PARSE_ERROR,
  CODE_TASK_NOT_FOUND,
  CODE_TASK_NOT_CANCELABLE,
} from "./a2a.ts";
export { AgentCallError, AgentClient, ArtifactClient, SandboxClient, TERMINAL_STATES } from "./clients.ts";
export type { ExecEvent, ExecSpec, TaskDoc, SandboxInfo, SandboxSpec } from "./clients.ts";
export { TaskContext, parseTaskScope, parseSessionScope } from "./context.ts";
export type { TaskScope, SessionCheckpoint, SessionHistoryEntry, SessionScope } from "./context.ts";
export { fromAgyStreamJson, fromClaudeStreamJson, fromPiOmp, isAgyQuotaError } from "./adapters.ts";
export type { AdapterOutput } from "./adapters.ts";
export { createHarnessAgent, parseHarnessConfig } from "./harness/index.ts";
export type { HarnessConfig, HarnessKind, HarnessOperation, HarnessRunnerOptions } from "./harness/index.ts";
export { agyMcpConfig, claudeMcpConfig, mcpServersFromEnv, piOmpMcpJson } from "./mcp.ts";
export {
  API_URL,
  CONFIG,
  GIT_BASE_URL,
  MCP_SERVERS,
  MEMORY,
  MODEL_BASE_URL,
  MOUNTS,
  TASK_ID,
  TRACEPARENT,
  WORKSPACE,
  apiUrl,
  configPath,
  gitBaseUrl,
  httpGrantUrl,
  mcpServers,
  memory,
  modelBaseUrl,
  mounts,
  taskId,
  traceparent,
  workspace,
} from "./env.ts";
export type { McpServer, MemoryAccess, MemoryMount, MemoryScope } from "./env.ts";
export {
  Artifact,
  Blocked,
  Checkpoint,
  Done,
  FileChange,
  Reasoning,
  TaskCanceled,
  TaskFailure,
  Text,
  TextDelta,
  ToolCall,
  ToolResult,
  doneEvent,
  terminalData,
} from "./events.ts";
export {
  ENGINE_GENERATION,
  JOB_EVENTS_PORT,
  JOB_GENERATION,
  JOB_OUTPUT_LIMIT,
  isEngineJobKind,
  isNativeJobKind,
  isTerminalJobState,
  parseBackgroundJob,
  parseJobControlParams,
  parseJobReport,
  parseSessionBackgroundContext,
  sliceJobOutput,
} from "./background-jobs.ts";
export type {
  BackgroundJob,
  DeliveryState,
  JobControlAction,
  JobControlParams,
  JobDelivery,
  JobKind,
  JobListResult,
  JobMode,
  JobOutput,
  JobOutputGap,
  JobReport,
  JobState,
  SessionBackgroundContext,
} from "./background-jobs.ts";
export type {
  AgentEvent,
  ArtifactEvent,
  CheckpointEvent,
  DoneEvent,
  FileChangeEvent,
  FileChangeKind,
  ReasoningEvent,
  TextEvent,
  TextDeltaEvent,
  ToolCallEvent,
  ToolResultEvent,
  ToolResultContentBlock,
  Trigger,
} from "./events.ts";

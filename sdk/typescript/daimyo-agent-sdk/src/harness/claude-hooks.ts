import type { ResolvedTools } from "./config.ts";
import { CLAUDE_NATIVE_JOBS_SOURCE } from "./claude-session.ts";
import type { ModelProxy } from "./model-proxy.ts";
import { readClaudeOutput, stampJob, type ClaudeTask } from "./native-jobs.ts";
import type { SessionJobs } from "./session-jobs.ts";

type Origin = { task: string; turn: number };
type BackgroundOrigin = { id: string; generation: string };
type Pending = { origin: Origin; parentJobId?: string; background: boolean; agent?: string; posted?: boolean; release: () => void };
export type ClaudeHooksOptions = {
  generation: string;
  origin: () => Origin;
  jobs: SessionJobs;
  proxy: ModelProxy;
  permissionUrl?: string;
  tools: ResolvedTools;
  tasks: Map<string, ClaudeTask>;
  /** Uses the sidecar's MCP grant/ask policy with this immutable job origin. */
  decideMcp?: (input: Record<string, unknown>, origin?: BackgroundOrigin) => Promise<{ allow: boolean; reason?: string }>;
};

const GROUPS = { Bash: "bash", Read: "files", Write: "files", Edit: "files", MultiEdit: "files", Glob: "files", Grep: "files", NotebookEdit: "files", WebFetch: "web", WebSearch: "web" } as const;
const NATIVE = new Set(["Agent", "TodoWrite", "Skill", "StructuredOutput", "TaskOutput", "TaskStop", "TaskList"]);
const object = (value: unknown): Record<string, unknown> => typeof value === "object" && value !== null && !Array.isArray(value) ? value as Record<string, unknown> : {};
const text = (value: unknown): string | undefined => typeof value === "string" && value.length > 0 ? value : undefined;

/** Native hooks are installed over the trusted SDK control wire, not the workspace. */
export function createClaudeHooks(options: ClaudeHooksOptions): (input: Record<string, unknown>) => Promise<Record<string, unknown>> {
  const { jobs, generation, tasks } = options;
  const pending = new Map<string, Pending>();
  const shellOrigins = new Map<string, Origin>();
  const shellParents = new Map<string, string>();
  const foreground = new Map<string, { origin: Origin; parentJobId?: string }>();
  const registrations = new Map<string, PromiseWithResolvers<void>>();
  const registration = (id: string): PromiseWithResolvers<void> => {
    let gate = registrations.get(id);
    if (gate === undefined) {
      gate = Promise.withResolvers<void>();
      void gate.promise.catch(() => undefined);
      registrations.set(id, gate);
    }
    return gate;
  };
  const observe = async (task: ClaudeTask, origin: Origin, parentJobId?: string): Promise<void> => {
    tasks.set(task.nativeId, task);
    await jobs.observe({ eventId: `claude-hook:${task.nativeId}:${task.state}`, job: stampJob({ nativeId: task.nativeId, kind: task.kind ?? "subagent", mode: task.mode, label: task.label, exitCode: task.exitCode, state: task.state, command: task.command, summary: task.summary }, jobs.session, generation, origin.task, origin.turn, task.parentToolCallId, parentJobId) });
    await jobs.registrationOf(task.nativeId);
    registration(task.nativeId).resolve();
  };
  return async (input) => {
    const event = input["hook_event_name"];
    const tool = text(input["tool_name"]) ?? "";
    const toolId = text(input["tool_use_id"]);
    const args = object(input["tool_input"]);
    const agent = text(input["agent_id"]);
    if (event === "SubagentStart") {
      const spawn = text(input["parent_tool_use_id"]);
      const launch = spawn === undefined ? undefined : pending.get(spawn);
      if (agent === undefined || launch === undefined) throw new Error("native child start has no exact spawning tool identity");
      launch.agent = agent;
      if (launch.background) {
        const gate = registration(agent);
        const token = options.proxy.hold(gate.promise, (_request, headers) => headers.get("X-Daimyo-Background-Job") === `${generation} ${agent}`);
        launch.release = () => options.proxy.release(token);
        try {
          await observe(tasks.get(agent) ?? { nativeId: agent, state: "running", kind: "subagent", output: "", eof: false, parentToolCallId: spawn! }, launch.origin, launch.parentJobId);
          launch.release();
        } catch (error) { registration(agent).reject(error); throw error; }
      }
      else foreground.set(agent, { origin: launch.origin, parentJobId: launch.parentJobId });
      if (launch.posted) pending.delete(spawn!);
      return {};
    }
    if (event === "SubagentStop") { if (agent !== undefined) foreground.delete(agent); return {}; }
    if (event === "PostToolUseFailure") {
      if (toolId !== undefined) {
        const task = tasks.get(`bash:${toolId}`);
        const shellOrigin = shellOrigins.get(toolId);
        if (task !== undefined && shellOrigin !== undefined) {
          task.state = input["is_interrupt"] === true ? "canceled" : "failed";
          task.summary = text(input["error"]) ?? "native Bash failed before returning a task";
          task.eof = true;
          await observe(task, shellOrigin, shellParents.get(toolId));
          shellOrigins.delete(toolId);
          shellParents.delete(toolId);
        }
      }
      return {};
    }
    if (event === "PostToolUse") {
      if (toolId === undefined) throw new Error("native PostToolUse omitted tool_use_id");
      const response = object(input["tool_response"]);
      const launch = pending.get(toolId);
      if (launch !== undefined && !launch.background) { pending.delete(toolId); return {}; }
      if (launch !== undefined) {
        const id = text(response["agentId"]);
        if (id === undefined) throw new Error("background Agent result omitted native agentId");
        try {
          const task = tasks.get(id) ?? { nativeId: id, state: "running", kind: "subagent", output: "", eof: false, parentToolCallId: toolId } satisfies ClaudeTask;
          task.output = text(response["outputFile"]) ?? task.output;
          await observe(task, launch.origin, launch.parentJobId);
          launch.posted = true;
          if (launch.agent !== undefined) pending.delete(toolId);
          launch.release();
        } catch (error) { registration(id).reject(error); throw error; }
      }
      const shellOrigin = shellOrigins.get(toolId);
      if (shellOrigin !== undefined) {
        const id = `bash:${toolId}`;
        const task = tasks.get(id);
        if (task === undefined) throw new Error("background Bash reservation was lost");
        const actual = text(response["backgroundTaskId"]) ?? text(response["task_id"]);
        if (actual === undefined) {
          task.state = response["interrupted"] === true ? "canceled" : "succeeded";
          task.eof = true;
        } else task.actualNativeId = actual;
        task.output = text(response["rawOutputPath"]) ?? text(response["persistedOutputPath"]) ?? task.output;
        await observe(task, shellOrigin, shellParents.get(toolId));
        shellOrigins.delete(toolId);
        shellParents.delete(toolId);
        if (task.mode === "service") {
          const marker = text(object(args["ready"])["log"]);
          if (marker === undefined) throw new Error("native service lost its readiness marker");
          const deadline = Date.now() + 30_000;
          let status = `Service ${task.label} is not ready: startup exceeded 30 seconds; the native job remains inspectable and stoppable.`;
          while (Date.now() < deadline) {
            if (task.output.length > 0) {
              try {
                if ((await readClaudeOutput(task.output)).includes(marker)) {
                  status = `Service ${task.label} is ready; its native background job remains running until stopped or exited.`;
                  break;
                }
              } catch (error) {
                if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
                  status = `Service ${task.label} readiness could not be read: ${String(error)}`;
                  break;
                }
              }
            }
            if (task.state !== "running" && task.state !== "stopping") {
              status = `Service ${task.label} exited before readiness (${task.state}).`;
              break;
            }
            await new Promise((resolve) => setTimeout(resolve, 50));
          }
          return { hookSpecificOutput: { hookEventName: "PostToolUse", additionalContext: status } };
        }
      }
      return {};
    }
    if (event !== "PreToolUse") return {};
    const foregroundChild = agent === undefined ? undefined : foreground.get(agent);
    if (agent !== undefined && foregroundChild === undefined) {
      if (!jobs.registered(agent)) {
        const gate = registrations.get(agent);
        if (gate === undefined) throw new Error("native child has no exact registered launch identity");
        await gate.promise;
      }
      await jobs.registrationOf(agent);
    }
    const parent = foregroundChild !== undefined
      ? jobs.list().find((job) => job.id === foregroundChild.parentJobId)
      : agent === undefined ? undefined : jobs.list().find((job) => job.nativeId === agent);
    if (agent !== undefined && foregroundChild === undefined && parent === undefined) throw new Error("native child has no registered immutable origin");
    const origin = parent !== undefined ? { task: parent.originTask, turn: parent.originTurn } : foregroundChild?.origin ?? { ...options.origin() };
    const backgroundJob = parent === undefined ? undefined : { id: parent.nativeId, generation };
    let allow = true;
    let reason: string | undefined;
    if (tool.startsWith("mcp__")) {
      const decision = options.decideMcp !== undefined
        ? await options.decideMcp(input, backgroundJob)
        : input["daimyo_native_jobs"] === CLAUDE_NATIVE_JOBS_SOURCE
          ? { allow: true }
          : { allow: false, reason: "native MCP origin transport is not attested" };
      allow = decision.allow;
      reason = decision.reason;
    } else if (!NATIVE.has(tool)) {
      const group = GROUPS[tool as keyof typeof GROUPS];
      const setting = group === undefined ? undefined : options.tools[group];
      allow = setting?.enabled === true && setting.policy !== "deny";
      reason = allow ? undefined : "tool is outside the parent's declared tool policy";
      if (allow && options.permissionUrl !== undefined) {
        const response = await fetch(`${options.permissionUrl}/permission`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ tool: group, args, ...(backgroundJob === undefined ? {} : { backgroundJob }) }) });
        if (!response.ok) throw new Error("native tool permission policy could not be checked");
        const decision = object(await response.json());
        allow = decision["decision"] === "allow" || decision["decision"] === "auto";
        reason = text(decision["reason"]);
      } else if (allow && setting?.policy !== "allow") {
        allow = false;
        reason = "native tool permission endpoint is unavailable";
      }
    }
    if (!allow) return { hookSpecificOutput: { hookEventName: "PreToolUse", permissionDecision: "deny", permissionDecisionReason: reason ?? "denied by policy" } };
    if (tool === "Agent") {
      if (toolId === undefined) throw new Error("native Agent launch omitted tool_use_id");
      if (!pending.has(toolId)) {
        const background = args["run_in_background"] === true;
        pending.set(toolId, { origin, background, parentJobId: parent?.id, release: () => undefined });
      }
    }
    const serviceName = tool === "Bash" ? text(args["name"]) : undefined;
    const serviceLog = tool === "Bash" ? text(object(args["ready"])["log"]) : undefined;
    if (tool === "Bash" && (args["name"] !== undefined || args["ready"] !== undefined)) {
      const invalid = serviceName === undefined || serviceName.trim().length === 0 || serviceLog === undefined || args["run_in_background"] !== true;
      const duplicate = [...tasks.values()].some((task) => task.mode === "service" && task.label === serviceName && (task.state === "running" || task.state === "stopping"));
      if (invalid || duplicate) return { hookSpecificOutput: { hookEventName: "PreToolUse", permissionDecision: "deny", permissionDecisionReason: invalid ? "named services require name, ready.log and run_in_background: true" : `service ${serviceName} is already running` } };
    }
    if (tool === "Bash" && args["run_in_background"] === true) {
      if (toolId === undefined) throw new Error("native Bash launch omitted tool_use_id");
      shellOrigins.set(toolId, origin);
      if (parent !== undefined) shellParents.set(toolId, parent.id);
      await observe({ nativeId: `bash:${toolId}`, state: "running", kind: "command", mode: serviceName === undefined ? undefined : "service", label: serviceName, command: text(args["command"]), summary: text(args["description"]), output: "", eof: false, parentToolCallId: toolId }, origin, parent?.id);
    }
    return { hookSpecificOutput: { hookEventName: "PreToolUse", permissionDecision: "allow" } };
  };
}

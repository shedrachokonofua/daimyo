/** Declarative harness agents (spec §6.3): config, prompts, CLI drivers, runner. */

export { parseHarnessConfig } from "./config.ts";
export type { HarnessConfig, HarnessKind, HarnessOperation, HarnessTools } from "./config.ts";
export {
  CLAUDE_TOOL_GROUPS,
  OMP_TOOL_GROUPS,
  PLACEHOLDER_KEY,
  claudeBuiltins,
  createDriver,
} from "./drivers.ts";
export type { DriverContext, HarnessDriver, Invocation, Observation, Turn } from "./drivers.ts";
export { parseStructured, renderPrompt } from "./prompt.ts";
export { createHarnessAgent } from "./runner.ts";
export type { HarnessRunnerOptions } from "./runner.ts";

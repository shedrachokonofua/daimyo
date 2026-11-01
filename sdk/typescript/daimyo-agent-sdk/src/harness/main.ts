/**
 * The harness image entrypoint (spec §6.3): reads the rendered harness
 * config from `DAIMYO_CONFIG` and serves the agent contract on port 8080
 * (`DAIMYO_AGENT_PORT` overrides it for local runs).
 *
 *   bun sdk/typescript/daimyo-agent-sdk/src/harness/main.ts
 */

import { loadConfig } from "../agent.ts";
import { parseHarnessConfig } from "./config.ts";
import { createHarnessAgent, resolveModelLimits } from "./runner.ts";

const config = parseHarnessConfig(loadConfig());
// Each turn checks the sidecar's tool-decision endpoint (§9.4): a bundle with
// a policy other than allow waits for it, and the turn fails if it never answers.
// omp is told each alias's window and output cap before its driver writes models.yml; a
// gateway that does not answer leaves them unknown rather than failing the pod.
const agent = createHarnessAgent({ config, modelLimits: await resolveModelLimits(config) });
const port = Number(process.env["DAIMYO_AGENT_PORT"] ?? "8080");
await agent.serve("0.0.0.0", port);
console.error(`daimyo harness ${config.kind} (${config.model}) serving on :${port}`);

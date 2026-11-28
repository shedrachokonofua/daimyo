/**
 * The Strands harness image entrypoint (spec §6.3): reads the rendered harness
 * config from `DAIMYO_CONFIG` and serves the agent contract on port 8080
 * (`DAIMYO_AGENT_PORT` overrides it for local runs).
 *
 *   bun /opt/daimyo/harness/strands/main.ts
 */

import { loadConfig } from "../../sdk/typescript/daimyo-agent-sdk/src/agent.ts";
import { parseHarnessConfig } from "../../sdk/typescript/daimyo-agent-sdk/src/harness/config.ts";
import { resolveModelLimits } from "../../sdk/typescript/daimyo-agent-sdk/src/harness/runner.ts";
import { createStrandsAgent } from "./strands-runner.ts";

const config = parseHarnessConfig(loadConfig());
const agent = createStrandsAgent({ config, modelLimits: await resolveModelLimits(config) });
const port = Number(process.env["DAIMYO_AGENT_PORT"] ?? "8080");
await agent.serve("0.0.0.0", port);
console.error(`daimyo harness ${config.kind} (${config.model}) serving on :${port}`);

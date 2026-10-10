/**
 * The harness image entrypoint (spec §6.3): reads the rendered harness
 * config from `DAIMYO_CONFIG` and serves the agent contract on port 8080
 * (`DAIMYO_AGENT_PORT` overrides it for local runs).
 *
 *   bun sdk/typescript/daimyo-agent-sdk/src/harness/main.ts
 */

import { loadConfig } from "../agent.ts";
import { parseHarnessConfig } from "./config.ts";
import { createHarnessAgent, detectPermissionEndpoint } from "./runner.ts";

const config = parseHarnessConfig(loadConfig());
// The sidecar binds its tool-decision port only when the task carries tool
// permission policies (§9.4); probing once here is what tells the drivers
// whether to install their CLI's permission hook.
const permissionUrl = await detectPermissionEndpoint();
const agent = createHarnessAgent({ config, permissionUrl });
const port = Number(process.env["DAIMYO_AGENT_PORT"] ?? "8080");
await agent.serve("0.0.0.0", port);
console.error(`daimyo harness ${config.kind} (${config.model}) serving on :${port}`);

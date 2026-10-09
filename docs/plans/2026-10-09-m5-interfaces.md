# M5 — Interfaces and Quality Implementation Plan

> Read the M1 plan's Global constraints and Decisions; they still apply. Each task owns the paths listed.

**Goal (spec §21 M5):** A2A facade, MCP, full `daimyoctl`, conformance attestations, TypeScript SDK, canary endpoints, offline evaluation workflow. Local gate: the echo agent is invoked over A2A and over MCP (Streamable HTTP, as Open WebUI would); conformance passes for the Python and TypeScript echo agents and a revision without a passing attestation is not `Ready`; an evaluation workflow compares two config bundle versions by score.

**Spec:** §13.7, §14.2–14.4, §15.3, §20 (Contract row).

## Decisions this plan adds

| # | Decision |
|---|---|
| F1 | A2A facade at `/a2a/{org}/{project}/{agent}`: card from the `stable` revision (one skill per operation, input/output schemas in skill metadata), `message/send` and `message/stream` require a data part `{operation, input}` and create a task (trigger kind `a2a`, idempotency key = A2A `messageId`); `tasks/get`, `tasks/cancel`, `tasks/resubscribe` map to the task; A2A task id = task id; events re-encoded as A2A status-updates with the §13.4 vocabulary. |
| F2 | MCP via `rmcp` Streamable HTTP at `/mcp`, bearer-authenticated like REST, tools exactly §14.3. Tool inputs: `task_create {org, project, agent, operation, input, endpoint?}` etc. `task_events_tail {task_id, after?, wait_seconds≤30}` returns events since `after` (long-poll). Also serve RFC 9728 `/.well-known/oauth-protected-resource` pointing at the org issuers so OAuth-capable clients (Open WebUI "OAuth" mode passes the SSO token through) work. |
| F3 | Attestations table (migration `0006_attestations.sql`): `org_id, image_digest, contract, result (pass/fail), kit_version, principal, created_at`. From M5 the controller requires a passing attestation for `(digest, contract)` before `Ready` (condition reason `AttestationMissing`), gated by server config `require_attestations` (default true; dev config false). |
| F4 | Conformance kit lives in `crates/daimyo-conformance` (new crate, added to the workspace) used by `daimyoctl conformance <image>`: runs the image with Docker, a fake Daimyo API + sidecar with canary secrets, and checks every item in §13.7; exit code 0 only on all-pass; `--attest --server … --org …` posts the attestation. |
| F5 | TypeScript SDK `sdk/typescript/daimyo-agent-sdk` (Bun/Node ≥ 22, ESM, published name `daimyo-agent-sdk`): same surface as Python (agent app, operations, emitter, blocked, cancel, env, sandbox/artifact/agent-call clients, job mode) + adapters: `fromPiOmp`, `fromCodexExecJson`, `fromClaudeStreamJson` mapping their JSON event streams to the §13.4 vocabulary. |
| F6 | Offline evaluation: example `Workflow` `evaluate` (`deploy/examples/evaluate.yaml`) with input `{dataset, agent, operation, evaluator, endpointA, endpointB}`; `map` over dataset rows (JSONL read by a `dataset-reader` job operation), tasks both endpoints and the evaluator, outputs per-row scores; `daimyoctl eval compare <workflow-run>` prints mean score per fingerprint. Endpoint selection per task uses `CreateTask.endpoint`. |

## Task A — A2A facade and MCP

**Owns:** `crates/daimyo-api/**` (new modules `a2a_facade`, `mcp`), additive engine queries if needed.
**Tests:** A2A client (`daimyo-a2a`) against the facade gets Started/Event/Terminal for the echo agent; cancel/resubscribe map; MCP `tools/list` matches §14.3 exactly; `task_create` + `task_events_tail` drive a task to `succeeded`; unauthenticated MCP → 401 with `WWW-Authenticate` resource metadata.

## Task B — Conformance and attestations

**Owns:** `crates/daimyo-conformance/**` (new), `bins/daimyoctl/**` (`conformance`), attestations API route + store module + controller gating (`daimyo-config` additive).
**Tests:** conformance passes for `examples/echo-agent`; a deliberately broken agent (`examples/broken-agent`: leaks an env secret, ignores cancel) fails with the specific checks named; controller marks a revision not Ready without a passing attestation.

## Task C — TypeScript SDK

**Owns:** `sdk/typescript/**`, `examples/echo-agent-ts/**`.
**Tests:** bun test parity with the Python SDK tests; adapters unit-tested on recorded JSON streams (fixtures for Codex `exec --json`, Claude Code `stream-json`, pi/omp); `daimyoctl conformance` passes for the TS echo agent image.

## Task D — Full daimyoctl, canary, offline evaluation

**Owns:** `bins/daimyoctl/**` (remaining §14.4 commands not yet present, `eval compare`), `deploy/examples/**`, `examples/dataset-reader/**`, `examples/score-evaluator/**`, canary end-to-end test.
**Tests:** canary weight 100 routes all new tasks to the canary revision and 0 none (integration); the evaluation workflow over a 5-row dataset produces scores for two bundle versions and `eval compare` prints both.

## Local M5 gate

`scripts/e2e-m5.sh`: kind; echo agent invoked via A2A (`daimyo-a2a` client) and via MCP (`npx @modelcontextprotocol/inspector --cli` or an rmcp client) → `succeeded`; conformance for Python and TS echo images → pass + attestation recorded; an unattested image revision stays not Ready; evaluation workflow completes and `eval compare` prints two fingerprints with scores.

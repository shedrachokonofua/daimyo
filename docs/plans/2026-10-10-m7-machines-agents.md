# M7 — Machines, Declarative Agents, Outcomes Implementation Plan

> Uses post-rename vocabulary: **task** (was run), **approval** (was human task). Read the M1 plan's Global constraints. Edit locally; build and test only via `scripts/remote.sh` in a per-agent worktree and remote dir; pathspec commits; full gate incl. `SQLX_OFFLINE=true cargo build --workspace --all-targets` before every push.

**Spec:** §6.3 (declarative agents), §6.4 (outcomes), §9.1 `mcp` grant (landed separately), §11b (machines), §21 M7 row.

## Decisions

| # | Decision |
|---|---|
| Y1 | Machines live in a new crate `daimyo-machine` with its own store module and migration; the launcher gains `MachineBackend` methods (`ensure_pvc`, `start_machine`, `stop_machine`, `snapshot`, `clone_from_snapshot`, `port_forward`) on `KataPodBackend`. |
| Y2 | Machine pod: init container `machine-root` (privileged inside the Kata guest) that mounts `overlay(lower=/image-root, upper=/disk/upper, work=/disk/work)` and pivots into it, then execs `/sbin/init`; the class image ships `/image-root` as a full Ubuntu rootfs with systemd, sshd, Docker, and the TS SDK harness runner. |
| Y3 | SSH tunnel: `GET /v1/machines/{id}/tunnel?port=22` upgrades to WebSocket; the server opens a Kubernetes port-forward stream to the pod and pipes bytes. `daimyoctl machine tunnel` is a stdio↔WebSocket bridge usable as `ProxyCommand`. |
| Y4 | Port URLs: one Gateway/Caddy wildcard route `*.m.daimyo.home.shdr.ch` → daimyo-api; the API parses `<name>-<port>` from Host, authorizes `machine::connect` (cookie or bearer), and reverse-proxies HTTP/WebSocket over a port-forward. |
| Y5 | Declarative harness images: `daimyo-harness-claude-code`, `daimyo-harness-codex`, `daimyo-harness-omp`, built in CI from `harness/<kind>/Dockerfile` on the TS SDK (`sdk/typescript`), digests recorded in the server config and pinned into revisions at compile time. |
| Y6 | Outcome grader default: a built-in `grader` harness agent per org (claude-code harness, `sonnet` alias, fixed system prompt that returns `{passed, criteria}` JSON against the rubric). |

## Task A — Declarative harness agents

**Owns:** `daimyo-types` (`AgentSpec.harness`, `HarnessSpec`), `daimyo-config` (compile harness → revision: image digest from server config, rendered harness config JSON into the config bundle, `promptTemplate`/`outputSchema` per operation, default `ask` op), `harness/**` (three images), TS SDK harness runner (`sdk/typescript/src/harness/`), CI image jobs.
**Tests:** CRD round-trip of the §6.3 example; compile produces a Ready revision with digest + hash; changing the system prompt bumps the revision; `image`+`harness` → `HarnessAndImage`; harness runner unit tests per kind with recorded CLI streams; integration with FakeBackend serving the harness runner in-process against a fake model endpoint.

## Task B — Outcomes

**Owns:** `daimyo-engine` (`outcome` on CreateTask/SendMessage; grader loop: grader task with fresh context, feedback as next turn or re-task with `input.feedback`, `maxIterations`, verdict → `succeeded` or `failed/outcome`, grades in the task view), `daimyo-api`/MCP/CLI surfaces (`--rubric file.md`), built-in grader agent provisioning.
**Tests:** pass on first grade; fail→feedback→pass; exhaust iterations → failed/outcome; grader spend counted in the budget; session turn with outcome uses the same pod.

## Task C — Machines core

**Owns:** `crates/daimyo-machine/**`, migration, store, `MachineClass` CRD, launcher machine methods (Y1, Y2), API routes (create/list/get/delete/stop/resume/fork/snapshots/keys), Cedar `machine::*`, quotas, auto-stop loop, `deploy/images/machine-ubuntu/**`, CI image.
**Tests:** manifest snapshots (overlay init, PVC, sshd, no SA token, kata); lifecycle state machine; quota; fork creates a PVC from a VolumeSnapshot (fake kube); auto-stop.

## Task D — Machine access

**Owns:** tunnel WebSocket + port-forward (Y3), port URL proxy (Y4), `daimyoctl machine ssh|scp|tunnel|expose`, `machine prompt` (task whose backend is the machine: exec the harness runner inside the running machine via the sidecar, events streamed), MCP `machine_*` tools.
**Tests:** tunnel byte round-trip over a fake port-forward; Host parsing and authz; `machine prompt` emits events through the existing task pipeline.

## Gate (aether)

`scripts/e2e-aether.sh --m7`: the §21 M7 acceptance list, plus a `researcher` CR applied with `kubectl` answering in a session over MCP, and an outcome run iterating to pass.

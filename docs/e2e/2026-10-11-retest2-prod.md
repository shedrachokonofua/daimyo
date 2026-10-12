# Campaign 2 re-test, prod re-verification (area prod-r2)

Date: 2026-10-11/12 (UTC 02:46 to 03:07). Venue: prod org `qa`, project `qa`, principal `user:service-account-daimyo-smoke`.
Prod build: server image `daimyo-server@sha256:1fc277da…`, which is `fb7f18a` (tag `campaign2-fixes-3`). Verified with `docker buildx imagetools inspect`.
Models: none used (echo, rubric-grader and sandbox-shell images only). Tokens from `/tmp/daimyo-token.sh`, never printed.
CRs created in `org-qa` with labels `daimyo.shdr.ch/instance: daimyo` and `daimyo.shdr.ch/campaign: e2e`, all prefixed `p-r2-`.

## Results

| ID | Result | Evidence |
|---|---|---|
| L3-01 | PASS | Parent task `01M4Q0MJXA96CH4Y08MY05KJTC` (`p-r2-caller-out.say`, outcome grader `p-r2-grader.grade`) cancelled while its grader `01M4Q0N046CPY8Q7YVH272THN2` was `admitted`. Both `canceled` at the first poll after the cancel (under 1 s). Parent `failureMessage` "canceled by user:service-account-daimyo-smoke"; grader "parent task … ended canceled". |
| L3-02 | PASS | Session `01M4Q0K2DGCSE8N0TH1XQ0RCC5` (`p-r2-caller-out`, default lifetime, `maxLifetime` 604800). Turn task `01M4Q0K2Q0F1W4CC6VCFNGVCJP` `succeeded`, grades `[1: passed]`, grader `01M4Q0KQCD1G7NGHWX4RWD90MR`. |
| L3-02 (note) | n/a | My first session turn `01M4Q0DB6YY787WCFDCRKA5NE2` on `p-r2-echo-s` failed `agent_error`, "the grader was not admitted: p-r2-grader.grade is not in this agent's calls". That was my CR (no `calls`), and the refusal is correct. Not a defect. |
| O3-01a | PASS | Durable `p-r2-dur` (`durability: {onLost: resume, maxResumes: 1}`), task `01M4Q0Q7CP5J734FMH0P56HK2T`. The 2/2 Ready pod was deleted. The replacement was 0/2 Pending and was deleted at once. Task `lost` in 2.2 s, `failureMessage` "the relaunch of the task failed to start: … disappeared before it became ready". Holds no slot. |
| O3-01b | PASS | Task `01M4Q0R335JMP2G59GRM4CGX6F` (running, `sleepMs` 150 000). Cancel, then delete its pod. `canceled` in 1.3 s, "canceled by user:…". |
| O3-01 (note) | n/a | Task `01M4Q0NMN5ZS3ETP5BMCW4NHWK`: its pod was deleted at 0/2 Running, before it was Ready. It settled `failed/start` in 2.3 s ("disappeared before it became ready"). That is a launch failure, not a resume, so it is not a defect. |
| N3-01 | PASS | Task `01M4Q11YHS6B5273JMMAE6X244` on `p-r2-mem` (write mount on `p-r2-mem`, plus an s3 grant `<self>home/` write). From the agent container, via the sidecar S3 port 15007: GET, PUT, DELETE and LIST under `memory/p-r2-mem/` all return **403 AccessDenied**. Files written to `/memory/p-r2-mem/synced.md` and `/memory/p-r2-usr/user-doc.md`, then `/daimyo-sidecar memory-sync` returned `{"mounts":2,"uploaded":2,"versions":2,"refused":0}`. `memory_versions` has a v1 row for each (author `task:qa/qa/p-r2-mem/01M4Q11Y…`, task_id set). |
| N-D9 | FAIL (partial) | Query repro PASS: `GET /v1/memory-stores/p-r2-mem/versions?org=qa&path=a%2e%2e/x.md` → 422 "a document path is not percent-encoded". `…/memories?path_prefix=a%2e%2e/x.md` → 422 (same). **Original repro still fails:** `PUT /v1/memory-stores/p-r2-mem/memories/a%2e%2e/x.md?org=qa` → **200**, version 2, stored as `a../x.md`. `PUT …/a%2Eb.md` → 200, stored as `a.b.md`. `PUT …/a%2fb.md` → 422 (correct). Expected 422 for both `%2e` PUTs. |
| N3-02 | PASS | `POST …/projects/qa/agents/echo/operations/say/tasks` with `files:[{prefix:"projects/nonexistent/",path:"pfx"}]` (with Idempotency-Key) → 422 "project nonexistent does not exist in this org". |
| N3-03 | PASS | `prefix: "datasets/"` → 403 policy-denied "the request is not permitted for datasets/". `prefix: "agents/"` → 403 likewise. |
| N3-04 | PASS | Per-user store `p-r2-usr`, written by task `01M4Q11Y…`. `memory_versions.namespace` = `users/service-account-daimyo-smoke`. `GET /v1/memory-stores/p-r2-usr/memories?org=qa&user=service-account-daimyo-smoke` → `user-doc.md`, namespace `users/service-account-daimyo-smoke`, author `task:qa/qa/p-r2-mem/01M4Q11Y…`, taskId `01M4Q11Y…`, sessionId null. |
| G3-01 | PASS | Sandbox `01M4Q1538JYRHGEDA27R7QRVHM` (class `p-r2-shell`, ttl `1m`). `deleted` at about 58 s. Outbox `daimyo.sandbox.v1`: creating 03:05:30, ready 03:05:34, deleting 03:06:34, deleted 03:06:34. **No `failed` event.** |
| J3-01 | PASS | `audit` rows: `attestation::write` on `orgs/qa` (decision row) and `orgs/qa/attestations/<id>` (ids `01M4Q084HM0WT5M8CWGJ0PAF8S`, `01M4Q17CM4EQ8SMEQ3M0SSZVN8`). |
| I3-01 | PASS | Agent `p-r2-gate` (fake digest `sha256:1bc92e1e…`, throwaway manual pass attestation `01M4Q17CM4EQ8SMEQ3M0SSZVN8`). Ready=True Valid. Revoked at 03:06:4x. CR `Ready=False AttestationRevoked` within 3 s. |
| H3-01 | PASS | `GET /v1/openapi.json`: 81 operations carry `bearer` security; 0 lack 401 or 403. Includes the M7/M8 memory, memory-dream, file, schedule and script-call operations. |
| MCP coercion | PASS | Via `https://daimyo.home.shdr.ch/mcp`: `task_create` with `input` as a JSON-encoded string → admitted, task `01M4Q02C2V29KKDN2SAYGFBTX3`, then `succeeded`. `sessions_list` with `limit: 10.0` → 200 with items. `agent_get` (echo) → `operations: [say]` with `inputSchema` and `outputSchema`. |
| D-A3 | BLOCKED (see P3-01) | Kit run with `daimyoctl:fb7f18a conformance <caller@sha256:50a0d755…> --attest --org qa` (kit config under `~/.cache/daimyo-conf`, qa smoke token). Result: 7 pass, 1 fail. Failing check `stream:relay`: "the agent failed: echo.say returned an unexpected result: {'ok': True}". The **fail** attestation `01M4Q084HM0WT5M8CWGJ0PAF8S` was posted (residue, no delete route). No pass attestation was posted; the caller was never deployed, so the cascade test was not run. |

## New defects

- **P3-01 (major): the conformance kit cannot attest any agent that calls another agent.** The kit's fake API answers every child call with `{"ok": true}` regardless of the callee's output schema (`crates/daimyo-conformance/src/fake.rs:190`, `bins/daimyo-sidecar/src/conformance.rs:199`). The caller example requires `echo` in the child result, so its `relay` op fails `stream:relay` and the attestation is `fail`. Repro: the D-A3 command above. Consequence: no calling agent can pass the gate in any org, so D-A3 and all cascade behaviour are untestable in prod.
- **P3-02 (minor, residual of N-D9): the wildcard memory PUT still decodes `%2e`.** Repro: `PUT /v1/memory-stores/p-r2-mem/memories/a%2e%2e/x.md?org=qa` → 200, stored as `a../x.md`. The query-parameter routes are fixed (422), but the document route is not. `validate_path` does not catch `a..` because it is a legal segment after decoding. Expected 422.
- **P3-03 (minor): an invalid s3 grant prefix is reported as a model-gateway failure.** Grant `s3: {prefixes:[{prefix:"agents/<self>/home/"}]}` produced `failed/start`, "preparing launch grants failed: minting grants: **model gateway request failed**: grant s3home: prefix \"agents/agents/p-r2-mem//home/\" is not a valid object prefix". The text names the wrong subsystem. `<self>` expands to `agents/<agent>/` (with a trailing slash), which the spec section 9.1 text ("`agents/<agent>`") does not say. The working prefix was `<self>home/`.

## Observations (not filed)

- `GET …/memories?path=a%2e%2e/x.md` ignores the unknown `path` parameter and returns 200 with the full listing. The listing's parameter is `path_prefix`.
- The S3 proxy on port 15007 is not listening unless the task has an s3 grant (connection refused otherwise). The N3-01 probe needed the grant.
- `GET /v1/sessions/{id}/events` is an SSE stream; a plain HTTP client hangs on it.

## Core checks

- Passed: L3-01, L3-02, O3-01 (a, b), N3-01, N3-02, N3-03, N3-04, G3-01, J3-01, I3-01, H3-01, MCP coercion. Passed count: 12 of the 14 rows (N-D9 FAIL, D-A3 BLOCKED).
- Failed: N-D9 (original PUT repro).
- Blocked: D-A3.
- Not run: any metrics port-forward (port 19121 was not needed).

## Cleanup

- CRs deleted by name in `org-qa`: agents `p-r2-echo-s`, `p-r2-grader`, `p-r2-dur`, `p-r2-mem`, `p-r2-caller-out`, `p-r2-gate`; SandboxClass `p-r2-shell`; Policy `p-r2-smoke-sandbox`. `kubectl get … | grep p-r2` shows nothing.
- Memory stores deleted (204): `p-r2-mem`, `p-r2-usr`. Their documents went with them. Residue: `a../x.md` and `a.b.md` lived in `p-r2-mem` and are gone with the store.
- Sandbox `01M4Q1538JYRHGEDA27R7QRVHM` expired and deleted.
- Sessions closed (200): `01M4Q0DAVWAQKKG710GSK4M1G0`, `01M4Q0K2DGCSE8N0TH1XQ0RCC5`.
- Tasks: all terminal. `01M4Q11YHS6B5273JMMAE6X244` succeeded on its own.
- Pods in `qa-tasks`: none left.
- Left in prod (no delete route): attestation `01M4Q084HM0WT5M8CWGJ0PAF8S` (kit, `fail`, caller `sha256:50a0d755…`); attestation `01M4Q17CM4EQ8SMEQ3M0SSZVN8` (manual, fake digest, **revoked**); audit, outbox and ledger rows.
- Local: the copy of the kubeconfig and the agent YAML under `~/.cache/daimyo-conf/p-r2` were deleted, as were `/tmp/p-r2*` and `/tmp/caller-agent.yaml`.

cleanup: done, except the residual attestations listed above.

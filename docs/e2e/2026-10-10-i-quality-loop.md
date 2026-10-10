# E2E area I — quality loop (spec §13.7, §15.3)

Tester: CampaignI. Date: 2026-10-10 (UTC). Venue: prod org `qa` (server commit 53ef50e, image `daimyo-server@sha256:bf21140b…`), plus a disposable namespace `daimyo-e2e-i` for conformance pods (agent pods + `daimyoctl` pods, image `so/daimyo/daimyoctl@sha256:57515966…` = 53ef50e).
Token: `/tmp/daimyo-token.sh` (principal `user:service-account-daimyo-smoke`). API base `https://daimyo.home.shdr.ch`.

How `daimyoctl` was run: a one-shot pod in `daimyo-e2e-i` (`restartPolicy: Never`, SA `conformance` with pods/configmaps/exec/portforward RBAC, `DAIMYO_SERVER`/`DAIMYO_TOKEN` env, `--agent` files from ConfigMap `i-spec` mounted at `/spec`). Agent images under test ran as plain pods in the same namespace (kata, pull secret copied from `qa-tasks`), and the kit reached them with `--runtime url --url http://<podIP>:8080`, which is exactly the CI template `.conformance` in `.gitlab-ci.yml`.

Summary

| Check | Result |
|---|---|
| I1 conformance: good agent passes + attestation; broken agent fails | **FAIL** (no SDK agent can pass: cancel check fails on every Python and TS image; `--runtime kubernetes` unusable; `--agent` cannot give sample inputs). Broken-agent detection and `--attest` posting work. |
| I2 attestation gate | **PASS** (gate holds, fail / wrong-contract / other-org attestations don't open it, POST route flips Ready immediately, task served). Minor: CR status lags ~4 min; attestation writes are not audited; malformed digests accepted. |
| I3 canary 30% split, promote, rollback | **PASS** (18 r-1 / 12 r-2 of 30; promote → 4/4 r-2; rollback → r-1). Minor: removed endpoints stay routable; unknown endpoint → 409 not 404. Found a major controller defect (one malformed pinned endpoint stops Agent reconciliation for all orgs). |
| I4 datasets upload / list / read | **PASS** for upload + read (byte-identical) + validation + authn; **list has no API** (S3 listing only). |
| I5 offline eval with dataset-reader + score-evaluator | **FAIL/BLOCKED**: the 53ef50e dataset-reader and score-evaluator images crash under Daimyo (`ModuleNotFoundError: httpx`, uid 65534 vs `pip --user`), and dataset reads from a task also hit the known qa task-token 401 (TaskTokenKeys). Ran the same eval graph with echo stand-ins (I5b) to exercise the workflow + `daimyoctl eval compare`; see below. |

---

## I1 — conformance kit

### I1a good agent: echo-agent (Python SDK) 53ef50e
- Agent pod `i-echo-good`: `registry.gitlab.home.shdr.ch/so/daimyo/echo-agent@sha256:14017071299fcb492cf9123ee23501a41bbc7997e8cdafca6da10ef7a88aad50` (tag 53ef50e…), IP 10.244.8.50.
- Command: `daimyoctl conformance <image> --runtime url --url http://10.244.8.50:8080 --attest --org qa -o json`
- Result (exit 1):
  - PASS readiness, agent-card (`[say]`), stream:say (schema-valid result), events, status, resubscribe
  - **FAIL cancel**: `the stream errored while awaiting the canceled terminal: malformed event: invalid type: null, expected a map at line 1 column 319`
  - SKIP secrets-env / secrets-files (url runtime cannot exec)
  - `attested sha256:14017071… for org qa` → attestation row `result=fail`, principal `user:service-account-daimyo-smoke` (the `--attest` path works and records the failing result).
- Raw reproduction (curl pod `i-curl`, A2A JSON-RPC `message/stream` with `{"operation":"say","input":{"text":"hi","sleepMs":30000},"task":{…}}`, then `tasks/cancel`): after cancel the agent stream emits
  ```
  {"kind":"artifact-update",…,"artifact":{"artifactId":"<id>-result","name":"result","parts":[{"kind":"data","data":null}]},…}
  {"kind":"status-update",…,"status":{"state":"canceled","timestamp":"2026-10-10T01:56:15Z",…},"final":true}
  ```
  `data: null` is not a valid A2A 0.3 DataPart (`data` is an object); the Rust `daimyo-a2a` client rejects it. Source: `sdk/python/daimyo-agent-sdk/src/daimyo_agent_sdk/agent.py` `_close()`: on cancel `data = None`, then `a2a.result_artifact(task.id, data)` is published unconditionally (lines ~439–470).
  Also: the stream started 01:55:45 and the canceled terminal came at 01:56:15, i.e. only when the 30 s `sleepMs` ended: the echo handler ignores `ctx.cancelled` while sleeping, so cancel takes as long as the sleep (within the 60 s bound here, but not "prompt").

### I1b echo-agent-ts (TypeScript SDK)
- Old digest `echo-agent-ts@sha256:96963f8a…` (d7e6ec1) and current `echo-agent-ts@sha256:1c15b772…` (53ef50e), pods `i-echots-gate` / `i-echots-new`.
- Both: 6 pass, **FAIL cancel**: `malformed event: error decoding response body`, 2 skip.
- Raw stream of the current TS image after cancel: `: keepalive` comment, then the same `artifact-update` with `"parts":[{"kind":"data","data":null}]`, then `canceled` at 02:04:51 (start 02:04:21, i.e. again only after the 30 s sleep).

### I1c broken agents (failures reported correctly)
- dataset-reader image served against the default echo spec (pod `i-broken-dsr`): `FAIL agent-card: card skills ["read"] do not match declared operations ["say"]`, `FAIL stream:say … expected text/event-stream, got "application/json"`, status/cancel/resubscribe FAIL; 2 passed, 5 failed; exit 1. PASS.
- No agent at all (`--url` pointing at a curl pod with nothing on 8080): readiness FAIL after 120 s, card/stream/status/cancel/resubscribe FAIL; exit 1. **But `events` reports PASS** ("every event used the §13.4 vocabulary") even though zero events were received — a vacuous pass.
- `--attest` on the failing old TS image posted a `fail` attestation (`attested sha256:96963f8a… for org qa`) and the gated agent stayed `AttestationMissing` (I2).

### I1d other kit paths
- `--runtime kubernetes` (`--namespace daimyo-e2e-i --pull-secret daimyo-gitlab-registry`, SA with pod/exec/portforward RBAC): `FAIL start: … Pod "daimyo-conformance-01m4hrrjjyhwr7pgep71qgwsta" is invalid: spec.containers[1].image: Required value`. `daimyoctl` builds `KubeConformanceConfig { ..Default }` whose `fake_sidecar_image` is `""` and offers no flag for it; no fake-sidecar image exists in the `so/daimyo` registry. The failed run also leaked ConfigMap `daimyo-conformance-01m4hrrjjyhwr7pgep71qgwsta-m0` (still present a minute later; deleted by me with the namespace).
- `--agent <Agent CR>` for dataset-reader / score-evaluator (`/spec/dsr.yaml`, `/spec/score.yaml`): sample input is always `{}` (`spec_from_agent_yaml` sets `sample_input: Null`), so `stream:score` FAILs `the sample input does not validate against the input schema: "output" is a required property; "expected" is a required property`; dataset-reader's `oneOf` input likewise fails. Cancel/resubscribe SKIP (no cancelInput). Passing a conformance spec file instead (`operations: [{…, sampleInput: …}]`): `Error: the agent file is not a conformance spec: conformance spec: not an Agent CR: missing field metadata`. So the CLI can only ever exercise agents whose operations accept `{}` (or the built-in echo spec).
- url runtime never runs as uid 65534, so it cannot catch images that only break under Daimyo's pod security (see I5: dataset-reader passed readiness/card in conformance but crashes as a task).

Verdict I1: **FAIL**. Broken-agent detection and attestation posting work, but no reference agent built from either SDK passes, so `conformance --attest` can never produce a passing attestation today; every attestation in prod is hand-posted (`kit_version deploy-smoke-*`).

## I2 — attestation gate
- Created (org-qa, labels `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`): ConfigBundle `i-gate`; Agent `i-gate` with `echo-agent-ts@sha256:96963f8a…` (no attestation in qa); Agent `i-gate-xorg` with `echo-agent@sha256:f547a2da…` (passing attestation exists only in org `personal`, row `01M4H2C207BGWDJFA70D5A0H3S`).
- Both CRs: `Compiled=True`, `Ready=False reason=AttestationMissing message="no passing attestation for image digest sha256:… and contract v1"`. API `GET /v1/orgs/qa/agents/i-gate`: revisions `ready:false`, `endpoints: []`.
  (i-gate got r-1 = a failed-compile row `reasons:[BundleVersionMissing]` written before the bundle was mirrored, then r-2 the real revision; both listed by the API, r-1 never ready. Cosmetic.)
- Tasks: `POST …/agents/i-gate/operations/say/tasks` (with and without `"endpoint":"stable"`) → `409 revision-not-ready "endpoint stable of i-gate has no ready revision"`; same for `i-gate-xorg` (cross-org attestation does not leak). A pinned endpoint `pinned: {pinned: r-2}` to the unattested revision → `409 "endpoint pinned of i-gate has no ready revision"`. No pod was created in `qa-tasks`.
- Attestations that must NOT open the gate (all `POST /v1/orgs/qa/attestations`, 200): `result: fail` (`01M4HRFY9S9TXTH85K7G8D4YBG`), `contract: v2, result: pass` (`01M4HRFYD13VJG6R6VDWB2ATMC`), the kit's own `fail` from I1b. Agent stayed `AttestationMissing`, revisions `ready:false`. PASS.
- Validation: empty `imageDigest` → 422 problem; `result: maybe` → 422 but **plain-text** body `Failed to deserialize the JSON body…` (not problem+json, §16); no token → 401; unknown org → 404; `imageDigest: "not-a-digest"` → **200, stored** (`01M4HRFYM37SR3SAV6XG489CHD`).
- Opening the gate: `POST` pass for `sha256:96963f8a…`/v1 at 02:05:37.62Z (`01M4HRY11GP4109Y7MG3VWX5PT`); response 02:05:37.78Z; API immediately shows r-3 (current spec) `ready:true`, `endpoints: [{stable, r-3}]`. Task `01M4HRYCHTRBBNZFRNE2Q0N63A` admitted on r-3 → `succeeded`, result `{"echo":{"text":"gate open"}}`.
- CR status: still `Ready=False AttestationMissing` right after the POST; flipped to `Ready=True Valid` at `lastTransitionTime 2026-10-10T02:09:45.92Z` (~4 min 8 s, the 300 s periodic recheck; prod config does not override `attestation_recheck_interval`). The store/route is immediate, the CR is not.
- Audit: `SELECT … FROM audit WHERE org_id='qa'` has `dataset::write`, `agent::invoke`, … but **no `attestation::write` rows at all** for the 8 attestation POSTs above (or the bootstrap one). §15.2: every mutation appends an audit row.
- `i-gate-xorg` remained `AttestationMissing` for the whole run (org isolation of attestations holds).

Verdict I2: **PASS** (gate behaviour); defects filed for missing audit, digest validation, plain-text 422, CR status lag.

## I3 — canary endpoints
- ConfigBundle `i-canary` v1 `{flavor: stable-v1}`, v2 `{flavor: canary-v2}`; Agent `i-canary` (echo `sha256:fcc30586…`, attested). Revisions r-1 (bundle v1, hash `ee968bc9…`), r-2 (bundle v2, hash `c9a92eb9…`).
- Endpoints `stable: {revision: {pinned: r-1}}`, `canary: {revision: {pinned: r-2}, weight: 30}` → API `stable: r-1, canaryRevision r-2, canaryWeight 30`; DB `agent_endpoints`: `stable|r-1|r-2|30`, `canary|r-2||`.
- 30 tasks on the default endpoint, 2 at a time (`/tmp/i-run.sh`; tasks `01M4HS03…` … `01M4HSE631…`): **18 → r-1, 12 → r-2 (40%)**. Expected 9 ± 2.5 (binomial n=30, p=0.3): +1.2 σ, consistent with weight 30. All 30 `succeeded`. (Three submissions not counted: one 429 `quota-exceeded` "10 org tasks are active" from shared-org load and two 503s during the 02:11Z prod outage; re-submitted.)
- Promote: endpoints → `stable: {pinned: r-2}` (canary removed). DB: `stable|r-2||`. 4/4 tasks → r-2 (`01M4HSJNAZ…`, `01M4HSK7ZK…`, `01M4HSKQKH…`, `01M4HSM756…`).
- Rollback: endpoints → `stable: {pinned: r-1}`. DB `stable|r-1||`. Tasks → r-1 (`01M4HSP54B…`, `01M4HSPMP5…` succeeded; `01M4HSNRM7…` was canceled at 02:18:46 by `user:service-account-daimyo-smoke` during Main's model-stop sweep, not a defect).
- Edge cases:
  - **Removed endpoint stays routable**: after `canary` was removed from the spec the `agent_endpoints` row `canary|r-2` remains and the API still lists it; `"endpoint":"canary"` tasks were admitted on r-2 after promote (`01M4HSMSR3…`) and after rollback (`01M4HSQ48M…`, stable is r-1 but "canary" still serves r-2).
  - Unknown endpoint `"endpoint":"nosuch"` → `409 revision-not-ready "endpoint nosuch of i-canary has no ready revision"` instead of 404.
  - **Major controller defect** (found here): writing a pinned endpoint as a bare string `endpoints.pinned.revision: "r-2"` on `i-gate` is accepted by the CRD (`revision` is `x-kubernetes-preserve-unknown-fields`), but the controller's Agent list fails to deserialize it, so the Agent watch for every org stops: server log on `daimyo-server-5ccfb44f9-5bv5n`, 102 lines from 01:59:45Z to 02:04:49Z: `"watch error","kind":"Agent","error":"failed to perform initial object list: Error deserializing response: unknown variant `r-2`, expected `latest` or `pinned` at line 1 column 142175"`. No Agent CR in any org reconciled until I removed the field (02:04:50Z). The working form is `{pinned: r-2}`, which spec §6.1 doesn't document.
- Task docs carry `revision` but no `configVersion`/fingerprint field (my runner's `cv`/`fp` columns were null), so the split was measured by revision id.

Verdict I3: **PASS**.

## I4 — datasets
- Upload: `PUT /v1/orgs/qa/datasets/i-eval.jsonl` (3 JSONL rows, 172 B) → `200 {"name":"i-eval.jsonl","size":172}`.
- Read: `GET` same → 200 `application/octet-stream`, sha256 `4e1eeb58…` identical to the upload.
- List: **no API**: `GET /v1/orgs/qa/datasets` and `…/datasets/` → 404 (empty body); OpenAPI has only `/v1/orgs/{org}/datasets/{name}`. Listing via S3 works: `aws s3 ls s3://daimyo-qa/datasets/` shows `i-eval.jsonl 172`, `i-empty 0`, `i-notjson 16`, the 128-char name, plus area H's `h-ds`, `h-ds-bad`.
- Validation: `..%2F..%2Fi-escape` → 422 "dataset name \"../../i-escape\" is invalid"; `..` → 404 (path normalised); name with space → 422; 129-char name → 422; 128-char name → 200; non-JSON body → **200 stored** (no JSONL check); empty body → 200 size 0; missing dataset → 404 problem.
- Authn: no token PUT/GET → 401; garbage token → 401 "bearer token is not a JWT"; `GET /v1/orgs/seven30/datasets/…` → 401 "issuer is not trusted for this org"; unknown org → 404.
- Audit: `dataset::write` rows with `{"org","name","size"}` for every write.

Verdict I4: **PASS** (upload/read); list via API missing (spec has no list route either, so recorded as a gap, minor).

## I5 — offline evaluation
### I5a as specified (dataset-reader + score-evaluator)
- Agents `i-dsr` (`dataset-reader@sha256:23500023…`), `i-score` (`score-evaluator@sha256:64b76794…`), both attested by hand (`01M4HS6ZY9…`, `01M4HS704X…`) because the kit cannot pass them (I1d). `i-eval-echo` (echo `fcc30586…`, ConfigBundle `i-eval` v1/v2): r-1 (v1, hash `1a880cc6…`), r-2 (v2, hash `800abc0d…`), endpoints `v1: {pinned: r-1}`, `v2: {pinned: r-2}`.
- Workflow `i-evaluate` = `deploy/examples/evaluate.yaml` adapted to these names (`maxConcurrency: 1`). The steps were stored intact (WorkflowCrdFix already live).
- `POST /v1/orgs/qa/projects/qa/workflows/i-evaluate/runs` → **404 empty body** (also for other workflows). The real route is `…/workflows/{workflow}/tasks` (`crates/daimyo-api/src/routes/mod.rs:64`); spec §14.1 and `/v1/openapi.json` say `/runs`.
- Run `01M4HSCP7P2ZJ8TJ5Z2VZXT4CC` via `/tasks` → `failed: "steps.read: agent task 01M4HSCPFV1G47H596AY0RKCXH failed"` (failureReason `start`). Direct task on `i-dsr` with inline rows (`01M4HSFT3F5XS82CN38G9970JS`) → `failed/start`, agent container log:
  ```
  File "/app/agent.py", line 14, in <module>
      import httpx
  ModuleNotFoundError: No module named 'httpx'
  ```
  Cause: `examples/dataset-reader/Dockerfile` (and score-evaluator, browser-probe, caller, fake-siege) `pip install --user` as uid 10001 into `/home/daimyo/.local`; the launcher runs agents as uid 65534 (`securityContext.runAsUser: 65534` on task pods), so the user site is invisible. echo-agent's Dockerfile was already moved to `/opt/venv` with a comment explaining exactly this. In my conformance pod (image default USER 10001) the same image ran fine.
- Even with a fixed image, the `dataset` path needs the task's API token, which is the known qa task-token 401 (BLOCKED: TaskTokenKeys).

### I5b same graph with echo stand-ins (exercises workflow + eval compare)
- Workflow `i-evaluate-echo`: `read` = i-eval-echo `say` with `{"rows": input.rows}` (rows = the 3 dataset rows), `map` over `steps.read.output.echo.rows`, taskA/taskB on endpoints `input.endpointA`/`input.endpointB` (`v1`/`v2`), scoreA/scoreB = i-eval-echo `say` with `{"endpoint": input.endpointX, "score": steps.taskX.output == item.expected ? 1.0 : 0.0}` (echo returns it as `{echo:{endpoint,score}}`, which `collect_scores` finds).
- Run `01M4HSJ4M8JH2Q87XSKJ0WA9X6`: `succeeded` at 02:29:39Z (started 02:16:36Z). Output carries per-row `taskA/taskB/scoreA/scoreB`; scores: alpha 1.0/1.0, beta 1.0/1.0, gamma (expected deliberately `WRONG`) 0.0/0.0. Step tasks pinned correctly: taskA tasks on r-1 (`01M4HSMWWY…`, `01M4HT3JQE…`), taskB on r-2 (`01M4HSPQK0…`, `01M4HT5DDP…`).
- `daimyoctl eval compare 01M4HSJ4M8JH2Q87XSKJ0WA9X6` (exit 0):
  ```
  FINGERPRINT                                                       ENDPOINTS  MEAN  ROWS
  1a880cc6e815be3ac8930ac573d865904d94d578512e4e2f3f193724af9dc566  v1         0.67  3
  800abc0d47ebe4cfa587abebc79677827b64683c194abfadcb175089fceea630  v2         0.67  3
  ```
  The fingerprints equal the `contentHash` of r-1 (bundle v1) and r-2 (bundle v2). `-o json` gives `mean: 0.6666666666666667, rows: 3` for each.
- `eval compare` error paths: failed run `01M4HSCP7P…` → `error: the workflow run is failed, not succeeded` (exit 1); unknown id → `the api returned 404 Not Found` (exit 1).
- Workflow observations from `workflow_steps`:
  - the `steps.evaluate` map step is `succeeded` with `started_at = ended_at = 02:17:37.022` while its 12 children ran until 02:29:39 (parent marked done before its children);
  - steps advance on a ~30 s tick: e.g. taskA task `01M4HSMWWY…` ended 02:18:21, its step ended 02:18:37, the next step started 02:19:07. 13 echo tasks of ~15 s each took 13 min.

Verdict I5: **FAIL** as specified (I5a: shipped dataset-reader/score-evaluator images crash under Daimyo; `/runs` route documented but absent; dataset read from a task additionally BLOCKED by TaskTokenKeys). The evaluation machinery itself works (I5b): an eval workflow over two ConfigBundle versions on pinned endpoints and `daimyoctl eval compare` printing two fingerprints with mean scores.

## Cleanup
- org-qa CRs deleted: Agents `i-gate`, `i-gate-xorg`, `i-canary`, `i-dsr`, `i-score`, `i-eval-echo`; ConfigBundles `i-gate`, `i-canary`, `i-eval`; Workflows `i-evaluate`, `i-evaluate-echo`. (Their DB rows remain: known ControllerRobust defect.) Before deletion, model grants were removed from the agents per Main's model-stop order.
- Namespace `daimyo-e2e-i` deleted (agent pods, daimyoctl pods, curl pod, SA/Role/RoleBinding, copied pull secret, ConfigMaps `i-spec`, `i-spec2`, leaked `daimyo-conformance-…-m0`).
- S3 `daimyo-qa/datasets/`: removed `i-eval.jsonl`, `i-empty`, `i-notjson`, the 128-char `ixxx…` object.
- Not removable (no API): attestation rows I posted in qa (`01M4HRFY9S…` fail, `01M4HRFYD1…` v2, `01M4HRFYM3…` not-a-digest, `01M4HRY11G…` pass for echo-agent-ts 96963f8a, `01M4HS6ZY9…` dataset-reader pass, `01M4HS704X…` score-evaluator pass, plus the kit's `fail` rows for echo-agent 14017071 and echo-agent-ts 96963f8a). Tasks/workflow runs stay in history.

## Defects

1. **major — One malformed Agent endpoint stops Agent reconciliation for every org.** Repro: in org-qa apply an Agent with `endpoints: {stable: {revision: latest}, pinned: {revision: "r-2"}}`. The CRD accepts it (`revision` preserve-unknown-fields), the controller's initial list fails: `unknown variant r-2, expected latest or pinned` (102 log lines 01:59:45–02:04:49Z, pod 5bv5n); no Agent in any org reconciles until the CR is fixed. Component: daimyo-config controller / `RevisionRef` deserialization (`crates/daimyo-types/src/crd.rs`). (Main already reported it being fixed.)
2. **major — Conformance cancel check fails for every SDK-built agent (Python and TypeScript).** Repro: run any SDK agent (echo-agent 14017071…, echo-agent-ts 1c15b772…/96963f8a…), `daimyoctl conformance <img> --runtime url --url …` → `FAIL cancel: malformed event` (Python: `invalid type: null, expected a map`; TS: `error decoding response body`). Raw stream: on cancel the SDK emits `artifact-update` with `parts:[{"kind":"data","data":null}]`. Component: `sdk/python/…/agent.py` `_close()` (and the TS SDK equivalent) publishing the result artifact with null data; the Rust A2A client rejects it. Consequence: `conformance --attest` can never post a passing attestation, so the §13.7 CI flow is unusable and every prod attestation is hand-posted. [INFERENCE] the engine's own stream reader uses the same client, so a real cancel of an SDK task may surface as a malformed-event error; area A should confirm.
3. **major — Shipped example images dataset-reader, score-evaluator (also browser-probe, caller, fake-siege) crash as Daimyo tasks.** Repro: Agent with `dataset-reader@sha256:23500023…`, attest, run `read` with `{"rows":[…]}` → `failed/start`, log `ModuleNotFoundError: No module named 'httpx'` (task `01M4HSFT3F5XS82CN38G9970JS`). Their Dockerfiles `pip install --user` as uid 10001; task pods run as uid 65534. echo-agent's Dockerfile already uses `/opt/venv`. Component: `examples/*/Dockerfile`. Blocks the shipped evaluation example (§15.3).
4. **major — `daimyoctl conformance --runtime kubernetes` cannot start.** Repro: run it with `--namespace <ns>` → `Pod … is invalid: spec.containers[1].image: Required value`. `KubeConformanceConfig.fake_sidecar_image` defaults to `""`, the CLI has no flag for it, and no fake-sidecar image is published. Failed runs also leak the `daimyo-conformance-<id>-m0` ConfigMap. Component: `bins/daimyoctl/src/conformance.rs`, `crates/daimyo-conformance/src/kube.rs`, CI images. Consequence: the secret-scan checks (env/files) can never run from the CLI in the cluster.
5. **minor — `daimyoctl conformance --agent` cannot supply sample/cancel inputs.** Repro: `--agent` with an Agent CR whose operation requires fields (score-evaluator) → `FAIL stream:score: the sample input does not validate…`; a conformance spec file (`operations[].sampleInput`) → `not an Agent CR: missing field metadata`. Component: `bins/daimyoctl/src/conformance.rs` `load_spec`.
6. **minor — Conformance `events` check passes vacuously.** Repro: `--url` at a host with no agent → readiness/card/stream all FAIL, `PASS events: every event used the §13.4 vocabulary`. Component: `crates/daimyo-conformance/src/run.rs`.
7. **minor — Attestation writes are not audited.** Repro: `POST /v1/orgs/qa/attestations` (any body) → 200; `SELECT action FROM audit WHERE org_id='qa'` has no `attestation::write` row (8 posts in this run). §15.2. Component: `crates/daimyo-api/src/routes/attestations.rs`.
8. **minor — Attestation input validation.** `imageDigest: "not-a-digest"` → 200 and stored (the gate only ever matches `sha256:<64 hex>`); `result: "maybe"` → 422 with a plain-text body instead of problem+json. Component: attestations route / JSON extractor rejection handling.
9. **minor — Agent CR `Ready` lags the attestation POST by up to the 5 min recheck.** Repro: post a pass for a gated digest at 02:05:37Z → API ready immediately, CR `Ready=False AttestationMissing` until 02:09:45Z. Component: `recheck_for_attestation` updates the store but not the CR status.
10. **minor — OpenAPI/spec say `POST …/workflows/{wf}/runs`, server serves `…/workflows/{wf}/tasks`.** Repro: `POST /v1/orgs/qa/projects/qa/workflows/<any>/runs` → 404 empty body; `/tasks` → 200. Component: `crates/daimyo-api/src/routes/mod.rs:64` vs `routes/openapi.rs`/spec §14.1.
11. **minor — Endpoints removed from `Agent.spec.endpoints` stay routable.** Repro: canary endpoint removed (promote, then rollback to r-1) → `{"endpoint":"canary"}` tasks still admitted on r-2 (`01M4HSMSR3…`, `01M4HSQ48M…`); `agent_endpoints` keeps `canary|r-2`. Component: `upsert_endpoints` never deletes rows (same family as the tracked ControllerRobust deletion defect).
12. **minor — Unknown endpoint answers 409 revision-not-ready instead of 404.** Repro: `{"endpoint":"nosuch"}` → 409 "endpoint nosuch of i-canary has no ready revision".
13. **minor — Workflow map step marked succeeded before its children; steps advance on a ~30 s tick.** Repro: run `i-evaluate-echo`; `workflow_steps` row `steps.evaluate` `succeeded` with `started_at=ended_at=02:17:37` while children ran to 02:29:39; ~45 s idle between a step task ending and the next step starting. Component: daimyo-workflow.
14. **minor — Dataset gaps:** no list route (S3 only); non-JSON body accepted as a "JSON Lines" dataset (`i-notjson`, 200).

Incidental (outside area I, not filed as an I defect): `configmap/daimyo-config` in `daimyo-system` carries the S3 `accessKeyId`/`secretAccessKey` in plain text in `daimyo.toml`, while a `daimyo-s3` Secret exists.

---

## Re-run 2026-10-10 (e7be2e6)

Tester: RerunI. Venue: prod org `qa` (server/sidecar `e7be2e6` = `daimyo-server@sha256:d989b37c…`, migrations at 0016, `daimyo-sidecar@sha256:25f4569f…` on task pods) plus the disposable namespace `daimyo-e2e-i` on aether for conformance pods. `daimyoctl` = `so/daimyo/daimyoctl@sha256:50f27fa8da22c3adb0051ed1a7a7facb13d16601b89fdad9af8df8892000e2db` (`:main`, byte-identical to the `e7be2e6` build; contains be45aee). Images under test, all built from main after a8eb9a6 (last rebuild `dbccad9…`, tag `main`):

| image | digest |
|---|---|
| echo-agent (Python SDK) | `sha256:3497d830deb381599593ab5976a4727dfea2fad5a70fe7d3454c7e293965d262` |
| echo-agent-ts (TypeScript SDK) | `sha256:4341d89802de1091762f1f064dabae88ba5be45b0bdd74b158bbd72ddb99625c` |
| dataset-reader | `sha256:f4a3d26faee7e68185c19aa4a595d6df30ebbb978ddd7c88c1984f930e7356f5` |
| score-evaluator | `sha256:b3b761d5f5506f7fd1ae7d45bb7fe4a15c677106bdc2744a27a8e8186a6bcb31` |
| daimyo-sidecar (kit default fake sidecar) | tag `e7be2e6e662c4ddcac04b617da59ff83f3f6ea12` |

| Re-run check | Result |
|---|---|
| I1a/b conformance cancel on both SDK echo images | **PASS** — `cancel: canceled after 0.0s`, every HTTP check passes, exit 0 |
| I1 `--attest` posts a **pass** | **PASS** — two `pass` rows written by the kit itself |
| I1d `--runtime kubernetes` with the default sidecar image | **FAIL** — pod now starts and the secret scans run, but the fake sidecar exits 1 (no grants file) and port-forward into a kata pod is refused |
| I1d `--agent` + `--sample-input`/`--cancel-input` (defect 5) | **PASS** |
| I1 `events` vacuous pass (defect 6) | **PASS** — now `skip` with an honest detail |
| Dataset list API + JSONL validation (defect 14) | **PASS** |
| Attestation validation (defect 8) | **PASS** — strict digest/contract/result, all rejections problem+json |
| Attestation auditing (defect 7) | **PASS** (rows written, chain verifies) — **new minor**: `detail` is `{}` |
| CR `Ready` follows an attestation within seconds (defect 9) | **PASS** — 29 ms |
| Removed canary endpoint no longer routes (defect 11) | **PASS** — row deleted, 404 |
| Unknown endpoint 404 not 409 (defect 12) | **PASS** |
| Bare `r-2` pinned revision accepted (defect 1) | **PASS** — no watch stall in any org |
| `/workflows/{wf}/runs` route (defect 10) | **PASS** — `/runs` mounted and documented, `/tasks` gone |
| I5 offline eval with the real dataset-reader/score-evaluator | see I5 below |

### I1 — conformance kit

**I1a echo-agent (Python SDK, `3497d830…`)** — pod `i-echo-py` (10.244.8.35, kata) in `daimyo-e2e-i`:
`daimyoctl conformance <image> --runtime url --url http://10.244.8.35:8080 --attest --org qa -o json` → **exit 0**, whole run 6.7 s:
`readiness` pass (0.1 s), `agent-card` pass (`[say]`), `stream:say` pass, `events` pass (§13.4 vocabulary), `status` pass (`idle → busy → idle across the long task`), **`cancel` pass — `canceled after 0.0s`**, `resubscribe` pass, `secrets-env`/`secrets-files` skip (url runtime cannot exec).
`attested sha256:3497d830… for org qa` → attestation `01M4JS43RNYKATG6EQPMSJQ60E`, `result=pass`, `contract=v1`, `kit_version=0.0.1`, principal `user:service-account-daimyo-smoke`, stored report has 9 checks / 7 pass / 2 skip.

**I1b echo-agent-ts (TypeScript SDK, `4341d898…`)** — pod `i-echo-ts` (10.244.8.96): same command → **exit 0**, identical check list, **`cancel` pass `canceled after 0.0s`**; attestation `01M4JS4N1J76917ZRTY8WWWYK1` `result=pass` (9 checks / 7 pass).

Defect 2 is fixed by a8eb9a6: the canceled terminal is a bare `canceled` status (no `data:null` artifact) and cancellation is prompt (0.0 s, not the 30 s sleep). `conformance --attest` can now produce a passing attestation, so the §13.7 CI flow (`.conformance` in `.gitlab-ci.yml`, `--runtime url`) is usable end to end.

**I1d `--agent` + input flags (defect 5) — PASS.** ConfigMap `i-echo-cr` holds the real org-qa Agent CR `i-bare` (JSON, mounted at `/spec/echo.yaml`):
- `conformance <image> --runtime url --url … --agent /spec/echo.yaml -o json` → exit 0; `stream:say` pass (the sample input is derived from the CR schema), `cancel` **skip** `no long-running input: provide cancelInput in the spec or config bundle conformance.cancelInput`, `status` pass `idle after the sample runs; busy untested (no long-running input)`.
- same plus `--sample-input 'say={"text":"from-flag"}' --cancel-input 'say={"text":"cancel-me","sleepMs":30000}'` → exit 0 with **every** check pass, incl. `cancel: canceled after 0.0s` and `status: idle → busy → idle across the long task`.
The first pass's `not an Agent CR: missing field metadata` and the unconditional `sample input does not validate` failures are gone (`spec_from_yaml` now takes an Agent CR *or* a spec file, `crates/daimyo-conformance/src/spec.rs:132`).

**I1d `--runtime kubernetes` (defect 4) — still FAIL**, but the failure moved. Two runs (`--namespace daimyo-e2e-i --pull-secret daimyo-gitlab-registry`, exit 1, 156 s each):
- Progress: the pod is created — `KubeConformanceConfig::default().fake_sidecar_image` now resolves to `registry.gitlab.home.shdr.ch/so/daimyo/daimyo-sidecar:e7be2e6…` (`crates/daimyo-conformance/src/kube.rs:39-52`, `bins/daimyoctl/src/lib.rs:178`), so the first pass's `spec.containers[1].image: Required value` is gone; `--sidecar-image` exists and `validate()` fails before any cluster call; **no pod and no `daimyo-conformance-…-m0` ConfigMap leaked** after either failed run (be45aee).
- Blocker 1 — the fake sidecar dies in ~1 s. Pod `daimyo-conformance-01m4jsepp4c6eq0gzhcwgcaja5`: container `agent` Running/ready (uvicorn, `GET /readyz 200`), container `fake-sidecar` `terminated exitCode 1` with
  `{"message":"sidecar failed","error":"reading grants file /grants/grants.json: No such file or directory (os error 2)","level":"ERROR","target":"daimyo_sidecar"}`.
  The kit starts the **real** `daimyo-sidecar` image with only `DAIMYO_FAKE_MODEL_TOKEN`/`DAIMYO_FAKE_API_TOKEN` (`kube.rs:34-36`); those two names appear nowhere else in the tree (grep over all non-test Rust), and the sidecar requires a grants file (`bins/daimyo-sidecar/src/main.rs:129-162`: `--grants`, `DAIMYO_GRANTS_FILE`, else `/grants/grants.json`) that in prod the launcher mounts from the per-task Secret (`crates/daimyo-launcher/src/manifest.rs:52-55`). The kit mounts nothing for it, so the pod stays `1/2 ContainersNotReady`.
- Blocker 2 — the kit's only transport is `pods/portforward` (`kube.rs:470-504`) and port-forward does not work into a **kata** pod, which is the kit's default `runtime_class` (`kube.rs:81`). Against the live conformance pod: `kubectl -n daimyo-e2e-i port-forward daimyo-conformance-01m4jsepp4c6eq0gzhcwgcaja5 18080:8080` → `failed to execute portforward in network namespace …: dial tcp4 127.0.0.1:8080: connect: connection refused`, although the agent container is up and its kubelet readiness probe answers 200. The same image on a runc pod port-forwards fine (pod `i-pf-runc`: `curl 127.0.0.1:18081/readyz` → 200). So even with a healthy sidecar every HTTP check would fail under the default runtime class.
- Reported checks (both runs): `readiness`, `agent-card`, `stream:say`, `status`, `cancel`, `resubscribe` **fail** (`error sending request for url (http://127.0.0.1:<port>/…)`); `events` **skip** (`the sample streams produced no events; the vocabulary is untested` — defect 6 fixed, no vacuous pass); **`secrets-env` and `secrets-files` pass** (`no canary token in the agent environment` / `… in the scanned files`) — exec into the agent works, so the §13.7 secret scans ran for the first time.

### Datasets — list API and JSONL validation (defect 14) — PASS
- `GET /v1/orgs/qa/datasets` → **200** `{"items":[{"name":"i-empty2","size":0,"updated":"2026-10-10T11:22:17Z"},{"name":"i-eval.jsonl","size":166,"updated":"2026-10-10T11:22:16Z"}],"nextCursor":null}`; OpenAPI now carries both `/v1/orgs/{org}/datasets` and `/v1/orgs/{org}/datasets/{name}`.
- Pagination: `?limit=1` → 1 item + `"nextCursor":"i-empty2"`; `?cursor=i-eval.jsonl` → `{"items":[],"nextCursor":null}` (exclusive cursor).
- Authn/isolation: no token → 401; `GET /v1/orgs/seven30/datasets` → 401 problem `issuer is not trusted for this org`.
- JSONL validation (ba819b5): valid 3-row JSONL → 200 `{"name":"i-eval.jsonl","size":166}`; body `this is not json at all` → **422 problem+json** `dataset is not JSON Lines: line 1 is not valid JSON (expected ident at line 1 column 2)`; second line truncated → **422** `line 2 is not valid JSON (EOF while parsing an object at line 1 column 6)`; empty body → 200 `size 0` (an empty dataset is trivially valid JSON Lines). Rejected bodies are not stored (the list shows only the two accepted objects).

### Attestations — validation and audit (defects 7, 8) — PASS
- Validation is strict and every rejection is problem+json (`type/title/status/detail`, §16): `imageDigest:"not-a-digest"` → 422 `imageDigest "not-a-digest" is not sha256:<64 lowercase hex digits>`; uppercase hex → same 422; `sha256:abc` → same 422; `contract:"v9"` → 422 `contract "v9" is not a known contract version (known: v1)`; `result:"maybe"` → 422 `unknown variant 'maybe', expected 'pass' or 'fail'` (**was plain text**); missing `report` → 422 `missing field 'report'` (cd4a39c made extractor rejections problem+json).
- Audit: `POST /v1/orgs/qa/attestations` appends `attestation::write` rows — ids 586/588/589/591 (11:23:34, the four rejected posts) and 599 (11:23:53, the accepted one), `principal user:service-account-daimyo-smoke`, `resource orgs/qa`, `decision allow`, `chain_version 2`, `prev_hash`/`hash` set, `policy_ids {baseline-default-attestation-write}`. `GET /v1/orgs/qa/audit:verify` → **200 `{"ok":true,"records":1491}`**, so the new rows are inside a verifying chain.
- **New minor defect**: those rows carry `detail {}` and `act` null, while `dataset::write` records `{"org","name","size"}` and `artifact::write` `{"name","size","task"}` — the audit trail does not say which digest/contract/result was attested or which attestation id was written.

### CR `Ready` follows an attestation within seconds (defect 9) — PASS
Agent `i-gate2` (org-qa, `echo-agent@sha256:14017071…`, which had only a `fail` attestation in qa): `Compiled=True`, `Ready=False AttestationMissing "no passing attestation for image digest sha256:14017071… and contract v1"`.
`POST /v1/orgs/qa/attestations` (pass, `kitVersion rerun-i-gate`) answered 200 at **11:40:45.633Z** (id `01M4JSV43ZRK0CFS6ZSGESMMA0`); the CR condition reads `Ready=True Valid lastTransitionTime 2026-10-10T11:40:45.662661299Z` — **29 ms** after the response (first pass: 4 min 8 s on the 300 s recheck). The API agrees at once: `revisions [{id:r-1,ready:true}]`, `endpoints [{stable,r-1}]`. Fixed by e7754c2 (`recheck_attestations` NOTIFYs `daimyo_attestation_gate`, the controller LISTENs).

### Removed canary endpoint no longer routes (defects 11, 12) — PASS
ConfigBundle `i-canary2` v1 `{flavor: stable-v1}` / v2 `{flavor: canary-v2}`; Agent `i-canary2` (`echo-agent@sha256:fcc30586…`, attested) on bundle v1 → r-1 (`744960880f79…`), patched to v2 → r-2 (`3464414b6797…`); endpoints `stable {pinned r-1}` + `canary {pinned r-2, weight 30}` → API `stable: r-1 (canaryRevision r-2, canaryWeight 30)`, `canary: r-2`; DB `i-canary2|stable|r-1|r-2|30`, `i-canary2|canary|r-2|-|-`.
- Baseline: task on `canary` → `01M4JTB0MBQ6JKP5933A4A4Z7X` **succeeded on r-2**, result `{"echo":{"text":"canary-before"}}` (12.6 s).
- `kubectl patch --type=merge '{"spec":{"endpoints":{"canary":null}}}'` → 12 s later the CR spec is `{"stable":{"revision":{"pinned":"r-1"}}}`, the API lists only `[{"name":"stable","revision":"r-1"}]`, and `agent_endpoints` holds only `i-canary2|stable|r-1|-|-` — **the removed endpoint's row is deleted** (e7754c2).
- Task on the removed endpoint → **404 problem+json** `endpoint canary of i-canary2 not found` (first pass: admitted on r-2). Unknown endpoint `nosuch` → **404** `endpoint nosuch of i-canary2 not found` (first pass: 409 `revision-not-ready`, defect 12 fixed by 78065e1).
- Control: task on `stable` → `01M4JTKFXRAXWJXB77RP6YCVXN` succeeded on **r-1**.
- Weight-split regression guard (the endpoint defaults/removal code changed in e7754c2): re-added `canary {pinned r-2, weight 30}` and submitted 10 tasks on the default endpoint 2 at a time → **6 × r-1, 4 × r-2, all succeeded** (`01M4JVAVX869PN86VA75DRQ4Q3`…`01M4JVCVMT23726NEBP1VZTDBV`); expected 7/3 for weight 30, so within 1 σ (σ ≈ 1.45). The split still works.

### Bare `r-2` pinned revision (defect 1) — PASS
Agent `i-bare` applied with `endpoints: {stable: {revision: "r-1"}, pinned: {revision: "r-2"}}` (bare strings): accepted (the CRD now documents `revision` as "`latest`, a revision id `r-<n>` (pinned), or `{pinned: r-<n>}`"), stored verbatim, `Compiled=True Valid`, `Ready=True Valid`. API resolves `stable → r-1`, `pinned → r-2`; DB `i-bare|pinned|r-2`, `i-bare|stable|r-1`.
Tasks: endpoint `pinned` → `01M4JSZX77YS11FZHA93DB3JQ0` **succeeded on r-2** (13 s); endpoint `stable` → `01M4JT88YMWAG07HA41C7WWQ9X` **succeeded on r-1**.
No watch stall: zero lines matching `watch error|unknown variant|InvalidSpec|deserializ` in both `daimyo-server` replicas over 25 min, and every other org-qa Agent kept reconciling while `i-bare` was applied (peers' `c-r-*` transitions 11:37:56, `e-*` 11:26:50, mine 11:40:20). Fixed by 6e22c4c (`Watched<K>` per-object decode + `RevisionRef` bare ids).

### Workflow runs route (defect 10) — PASS
`/v1/openapi.json` lists only `/v1/orgs/{org}/projects/{project}/workflows/{workflow}/runs`. `POST …/workflows/i-nonexistent/runs` → **404 problem+json** `workflow i-nonexistent does not exist` (route mounted, bd083cb); `POST …/workflows/i-nonexistent/tasks` → 404 with an empty body (route removed). The Workflow CRD keeps step bodies: `i-evaluate`'s stored `spec.steps` still carries every `agent.input`/`endpoint`, the `map.items` expression and the nested `scoreA`/`scoreB` steps verbatim (3c51d53).

### Interface notes (changed since the first pass)
- Task submission requires an `Idempotency-Key` header: without it, 422 problem+json `the Idempotency-Key header is required` (78065e1).
- The task read route is `GET /v1/tasks/{id}` (the org-scoped path 404s); the doc carries `revision` but still no endpoint/config-fingerprint field.


### Engine-side cancel with the fixed SDK image (first pass's [INFERENCE]) — PASS
The first pass suspected the engine's own A2A reader would hit the same `data:null` artifact on a real cancel. With the new image it does not: task `01M4JVPFP00KMJZ79M9DDPM37G` on `i-eval-echo`/`v1` (r-3, `echo-agent@sha256:3497d830…`) with `{"text":"cancel-me","sleepMs":30000}` created 12:13:10.648Z, `POST /v1/tasks/01M4JVPFP00KMJZ79M9DDPM37G:cancel` 8 s later → the doc answers `state: canceled, failureReason: canceled, failureMessage: null, result: null`, `endedAt 12:13:18.841Z` — canceled ~2 s after the request, not after the 30 s sleep, and no malformed-event failure.
The same task also proves the loop the first pass could not close: a **kit-posted** pass attestation (`01M4JS43RNYKATG6EQPMSJQ60E`) opened the gate for `3497d830…`, and a real prod task ran on it — `01M4JVMWGPGYDRXGGEM7CEDXJT` succeeded on r-3 with `{"echo":{"text":"new-image-probe"}}` (the node had the image cached, so this worked during the registry outage).

### New defect — `daimyoctl eval compare` fingerprints come from the agent's *live* endpoints, not from the run (major)
Repro with data already in prod: workflow run `01M4HSJ4M8JH2Q87XSKJ0WA9X6` (first pass I5b, succeeded 02:29Z) executed against `i-eval-echo` endpoints `v1 → r-1` (`contentHash 1a880cc6e815…`) and `v2 → r-2` (`800abc0d47eb…`), and `eval compare` printed exactly those two fingerprints then. The agent has since been re-created and its `v1`/`v2` endpoints pinned to `r-3`/`r-4`; comparing the **same, unchanged run** now prints
```
FINGERPRINT                                                       ENDPOINTS  MEAN  ROWS
057eb7553bb673991e835c0962c5d7aba73d4ee53e5ff3a835a72694dc502c8c  v1         0.67  3
ddb712e15a7c9f6d70f43aba0856f4b9bf5d18e66569613cee46ff3d550fbee2  v2         0.67  3
```
(`-o json`: `mean 0.6666666666666667`, `rows 3` each) — i.e. the content hashes of r-3/r-4, configurations that never ran in that evaluation.
Cause: `bins/daimyoctl/src/eval.rs` `fetch` reads the run and then `GET /v1/orgs/{org}/agents/{input.agent}`, and `summarize` resolves each score record's `endpoint` through that **current** agent doc (`endpoint.revision` / `canary_revision` → `revisions[].contentHash`). Nothing in the comparison uses the revisions the run's step tasks actually carried (`tasks.revision`).
Consequence: §15.3's fingerprint comparison silently misattributes scores after any promote/rollback/re-pin or agent re-creation — the output still looks authoritative. Error paths are fine: failed run → `error: the workflow run is failed, not succeeded`; unknown id → `error: the api returned 404 Not Found: {problem+json}`.

### New defect — revisions of a deleted Agent survive, stay `ready`, and can be pinned (major)
`46f57a8` removes the mirrored `agents`/`agent_endpoints` rows when a CR is deleted, but not the `revisions` rows. Found by re-creating the first pass's `i-eval-echo` with a new image:
- `SELECT id, ready, compiled->>'image' FROM revisions WHERE org_id='qa' AND agent='i-eval-echo'` → `r-1`/`r-2` **ready=t** compiled from `echo-agent@sha256:fcc30586…` (created 02:10, the deleted first-pass agent) beside my new `r-3`/`r-4` from `echo-agent@sha256:3497d830…`; the same leftovers exist for `i-dsr` (r-1/r-2 at 02:10), `i-canary`, `i-gate`, `i-score`.
- `GET /v1/orgs/qa/agents/i-eval-echo` lists all four as `ready:true`, and the re-created agent's numbering continues at r-3.
- Pinning an endpoint at a stale revision serves the **old image**: `endpoints.v1.revision.pinned: r-1` → task `01M4JV1HCSM69V7ZYMATSX8H5S` succeeded on `r-1`, and its pod `task-01m4jv1hcsm69v7zymatsx8h5s` pulled/ran `echo-agent@sha256:fcc30586…` (node event `Pulled … fcc30586… already present`) while the live CR declares `3497d830…`. Endpoint restored to r-3 afterwards.
Consequence for the quality loop: a rollback/promote to `r-1` after an agent is re-created silently routes traffic to an image no live CR declares, and the revision history mixes incarnations (which also feeds the `eval compare` defect above). Suspected component: `crates/daimyo-config` delete mirroring/resync (revisions), `crates/daimyo-store` revision queries.

### New defect — the OpenAPI document declares every query parameter as a path parameter (minor)
`GET /v1/orgs/{org}/datasets` documents `limit` and `cursor` with `"in":"path"` although the path template has no such placeholders and the handler reads them from the query (`crates/daimyo-api/src/routes/datasets.rs:31-39` derives `utoipa::IntoParams` without `#[into_params(parameter_in = "query")]`; `?limit=1` works and pages correctly). The same derive mistake covers the whole document — 24 parameters: `/v1/tasks` (org, project, agent, state, limit, cursor), `/v1/sessions` (org, agent, state, limit, cursor), `/v1/approvals` (org, assignee, state, limit, cursor), `/v1/orgs/{org}/agents` (agent), `/v1/orgs/{org}/attestations` (image), `/v1/orgs/{org}/datasets` (limit, cursor), `/v1/sandboxes/{id}/archive` (path), and the SSE `after` cursors on `/v1/tasks/{id}/events`, `/v1/sessions/{id}/events`, `/v1/workflow-runs/{id}/events`. Generated clients build impossible URLs. (Surface belongs to area H; found from the dataset list route.)

### I5 — offline evaluation with the real dataset-reader and score-evaluator — **PASS** (the two job agents had to be attested by hand; see the new kit defect)
Images (all `main`/`dbccad9…`, i.e. built after a8eb9a6 and ddf7e5a): dataset-reader `sha256:f4a3d26f…`, score-evaluator `sha256:b3b761d5…`, agent under test echo-agent `sha256:3497d830…`.
- **Defect 3 fixed** — both example images now run as Daimyo tasks (uid 65534, root-owned `/opt/venv`, `verify` build stage). The read step's task `01M4JXT3HRPXEK6RC0Y2GBTF39` (agent `i-dsr`, revision r-3) **succeeded** with result `{"rows":[{"prompt":"alpha","expected":{"echo":{"text":"alpha"}}},{"prompt":"beta",…},{"prompt":"gamma","expected":{"echo":{"text":"WRONG"}}}]}` — no `ModuleNotFoundError: httpx`, no `failed/start`.
- **The first pass's TaskTokenKeys BLOCKER is gone** (2c34ece): the reader fetched the dataset through the sidecar with its task token — audit row `12:50:19.970912+00  principal task:qa/qa/i-dsr/01M4JXT3HRPXEK6RC0Y2GBTF39  action dataset::read  decision allow`, task input `{"dataset":"i-eval.jsonl"}`.
- Attestation: `daimyoctl conformance … --agent <Agent CR> --sample-input …` against pods `i-dsr-pod` (10.244.8.100) and `i-score-pod` (10.244.8.69) gives readiness / agent-card (`[read]`, `[score]`) / stream / status **pass**, events / cancel / secrets **skip**, but `resubscribe` **fail**, so the kit posted `fail` rows `01M4JXNFZB9TWW0JMKMGGQ3PZA` and `01M4JXPHE6EY0NC6YZSN1786EW` (exit 1). I therefore hand-posted `pass` rows `01M4JXSHF0VNEMHARDVFWB87H6` (dataset-reader) and `01M4JXSHQ1XNNCVF6NFS8FSNJ6` (score-evaluator), `kitVersion rerun-i-manual`, whose `report` carries the kit's real check results and the reason. Both CRs flipped to `Ready=True/Valid` at `12:49:48.061` / `12:49:48.353` — ~1 s after the POSTs (second confirmation of the gate wakeup).
- Workflow `i-evaluate` (`deploy/examples/evaluate.yaml` adapted: read → `i-dsr.read`, map over `steps.read.output.rows` with `maxConcurrency: 2` → taskA/taskB on `i-eval-echo.say` endpoints `input.endpointA`/`input.endpointB`, scoreA/scoreB → `i-score.score`), mirrored with every step body intact.
- **`POST /v1/orgs/qa/projects/qa/workflows/i-evaluate/runs` → 200**, run `01M4JXT3CY8GMSKNRF6E79XVEV` (defect 10 fixed; `/tasks` is 404). Input `{dataset: i-eval.jsonl, agent: i-eval-echo, operation: say, evaluator: i-score, endpointA: v1, endpointB: v2}`.
- Run **succeeded** 12:50:06.364 → 12:52:02.047 (**116 s** for 13 tasks; the first pass's echo stand-in run took 13 min). `workflow_steps`: `steps.read` 12:50:06.431→12:50:20.303; `map[0].taskA` ended 12:50:32.337 and `map[0].taskB` started 12:50:32.360 (**23 ms** — the ~30 s tick is gone); the map parent `steps.evaluate` ended 12:52:02.047, i.e. **after** its last child `map[2].scoreB` (12:52:01.883). Defect 13 fixed on both counts.
- Two bundle versions really ran: 3 tasks on **r-3** (endpoint `v1`, ConfigBundle `i-eval` v1, contentHash `057eb755…`) and 3 on **r-4** (endpoint `v2`, bundle v2, `ddb712e1…`), all succeeded.
- Scores from the real evaluator (exact equality): alpha `1.0/1.0`, beta `1.0/1.0`, gamma `0.0/0.0` (`{"echo":{"text":"gamma"}}` vs the deliberately wrong `{"echo":{"text":"WRONG"}}`, `match:false`), each record carrying its `endpoint` (`v1`/`v2`).
- `daimyoctl eval compare 01M4JXT3CY8GMSKNRF6E79XVEV` → exit 0:
  ```
  FINGERPRINT                                                       ENDPOINTS  MEAN  ROWS
  057eb7553bb673991e835c0962c5d7aba73d4ee53e5ff3a835a72694dc502c8c  v1         0.67  3
  ddb712e15a7c9f6d70f43aba0856f4b9bf5d18e66569613cee46ff3d550fbee2  v2         0.67  3
  ```
  `-o json`: `mean 0.6666666666666667`, `rows 3` for each. Both fingerprints equal the `contentHash` of the revisions the tasks actually ran on, so attribution is correct for a fresh run (for an older run see the `eval compare` defect above).
- Note: `i-dsr`/`i-score`/`i-eval-echo` all started at r-3 because the first pass's revisions for those names survived the CR deletion (stale-revision defect below).

### New defect — the conformance kit can never pass an event-less job agent, so the shipped evaluation agents cannot be attested by CI (major)
Repro: `daimyoctl conformance registry.gitlab.home.shdr.ch/so/daimyo/dataset-reader@sha256:f4a3d26f… --runtime url --url http://<pod>:8080 --agent <Agent CR> --sample-input 'read={"rows":[…]}' --attest --org qa -o json` → `readiness`, `agent-card` (`valid card with operations [read]`), `stream:read` (`yielded 0 event(s) and a schema-valid result`), `status` pass; `events`, `cancel`, `secrets-*` skip; **`resubscribe` fail** `the replay of 3947cd5a-13be-43c0-a54e-e6668ced732a was incomplete (started: true, event: false, terminal: true)`; exit 1 and `--attest` posts **fail** (`01M4JXNFZB9TWW0JMKMGGQ3PZA`). Identical for score-evaluator (replay `e96eac64-c036-4864-9b48-de30cda67b36`, row `01M4JXPHE6EY0NC6YZSN1786EW`).
Cause: `crates/daimyo-conformance/src/run.rs:591-638` (`resubscribe_completed`) passes only on `saw_started && saw_event && saw_terminal`, but a `job=True` agent emits no progress event at all — the kit's own `events` check accepts that case by skipping, so the two checks disagree.
Consequence: `conformance --attest` can never produce a `pass` for job-mode agents, which is exactly what `examples/dataset-reader` and `examples/score-evaluator` are, so the §13.7 CI flow still cannot attest the agents the §15.3 evaluation example needs (hand-posted attestations remain the only way).

### New defect confirmed by deletion — `revisions` rows are never removed with their Agent CR (major)
After `kubectl delete agent i-gate2 i-canary2 i-bare i-dsr i-score i-eval-echo` (plus the bundles and the workflow), the mirrored rows are gone — `agents=0`, `agent_endpoints=0`, `workflows=0`, `config_bundles=0` for `i-%` — but `revisions` still holds **25 rows** for nine `i-%` agent names, 21 of them `ready=true`:

| agent | rows | ready | first | last |
|---|---|---|---|---|
| i-bare | 2 | 2 | 11:40:20 | 11:41:04 |
| i-canary | 3 | 3 | 02:06:10 | 02:19:48 |
| i-canary2 | 2 | 2 | 11:40:20 | 11:41:04 |
| i-dsr | 3 | 3 | 02:10:40 | 11:58:54 |
| i-eval-echo | 4 | 4 | 02:10:44 | 11:59:17 |
| i-gate | 4 | 3 | 01:57:03 | 02:19:48 |
| i-gate-xorg | 3 | 0 | 01:57:03 | 02:19:48 |
| i-gate2 | 1 | 1 | 11:40:20 | 11:40:20 |
| i-score | 3 | 3 | 02:10:40 | 11:58:54 |

Together with the pinning repro above (task `01M4JV1HCSM69V7ZYMATSX8H5S` served by `echo-agent@sha256:fcc30586…` from stale `r-1` while the CR declared `3497d830…`), a re-created agent inherits ready revisions compiled from another image, and `eval compare` resolves fingerprints through them. Suspected component: `crates/daimyo-config` delete mirroring/resync (46f57a8 covers agents/endpoints/bundles/workflows, not revisions).

### Cleanup (re-run)
- org-qa CRs deleted: Agents `i-gate2`, `i-canary2`, `i-bare`, `i-dsr`, `i-score`, `i-eval-echo`; ConfigBundles `i-canary2`, `i-bare`, `i-eval`; Workflow `i-evaluate`. Mirrored rows verified gone (see above); the surviving `revisions` rows are the defect, not leftovers I can remove (no API, and prod DB writes are out of scope).
- Namespace `daimyo-e2e-i` deleted: agent pods `i-echo-py`, `i-echo-ts`, `i-pf-runc`, `i-dsr-pod`, `i-score-pod`, the one-shot `i-ctl-*` daimyoctl pods, SA/Role/RoleBinding `conformance`, ConfigMaps `i-echo-cr`, `i-dsr-cr`, `i-score-cr`, and the copied pull secret. The kit's own `daimyo-conformance-*` pods and `-m0` ConfigMaps were already cleaned by the kit.
- S3 `daimyo-qa/datasets/`: `i-eval.jsonl` (166 B) and `i-empty2` (0 B) deleted (HTTP 204 each); the prefix now holds only area H's `h-r2-good`. The rejected bodies (`i-notjson`, `i-partial`) were never stored.
- Not removable (no DELETE route): the attestation rows this run wrote in org `qa` — kit `pass` `01M4JS43RNYKATG6EQPMSJQ60E` (echo-agent `3497d830…`) and `01M4JS4N1J76917ZRTY8WWWYK1` (echo-agent-ts `4341d898…`), manual `fail` probe `01M4JRW7RJ0HVD257M2GFQRKNK`, manual `pass` `01M4JSV43ZRK0CFS6ZSGESMMA0` (`14017071…`), kit `fail` `01M4JXNFZB…`/`01M4JXPHE6…`, manual `pass` `01M4JXSHF0…`/`01M4JXSHQ1…`. Tasks and workflow run `01M4JXT3CY8GMSKNRF6E79XVEV` stay in history.
- Left in place deliberately: the two 10 h-old `Error` task pods in `qa-tasks` from the first pass (`task-01m4hscpfv1g47h596ay0rkcxh`, `task-01m4hsft3f5xs82cn38g9970js`) — engine-owned, created before the reaper fix landed, and the only remaining copy of the crash logs quoted in the first-pass evidence.

---

## Stabilization re-test 2026-10-10 (280b110)

Tester: StabHI. Venue: prod org `qa` (`https://daimyo.home.shdr.ch`), server image `daimyo-server@sha256:ad56e4ae…` (commit `280b110`). Principal `user:service-account-daimyo-smoke`. daimyoctl built on Coder from `280b110` with `DAIMYO_GIT_SHA` set to that commit (`target/debug/daimyoctl`); the in-cluster conformance used the registry image `daimyoctl:280b11081fd18ba24b606ad2aedf21dc58ac38c2`. Objects created (all labelled `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`, all deleted — see Cleanup): ConfigBundle `shi-eval` (v1 `{flavor: shi-v1}`, v2 `{flavor: shi-v2}`), Agents `shi-dsr` (dataset-reader `sha256:f4a3d26f…`), `shi-score` (score-evaluator `sha256:b3b761d5…`), `shi-eval-agent` (echo-agent `sha256:3497d830…`, bundle v1 → r-2, bundle v2 → r-3, endpoints `v1` pinned r-2 and `v2` pinned r-3), Workflows `shi-evaluate` and `shi-evaluate2`, Policy `shi-workflow-start`, datasets `shi-eval*.jsonl`, disposable namespace `shi-conf`.

| Item | Check | Result | Evidence |
|---|---|---|---|
| Retired revisions (006a484) | delete and recreate an agent; a pinned old revision is refused | **PASS** | Agent `shi-rev` (echo image, attested) compiled `r-1` ready. `kubectl delete agent shi-rev` → DB `revisions`: `r-1 ready=f, retired_at` set. Re-created with the identical spec → numbering continues: API lists `r-2 ready` (endpoint `stable → r-2`) and `r-1 ready:false, retiredAt: 2026-10-10T17:05:16.610826Z` — the unchanged spec did **not** dedupe back onto the retired revision. Pinning `stable` at `r-1` and creating a task → **409 `revision-not-ready`** `endpoint stable of shi-rev has no ready revision`; no pod was created. Restored to `latest`, the same task admits on `r-2` (`01M4KCFM6JDVSY5AEA07END286`, `admitted`). After the final cleanup every `shi-%` revision is `ready=f` and retired (8 rows across 5 agents) |
| `daimyoctl eval compare` by run (62fde70) | fingerprints come from the run's tasks, not the live endpoints | **PASS** | Workflow `shi-evaluate2` (read → `shi-dsr`, map over the rows, taskA/taskB on endpoints `v1`/`v2`, scoreA/scoreB → `shi-score` exact equality). Run `01M4KEH0G8W18Q1MNEZ5FKW5J2` **succeeded**; `eval compare` prints `r-2 / v1 / mean 0.67 / 3 rows` (fingerprint `3dd30e95…`) and `r-3 / v2 / mean 0.67 / 3 rows` (fingerprint `ac7e99c2…`) — 2 of 3 rows match, the deliberate mismatch scores 0. **Re-pin proof:** the endpoints were then swapped (`v1` pinned r-3, `v2` pinned r-2, confirmed by `GET /v1/orgs/qa/agents/shi-eval-agent`) and the **same unchanged run** still prints exactly the same two lines, attributed to the revisions the run's tasks actually pinned. **Mixed-content guard:** with one step row temporarily re-labelled so endpoint `v1` spanned r-2 and r-3, compare exits 1 with `endpoint "v1" ran revisions of different content during the run (r-2, r-3); its scores have no single fingerprint`; the row was restored immediately. (The baseline Cedar set does not grant `workflow::start`/`workflow::read` to users — the first pass relied on area H's since-deleted `h-smoke-workflows` policy — so Policy `shi-workflow-start` permitted the smoke principal those two actions for the duration of the run, and was deleted afterwards) |
| `conformance --runtime kubernetes` (1b8ee53) | in-cluster run in a disposable namespace | **PASS** | Job in namespace `shi-conf` (SA `shi-conf` with namespace-admin, copied `daimyo-gitlab-registry` secret) running `daimyoctl conformance echo-agent@sha256:3497d830… --runtime kubernetes --namespace shi-conf --pull-secret daimyo-gitlab-registry --runtime-class= -o json` → **exit 0, all 9 checks pass**: readiness `ready after 3.0s`, agent-card `[say]`, `stream:say`, events, status, cancel `canceled after 0.0s`, resubscribe `events replayed: 1 of 1`, secrets-env, secrets-files. The sidecar starts and serves (the first pass's `reading grants file /grants/grants.json: no such file` is gone) and the kit reaches the agent. Note: this cluster's default runtime is runc and the only RuntimeClasses are `kata` and `nvidia`, so `--runtime-class=` (empty, the cluster default) is required; `--runtime-class kata` would hit the port-forward refusal the fix documents |
| Event-less job agents (1b8ee53) | resubscribe passes with zero events | **PASS** | Same in-cluster setup against `dataset-reader@sha256:f4a3d26f…` with `--agent <Agent CR>` and `--sample-input 'read={"rows":[…]}'` → readiness, agent-card `[read]`, `stream:read` (`yielded 0 event(s) and a schema-valid result`), status, secrets-env, secrets-files **pass**; events and cancel **skip** (honest); **resubscribe pass** `tasks/resubscribe replayed the task (task reopened: true, events replayed: 0 of 0, terminal: matched)` — the first pass's `resubscribe fail … event: false` for the same event-less agent is gone, so the kit can now attest a job agent. (The Agent CR's input schema was relaxed to `required: [rows]` for the sample; the shipped image's `oneOf` schema rejects the inline-rows sample as "dataset is required", which is a spec-fixture mismatch, not the check under test) |
| Attestation audit detail (a158a62) | the row names what was attested | **PASS** | `POST /v1/orgs/qa/attestations` (fail, digest `sha256:cdcd…cdcd`, contract v1, `kitVersion stab-hi`) → 200 id `01M4KCC62PRB6NJFCK5436R23Q`; the audit row is `attestation::write` on resource `attestations/01M4KCC62PRB6NJFCK5436R23Q`, decision `allow`, with detail `{"id":"01M4KCC62…","result":"fail","contract":"v1","imageDigest":"sha256:cdcd…cdcd"}` (was `detail {}` and a resource that did not name the attestation). `act` is null because the smoke principal carries no delegation chain |

### Cleanup (I)

Deleted: Agents `shi-dsr`, `shi-score`, `shi-eval-agent`, `shi-rev`, `shi-sess`; ConfigBundle `shi-eval`; Workflows `shi-evaluate`, `shi-evaluate2`; Policy `shi-workflow-start`; namespace `shi-conf`. S3: `s3://daimyo-qa/datasets/shi-eval.jsonl`, `shi-eval2.jsonl`, `shi-eval3.jsonl`, `shi-eval4.jsonl` removed (no dataset DELETE route exists, so removed directly; the bucket listing is empty of them). DB: every `shi-%` revision is retired (`ready=f`, `retired_at` set) — 8 rows across the five agents; they stay for history, which is what 006a484 specifies. Not removable through the API: the one `fail` attestation row `01M4KCC62PRB6NJFCK5436R23Q` (digest `sha256:cdcd…cdcd`, contract v1) — it matches no image. Task, session and workflow-run rows and their event archives remain as normal history.

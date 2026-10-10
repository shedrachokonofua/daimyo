# E2E campaign — Area G: sandboxes and calls (spec §10, §7.3, §7.4)

Tester: CampaignG. Venue: prod org `qa` (`org-qa` / `qa-tasks`), server `daimyo-server@sha256:bf21140b…` = commit 53ef50e.
API: `https://daimyo.home.shdr.ch` with the `daimyo-smoke` token (`/tmp/daimyo-token.sh`). For org `qa` that token maps to the Cedar principal `User::"user:service-account-daimyo-smoke"`: the aether issuer is configured with `principal: {claim: preferred_username, prefix: "user:"}`. Direct-to-server checks went through `kubectl port-forward -n daimyo-system svc/daimyo-api 18080:80`.

Images (resolved from the `so/daimyo` registry, tag `53ef50e0691a92a7370a1c65616ed0ed77f31f20`, same digest as `main`):

| image | digest |
|---|---|
| sandbox-shell | `sha256:8ee2e7df29143c567dd646dd6193321785084078723a22893577c3fa97f51c28` |
| sandbox-browser | `sha256:233c59402ee7f4a5081ae42c474de8c200402331652964ea39a20f9d6161a329` |
| browser-probe | `sha256:181628865a25194056c3d13e311c9b9500941b8b1a658d742189b96a5f7f5eca` |
| caller | `sha256:169605ffa7cc925c3e46a827a805076c9def1b05bf1358c25664f2bbf0e00bce` |

Objects created in `org-qa`, all labelled `daimyo.shdr.ch/instance: daimyo` and `daimyo.shdr.ch/campaign: e2e`:
- SandboxClasses `g-shell` and `g-browser`.
- SandboxClass `browser`, unprefixed. Main approved the name because the browser-probe image hardcodes it.
- Policy `g-smoke-sandbox`, which grants the smoke user `sandbox::create|use|delete`.
- Agents `g-probe`, `g-caller` and `g-caller-nocalls`.
- Temporary classes `g-bad-ttl`, `g-bad-max`, `g-bad-tag` and `g-bad-ws` (already deleted).
- Manual attestations (kitVersion `campaign-g-manual`) for the browser-probe and caller digests.

---

## G1 — SandboxClasses `g-shell`, `g-browser`: PASS (with defect G-D5)

```
kubectl --context admin@aether-k8s apply -f classes.yaml   # g-shell: shell digest, 250m/512Mi/1Gi, defaultTtl 15m, maxTtl 1h
                                                          # g-browser: browser digest, 1/2Gi/1Gi (later patched to 500m/1536Mi per Main's capacity rule)
```
- Both CRs show `Ready=True reason=Valid "sandbox class mirrored"` within 3 s. They are mirrored to Postgres `sandbox_classes` (`org_id=qa`) with the image, TTLs and resources.
- Edge cases (`badclasses.yaml`):
  - `g-bad-tag` (`image: …/sandbox-shell:main`) gets `Ready=False ImageNotDigest`. Creating a sandbox from it returns `404 not-found "sandbox class g-bad-tag is not ready"`. Correct.
  - `g-bad-ttl` (`defaultTtl: 2h > maxTtl: 1h`) is accepted as Valid. A sandbox created from it without a ttl got `expiresAt = now+1h`, clamped. Acceptable.
  - **`g-bad-max` (`maxTtl: 48h`, above the §17 hard maximum of 24 h) is accepted as Valid.** `POST {"class":"g-bad-max","ttl":"30h"}` → 200, `expiresAt 2026-10-11T07:57:09Z` (+30 h), pod `activeDeadlineSeconds: 108000`. → defect G-D5.
  - **`g-bad-ws` (`workspace: 100Gi`, above the §17 maximum of 20 GiB) is accepted.** The sandbox pod got `emptyDir.sizeLimit: 100Gi`. → defect G-D5.

## G2 — REST sandbox lifecycle as the service account: PASS (with defects G-D2, G-D3, G-D4, G-D6, G-D7)

**Cedar default deny for a user principal.** Before the permit existed: `POST /v1/orgs/qa/sandboxes {"class":"g-shell"}` → `403 policy-denied, "policies":[]`. The baseline has no user or service sandbox permits; only `Task` principals are permitted, through the org policies. I then applied Policy `g-smoke-sandbox`:
`permit (principal == User::"user:service-account-daimyo-smoke", action in [Action::"sandbox::create", Action::"sandbox::use", Action::"sandbox::delete"], resource);`
A cross-org create (`POST /v1/orgs/personal/sandboxes`) still returns `403` (baseline org boundary).

**Create.** `POST /v1/orgs/qa/sandboxes` with `Idempotency-Key: g2-create-1` and body `{"class":"g-shell","ttl":"20m","labels":{"g":"g2"}}` → 200 in 5.3 s:
`{"id":"01M4HR2R1EV944KSB6TX57JV86","state":"ready","class":"g-shell","owner":"user:service-account-daimyo-smoke","expiresAt":"2026-10-10T02:10:43Z","labels":{"g":"g2"}}`
- The pod `sandbox-01m4hr2r1ev944ksb6tx57jv86` in `qa-tasks` has:
  - `runtimeClassName: kata`;
  - `automountServiceAccountToken: false`;
  - `command: [sleep, infinity]`;
  - no `env` and no secret volumes, with only a `workspace` emptyDir (`sizeLimit 1Gi`);
  - `activeDeadlineSeconds: 1200` (equal to the TTL);
  - runAsNonRoot uid 10001, drop ALL capabilities, seccomp RuntimeDefault;
  - requests and limits of 250m/512Mi.
- Kata confirmed from inside the sandbox: `uname -r` = `6.18.35` (the guest kernel) vs the node `talos-neo` kernel `6.18.54-talos`. `/var/run/secrets/kubernetes.io` does not exist, and `env | grep -ci token|secret` = 0.
- Replaying the same key → same id (200). Replaying the same key with a **different body** (`{"class":"g-browser"}`) silently returns the original g-shell sandbox (no 409/422). Noted; not filed.
- A create without `Idempotency-Key` → 200 (the header is optional server-side; the SDK docstring says "the API requires the header").
- `ttl: "48h"` on g-shell (maxTtl 1h) is clamped to 1 h. `ttl: "banana"` → `422 invalid-input`. Unknown class → `404 not-found`.
- TTL expiry: sandbox `01M4HR6GN99FD70PHDAWZVBKF4` with `ttl: 1m` expired at 01:53:47 and was reaped to `deleted` at 01:54:01. Its pod is gone.

**Exec, streamed, with exit code.** `POST /v1/sandboxes/{id}/exec {"command":["bash","-c","for i in 1 2 3; do echo out-$i; echo err-$i >&2; sleep 1; done; pwd; id; uname -r; exit 3"],"timeoutSeconds":30}`. The SSE frames arrived about 1 s apart (client timestamps 1791597059.4 → .060.5 → .061.5 → .062.9), so the output is streamed, not buffered. Events in order:
- `stderr err-1`, `stdout out-1`, …, `stdout /workspace`, `uid=10001(sandbox)`, `6.18.35`;
- `event: exit data: {"exitCode":3,"timedOut":false}`.

Other exec cases:
- `timeoutSeconds: 3` on `sleep 30` → `exit {"exitCode":null,"timedOut":true}` after 3.09 s.
- `cwd: "sub"` with `env {FOO: bar}` → `/workspace/sub`, `FOO=bar`.
- A missing binary → `exitCode 127`. `command: []` → 422. `cwd: "../etc"` → `422 "path must not contain '..'"`.
- **The octet-stream exec mode (stdin bytes) does not work.** Every query shape fails: `?command=wc&command=-l` and `?command=wc%0A-l` → `400 "Failed to deserialize query string: command: invalid type: string \"wc\", expected a sequence"`, and `command[]=…` / `command[0]=…` → `422 command must not be empty`. → defect G-D2.
- The JSON body `stdin: true` with `cat` → exit 0. stdin is attached but empty, as documented.
- **The SSE payloads have no `type` field.** They look like `data: {"data":"out-1\n"}` and `data: {"exitCode":3,…}`, so only the `event:` line names the kind. → defect G-D1 (fixed on main by 75193e0, not deployed). See G3.

**File put/get.**
- `PUT /files/dir1/nested/big.bin` with 3,000,000 random bytes → 200, and the intermediate directories are created. `GET` returns the same bytes (sha256 `ed6e5dc3…18a5` on both sides).
- `PUT/GET /files/hello.txt` round-trips `hello g2\n`.
- **`GET /files/nope.txt` (missing) → `200` with an empty body, and `GET /files/dir1` (a directory) → `200` empty.** The OpenAPI document declares a 404 "No such sandbox or file". → defect G-D3.
- Traversal:
  - Through the public ingress (Caddy/Envoy), `..` segments are normalized away before they reach the server: `files/sub/../hello.txt` returns hello.txt and `files/../../etc/passwd` → route 404.
  - Directly at the server (port-forward), `sub/../hello.txt`, `sub/%2e%2e/hello.txt`, `../../etc/passwd`, `sub/..%2f..%2fetc%2fpasswd` and `PUT sub/../../escape.txt` all return `422 "path must not contain '..'"`.
  - `files/%2Fetc%2Fpasswd` → `422 "path must be relative to /workspace"`.
  - A symlink inside the workspace pointing at `/etc/passwd` can be read, but that is the sandbox's own Kata guest filesystem: no boundary is crossed.

**Archive copy in/out.**
- `PUT /archive?path=arch` (a tar of `a.txt` mode 755, `d1/d2/b.txt`, `d1/big.bin` at 3 MB) → 200. `find` in the sandbox shows the tree with modes preserved, and the sha256 of big.bin matches.
- `GET /archive?path=arch` → 200 `application/x-tar`, 3,010,560 bytes. It extracts locally to the same tree, and the sha256 of big.bin matches.
- `GET /archive` (root) returns the whole workspace. `?path=../etc` → 422.
- **`GET /archive?path=nodir` → 200 with 0 bytes** (same class as G-D3).
- **`PUT /archive` with a non-tar body → `503 unavailable, retry_after 30` ("tar: This does not look like a tar archive")**: client input reported as server unavailability. → defect G-D4.

**Delete.**
- `DELETE /v1/sandboxes/01M4HR6MWAATP609P0WW0J1RKW` → 204 in 64 ms. The pod is gone within 5 s and the row's `state` is `deleted`.
- After the delete, `exec`, `files` and a second `DELETE` → `409 conflict "sandbox … is deleted"` (acceptable). **`GET /v1/sandboxes/{id}` also returns `409` instead of the document with `state: deleted`.** → defect G-D6 (minor).
- Outbox events for that sandbox on `daimyo.qa.sandboxes.<id>` (`daimyo.sandbox.v1`, all published): `creating` (class g-shell), **`ready` (class "")**, `deleting`, `deleted`. → defect G-D7 (minor).

**Sandbox network (shared `daimyo-tasks-egress` CNP in qa-tasks):**

| destination | result |
|---|---|
| `https://pypi.org/` | 200 |
| `https://gitlab.home.shdr.ch/` | 302 |
| `https://example.com/` | blocked |
| `http://daimyo-api.daimyo-system.svc/healthz` | 200 |
| LiteLLM `/health/liveliness` | 200 |
| `kubernetes.default.svc` | blocked |
| a task pod's `:8080` / `:8081` | blocked (ingress only from the server) |

## G3 — Task-owned browser sandbox via browser-probe: BLOCKED(task-token, exec-sse)

- Agent `g-probe` (browser-probe digest, `sandboxes: [browser]`, project qa, model grant moira/flash $1) was attested via `POST /v1/orgs/qa/attestations` (id `01M4HRBASJSD00FWE1VB4HFRME`). The DB revision `r-1` is `ready=t` immediately, but the CR status still shows `AttestationMissing`; see defect G-D8.
- Task `01M4HRX97BKJT43SX84AWSF1FY` with `probe {"url":"https://pypi.org/"}` went admitted 02:05:13 → starting 02:05:32 → running 02:05:33 → `text "probing https://pypi.org/"` → **`failed agent_error`** at 02:05:34. Server log: `POST /v1/orgs/qa/sandboxes status 401` at 02:05:33.88. The task token from org qa is rejected; this is known defect (1) (TaskTokenKeys). No sandbox row was created for the task.
- Even with tokens fixed, 53ef50e cannot pass G3. The SDK `SandboxClient.exec` yields only the `data:` payloads, and browser-probe filters on `event["type"] == "stdout"`, so with no `type` it collects nothing and raises `IndexError: list index out of range`. CampaignK reproduced this on a disposable install (task `01M4HR71DMMSHQWXJ01FHSP6V3`). Defect G-D1, fixed by 75193e0 (not deployed).
- The page target for the re-run is `https://pypi.org/` (reachable through sandbox egress, 200).
- Defect G-D9 (minor): browser-probe hardcodes `sandbox.create("browser", …)` instead of taking the class from config, so any org must name its class `browser`.

## G4 — Sandbox quota (`concurrentSandboxes`, default 10): PASS

The `qa` Org sets no `concurrentSandboxes`, so the default of 10 applies. At 01:53:19, 4 sandboxes were active (mine plus one from another tester). I fired 12 concurrent creates (`xargs -P 12`, keys `g4-race-1..12`, class g-shell, ttl 5m):
- 5 × `200` (8.2 s each, pods ready);
- 6 × `429 {"type":".../quota-exceeded","limit":"sandboxes","retry_after":30}` (within 50–200 ms);
- 1 × `503 unavailable "…exceeded quota: namespace-quota, requested: requests.cpu=250m, used: 7850m, limited: 8"`. That is the qa-tasks Kubernetes ResourceQuota, not Daimyo's; the row ended `failed` with no pod.

Count: 4 + 6 admitted (5 ready + 1 failed at Kubernetes) = 10, exactly the limit. The concurrent count/insert did not overshoot. Afterwards the DB showed `ready 9, failed 1`. I deleted the 5 g4 sandboxes immediately (204 each).

## G5 — Calls (`caller` → `echo.say`): BLOCKED(task-token)

- Agent `g-caller` (caller digest, `calls: [echo.say]`, project qa) was attested (id `01M4HRBAX2YRYZ5RSXM1SHNGTS`).
- Task `01M4HRWE5XZJ8PP4EWZE7Q1BDT` with `relay {"text":"hello from g5"}` went admitted → running at 02:05:01 → `text "relaying 'hello from g5'"` → **`failed agent_error`** at 02:05:02. Server log: `POST /v1/orgs/qa/projects/qa/agents/echo/operations/say/tasks status 401` at 02:05:02.37. Known defect (1). No child task row exists.
- The negative check (`g-caller-nocalls`, `calls: []`, expected to be denied by Cedar rule 2) cannot be distinguished while every task-token call returns 401.
- **Call depth / fan-out:** neither the spec (§7.3, §7.4, §17) nor the code (no depth or fan-out check in `daimyo-engine` admission) defines a limit. Not applicable.
- **Parent-cancel propagation:** `daimyo-engine` has no parent/child cascade (no references from cancel to child tasks or `act`). Only the SDK `AgentClient` follows the child. Must be verified live on the re-run.

## G6 — Exec under load (5 concurrent): PASS

Three rounds of 5 concurrent `POST /v1/sandboxes/01M4HR2R1EV944KSB6TX57JV86/exec` streams. Each ran `for i in 1 2 3; do echo exec-N-$i; sleep 1; done; head -c 200000 /dev/urandom | base64 | wc -c`. All **15/15 returned HTTP 200** in 3.6–4.4 s, each with 4 stdout events and `exit {"exitCode":0,"timedOut":false}`. No 503s, which confirms that b1ae252 (pods/exec `get`) is deployed.

---

## Defects

- **G-D1 (major): exec SSE payloads omit `type`; every SDK sandbox agent breaks.** The prod server 53ef50e emits `event: stdout\ndata: {"data":…}`. The python SDK `SandboxClient.exec` ignores `event:` lines, and browser-probe and the SDK tests expect `{"type":"stdout",…}`. Repro: any browser-probe task. Fixed on main by 75193e0 (not deployed). Component: daimyo-api `sse_frame` / ExecEvent serialization.
- **G-D2 (major): octet-stream exec (stdin streaming) is unusable.** `OctetExecQuery.command: Vec<String>` cannot be deserialized by axum `Query` (serde_urlencoded) from repeated keys. Repro: `printf 'a\nb\n' | curl -H 'Content-Type: application/octet-stream' -X POST "$API/v1/sandboxes/$ID/exec?command=wc&command=-l" --data-binary @-` → `400 Failed to deserialize query string: … expected a sequence`. The newline-joined form fails the same way. No test covers this route. Component: daimyo-api routes/sandboxes.rs `OctetExecQuery` (needs axum-extra `Query` or a custom deserializer).
- **G-D3 (major): missing file or directory reads return 200 with an empty body.** Repro: `GET /v1/sandboxes/$ID/files/nope.txt` → 200, 0 bytes. `GET /files/<dir>` and `GET /archive?path=nodir` return the same. Documented: 404. Callers cannot tell a missing file from an empty one. Component: daimyo-sandbox exec.rs read_file/get_archive (the `cat`/`tar` exit status is not checked before streaming).
- **G-D4 (minor): an invalid tar upload maps to 503 `unavailable` with retry_after** instead of 422. Repro: `echo notatar | curl -X PUT --data-binary @- -H 'Content-Type: application/octet-stream' "$API/v1/sandboxes/$ID/archive?path=x"`. Component: daimyo-sandbox put_archive error mapping.
- **G-D5 (major): SandboxClass is not validated against the §17 maxima.** `maxTtl: 48h` is accepted, and a sandbox was granted `ttl 30h` (activeDeadlineSeconds 108000); `workspace: 100Gi` is accepted (emptyDir sizeLimit 100Gi). Spec maxima are 24 h and 20 GiB. `defaultTtl > maxTtl` is also accepted, though clamped at create. Component: daimyo-config SandboxClass validation and daimyo-sandbox ttl clamp.
- **G-D6 (minor): `GET /v1/sandboxes/{id}` of a deleted sandbox returns 409 conflict** instead of the document with `state: deleted` (spec: "State, class, owner, expiry"). Component: daimyo-sandbox service `get`.
- **G-D7 (minor): the `daimyo.sandbox.v1` `ready` event has `"class": ""`.** The other states carry the class. Evidence: outbox rows for sandbox 01M4HR6MWAATP609P0WW0J1RKW. Component: daimyo-sandbox `launch` → emit Ready.
- **G-D8 (minor): Agent CR `status.conditions` stay `Ready=False AttestationMissing` after an attestation makes the revision ready.** The DB `revisions.ready=t` and the API shows `ready:true`, but `recheck_attestations` writes only Postgres, never the CR status. Repro: apply an image agent, POST a passing attestation, then `kubectl get agent -o yaml` still shows AttestationMissing more than 10 min later (g-probe, g-caller). Component: daimyo-config controller `recheck_attestations`.
- **G-D9 (minor): browser-probe example hardcodes the sandbox class `browser`** (`sandbox.create("browser", …)`). It should take the class from config. Component: examples/browser-probe.
- **G-D10 (critical; owned and filed by CampaignI): one invalid Agent CR poisons the controller's Agent watch for all orgs.** `org-qa/i-gate` with `endpoints.pinned.revision: "r-2"` passes the CRD schema but fails the controller's type: `unknown variant r-2, expected latest or pinned` every 2 s from 01:59:45 to 02:04:49. I spotted it while chasing G-D8 and reported it to Main and CampaignI.
- Known, not re-diagnosed: task-token 401 for non-personal orgs (TaskTokenKeys). It blocks G3 and G5.
- **G-D11 (major): sandbox authorization decisions are never audited.** `select action, decision, count(*) from audit where org_id='qa' group by 1,2` lists only agent::invoke, artifact::write, dataset::write, session::*, task::cancel. There are no `sandbox::create|use|delete` rows, either for dozens of allowed sandbox calls or for the 403 denials at 01:50. `crates/daimyo-sandbox` has no reference to audit, while engine admission, sessions, datasets and artifacts do. Spec §7.4: "Every admission decision is written to the audit log with the policy IDs that determined it." Repro: any `POST /v1/orgs/qa/sandboxes`, then query `audit`. Component: daimyo-sandbox service `authorize`.

---

## Re-run 2026-10-10 (e7be2e6)

Tester: RerunG. Venue: prod org `qa`, public API only. Server verified at the new build: `daimyo-server` deploys `registry.gitlab.home.shdr.ch/so/daimyo/daimyo-server@sha256:d989b37cb5006da3b48da3c2774b8981deab6bd2eec28dc0eb08b8e526a8242c`, which is registry tag `e7be2e6e662c4ddcac04b617da59ff83f3f6ea12` (created 2026-10-10T10:03:10Z). Postgres at migration 0016. All checks below re-run every FAILED/BLOCKED item from the first pass; G4, G6 and the G2 items that already passed were not repeated.

**browser-probe image (build:browser-probe for main dbccad9 or later).** Pipeline 6489 (`ref=main`, sha `dbccad95316c7fb6f98c8a1b42b269b915368620`, status success, created 10:09:42Z) ran job `build:browser-probe` (job id 28912, success): it COMMITted and pushed `browser-probe:dbccad95316c7fb6f98c8a1b42b269b915368620`; tag `main` and the SHA tag both resolve to digest `sha256:38b6f890b57bf4255a02547321176c6de04ec3b697e89741dffcfeffe6ebd274` (pushed 10:10:25Z). The earlier `browser-probe:main` digest `18162886…` (53ef50e era) is superseded.

**G-D8 re-check (agent attestation status) — PASS.** g-probe was re-applied with the new image (plus ConfigBundle `g-probe` v1 `contents: {sandboxClass: g-browser}` and `sandboxes: [g-browser]`); the CR went `Ready=False AttestationMissing` on the new revision. Attestation `01M4JRM5N0NS198X59A08CPAV5` (kitVersion `campaign-g-manual`, imageDigest `sha256:38b6f890…`, result pass, principal `user:service-account-daimyo-smoke`) posted at 11:19:29.2Z; the CR showed `Ready=True/Valid "revision is ready"` by 11:19:32 — under 3 s, no controller restart (e7754c2's NOTIFY/listener wake-up works). The first-pass 10-minute AttestationMissing lag is gone.

### G1 re-run — SandboxClass §17 maxima (G-D5): PASS

Applied four classes at 11:21 (`g-bad-max` maxTtl 48h; `g-bad-ws` workspace 100Gi; `g-bad-ttl` defaultTtl 2h > maxTtl 1h; `g-max24` maxTtl 24h), shell image digest:

| class | spec | condition |
|---|---|---|
| `g-bad-max` | `maxTtl: 48h` | `Ready=False reason=LimitExceeded "maxTtl is 172800s; the maximum is 86400s (24h)"` |
| `g-bad-ws` | `workspace: 100Gi` | `Ready=False reason=LimitExceeded "resources.workspace 100Gi exceeds the 20Gi maximum"` |
| `g-bad-ttl` | `defaultTtl: 2h > maxTtl: 1h` | `Ready=False reason=LimitExceeded "defaultTtl (7200s) exceeds maxTtl (3600s)"` (first pass: accepted as Valid) |
| `g-max24` | `maxTtl: 24h` (at the maximum) | `Ready=True reason=Valid "sandbox class mirrored"` |

- Creating from a not-Ready class: `POST /v1/orgs/qa/sandboxes {"class":"g-bad-max"}` → `404 not-found "sandbox class g-bad-max is not ready"` (11:21:14).
- 24 h clamp: `POST {"class":"g-max24","ttl":"30h"}` → 200, sandbox `01M4JRQCS7VKA65GWG3305D8G0`, created 11:21:14.79Z with `expiresAt 2026-10-11T11:21:14.791809Z` (exactly +24 h, not +30 h). Recreated as `01M4JRR0YFDQYXXG2YNEPGPC3W` to read the pod: `activeDeadlineSeconds=86400`, `runtimeClassName=kata`, `runAsNonRoot=true`. (First pass gave `activeDeadlineSeconds: 108000` for the same 30 h request.)

**G-D5 fixed.** (acf2924: `sandbox_class_not_ready` in daimyo-config/src/compile.rs.)

### G2 re-run — exec SSE, octet exec, file/archive errors, delete read-back, events, audit

Work sandbox `01M4JRMK9VPZCZ85WCBPH91CQ4` (class g-shell, ttl 20m, labels `{"g":"rerun2"}`, key `g-r2-sb1`), created 11:20:00, deleted at the end of the block.

**Exec SSE carries `type` (G-D1) — PASS.** `POST /v1/sandboxes/01M4JRMK9VPZCZ85WCBPH91CQ4/exec` with `{"command":["bash","-c","for i in 1 2 3; do echo out-$i; echo err-$i >&2; sleep 1; done; exit 3"],"timeoutSeconds":30}` (key `g-r2-exec1`), full frame stream:

```
event: stderr
data: {"type":"stderr","data":"err-1\n"}
…
event: exit
data: {"type":"exit","exitCode":3,"timedOut":false}
```

All 7 payloads name the kind (`{"type":"stdout","data":"out-1\n"}`, `{"type":"stderr",…}`, `{"type":"exit","exitCode":3,"timedOut":false}`) and the `event:` names are kept; wall time 3.4 s for 3×`sleep 1`, so still streamed, not buffered. **G-D1 fixed** (75193e0: payloads are the ExecEvent serialization).

**Octet-stream exec with repeated `command` params (G-D2) — PASS.**
- `printf 'a\nb\n' | curl -X POST -H 'Content-Type: application/octet-stream' "$API/v1/sandboxes/$SB/exec?command=wc&command=-l" --data-binary @-` → 200 SSE: `data: {"type":"stdout","data":"2\n"}` then `{"type":"exit","exitCode":0,"timedOut":false}`. The repeated `command` keys collect argv in order (first pass: 400 "expected a sequence").
- `?command=pwd&cwd=dir1` → `{"type":"stdout","data":"/workspace/dir1\n"}` + exit 0 — `cwd` and `timeoutSeconds` query params work too.
- Old broken shapes now: `?command[]=wc&command[]=-l` → `422 invalid-input "command must not be empty"` (unknown params are ignored, so argv is empty). Acceptable; the documented shape is repeated `command=`.
- Observation (minor, not filed): `cwd=.` → `422 "path is empty"` in both octet and JSON modes (a lone `.` normalizes to the empty path); use no `cwd` for the workspace root.

**Missing file 404, directory 422 (G-D3) — PASS.** After `mkdir -p dir1/nested` and `echo hello g2 > hello.txt` via exec:
- `GET /files/hello.txt` → 200 `hello g2`.
- `GET /files/nope.txt` → `404 not-found {"detail":"path nope.txt not found in the sandbox"}` (first pass: 200 empty).
- `GET /files/dir1` (a directory) → `422 invalid-input {"detail":"dir1 is a directory, not a file"}` (first pass: 200 empty).
- `GET /archive?path=nodir` → `404 not-found "path nodir not found in the sandbox"` (first pass: 200 empty); `GET /archive?path=hello.txt` (a file) → `422 "hello.txt is not a directory"`.
- Reads are preflighted (`[ -e ]`/`[ -d ]` check) before any body byte streams (exec.rs `preflight`, exit 20 = missing → 404, 21 = wrong kind → 422).

**Invalid tar → 422 (G-D4) — PASS.** `curl -X PUT --data-binary 'not-a-tar-at-all' -H 'Content-Type: application/octet-stream' "$API/v1/sandboxes/$SB/archive?path=badarch"` → `422 invalid-input "command exited with status 2: tar: This does not look like a tar archive\ntar: Exiting with failure status due to previous errors"` (first pass: `503 unavailable` with retry_after 30). Valid-tar round trip still good: PUT `arch.tar` (a.txt, d1/d2/b.txt, d1/big.bin 300 kB) → 200; GET → 200 `application/x-tar` 317 440 bytes, extracts to the same tree with identical per-file sha256.

**GET of a deleted sandbox (G-D6) — PASS.** `DELETE /v1/sandboxes/01M4JRR0YFDQYXXG2YNEPGPC3W` → 204; `GET /v1/sandboxes/01M4JRR0YFDQYXXG2YNEPGPC3W` → `200 {"id":"01M4JRR0YFDQYXXG2YNEPGPC3W","state":"deleted","class":"g-max24","owner":"user:service-account-daimyo-smoke","expiresAt":"2026-10-11T11:21:35.439990Z","labels":{"g":"clamp2"}}` (first pass: 409). A further `DELETE` → `409 conflict "sandbox 01M4JRR0YFDQYXXG2YNEPGPC3W is deleted"` (correct terminal-state conflict), `exec`/`files` on it also 409.

**`ready` event class (G-D7) — PASS.** Outbox rows (all `published_at` set) for the re-run sandboxes:

| subject | data.state | data.class |
|---|---|---|
| `daimyo.qa.sandboxes.01M4JRR0YFDQYXXG2YNEPGPC3W` | creating / ready / deleting / deleted | `g-max24` on all four (first pass: `ready` had `"class": ""`) |
| `daimyo.qa.sandboxes.01M4JRMK9VPZCZ85WCBPH91CQ4` | creating / ready (… deleted at cleanup) | `g-shell` |
| `daimyo.qa.sandboxes.01M4JRXGQEHY3FFXK2C2E0HXMR` (task-owned, see G3) | creating / ready / deleting / deleted | `g-browser` on all four |

**Sandbox decisions audited (G-D11) — PASS.** `select action, decision, count(*) from audit where org_id='qa' and action like 'sandbox%' group by 1,2` → `sandbox::create|allow|4`, `sandbox::delete|allow|2`, `sandbox::use|allow|15` at the first check (more after G3/G5); rows carry principal, resource and `policy_ids`, e.g. `sandbox::create|allow|user:service-account-daimyo-smoke|orgs/qa/sandbox-classes/g-max24|{g-smoke-sandbox#0,j-smoke-sandbox#0,h-smoke-workflows#0}` (the create's resource is the class; use/delete resource is `orgs/qa/sandboxes/<id>`).
- Deny side: Policy `g-deny-del` (`forbid (principal == User::"user:service-account-daimyo-smoke", action == Action::"sandbox::delete", resource is Sandbox) when { resource.class == "g-max24" };`) compiled `Ready=True/Valid`; `DELETE /v1/sandboxes/01M4JRT7S4WAH2HQ84Z47AVEAJ` → `403 policy-denied` with `"policies":["g-deny-del#0"]`, and the audit row `2026-10-10 11:23:20|sandbox::delete|deny|user:service-account-daimyo-smoke|orgs/qa/sandboxes/01M4JRT7S4WAH2HQ84Z47AVEAJ|{g-deny-del#0}` exists. Spec §7.4 satisfied: every decision written with the policy IDs that determined it. Policy deleted immediately after.
- Two side observations, both fine: (1) my first forbid text without `resource is Sandbox` was refused with `Ready=False PolicyInvalid "attribute 'class' on entity type 'WorkflowRun' not found"` — Cedar schema validation catches bad conditions at compile time instead of at evaluation; (2) authorization runs before the state check, so the deny was evaluated, audited and answered 403 even though that sandbox had already been deleted (by my earlier 204 while the policy was still PolicyInvalid), and the same request after policy removal got the correct `409 "sandbox … is deleted"`.

### G3 re-run — Task-owned browser sandbox via browser-probe: PASS

Setup: g-probe now runs `browser-probe@sha256:38b6f890…` (main dbccad95 build, attested, see above) with ConfigBundle `g-probe` v1 `{sandboxClass: g-browser}` and `sandboxes: [g-browser]` — the class comes from config, verifying the G-D9 fix (the unprefixed `browser` class was no longer needed and could have been absent).

Task `01M4JRWYBPWF90VS7ZW3XY2DE7` (`POST …/agents/g-probe/operations/probe/tasks`, input `{"url":"https://pypi.org/"}`, deadline 30m, key `g-r3-probe-1`), events in order:

```
1 11:24:16 state admitted
2 11:24:34 state starting
3 11:24:34 state running
4 11:24:35 event text "probing https://pypi.org/"
5 11:25:33 event text "found 1 page(s)"
6 11:25:34 state succeeded
```

Result: `{"findings":[{"url":"https://pypi.org/","title":"PyPI · The Python Package Index","status":200}]}` — matches the output schema; the Playwright script ran inside the sandbox and the SDK parsed the exec stream (only possible now that payloads carry `type`).

Task-owned sandbox lifecycle (Postgres + audit), sandbox `01M4JRXGQEHY3FFXK2C2E0HXMR`:
- `sandbox::create|allow|task:qa/qa/g-probe/01M4JRWYBPWF90VS7ZW3XY2DE7|orgs/qa/sandbox-classes/g-browser|{task-sandbox-create#0}` at 11:24:35 — the task token was accepted (first pass: `POST /v1/orgs/qa/sandboxes status 401`; TaskTokenKeys fixed by 2c34ece). No 401 in the server log.
- Row: `state=ready, class=g-browser, owner=01M4JRWYBPWF90VS7ZW3XY2DE7` (owner is the task id), `sandbox::use|allow|{task-sandbox-use#0}` ×2 at 11:25:18, `sandbox::delete|allow` at 11:25:33 — the agent deletes the sandbox in its `finally`.
- After the task ended (11:25:34) the row is `state=deleted`; outbox creating/ready/deleting/deleted all class `g-browser`, all published.

G3 verdict: **PASS** — task-token sandbox create works, exec SSE works through the SDK, the browser probe loads the page, and the task-owned sandbox is cleaned up when the task ends.

### G5 re-run — Calls, delegation, negative, parent-cancel: PASS (one report item)

**Positive (delegation principal) — PASS.** Task `01M4JS0SVGWA2Y0FMHV0CRMF07` (`g-caller`, relay `{"text":"hello from g5 rerun"}`, key `g-r5-caller-1`): admitted 11:26:23 → running 11:26:37 → `text "relaying 'hello from g5 rerun'"` → **succeeded 11:26:53**, result `{"echo":{"text":"hello from g5 rerun"}}` (first pass: `failed agent_error` with `POST …/echo/operations/say/tasks status 401`). Child task `01M4JS16EZYT6VK0E8D0PJ295F` (agent `echo`, operation `say`) succeeded; its row records the delegation: `tasks.act = {"act": null, "sub": "task:qa/qa/g-caller/01M4JS0SVGWA2Y0FMHV0CRMF07"}` (RFC 8693 actor chain, §7.3). The audit keeps the chain on every decision the parent makes about the child:

```
11:26:35.956 agent::invoke allow  principal=task:qa/qa/g-caller/01M4JS0SVGWA2Y0FMHV0CRMF07
                     act={"act":null,"sub":"task:qa/qa/g-caller/01M4JS0SVGWA2Y0FMHV0CRMF07"}
                     resource=orgs/qa/projects/qa/agents/echo/operations/say policies={task-invoke#0}
11:26:36.571 task::read  allow  same principal/act resource=…/echo/tasks/01M4JS16EZYT6VK0E8D0PJ295F policies={task-read-own#0}
```

**Negative (`calls: []`) — PASS.** Task `01M4JS282FYEX3D4F7C7PPHNEV` on `g-caller-nocalls` → **`failed agent_error`**, failure message `Client error '403 Forbidden' for url 'http://127.0.0.1:15003/v1/orgs/qa/projects/qa/agents/echo/operations/say/tasks'` (engine WARN log line, task_id in log). Audit: `agent::invoke|deny|task:qa/qa/g-caller-nocalls/01M4JS282FYEX3D4F7C7PPHNEV|orgs/qa/projects/qa/agents/echo/operations/say|{baseline-task-calls}` — Cedar baseline rule 2 refuses the operation absent from the revision's `calls`, and the denial is audited with the determining policy. No child task row exists (`count(*) = 0` by act).

**Depth / fan-out — N/A (unchanged).** Neither the spec (§7.3, §7.4, §17) nor the code defines call depth or fan-out limits.

**Parent-cancel propagation — NOT specified, and does NOT happen (report item).** The spec only defines the delegation record (§7.3) and the cancel of a task itself (§8.5); no text says a parent's cancel reaches its child. Live test: parent `01M4JS32SJTRRPRGCDWQEBRM5Q` (g-caller relay "cancel propagation test") cancelled with `POST /v1/tasks/…:cancel` at 11:27:52 while child `01M4JS3H9757D80AQAKTA7THVA` (echo.say, act sub = parent) was `admitted`: parent went `running → canceling 11:27:57 → canceled` (failureReason `canceled`) at 11:28:10; the child stayed `admitted` through the parent's canceling window and then ran to **`succeeded`**. Neither daimyo-engine nor the SDK cancels the child (the first pass's note is still true). Nothing in the spec is violated — flagging for Main to either spec parent→child cancel propagation (the campaign plan's G list expected it) or declare it out of scope.

### New defects found on the re-run

None. Every re-run check passed; the observations above (cwd `.` → 422 "path is empty" in both exec modes; authorize-before-state-check ordering on deleted sandboxes) are recorded for completeness and are not defects.

### Re-run defect ledger

| defect | re-run result |
|---|---|
| G-D1 exec SSE `type` | fixed (75193e0) — verified live and through browser-probe/SDK |
| G-D2 octet exec repeated `command` | fixed (acf2924) — `?command=wc&command=-l` streams `2\n` + exit 0 |
| G-D3 missing file/dir reads 200-empty | fixed — 404 missing file, 422 directory (files), 404 missing dir / 422 non-dir (archive) |
| G-D4 invalid tar → 503 | fixed — 422 invalid-input |
| G-D5 SandboxClass §17 maxima | fixed — LimitExceeded for maxTtl>24h, workspace>20Gi, defaultTtl>maxTtl; create refused 404; ttl clamped to 24h (activeDeadlineSeconds 86400) |
| G-D6 GET deleted sandbox 409 | fixed — 200 with `state:"deleted"` |
| G-D7 `ready` event class `""` | fixed — class set on every sandbox event |
| G-D8 AttestationMissing stuck on CR | fixed (e7754c2) — Ready flip < 3 s after the attestation |
| G-D9 browser-probe hardcodes class `browser` | fixed (acf2924) — class taken from the config bundle (`g-browser` used) |
| G-D11 sandbox decisions not audited | fixed — create/use/delete allow and deny rows with `policy_ids` |
| known (1) TaskTokenKeys 401 | fixed (2c34ece) — task principals create sandboxes and invoke agents in org qa |

### Cleanup

All G objects deleted from `org-qa` at 11:28:39 (labels `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`): SandboxClasses `g-shell`, `g-browser`, `browser`, `g-bad-max`, `g-bad-ws`, `g-bad-ttl`, `g-max24`; Policy `g-smoke-sandbox` (the temporary `g-deny-del` was deleted right after the deny test); Agents `g-probe`, `g-caller`, `g-caller-nocalls`; ConfigBundle `g-probe`. Mirror deletes verified in Postgres: `qa` sandbox_classes now only `j-shell, h-shell` (other testers), no `g-%` or `browser` rows; no `g-%` agents or policies. No live sandboxes: all 26 `qa` sandbox rows are `state=deleted` (every G sandbox deleted by API, by the agent's `finally`, or by my cleanup); all G tasks are terminal (01M4JRWYBPWF90VS7ZW3XY2DE7 succeeded, 01M4JS0SVGWA2Y0FMHV0CRMF07 succeeded, 01M4JS282FYEX3D4F7C7PPHNEV failed agent_error by design, 01M4JS32SJTRRPRGCDWQEBRM5Q canceled; children 01M4JS16EZYT6VK0E8D0PJ295F and 01M4JS3H9757D80AQAKTA7THVA succeeded). No disposable install was used (Main's e2e-aether.sh note does not affect this area); nothing to tear down outside org `qa`.
## Stabilization re-test 2026-10-10 (280b110)

Tester: StabFG, 17:05–17:35 UTC. Prod org `qa`, public API, server `daimyo-server@sha256:ad56e4ae39114056fb20bf2ea61c2b3efd49d9256fe1cbca82ea35bf0ab20c63` (= `280b11081fd18ba24b606ad2aedf21dc58ac38c2`). No model was used: both agents run the `caller` image (`caller@sha256:dc18ba911840da41c2e2db313664c890e1c5a255e4f7ddf7d6d1e1d4ed5187eb`, the 280b110 tag) at 250m/512Mi/1Gi, attested once (attestation `01M4KCMQTXSRX6C7JY8WZWQJWZ`, kitVersion `campaign-stabfg-manual`, result pass); both CRs flipped `Ready=True` within seconds of the attestation. Agents `sg-caller` and `sg-bridge`, each `calls: [echo.say]` against the shared `echo` agent; `sg-bridge` also carries a trigger on `daimyo.qa.ext.sg-fire`. At most one model-free task family was live at a time.

| Check | Result |
|---|---|
| Cancelling a parent mid-call cancels the child with `parent task <id> ended canceled` (61b7613) | **PASS** |
| A parent that times out cascades the same way, naming `timed_out` | **PASS** |
| An event-triggered task is not touched by an unrelated parent's end | **PASS** |

The re-run recorded the opposite: parent `01M4JS32SJTRRPRGCDWQEBRM5Q` was canceled while its child was `admitted`, and the child ran to `succeeded`. On 280b110 the transition that ends a task flags its direct non-terminal calls in the same transaction.

### Cancel mid-call

Parent `01M4KCSAWQHYESXFPFNVVHAH74` (`sg-caller.relay`, "cascade like it is 1999"): `admitted` 17:11:49 → `running` 17:12:05. Its child `01M4KCSWP3TQ7YHEZBKR6H1MPP` (`echo.say`, principal `task:qa/qa/sg-caller/01M4KCSAWQHYESXFPFNVVHAH74`, trigger `api`) was `admitted` at 17:12:08. `POST /v1/tasks/01M4KCSAWQHYESXFPFNVVHAH74:cancel` at 17:12:13 → both terminal by 17:12:21:

- parent: `canceled` / `failureReason: canceled`
- child: `canceled` / `failureReason: canceled` / `failureMessage: "parent task 01M4KCSAWQHYESXFPFNVVHAH74 ended canceled"`

### A timed-out parent cascades

Parent `01M4KCXVCGHKC6YM50W6K0C1G8` (`sg-caller.relay`, "deadline doom two", `deadline: "25s"`): `admitted` 17:14:17 → `running` 17:14:32 → `canceling`/`timeout` at 17:14:42.889 (0.02 s after the 17:14:42.87 deadline) → `timed_out`/`timeout` at 17:14:42.958. Its child `01M4KCYAGNKHK4KYJ7EVGCPQJT` was `admitted` at 17:14:33, still starting its pod when the parent ended. The child's own event log:

| sequence | data | at |
|---|---|---|
| 1 | `admitted` | 17:14:33.31 |
| 2 | `starting` | 17:14:45.96 |
| 3 | `running` | 17:14:46.19 |
| 4 | `canceling`, `message: "parent task 01M4KCXVCGHKC6YM50W6K0C1G8 ended timed_out"` | 17:14:46.22 |
| 6 | `canceled` / `reason: canceled`, same message | 17:14:46.27 |

The child was flagged 3.3 s after the parent ended and reached `canceled` with `failureMessage: "parent task 01M4KCXVCGHKC6YM50W6K0C1G8 ended timed_out"`. The message names the state the parent actually ended in (`timed_out`, not `canceled`), and the cascade survived the child being mid-launch. No live task with that principal remained afterwards.

(A first attempt with `deadline: "35s"`, parent `01M4KCTCWGQY9GS324KBSYKKNT`, finished its relay in 31 s and `succeeded` with its child — under the deadline, so no cascade was expected and none happened. It pins the timing: admission ~15 s, relay ~15 s, so 25 s is the deadline that lands while the child is live.)

### An event-triggered task is not touched

`sg-bridge` was started by an event instead of an API call, so its principal is the trigger subject rather than a task principal. Event `01M4KD5FIRE1BG000000000007` (`{"go":true}`) published on `daimyo.qa.ext.sg-fire` → task `01M4KDA24Z5E4BCJED7A57SN98`, principal `trigger:daimyo.qa.ext.sg-fire`, trigger kind `trigger`, `running` from ~17:21:20, with its own child `01M4KDAH0BFE1XGK81K1S1WZR0` (`echo.say`, principal `task:qa/qa/sg-bridge/<id>`) `admitted`.

Overlapping it, parent `01M4KD9ZWHZM89SFKM9Y8EV1CK` (`sg-caller.relay`) was canceled at ~17:21:30 while its child `01M4KDAFBJX5D07AQ135P2PNWV` was `admitted`. Sixteen seconds later:

| task | how started | result |
|---|---|---|
| parent `01M4KD9Z…` | API | `canceled` |
| its child `01M4KDAF…` | the parent's call | `canceled`, "parent task 01M4KD9ZWHZM89SFKM9Y8EV1CK ended canceled" |
| event-triggered `01M4KDA2…` | trigger on `sg-fire` | **`succeeded`** |
| its child `01M4KDAH…` | the bridge's own call | **`succeeded`** |

The cascade reached exactly the canceled task's direct call and nothing else: the event-triggered task and the call it had made both finished normally. (The same boundary held one level down in an earlier run: canceling the API-started bridge `01M4KD5EC4SRBVTVG44QCN7HK7` did cancel its own child `01M4KD5V2VV2N68X2SWKEKH8WM` with "parent task 01M4KD5EC4SRBVTVG44QCN7HK7 ended canceled" — a call is canceled by its own parent's end, whoever that parent is.)

### Cleanup (stabilization re-test)
Agents `sg-caller` and `sg-bridge` deleted from `org-qa`; mirror deletes confirmed (`agents` rows for `sg-%` in org qa = 0). Every task of mine is terminal: the two cascade parents and their children `canceled`, the timed-out parent `timed_out` and its child `canceled`, the event-triggered bridge and its child `succeeded`, and the two timing probes `succeeded`. No pods left behind; the NATS publisher pod `sg-nats-pub` was deleted. No disposable install was used for this item.

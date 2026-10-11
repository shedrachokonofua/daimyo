# E2E campaign 2, area G: sandboxes and calls (spec §10, §7.3, §7.4, §8.5)

Tester: TestG, 2026-10-11. Build: `c3244e3f21bf151e2856b6db905c2dd8dedbb417` (prod server digest `sha256:76afcc50…`, the `c3244e3` tag; verified in the GitLab registry). Plan: [campaign 2](../plans/2026-10-11-e2e-campaign-2.md); base checks: [campaign 1 G](2026-10-10-g-sandboxes-calls.md).

Venues:
- Prod org `qa`, public API `https://daimyo.home.shdr.ch`, `daimyo-smoke` token. Objects in `org-qa`, names `g2-*`, labels `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`. All deleted at the end.
- Disposable install `daimyo-e2e-6e1a9c42` (org `e2e6e1a9`, `e2e6e1a9-tasks`), `scripts/e2e-aether.sh --keep --id 6e1a9c42 --tag c3244e3f… --m3`. Torn down by TestG after these checks.
- Model use: none. Every G agent is a platform image (browser-probe, caller, echo). No model grant, no moira call.
- Images (by digest, from the `c3244e3` tag): sandbox-shell `sha256:8ee2e7df…`, sandbox-browser `sha256:233c5940…`, browser-probe `sha256:7a507e86…`, caller `sha256:49905134…`, echo `sha256:fcc30586…`.
- Attestations: browser-probe and caller digests, manual (`kitVersion campaign-g2-manual`, the same approach as campaign 1; the conformance kit was not run here, area I covers it). Ids `01M4MWE71HHYXHBZ7RSV68YQM7`, `01M4MWE7E0M07DHT8DA08YMDM2`. No delete route exists, so they remain.
- Metrics: none read by this area.

## Summary

| Check | Result | Notes |
|---|---|---|
| G1 valid SandboxClasses (`g2-shell`, `g2-browser`) mirrored | PASS | Ready=True, Valid |
| G1 invalid classes (§17 maxima, tag image) refused at create | PASS (disposable) | 404 "not ready"; see G-N4 for the message |
| G1 24 h boundary class; 30 h request clamps to 24 h | PASS (disposable) | `activeDeadlineSeconds=86400` |
| G2 Cedar default deny without a permit; permit then allows | PASS (prod) | 403 `policy-denied` with `policies: []`, then 200 |
| G2 cross-org create | PASS (prod) | 401 "issuer is not trusted for this org" (campaign 1 recorded 403; isolation holds) |
| G2 create, idempotent replay (same key, same body) | PASS | same id |
| G2 create, same key, different body | **FAIL** (minor, G-N1) | returns the original sandbox |
| G2 TTL clamp to class `maxTtl` (48 h → 1 h) and `ttl: 1m` expiry reaped to `deleted` | PASS | expiry reaped within ~10 s |
| G2 bad `ttl` 422, unknown class 404 | PASS | |
| G2 exec streamed with `type` on each frame, exit code, timeout, 127, `command: []` 422, `cwd ../etc` 422, `env`/`cwd` | PASS | G-D1 fix holds |
| G2 octet-stream exec with repeated `command` and stdin | PASS | G-D2 fix holds |
| G2 files: put/get round trip (1 MiB, sha256 identical), `mkdir -p`, missing 404, directory 422 | PASS | G-D3 fix holds |
| G2 traversal: `..`, `%2e%2e`, `%2f`, absolute path, `PUT ../..` | PASS | raw paths 422; ingress-normalized paths hit the route table (404) |
| G2 archive put/get round trip (tar tree, sha preserved), missing dir 404, file 422, invalid tar 422 | PASS | G-D4 fix holds |
| G2 DELETE 204; GET of a deleted sandbox 200 `state: deleted`; second DELETE 409 | PASS | G-D6 fix holds |
| G2 outbox `daimyo.sandbox.v1` creating/ready/deleting/deleted all carry the class | PASS | G-D7 fix holds |
| G2 audit: allow and deny rows with policy ids for create/use/delete | PASS | G-D11 fix holds; a `forbid` gives `{g2-deny-use#0}` |
| G2 forbid policy on `sandbox::use` by class | PASS | 403 `policy-denied`, audited |
| G2 Kata pod spec (runtimeClass kata, no SA token, no env, `sleep infinity`, emptyDir sizeLimit = workspace, `activeDeadlineSeconds` = TTL, restricted context) | PASS | |
| G2 TTL reaper removes expired rows and pods | PASS | |
| G2 sandbox pod gone after delete | PASS | pods stay `Terminating` for up to ~30 s (SIGTERM ignored by `sleep`); not a defect |
| G2 quota (`concurrentSandboxes` default 10) refuses at the limit with 429 `quota-exceeded` | PASS (disposable) | 429 with `retry_after` 30 |
| G2 quota release on delete; `failed` rows | **FAIL** (major, G2-D2) | a `failed` sandbox cannot be deleted and holds a quota slot |
| G2 pods lost while `ready` (preemption) are reconciled | **FAIL** (major, G2-D1) | row stays `ready`, exec 503, holds quota |
| G3 browser-probe task-owned browser sandbox (prod): succeeded with findings, sandbox created by the task token, used, deleted by the agent | PASS | task `01M4MWJT2ZB6Q34QYVT0TQF7E2`; no model |
| G3 task cancel mid-sandbox: task `canceled`, sandbox row `deleted`, no pods left | PASS | task `01M4MWY057ZTZ5JY1NCGWW7KEX` |
| G3 task deadline expiry mid-sandbox: sandbox deleted; task ends `failed/agent_error` | PASS for cleanup; **FAIL** for reason (minor, G-N2) | task `01M4MWXZWQK2Y5ZN4KDMCYRGKX` |
| G3 browser-probe reads its class from config (G-D9) | PASS | |
| G4 prod quota flood | BLOCKED by rule | flood runs stay in disposable installs; run on disposable, see above |
| G5 calls: positive (child carries `act`, audited) | PASS | |
| G5 calls: negative (`calls: []`) denied | PASS | `agent::invoke deny {baseline-task-calls}` |
| G5 parent cancel cascades to child (`parent task … ended canceled`) | PASS | child seen `admitted`; see the limitation below |
| G5 parent deadline cascades (`ended timed_out`) | PASS | |
| G5 depth and fan-out | N/A | no limit defined in spec §7.3, §17 or code |
| G5 parent cancel while child is `running` | NOT EXERCISED | `caller` forwards only `text`; `echo.say` completes immediately; no slow callee in the qa catalog |
| G5 event-triggered task not touched by unrelated parent | NOT EXERCISED here | needs a NATS publisher; there is no public event route |
| G6 exec under load (5 concurrent streams, 3 s each) | PASS | 5/5 HTTP 200, exit 0 |
| Browser sandbox alongside a Deskplane session (co-existence) | PASS | see the section below; one observation (G-N6) |

## Prod (org `qa`)

### G1 classes
`g2-shell` (`sandbox-shell` digest, 500m/1Gi/1Gi, defaultTtl 15m, maxTtl 1h) and `g2-browser` (`sandbox-browser` digest, 500m/1536Mi/1Gi) both `Ready=True reason=Valid "sandbox class mirrored"` within 8 s.

### G2 REST lifecycle (service account `user:service-account-daimyo-smoke`)
- Policy `g2-smoke-sandbox`: `permit (principal == User::"user:service-account-daimyo-smoke", action in [Action::"sandbox::create", Action::"sandbox::use", Action::"sandbox::delete"], resource);`.
- Without it: `POST /v1/orgs/qa/sandboxes {"class":"g2-shell"}` → `403 policy-denied`, `"policies":[]`. With it: 200.
- Create, key `g2c2-create-1`, body `{"class":"g2-shell","ttl":"20m","labels":{"g":"g2","area":"G2"}}` → `id 01M4MWF45ABHCZKB1ZP1Z2VX2N, state ready`. Replay with the same key → same id. Replay with the same key and `{"class":"g2-browser"}` → the original `g2-shell` sandbox, no 409/422 (G-N1).
- `ttl: 48h` on `g2-shell` → `expiresAt` = create +1 h. `ttl: banana` → 422 `ttl must be a duration…`. `class: g2-nope` → 404 "sandbox class g2-nope is not ready" (G-N4). Create with no `Idempotency-Key` → 200 (header not enforced for sandboxes, observation).
- `ttl: 1m` sandbox `01M4MWFM4AJ7D4NH2XDM5MPVVK`: `expiresAt` +1 min; row `deleted` 10 s after expiry (expiry 07:06:23, `updated_at` 07:06:33). Its pod is gone.

Exec (sandbox `01M4MWF45ABHCZKB1ZP1Z2VX2N`), SSE `event:` and `data:` both present, every `data` names its kind:
```
event: stdout  data: {"type":"stdout","data":"out-1\n"}   (1 s apart: 44.390, 45.401, 46.415, 47.425)
event: stderr  data: {"type":"stderr","data":"err-1\n"}
… stdout /workspace, uid=10001(sandbox), uname 6.18.35
event: exit    data: {"type":"exit","exitCode":3,"timedOut":false}
```
- `timeoutSeconds: 3` on `sleep 30` → `{"type":"exit","exitCode":null,"timedOut":true}`, 3.1 s.
- Missing binary → stderr `sh: 1: exec: nosuchbin-xyz: not found`, exit 127.
- `command: []` → 422 "command must not be empty". `cwd: "../etc"` → 422 "path must not contain '..'".
- `cwd: "sub"` with `sub` absent → `cd` fails, exit 2 (correct; the directory did not exist).
- Octet-stream: `printf 'alpha\nbeta\ngamma\n' | curl … --data-binary @- "…/exec?command=wc&command=-l"` → `{"type":"stdout","data":"3\n"}`, exit 0. `?command=pwd` with empty body → `/workspace`, exit 0. JSON `stdin: true` with `cat` → exit 0.

Files (`01M4MWF45…`): `PUT files/hello.txt` 200; GET → `hello g2`. `PUT files/dir1/nested/big.bin` (1 MiB random) 200; GET → sha256 `27b67012…` on both sides. `GET files/nope.txt` → 404 "path nope.txt not found in the sandbox". `GET files/dir1` → 422 "dir1 is a directory, not a file".
Traversal (`curl --path-as-is`): `sub/../hello.txt` and `sub/%2e%2e/hello.txt` → 200 `hello g2` (normalized to `hello.txt` inside the workspace); `sub/..%2f..%2fetc%2fpasswd` → 422 "path must not contain '..'"; `files/%2Fetc%2Fpasswd` → 422 "path must be relative to /workspace"; `../../etc/passwd` and `PUT …/sub/../../escape.txt` → 404 no route (the ingress normalizes them outside the route table).

Archive: `PUT archive?path=arch` (tar of `a.txt`, `d1/d2/b.txt`, `d1/big.bin` 100 KiB) 200; GET → 200, extracts to the same tree with sha256 `b8703141…` identical. `GET archive?path=nodir` → 404 "path nodir not found in the sandbox". `GET archive?path=hello.txt` → 422 "hello.txt is not a directory". `PUT archive` with `not-a-tar-at-all` → 422 "command exited with status 2: tar: This does not look like a tar archive".

Delete: `DELETE /v1/sandboxes/01M4MWHXKXFJ4FC6D6YRN6SDB8` → 204. `GET` → 200 `{"state":"deleted",…}`. Second DELETE → 409 "is deleted"; exec → 409. DELETE of an unknown id → 404.

Outbox (`daimyo.qa.sandboxes.<id>`, `daimyo.sandbox.v1`, all `published_at` set): creating/ready/deleting/deleted with `class: g2-shell` (or `g2-browser`) on every row.

Audit (`audit` where `org_id='qa'`): `sandbox::create|allow` with `{g2-smoke-sandbox#0}` on `orgs/qa/sandbox-classes/g2-shell`; `sandbox::use|allow` and `sandbox::delete|allow` on `orgs/qa/sandboxes/<id>`. The forbid run (`g2-deny-use`) gave `sandbox::use|deny|{g2-deny-use#0}` and 403 `policies: ["g2-deny-use#0"]`.

Cedar, forbid by class: `forbid (…sandbox::use, resource is Sandbox) when { resource.class == "g2-browser" }` → exec on a browser sandbox → 403 `policies ["g2-deny-use#0"]`. Policy removed afterwards.

Kata pod (`sandbox-01m4mwf45abhczkb1zp1z2vx2n`, qa-tasks): `runtimeClassName: kata`, `automountServiceAccountToken: false`, no env, `command: [sleep, infinity]`, `activeDeadlineSeconds: 1200`, workspace emptyDir `sizeLimit: 1Gi`, requests=limits 500m/1Gi, runAsNonRoot uid 10001, `allowPrivilegeEscalation: false`, drop ALL, RuntimeDefault seccomp.

### G3 browser-probe (task-owned browser sandbox)
- Agent `g2-probe`: image `browser-probe@sha256:7a507e86…`, `sandboxes: [g2-browser]`, `config: {bundle: g2-probe, version: 1}` with `contents: {sandboxClass: g2-browser}`. Revision `r-1` Ready after the manual attestation.
- Task `01M4MWJT2ZB6Q34QYVT0TQF7E2`, input `{"url":"https://pypi.org/"}`: admitted 07:07:07 → starting 07:07:26 → running 07:07:26 → text `probing https://pypi.org/` → succeeded 07:07:34. Result `{"findings":[{"url":"https://pypi.org/","title":"PyPI · The Python Package Index","status":200}]}`.
- Sandbox `01M4MWKCZEWV5YKJM8B10GK1VZ` (class `g2-browser`, owner = task id). Audit: `sandbox::create|allow|task:qa/qa/g2-probe/<task>|orgs/qa/sandbox-classes/g2-browser|{task-sandbox-create#0}`; `sandbox::use|allow|{task-sandbox-use#0}` ×2; `sandbox::delete|allow|{task-sandbox-use#0}` at 07:07:50, by the agent's `finally`. Row `deleted`, outbox 4 states all `g2-browser`. No pod left.

Cancel mid-sandbox: task `01M4MWY057ZTZ5JY1NCGWW7KEX` (https://example.com/) with its browser sandbox `01M4MWYR613TKM9KRKR2QH6F51` live → `POST /v1/tasks/…:cancel` at 07:13:58 → `canceled`/`canceled` by 07:14:23; the sandbox row `deleted`; 0 pods left for the task.

Deadline mid-sandbox: task `01M4MWXZWQK2Y5ZN4KDMCYRGKX` (`deadline: 45s`). Its sandbox `01M4MWYSQQ2PGT28YW4XNYYKG3` was created 07:13:40 with `expires_at` = the task deadline 07:13:59. Events:
```
07:13:13.991 admitted      07:13:39.030 starting     07:13:39.623 running
07:13:39.969 text "probing https://pypi.org/"
07:13:58.764 failed  agent_error  "probe script timed out"     (task deadline 07:13:59.135)
```
The sandbox expired at the deadline, its exec ended with `timedOut`, and the agent raised before the engine's deadline timer. Result: `failed/agent_error`, not `timed_out` (G-N2). Sandbox row `deleted`; no pod left.

### G5 calls (caller → echo.say)
- Positive: `g2-caller` relay `{"text":"hello from g2 G5"}`, task `01M4MWMG7R052RVFTTMDTFT9RS` → succeeded, result `{"echo":{"text":"hello from g2 G5"}}`. Child `01M4MWN1KEPXA2C325NBHW33RW` (echo, succeeded), `principal = task:qa/qa/g2-caller/01M4MWMG…`, `act = {"sub":"task:qa/qa/g2-caller/…","act":{"sub":"user:service-account-daimyo-smoke","act":null}}`. Audit: `agent::invoke|allow|{task-invoke#0}`, `task::read|allow|{task-read-own#0}` on the child.
- Negative: `g2-caller-nocalls` → task `01M4MWMGG8K54HQWNMM2GAKW2H` failed `agent_error`, `Client error '403 Forbidden' for url …/echo/operations/say/tasks`. Audit `agent::invoke|deny|{baseline-task-calls}` at 07:08:28.
- Cancel cascade: parent `01M4MWP8DT00N7JX3S9APN5220` (child `01M4MWPZFJ20DQHBBT06K2YY8R` admitted) → `POST …:cancel` → parent `canceled/canceled` (07:09:25); child `canceled/canceled`, `failure_message: "parent task 01M4MWP8DT00N7JX3S9APN5220 ended canceled"`, `cancel_requested = t`.
- Deadline cascade: parent `01M4MWQSJMXTN8CAYT19CG2K3C` (`deadline: 25s`) → `timed_out/timeout` at 07:10:16; child `01M4MWRE0YERT15NXFJTE6JX0C` `canceled`, message `parent task 01M4MWQSJMXTN8CAYT19CG2K3C ended timed_out`.
- Limitation: `caller` forwards only `text` to `echo.say`, so a child cannot be held in `running`; parent cancel while the child is `running` is NOT EXERCISED.
- Observation: each call writes two `agent::invoke` audit rows, one with resource `agents/echo/qa/operations/say` (no `orgs/…/projects/…` prefix) and one canonical. Filed as G-N3.

### G6 exec under load (prod)
Five concurrent 3 s streams on `g2-shell`: 5/5 HTTP 200, 5 events each, `exitCode 0`, 3.6–3.9 s each.

### Deskplane co-existence (browser sandbox alongside a Deskplane session)
Setup: agent `g2-desk` (echo image, `mcp` grant `desk` → `http://deskplane-mcp.deskplane.svc:8100/mcp`, `auth.secret {orgs/qa/deskplane, token}`, header `Authorization`, prefix `Bearer`). Held task `01M4MWKY44B90JZEZCX6EFYC86` (`sleepMs 900000`). From its agent container, a small MCP client ran against the sidecar `http://127.0.0.1:15006/desk/mcp` (no token in the container). Results:
- `tools/list`: 36 tools including `open_session`, `list_sessions`, `close_session`, `navigate`, `screenshot`, `scrape`, `stop_desktop_session`.
- `open_session {name: g2-dp-1, kind: browser, persistent: true}` → phase Ready, watch `https://desktop.home.shdr.ch/s/g2-dp-1/`, after ~5 s.
- At the same time: browser sandbox `01M4MWVE8FMV68WWS821F6XFXZ` (class `g2-browser`), `probe.py` (Playwright) uploaded and run via exec → `{"title":"PyPI · The Python Package Index","status":200,…}`, exit 0; `shot.png` (1280×720 PNG) fetched back. Deskplane `navigate g2-dp-1 https://pypi.org/` → `navigated`, exit 0 (both in the same ~30 s window).
- After the sandbox run, Deskplane `screenshot g2-dp-1` returned PNG data, so the session survived the sandbox work.
- Isolation from the sandbox: from the browser sandbox and from the shell sandbox, `urllib` to `http://deskplane-mcp.deskplane.svc:8100/mcp` → **HTTP 401** (the request reached Deskplane; no credential is in the sandbox). Env of the browser sandbox: `BUN_INSTALL HOME HOSTNAME KUBERNETES_* NODE_PATH PATH PLAYWRIGHT_BROWSERS_PATH PWD`, no secret or token; `/var/run/secrets` and `/run/config` absent (G-N6).
- Cleanup: `close_session g2-dp-1` → `closed: true, persistent: true`, then `stop_desktop_session g2-dp-1`. Sandbox deleted (204).

### Prod objects and cleanup
Created: SandboxClasses `g2-shell`, `g2-browser`; ConfigBundle `g2-probe`; Agents `g2-probe`, `g2-caller`, `g2-caller-nocalls`, `g2-desk`; Policy `g2-smoke-sandbox` (and temporary `g2-deny-use`). Attestations (2, kept: no delete route). Sandboxes: all deleted (`state <> 'deleted'` for qa returns 0). Tasks: all terminal; `g2-desk` `canceled`. Objects deleted at the end by explicit name; DB counts for `g2-%` in `sandbox_classes`, `agents`, `policies` are 0.

## Disposable install `e2e6e1a9` (`--m3`, tag `c3244e3`)

The install gate reached the M3 probes: `browser-probe` task `01M4MX4BCPCMPMW4GG7WJT090W` succeeded with schema-valid findings (page title `Daimyo E2E Test Page`). Its sandbox assertion then failed with `no sandbox pod owned by task …: [{daimyo.shdr.ch/sandbox: 01M4MX4PS4…}]`: my extra `g2-max24` sandbox in the same tasks namespace, which the gate's pod filter does not exclude (G-N5). The gate exited 1 with `--keep`; the install was used for the checks below.

Own objects in `org-e2e6e1a9` (names `g2-*`, label `daimyo.shdr.ch/instance: daimyo-e2e-6e1a9c42`): Policy `g2-e2e-sandbox` (`permit` create/use/delete for `User::"user:e2e"`); SandboxClasses `g2-max24` (maxTtl 24h, valid), `g2-bad-max` (maxTtl 48h), `g2-bad-ws` (workspace 100Gi), `g2-bad-ttl` (defaultTtl 2h > maxTtl 1h), `g2-bad-tag` (image `sandbox-shell:main`).

- Conditions: `g2-bad-max` `Ready=False LimitExceeded "maxTtl is 172800s; the maximum is 86400s (24h)"`; `g2-bad-ws` `LimitExceeded "resources.workspace 100Gi exceeds the 20Gi maximum"`; `g2-bad-ttl` `LimitExceeded "defaultTtl (7200s) exceeds maxTtl (3600s)"`; `g2-bad-tag` `ImageNotDigest`; `g2-max24` `Valid`.
- Create from each bad class → 404 "sandbox class … is not ready" (4/4). PASS.
- `g2-max24` with `ttl: 30h` → 200, `expiresAt` +24 h, pod `activeDeadlineSeconds: 86400`. PASS.
- Quota (`concurrentSandboxes`, default 10; the Org sets only `concurrentTasks: 10`). Twelve parallel creates of class `shell`, ttl 5m: 8 × 200, 1 × 503 `unavailable` "pod … failed to start" (`retry_after` 30), 3 × connection failures from the port-forward (never reached the server). Then, after the podless rows were deleted, four sequential creates: 4 × **429** `quota-exceeded`, `limit: sandboxes`, `retry_after: 30`. PASS for the refusal; the count itself is G2-D2.
- Pod loss (G2-D1): sandbox pods `70AZ6DDN…`, `70EMEE3B…`, `70NPM8PB…` were **preempted**: events `Preempted by pod 17c3a2a0-5576-48b4-8f7b-4a296d357945 on node talos-neo` ~35 s after `Scheduled`, then `Killing`. The preemptor was gone by the time I looked. Sandbox pods carry `priorityClassName: aether-sandbox`. Their rows stayed `ready` with no pod: `exec` → 503 `exec upgrade failed: failed to switch protocol: 404 Not Found`, `retry_after` 30. Pod `70P5EYSG…` failed to start (same pattern).
- G2-D2: DELETE on `70P5EYSG7FNNT364R64K` (state `failed`) → `409 conflict "sandbox … is failed"`. Its row keeps counting against the quota (`count_active_by_org`: `state <> 'deleted'`).
- Cleanup of the podless `ready` rows by name: DELETE → 204 ×3, after which a create → 200 (quota released).

## Defects

**G2-D1 (major): a sandbox whose pod is lost stays `ready` until TTL and holds a quota slot.**
- Repro (disposable): create 12 `shell` sandboxes in parallel; under node pressure some pods are preempted by a higher-priority pod (`priorityClassName: aether-sandbox`). Each preempted row stays `state: ready`.
- Evidence: rows `01M4MX70AZ6DDN4F1AHMCBWVQZ`, `01M4MX70EMEE3B6EVEZX9W5EGY`, `01M4MX70NPM8PBMS7R6XAHZAWF` `ready` at 07:18:09 with no pod; `kubectl -n e2e6e1a9-tasks get events` shows `Preempted … on node talos-neo`, then `Killing`. `exec` → 503 "failed to switch protocol: 404"; `retry_after` 30 until TTL.
- Component: `daimyo-sandbox` (no reconciliation when a pod disappears or is preempted; spec §10.1 defines a reaper only for expired rows and orphan pods).

**G2-D2 (major): a `failed` sandbox cannot be deleted and holds a quota slot until TTL.**
- Repro (disposable): after the preemption above, `DELETE /v1/sandboxes/01M4MX70P5EYSG7FNNT364R64K` → `409 conflict "sandbox … is failed"`. The row (`state failed`) counts in `count_active_by_org` (`state <> 'deleted'`): the org's 10-slot quota was full with 9 ready + 1 failed, and creates got 429 until the podless rows were deleted.
- Spec §10.1 lists `DELETE` as the way to delete a sandbox, and `failed` is not excluded. Component: `daimyo-sandbox` service `delete` (state guard) and `count_active_by_org`.

**G-N1 (minor): same `Idempotency-Key`, different body, silently returns the original sandbox.**
- Repro: `POST /v1/orgs/qa/sandboxes {"class":"g2-shell"}` with key K, then `{"class":"g2-browser"}` with key K → 200, the `g2-shell` sandbox `01M4MWF45…`. Spec §8.2 refuses a reused key with a different request (`idempotency-key-reused`) for tasks; §10.1 only says "idempotent on Idempotency-Key". Campaign 1 saw the same and did not file it. Component: `daimyo-api` sandboxes route / idempotency store.

**G-N2 (minor): a task whose deadline expires during a sandbox exec ends `failed/agent_error`, not `timed_out`.**
- Repro: `g2-probe` task with `deadline: 45s` (task `01M4MWXZWQK2Y5ZN4KDMCYRGKX`). The sandbox TTL is clamped to the task deadline, so the sandbox expired at 07:13:59 and its exec timed out at 07:13:58.76; the agent failed the task (`probe script timed out`) before the engine's deadline timer (07:13:59.14). Spec §8.5: deadline → `timed_out`. Component: sandbox TTL clamp vs engine deadline ordering.

**G-N3 (minor): duplicate `agent::invoke` audit rows with a non-canonical resource on every call.**
- Repro: any `calls` task. `select … from audit where principal = 'task:qa/qa/g2-caller/…'` gives `agents/echo/qa/operations/say` and `orgs/qa/projects/qa/agents/echo/operations/say` for the same decision. Component: engine call admission (audit resource string).

**G-N4 (minor): an unknown sandbox class answers "sandbox class X is not ready".**
- Repro: `POST …/sandboxes {"class":"g2-nope"}` → 404 detail "sandbox class g2-nope is not ready". An unknown class and a not-ready class share the message. Component: `daimyo-sandbox` class lookup.

**G-N5 (minor): install gate `--m3` sandbox assertion fails when another sandbox exists in the tasks namespace.**
- Repro: `scripts/e2e-aether.sh --m3` while any other sandbox pod is in `<org>-tasks`: the assertion lists all `daimyo.shdr.ch/sandbox`-labelled pods instead of the task's own, and fails (`AssertionError: no sandbox pod owned by task …`). Component: `scripts/e2e-aether.sh` M3 assertion.

**G-N6 (minor, aether side): sandbox pods reach in-cluster services without credentials.**
- Evidence: from both the shell and browser sandbox, `http://deskplane-mcp.deskplane.svc:8100/mcp` answers HTTP 401 (reachable). Campaign 1 also saw `http://daimyo-api.daimyo-system.svc/healthz` 200 and LiteLLM liveliness 200 from a sandbox. The sandbox tier (spec §3 and §18: deny-all plus declared endpoints) is not what the shared `qa-tasks` egress policy enforces. No credential was reachable (no token, no secret env), so no exploit was shown. Component: `qa-tasks` egress policy (`daimyo-tasks-egress`, aether).

**Carried from campaign 1, verified fixed on `c3244e3`:** G-D1 (exec `type`), G-D2 (octet exec), G-D3 (404/422 on missing file or directory), G-D4 (invalid tar 422), G-D5 (§17 maxima, also on the disposable invalid classes), G-D6 (GET of a deleted sandbox 200), G-D7 (`ready` event class), G-D8 (attestation Ready flip), G-D9 (browser-probe reads its class from config), G-D11 (sandbox decisions audited with policy ids). Task-token 401 is gone: task principals create sandboxes and invoke agents.

**Observations (not filed):**
- Sandbox create without `Idempotency-Key` succeeds; the header is not enforced for sandboxes, and the spec does not require it there.
- Cross-org create answers 401 "issuer is not trusted for this org" (campaign 1 recorded 403). Isolation holds.
- Pods stay `Terminating` for up to ~30 s after delete (`sleep infinity` ignores SIGTERM). Not a defect.
- The disposable test issuer restarted twice during this run; the server kept the old per-start key and rejected the new tokens (`token signature is invalid`) until the server was rolled. Same as area B's observation; a test-harness issue.
- `cwd: "."` → 422 "path is empty" (campaign 1 observation, unchanged).

## Not exercised / out of scope for this area
- G4 prod quota flood: forbidden in prod; run on the disposable (above).
- Parent cancel while the child is `running`: `caller` cannot pass `sleepMs`; no slow callee in the catalog.
- Event-triggered task not touched: needs a NATS publish; no public route.
- Calls depth and fan-out: no limit defined (N/A).
- Conformance kit: attestations were manual, as in campaign 1 (area I).

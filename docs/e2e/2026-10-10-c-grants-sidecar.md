# E2E area C: grants and sidecar (spec §9), 2026-10-10

Tester: CampaignC. Prod server commit 53ef50e, sidecar `daimyo-sidecar@sha256:98730294…50be`.
Venues: prod org `qa` (config `org-qa`, tasks `qa-tasks`), plus disposable install
`daimyo-e2e-5e11a20d` (org `e2e5e11a`, built with `scripts/e2e-aether.sh --keep --tag 53ef50e0691a92a7370a1c65616ed0ed77f31f20`, now torn down).

Most prod probes use a harness agent (`c-probe`, claude-code, `moira/flash`, budget $1,
bash only). Its system prompt tells it to run the given shell commands verbatim and print
the raw output. A watcher (`kubectl get pod/secret`, a `psql` read of `grants_issued`, and
LiteLLM `/key/info` with the admin key from `daimyo-system/daimyo-litellm` through
`kubectl port-forward -n litellm svc/litellm`) snapshots each task pod while it runs. Tasks
are submitted with
`POST /v1/orgs/qa/projects/qa/agents/<agent>/operations/ask/tasks` (`Idempotency-Key`
header, service token from `/tmp/daimyo-token.sh`).

In the disposable install the probes run as Python (`http.client`, raw paths) inside
an echo-agent task held open with `sleepMs`, via `kubectl exec -c agent`. The upstream is a test server I
deployed there, `c-gitecho`: git smart-HTTP through `git http-backend`, a header echo,
and a tiny MCP server with tools `a_ok`, `b_ok`, `c_hidden`. It logs every request's headers.
The install uses static secrets `orgs/e2e5e11a/gitlab` = `<redacted>` and
`orgs/e2e5e11a/mcp` = `<redacted>`, and Org `spec.git.baseUrl` = `http://c-gitecho.<ns>.svc`.

A stop order from the user (moira/flash paused) ended model-using tests at about 02:18Z.

---

## C1 model grant — PASS

Task `01M4HR5G4454TZFE8YH4NY2Y33` (c-probe, prompt `p1.txt`) **succeeded** and printed the requested command outputs.

- During the task, `grants_issued` held `models|model|bd9b9bb5…b235|expires 02:12:13` (= deadline 02:07:13 + 5 min), `web|mcp`, `daimyo_api`.
- LiteLLM `/key/info?key=bd9b9bb5…` during the task:
  `{"models":["moira/flash"],"max_budget":1.0,"expires":"2026-10-10T02:12:13","metadata":{"org":"qa","task":"01M4HR5G…","agent":"c-probe","project":"qa"}}`.
- Inside the agent, `curl $DAIMYO_MODEL_BASE_URL/models` returned only `moira/flash`; a chat completion on `moira/flash` returned 200.
- After the task: `/key/info` → `404 Key not found in database`; every `grants_issued.revoked_at` = `01:54:05.949` (task ended `01:54:05.919`); Secret `task-01m4hr5g…-grants` NotFound; pod gone.
- The same revoke-at-terminal pattern held for every other prod task (e.g. `01M4HR75J3…`, `01M4HR97WB…`, revoked within 50 ms of the end).

## C2 model allowlist — PASS

Same task, through the sidecar (`$DAIMYO_MODEL_BASE_URL/chat/completions`):
- `moira/strong` → `403 key_model_access_denied … can only access models=['moira/flash']`
- `gpt-4o` → `403 key_model_access_denied`
- An agent-supplied `Authorization: Bearer sk-bogus` with `moira/flash` → 200. The sidecar replaced the header, and the request was billed to the task key.
- Calling LiteLLM directly (`http://litellm.litellm.svc.cluster.local:4000/v1/models`, which qa-tasks egress allows) without a key → 401.
- Management routes through the sidecar (task `01M4HSFCZ5VYWJRC61SA5P0EKD`): `/key/generate`, `/key/update` (an attempt to add `moira/strong` and raise the budget), `/spend/logs` and `/global/spend` → 401 "Only proxy admin"; `/key/list` → 403. A following `moira/strong` call → still 403.
- Minor: the model route is `PathRule::Any`, so `/key/info` (the key's own spend) and `/model/info` pass. `/model/info` returns the full LiteLLM model list with `litellm_credential_name`s, including models outside the grant.

## C3 spend and budgets — PARTIAL (spend PASS, admission PASS, zero-budget enforced but with the wrong failure reason; tiny-budget runs BLOCKED(outage/model-paused), then inconclusive at $0)

- **Spend is not $0.** `ledger` rows (`provisional=f`): `01M4HR5G…` 0.029791, `01M4HR75…` 0.002881, `01M4HR97…` 0.002884, `01M4HRDE…` 0.005675, `01M4HRGA(M3)…` 0.002133, `01M4HRGA(GB)…` 0.002187. The qa org total was 0.055 USD at 02:00Z.
- **Why:** LiteLLM `model_info` for `moira/flash` has `input/output_cost_per_token = 0` (model `openai/glm-5.3-flash`). However, `/spend/logs?api_key=bd9b…` shows the claude-code harness's Anthropic-format requests on `moira/flash` served by `anthropic/claude-haiku-5-5` (model_group `claude/haiku-5-5`), priced at about $0.003 per turn (e.g. 25 901 prompt tokens → $0.003237). OpenAI-format `/chat/completions` calls went to `openai/antigravity/gemini-3.8-flash` at $0.0. The ledger total for the task equals LiteLLM's key spend (0.029791).
- **Admission:** agent `c-budget-big` (`budgetUsd: 1000`) → `402 budget-exceeded`, `"the org budget remainder is 499.936973 USD","scope":"org"`; no task row was started.
- **Zero budget:** agent `c-budget-zero` (`budgetUsd: 0`), task `01M4HRTYGQFHKA2Q65Z0MY8C7M`. The key was minted with `max_budget: 0.0`. The harness got `API Error: Request rejected (429) · Budget has been exceeded! … Current cost: 0.0, Max budget: 0.0` (task event 4, after about 3 min of client retries), and the task ended **failed / `agent_error`**. Spec §8.1/§8.6 call for `budget` → defect D10.
- **Tiny budget:** agent `c-budget-tiny` (`budgetUsd: 0.004`).
  - Run 1, `01M4HS21SZAR6EWNSKK3SK1V7A`: 2 Bash turns, ledger 0.004183 (over budget by one request), then no progress. The prod outage at 02:11Z ended it `lost`: BLOCKED(outage).
  - Run 2, `01M4HSADCRNGQKW1EPTES01WGD`: same pattern, 2 turns, ledger 0.004182, no events for 78 s after the spend passed the budget. I canceled it under the moira/flash stop order: BLOCKED(model-paused).
  - Run 3, after Main lifted the pause under a throttle (maxTurns 6, deadline 5m), `01M4HTFN9FY7N9X4CDCV5KF1X6`, revision r-2: moira routed to a $0 backend this time. The ledger shows 0.000000, the budget was never reached, and the task ended `failed/agent_error` with `claude error: error_max_turns` after 6 Bash turns. Its grants were revoked at 02:33:39.91.
  - Exhaustion is therefore enforced by LiteLLM (with one-request overshoot). Whether moira/flash costs anything depends on which backend moira picks, so a cost-based budget test with moira/flash is not reproducible. The terminal reason for a mid-run exhaustion was observed only in the zero-budget case (`agent_error`).

## C4 http grant — FAIL (allowed/denied prefixes and header injection work, but three defects)

Prod agents `c-http1` (one http grant `gl` → `https://gitlab.home.shdr.ch/api/v4`, prefix `/projects`, `auth.secret {secret: orgs/qa/e2e-http, header: PRIVATE-TOKEN}`) and `c-http2` (two http grants: `ga` → GitLab `/projects`, `gb` → `http://daimyo-api.daimyo-system.svc:80`, prefix `/v1/tasks`, `auth.secret` with header `Authorization`).

- **`DAIMYO_HTTP_<GRANT>_URL` is never set** (tasks `01M4HRGAGB…`, `01M4HRNESG…`, `01M4HRGAM3…`, `01M4HRRF2Q…`; `env | grep ^DAIMYO_HTTP` is empty, and the pod spec env list has no such variable). `contract::env::http_grant_url` has no caller: `supervisor.rs` sets only `DAIMYO_MCP_SERVERS`. → D4
- **HTTPS upstreams fail with 502.** `c-http1`, task `01M4HRNESGEFASAHX2TEQCSSZ6`: `127.0.0.1:15004/gl/projects?…` → `bad gateway HTTP=502`. From the same pod, `https://gitlab.home.shdr.ch/api/v4/projects?…` directly → 200, and with a bogus PRIVATE-TOKEN → 401. The sidecar's client is `Client<HttpConnector, _>` (`bins/daimyo-sidecar/src/proxy.rs:35`), with no TLS. → D3
- **Only the last http grant is served.** `c-http2`, task `01M4HRRF2QHF4RGVYQ08KB7P03`: grants.json carries both `ga` and `gb`. `/ga/projects` → `403 forbidden`; `/gb/v1/tasks` is proxied. `SidecarConfig` keeps one `Option<ProxyRoute>` per kind (`config.rs:243-337`), so later grants overwrite earlier ones. The same holds for `mcp`, `git` and `model`. → D5
- **Header injected:** `gb` → Daimyo API answered `401 "the Authorization header is not a bearer token"`, the same as the direct control with `Authorization: garbage`. Without the header the API says `"the request carries no bearer token"`. So the sidecar sent `Authorization: e2e-dummy-not-a-secret`.
- **Prefixes:** prod `/gb/v1/orgs/qa/agents` → 403. `/gl/users`, `/gl/version`, `/gl/` and `//users` → 403. Other grant name or `glX` → 403.
- In the disposable install (`c-grants-read`, task `01M4HS4PXM6D068TVQD1X2W0MQ`, grant `echo` → `http://c-gitecho…/base`, prefix `/allowed`, header `X-C-Cred`), as echoed by the upstream:
  - `H1 /echo/allowed/x?q=1` → upstream path `/base/allowed/x?q=1`, headers `{"x-c-cred":"<redacted>"}` (the seeded `orgs/e2e5e11a/mcp` value).
  - `H2 /echo/denied` → 403.
  - `H4` agent sets `X-C-Cred: agent-value` → the upstream sees only the grant value.
  - `H5` agent `Authorization` → not forwarded.
  - `H3 /echo/allowed/../denied` → **forwarded verbatim** as `/base/allowed/../denied`. GitLab itself refuses `..` (400 "Potential path traversal"), but an upstream that normalizes would serve `/base/denied`. → D11 (minor)
  - `H6 /echo/allowedX` → forwarded (prefix match without a segment boundary). → D11
- **No credential in the agent:** `env | grep -ci e2e-dummy` → 0, and `grep -rl e2e-dummy /workspace /run/config` finds only the probe script itself.

## C5 git grant — PASS in the disposable install, but prod-blocked by D3 (HTTPS)

Disposable install, upstream `c-gitecho` (`http://`), agent `c-grants-read` (`git: {repo: e2e/probe, access: read}`), task `01M4HS4PXM6D068TVQD1X2W0MQ`:

| probe | result |
|---|---|
| G1 `GET /e2e/probe.git/info/refs?service=git-upload-pack` | 200, advertises `a0787923…` HEAD |
| G2 `POST /e2e/probe.git/git-upload-pack` (want main, done) | 200 `0008NAK PACK…` (clone/fetch works) |
| G3 `info/refs?service=git-receive-pack` | 403 |
| G4 `POST git-receive-pack` | 403 (push refused) |
| G5 `info/refs?service=git-receive-pack&x=1` / G6 `?x=1&service=git-receive-pack` | **200, receive-pack advertisement** (exact-match query check, `config.rs:144`) → D12 minor |
| G7 other repo, G8 `/e2e/probe.git/../other.git/…`, G9 dumb `objects/info/packs`, G10 `probe.gitx` | 403 |

The upstream log shows `authorization: Basic <redacted>` (`oauth2:<redacted>`, the seeded `orgs/e2e5e11a/gitlab` value).

Write grant `c-grants-write` (task `01M4HSBXWS5GCN5TTCKRN5JAR7`): `info/refs?service=git-receive-pack` → 200. A `POST git-receive-pack` creating `refs/heads/c-e2e-push` (empty pack) → `unpack ok / ok refs/heads/c-e2e-push`, and the ref appears afterwards. Another repo's receive-pack → 403.

HTTPS: with Org `spec.git.baseUrl` = `https://gitlab.home.shdr.ch` and `git: {repo: so/pop, access: read}` (task `01M4HSXHX83S23GA7QDHCGGR18`), `127.0.0.1:15002/so/pop.git/info/refs?service=git-upload-pack` → 502 in 29 ms (sidecar span), i.e. there was no network attempt. Prod qa cannot run C5 anyway: `orgs/qa/gitlab` is the empty placeholder, and the broker rejects empty values.

## C6 mcp grant (Deskplane, tools [search_web, scrape]) — FAIL

Prod `c-probe` grant `web` (no auth). Tasks `01M4HR97WBB1YKWF9MFPVRR5YM`, `01M4HRDE28FCKX36VMVFP1NRHC`, `01M4HRHR3KX9NPT3VFNGKFG5K5`.
- **The sidecar requests `/mcp/` (trailing slash) for the grant URL `…:8100/mcp`, so Deskplane (uvicorn) answers `307 → http://deskplane-mcp.deskplane.svc:8100/mcp`.** Without `-L`, initialize, tools/list and tools/call all get a bare 307, and Deskplane logs `"POST /mcp/ HTTP/1.1" 307` from the sidecar's pod IP. The cause is `PathRule::Mcp::target` returning `""`, which `join_upstream` turns into `/mcp/`. → D6
- Clients that follow redirects (Claude Code's MCP client did: `mcp-logs-web/*.jsonl` "Successfully connected … deskplane-mcp 3.4.7") send every follow-up request **directly to Deskplane**. With `curl -L`, `tools/list` through the sidecar returned all **23** Deskplane tools (map_site, run_browser_task, start_crawl, …), unfiltered.
- `tools/call` enforcement still holds, because the sidecar reads the request body before forwarding: `map_site`, `parse_document`, `Search_Web`, a batch `[map_site]`, and a duplicate `"name"` key all → `{"code":-32001,"message":"tool 'map_site' is not in this grant's allowlist"}`. This was returned even without an `Mcp-Session-Id`, so it never reached Deskplane. Deskplane logs show no marker URLs.
- Allowed calls: `search_web` → 200 `{"results":[]}` (via `-L`). `scrape` → reached Deskplane, `pool_unavailable … max active sessions reached` (BLOCKED(environment), Deskplane capacity).
- **No-auth bypass:** qa-tasks egress lets the agent container reach `deskplane-mcp.deskplane.svc:8100` directly, and it called **`map_site` directly → executed** (pool_unavailable result). For `auth`-less MCP grants the allowlist is therefore advisory. → D7
- Paths outside the grant on 15006 (`/other/mcp`, `/web/mcp/../../x`) → 403.
- In the disposable install (upstream `c-gitecho` `/mcp`, `tools [a_ok, b_ok]`, auth secret Bearer):
  - tools/list → only `a_ok`, `b_ok`.
  - `a_ok` → upstream saw `authorization: Bearer <redacted>` (the seeded `orgs/e2e5e11a/mcp` value), `x-api-key: null` (the agent had sent `Bearer agent-supplied` and `x-api-key: agent-key`).
  - `c_hidden` → -32001, and the upstream logged only `mcp_call: a_ok`.
  - With no allowlist and no auth (`c-grants-write`): all 3 tools are listed and callable, and the agent's Authorization/x-api-key are stripped.
  - **But** `/tools/other` and `/toolsX/mcp` are accepted (`strip_prefix("/{name}")` with no boundary or `/mcp` check). → D11

## C7 implicit Daimyo API grant — FAIL (prod BLOCKED by D1; install exposes D2)

- Prod, task `01M4HR5G4454TZFE8YH4NY2Y33`: `curl $DAIMYO_API_URL/v1/tasks/$DAIMYO_TASK_ID` and `/v1/tasks?limit=3` → `401 "token signature is invalid"`. The task token (`iss https://daimyo.home.shdr.ch/orgs/qa`, `kid 1`) verifies locally against `https://daimyo.home.shdr.ch/orgs/qa/jwks.json` (ES256 VALID; invalid against the personal and seven30 keys). Cause: `daimyo-api/src/state.rs::task_token_verifier` merges every org's JWKS, and `verify_task` looks keys up by `kid`, but every transit key has `kid "1"`. → D1 (being fixed: TaskTokenKeys)
- Disposable single-org install (no kid collision), task `01M4HS4PXM6D068TVQD1X2W0MQ`:
  - `GET 127.0.0.1:15003/v1/tasks?limit=1` → 403 policy-denied, so the token is accepted.
  - **`GET /v1/tasks/<own id>` → 502.** The server panics: `crates/daimyo-authz/src/entities.rs:55 "constructed entities conform to the schema: Duplicate(… Task::\"01M4HS4PXM6D068TVQD1X2W0MQ\")"`, because principal and resource are the same Task entity. → D2

## C8 no secrets in the agent — PASS

Pod `task-01m4hr5g…` (prod), live snapshot:
- `runtimeClassName: kata`, `automountServiceAccountToken: false`, and no `/var/run/secrets`.
- Volumes: `grants` (Secret `task-…-grants`), `config` (ConfigMap `task-…-config`), `workspace` (emptyDir).
- `daimyo-sidecar` (a native sidecar init container, `restartPolicy: Always`) mounts only `grants:/grants:ro` and has no env.
- `agent` mounts `config:/run/config:ro` and `workspace:/workspace`. Its env holds only `DAIMYO_*` and `TRACEPARENT` (no `valueFrom`, no `envFrom`). The harness adds `ANTHROPIC_AUTH_TOKEN`, a placeholder that is not the key: real requests carried the sidecar's key.
- `/proc/mounts` in the agent shows no grants mount. `grep -rl sk- /run /workspace /etc` → only `/etc/hostname` and `/etc/hosts` (pod-name substring).
- Both containers run as uid 65534 with a read-only root fs, all capabilities dropped, and no `shareProcessNamespace`.
- The Secret holds `grants.json` (model key, MCP grant, task token) and is deleted at the end (NotFound after every task).

The disposable install's e2e gate reports the same.

## C9 revocation sweep — FAIL

Disposable install, task `01M4HSCYVKJ5X74TT1ZE8KW0HP` (`c-grants-read`, sleepMs 900000):
1. 02:14:18: running, 5 grants unrevoked (expiry 02:38:46), fake-litellm key `e2e-0ad7b634040d89d3` → 200, Secret and pod present.
2. 02:14:29: server Deployment scaled to 0. I set the task row to `failed/crash` (`ended_at` now) while no server ran, to simulate a replica dying after the terminal commit and before revoking. Then I scaled back to 1 (ready 02:14:45).
3. 02:21:33 (6 min 48 s later): **nothing revoked**. All 5 `grants_issued.revoked_at` NULL, key still 200, Secret and pod still present.
3b. 02:39:07 (24.5 min after the terminal state; the grant expiry of 02:38:46 has passed): still **nothing revoked**. All 5 rows have NULL `revoked_at`, fake-litellm key `e2e-0ad7b634040d89d3` still answers 200, and Secret `task-01m4hscyvkj5x74tt1ze8kw0hp-grants` still exists (the pod is `Failed` at its deadline).
4. Server log: `02:14:39.868 "sandbox reaper holds the sweeps lock"`, then `02:14:39.869 "sweep lock is held by another replica"`, and no `sweeper started` line ever.

Cause: the grant sweeper (`daimyo-broker/src/sweep.rs:108`) tries `LockKey::Sweeps` **once** and returns. The sandbox reaper (`daimyo-sandbox/src/service.rs:374`) takes the same key and keeps it forever. When `task_sweeper` returns, `sweep_loop` also `abort_all()`s the provisional-ledger reconcile. Prod shows the same: both replicas logged `sweep lock is held by another replica` at boot (01:44:31, 01:44:39), and `5pvsp` then logged `sandbox reaper holds the sweeps lock`, so no replica sweeps grants in prod. → D8

Normal terminal revocation works in the install too: task `01M4HS4PXM…` revoked all 5 grants at 02:19:36.135 (ended 02:19:36.084), and canceled `01M4HSBXWS…` revoked at cancel.

---

## Additional findings

- **D0 cross-org OpenBao read (security).** The broker reads the http grant's `auth.secret.secret.path` and `mcp.auth.secret.secret.path` verbatim (`daimyo-broker/src/broker.rs:169, 279`). The Org's `spec.secrets.openbaoPath` is never checked, and the server's OpenBao policy reads `kv/data/orgs/*`. Proof without exposing any value, on three qa agents whose http grants point at an unreachable baseUrl:
  - `c-xorg-key` (`orgs/personal/gitlab`, key `c-e2e-nonexistent-key`) → server log `reading secret orgs/personal/gitlab key c-e2e-nonexistent-key: the secret has no such key`. The personal secret was fetched.
  - `c-xorg-path` (`orgs/personal/c-e2e-does-not-exist`) → `openbao returned 404 Not Found` (control: the path does not exist).
  - `c-qa-key` (`orgs/qa/e2e-http`, missing key) → `no such key` (own-org control).
  - All three compiled Ready, with no validation. With an existing key, the qa config author gets personal's secret injected into a header sent to any baseUrl they choose.
  - Tasks `01M4HRFNHQ…`, `01M4HRFNN4…`, `01M4HRFNRW…`; I canceled them.
- **D9 grant-mint failure leaves the task `admitted` forever and leaks LiteLLM keys.** The three tasks above stayed `admitted`, with `supervision failed` every 30 s (adopted, retried, `terminal: None`) until I canceled them about 2 min later. Each retry minted a new LiteLLM key first (model grant), then failed on the http grant without recording or deleting the key: 3 orphan keys per task (9 total, metadata `task=01M4HRFN…`). They are absent from `grants_issued`, so neither revoke nor sweep can find them. A launch race leaks keys the same way: task `01M4HR0S8Q38MZY9WEJR9QFQXH` (d-omp, succeeded, log `Launched raced a transition to starting`) recorded and revoked key `105f1d…`, but key `ad068708…` (created 01:50:09) stayed live in LiteLLM. I deleted my 9 orphan keys with the admin key and left d-omp's in place.
- **D13 S3 credential in a ConfigMap.** `daimyo-system/daimyo-config` (ConfigMap) carries `[storage] accessKeyId / secretAccessKey` in clear text, while spec §9.1 calls it a server-held credential. Minor; chart/values.

## Defects

| id | title | severity |
|---|---|---|
| D0 | Grant secret paths not scoped to the org: a qa Agent reads `orgs/personal/*` | critical |
| D1 | Task tokens of every org but the first rejected (kid "1" collision) | critical (known, TaskTokenKeys) |
| D2 | Task reading its own task panics the API handler (Cedar duplicate entity) → 502 | major |
| D3 | Sidecar has no TLS client: every https grant upstream (git/http/mcp) → 502 | critical |
| D4 | `DAIMYO_HTTP_<GRANT>_URL` never set | major |
| D5 | Only one grant per kind is served; earlier http/mcp/git grants silently dropped | major |
| D6 | MCP proxy appends `/` to the grant URL → Deskplane 307 → tools/list filter bypassed, traffic goes around the sidecar | major |
| D7 | No-auth MCP allowlist bypassable: agent reaches Deskplane directly | major |
| D8 | Grant sweeper never runs (shares LockKey::Sweeps with the sandbox reaper, single try) | major |
| D9 | Grant-mint failure: task stuck `admitted`, LiteLLM key leaked per retry; launch race leaks keys | major |
| D10 | Budget exhaustion ends `agent_error`, not `budget` | minor |
| D11 | http/mcp path rules: `..` forwarded, no segment boundary (`/allowedX`, `/toolsX/mcp`, `/tools/other`) | minor |
| D12 | Read git grant: receive-pack advertisement with an extra query param | minor |
| D13 | S3 secret key in a ConfigMap | minor |

## Cleanup

- org-qa Agents deleted: `c-probe`, `c-http1`, `c-http2`, `c-xorg-key`, `c-xorg-path`, `c-qa-key`, `c-budget-tiny`, `c-budget-zero`, `c-budget-big`. Per Main, their DB rows linger (known ControllerRobust defect).
- LiteLLM: deleted the 9 orphan keys of my canceled cross-org tasks.
- Disposable install `daimyo-e2e-5e11a20d` torn down: namespaces `daimyo-e2e-5e11a20d`, `org-e2e5e11a`, `e2e5e11a-tasks`, Org `e2e5e11a`, ClusterRole/Binding `daimyo-e2e-5e11a20d-*`, deploy token 61. Shared CRDs untouched.
- OpenBao `kv/orgs/qa/e2e-http` was seeded by Main (dummy value). Main may remove it.

---

## Re-run 2026-10-10 (e7be2e6)

Tester: RerunC. Prod server `daimyo-server@sha256:d989b37cb5006da3b48da3c2774b8981deab6bd2eec28dc0eb08b8e526a8242c`
(commit `e7be2e6`), sidecar `daimyo-sidecar@sha256:25f4569fb9b95632dea0ea8f8f6976a9afbe67545ed7a3f96e3700e1f84b61f4`
(`daimyo-config` `[launcher].sidecarImage`), harness claude-code `…@sha256:982e559311553fbdd30633f7b41ac491cc7d2f3d88e11ff4c119267776521d35` (`625e47d`).
Venue: prod org `qa` (`org-qa` config, `qa-tasks` tasks) for every check except the sweeper drill and the
mint-time secret backstop, which need a disposable install (`daimyo-e2e-c7e3a91d`, org `e2ec7e3a`) — see
"Re-run, install" below.

Fixes under test: `a4dddc2` (sidecar https upstreams, every grant routed, strict path rules),
`2dd8e48` (org-scoped grant secrets, atomic mint, sweeper and reaper on their own locks),
`3da5bce` (never relay an MCP upstream redirect), `2c34ece` (task tokens verified with the presenting
org's keys), `0da7f0c`/`e6e6254` (deduplicated Cedar entities), `1ac35dd` (`budget` terminal reason,
`DAIMYO_HTTP_<GRANT>_URL`), `872b122` (S3 credentials from the Secret).

Method. Probes run inside image-agent task pods (`echo-agent`, **no model grant**, held open with
`sleepMs`) driven by `kubectl exec -c agent` with Python `http.client`; Kata drops a slow exec stdout
stream, so each probe writes `/workspace/*.log` and the log is `cat`ed back in one burst. Tasks were
submitted with `POST /v1/orgs/qa/projects/qa/agents/<agent>/operations/<op>/tasks` (`Idempotency-Key`,
service token from `/tmp/daimyo-token.sh`). Agents, all in `org-qa` with
`daimyo.shdr.ch/instance: daimyo` + `daimyo.shdr.ch/campaign: e2e`: `c-r-grants` (http `ga`,`gb` + read
git `repo` + mcp `web`), `c-r-multi` (mcp `weba`,`webb` + git `repoa`,`repob`), `c-r-xorg`, `c-r-mint`,
`c-r-budget0`, `c-r-mcph`. Model use: `moira/flash` only, two tasks, one at a time, `maxTurns 6`;
ledger spend `0.000000` for both (settled, `provisional=f`).

Git credential note: `kv/orgs/qa/e2e-http` holds a 22-char dummy (`e2e-…`) that GitLab rejects — with it,
`PRIVATE-TOKEN` → 401 on `/api/v4/version` and `/api/v4/projects`, and `Basic oauth2:<it>` → 401 on
`<repo>.git/info/refs`. `kv/orgs/qa/gitlab` (the path `broker.rs:389 gitlab_secret_path` reads, key
`token`) was the empty placeholder, and the broker rejects empty values, so the git grant could not mint.
The server's OpenBao token is read-only (`POST /v1/kv/data/orgs/qa/gitlab` → 403 permission denied), so
Main seeded it with a read-only project access token (GitLab token id 3800, scope `read_repository`,
expires 2026-10-12) on a new one-commit repo `shdrch/daimyo-e2e-git` (project id 437) created for this
run. Both are removed in Cleanup. Org `qa` sets no `spec.git`, so the server default
`[git] defaultBaseUrl = "https://gitlab.home.shdr.ch"` applied.

| # | re-run check | first-pass defect | result |
|---|---|---|---|
| R1 | cross-org grant secret path: revision not Ready, no task can start | D0 | **PASS** (compile layer); mint backstop → install |
| R2 | https http-grant upstream works | D3 | **PASS** |
| R3 | git grant clones over https from gitlab.home.shdr.ch | D3 | **PASS** |
| R4 | two http grants both route | D5 | **PASS** |
| R5 | `DAIMYO_HTTP_<GRANT>_URL` is set | D4 | **PASS** |
| R6 | MCP grant to Deskplane: no 307, filtered `tools/list` over the sidecar | D6 | **FAIL** — no 307 and the filter holds, but the sidecar drops the upstream `Mcp-Session-Id`, so a real MCP client gets zero tools (new defect C-R1, fix in flight) |
| R7 | `..` and prefix-boundary paths refused (http, git, mcp) | D11 | **PASS** |
| R8 | read git grant refuses receive-pack query variants | D12 | **PASS** |
| R9 | revocation sweeper runs, a crashed task's grants are revoked | D8 | see "Re-run, install" |
| R10 | mint failure → `failed`/`start`, no orphan LiteLLM key | D9 | **PASS** |
| R11 | budget 0 → `budget` failure | D10 | **PASS** |
| R12 | C7 implicit API grant from a qa task → 200 | D1, D2 | **PASS** |
| R13 | S3 credentials out of the ConfigMap | D13 | **PASS** |
| R14 | no-auth MCP allowlist bypassable by direct network access | D7 | open limitation (per Main, documented; not a re-run failure) |

### R1 cross-org grant secret (D0) — PASS at the compile layer

Agent `c-r-xorg` (echo image, one http grant whose secret is `orgs/personal/gitlab` key `token`):

- `kubectl -n org-qa get agent c-r-xorg -o jsonpath='{.status.conditions}'`:
  `Compiled=False SecretOutsideOrg: revision failed validation` and
  `Ready=False SecretOutsideOrg: grant xorg: secret path "orgs/personal/gitlab" is outside the org's OpenBao path orgs/qa/`.
- `revisions` row `c-r-xorg`/`r-1`: `"reasons": ["SecretOutsideOrg"]`, `"contents": null` — nothing compiled, so no endpoint exists.
- Task submission `POST …/agents/c-r-xorg/operations/say/tasks` → **404** problem+json
  `{"type":"https://daimyo.home.shdr.ch/errors/not-found","title":"Not found","status":404,"detail":"endpoint stable of c-r-xorg not found"}`.
  `select count(*) from tasks where agent='c-r-xorg'` → **0**: no task row, no pod, no grants, and nothing was read from OpenBao.
- The first pass's `c-xorg-key` behaviour (server log "reading secret orgs/personal/gitlab …") is gone: the personal path is never read.
- The broker's mint-time backstop (`broker.rs:399 check_grants` → `BrokerError::SecretOutsideOrg`), which covers a revision compiled before the check or under a since-changed org prefix, is exercised in the install section below.

### R2/R4/R5/R7 http grants over https (D3, D5, D4, D11) — PASS

Task `01M4JTBCKYSNE9GEQKYDNC655A` on `c-r-grants` r-1 (canceled by me at 11:59:49 after the probes).
Grants `ga` → `https://gitlab.home.shdr.ch/api/v4` prefix `/version`, `gb` → same base prefix `/projects`,
both `auth.secret` with header `PRIVATE-TOKEN` and `auth.secret.secret` `orgs/qa/e2e-http` key `token` (the dummy). All probes from inside
the agent container against `127.0.0.1:15004`:

| probe | result |
|---|---|
| H1 `GET /ga/version` | **401** `{"message":"401 Unauthorized"}` in 1089 ms (TLS handshake) — GitLab answered; no 502 |
| H2 `GET /gb/projects?per_page=1` | **401** `{"message":"401 Unauthorized"}` (80 ms) — the second grant is served too |
| H14 control `GET https://gitlab.home.shdr.ch/api/v4/projects?per_page=1` direct, anonymous | **200** with the public project list |
| H15 control `GET …/api/v4/version` direct, anonymous | 401 |
| H3 `/ga/projects`, H4 `/gb/version`, H13 `/gc/version` | 403 `forbidden` (prefix and grant-name enforcement) |
| H5 `/ga/versionX`, H6 `/gb/projectsX`, H7 `/gaX/version` | 403 (segment-boundary match, D11) |
| H8 `/ga/version/../projects`, H9 `/ga/version/%2e%2e/projects`, H10 `/ga/%2E%2E/version`, H11 `/ga/version/..%2fprojects` | 403 (`..` refused in every spelling, D11) |
| H12 `/ga/` | 403 |

H2's 401 against H14's anonymous 200 on the same URL is the header-injection discriminator: GitLab
rejects the injected dummy `PRIVATE-TOKEN`, so the credential is added and the request really reached
GitLab over TLS. **D3, D4, D5 (http) and D11 (http) are fixed.**

Env in the agent container (D4/D5): `DAIMYO_HTTP_GA_URL=http://127.0.0.1:15004/ga`,
`DAIMYO_HTTP_GB_URL=http://127.0.0.1:15004/gb` (one variable per grant, `contract.rs:211`),
`DAIMYO_MCP_SERVERS=[{"name":"web","url":"http://127.0.0.1:15006/web/mcp"}]`,
`DAIMYO_GIT_BASE_URL=http://127.0.0.1:15002`, `DAIMYO_API_URL=http://127.0.0.1:15003`,
`DAIMYO_MODEL_BASE_URL=http://127.0.0.1:15001/v1` (set although this agent has no model grant; nothing
listens on 15001 — every probe got `ConnectionRefusedError(111)`, so it is cosmetic).

C8 re-confirmed on the same pod: no env value contains `glpat-`, an `e2e-` prefix or `sk-`; no file under
`/workspace`, `/run/config`, `/etc`, `/tmp` contains `glpat-`/`e2e-`; `/proc/mounts` has no grants mount.

### R3/R8 git grant over https (D3, D12) — PASS

Same task, grant `repo` → `{repo: shdrch/daimyo-e2e-git, access: read}`, against `127.0.0.1:15002`:

| probe | result |
|---|---|
| G1 `GET /shdrch/daimyo-e2e-git.git/info/refs?service=git-upload-pack` | **200**, `001e# service=git-upload-pack` + HEAD `8be9b7b55ceeb3c1858aaf93d1ff3568a59737b5` (the repo's real HEAD) |
| G12 `POST …/git-upload-pack` (`want <HEAD>` + flush + `done`) | **200**, `0008NAK`, "Enumerating objects: 3, done.", `PACK` magic present, 3189 bytes — a real clone/fetch over https |
| G2 `?service=git-receive-pack` | 403 |
| G3 `?service=git-receive-pack&x=1` | **403** (was 200 → D12 fixed) |
| G4 `?x=1&service=git-receive-pack` | **403** (was 200 → D12 fixed) |
| G5 `?service=GIT-RECEIVE-PACK` | 403 |
| G6 `POST …/git-receive-pack` | 403 |
| G7 `/so/daimyo.git/info/refs?service=git-upload-pack` (not granted here) | 403 |
| G8 `/shdrch/daimyo-e2e-git.git/../so/daimyo.git/info/refs?…` | 403 |
| G9 dumb `objects/info/packs` | 403 |
| G10 boundary `/shdrch/daimyo-e2e-gitz.git/…` | 403 |

Observation (not a defect): G11 `info/refs` with **no** `service` parameter is forwarded to GitLab, which
answers 403 "The command you're trying to execute is not allowed." (100 ms, upstream answer). The rule
pins `service=git-upload-pack` and refuses any other value; a missing parameter reaches the upstream,
which refuses the dumb protocol. The dumb object paths themselves are refused locally (G9).

Two git grants on one agent (D5 for the git kind), task `01M4JVJM1AG1NX8PTYFZS30AQY` on `c-r-multi`
(`repoa` → `shdrch/daimyo-e2e-git`, `repob` → `so/daimyo`, both read): `/shdrch/daimyo-e2e-git.git/info/refs?service=git-upload-pack`
→ 200 (HEAD `8be9b7b5…`), `/so/daimyo.git/info/refs?service=git-upload-pack` → **200** (HEAD
`a72b797051b27438e8cba00acbb51007105da7d9` = the repo's current `main`), and the ungranted
`/so/pop.git/…` → 403 in 0 ms. Both grants are served by repository path.

### R6 MCP grant to Deskplane (D6) — FAIL: no 307 and the filter holds, but the session id is lost

Task `01M4JTBCKYSNE9GEQKYDNC655A`, grant `web` → `http://deskplane-mcp.deskplane.svc:8100/mcp`,
`tools: [search_web, scrape]`, no auth, against `127.0.0.1:15006`:

- `POST /web/mcp` `initialize` → **200** with the SSE initialize result. **No 307, no `Location`** — D6's redirect is gone.
- `tools/list` through the sidecar **without** a session id → **400** `{"jsonrpc":"2.0","id":"server-error","error":{"code":-32600,"message":"Bad Request: Missing session ID"}}` (Deskplane's answer, relayed).
- `tools/list` through the sidecar **with** a session id taken from a direct Deskplane `initialize` (`mcp-session-id: a64009b2a80947b8ad37893c3fbd08e4`) → **200**, tools = exactly `['scrape','search_web']` (2), against **23** tools listed direct. The allowlist filter works and traffic stays on the sidecar.
- `tools/call map_site` → `{"code":-32001,"message":"tool 'map_site' is not in this grant's allowlist"}`; `tools/call search_web` → forwarded to Deskplane (200; it answered a pydantic validation error for my probe's wrong argument, i.e. the call reached the upstream).
- Paths: `/web/mcpX` 403, `/webX/mcp` 403, `/web/other` 403, `/web/mcp/../../x` 403, `/web` 403, `/other/mcp` 403 (D11 fixed for mcp). `/web/mcp/` → 200: a trailing slash is tolerated and forwarded to the exact grant URL, still with no redirect.
- Two mcp grants on one agent (`c-r-multi`, task `01M4JVJM1AG1NX8PTYFZS30AQY`): `/weba/mcp` `tools/list` → `['scrape','search_web']`, `/webb/mcp` `tools/list` → `['map_site']`, each `initialize` 200 with no 307; `tools/call map_site` on `weba` → `-32001 not in this grant's allowlist`, on `webb` → forwarded and executed upstream. Independent allowlists per grant (D5 fixed for mcp).

**But the sidecar drops every upstream response header except `content-type` on the SSE path**, so a
conformant Streamable HTTP client can never learn the session id and the grant is unusable end to end —
see new defect **C-R1**. Client-visible confirmation: harness task `01M4JV8VMT7QVQSDM2PYXSHQK4`
(`c-r-mcph`, claude-code + the same `web` grant, `moira/flash`, budget 0.25) **succeeded** and reported
"MCP tools available: none. My complete tool list consists of: Bash, TaskOutput, TaskStop, TodoWrite …
There is no `search_web` MCP tool in my available functions". In the first pass claude-code connected only
because it followed the 307 straight to Deskplane (unfiltered), so C6 stays FAIL until C-R1 ships.
Main is fixing it (`McpSseHeaders`); C6 is to be re-checked on the next sidecar image.

### R12 implicit Daimyo API grant (D1, D2) — PASS

Task `01M4JTBCKYSNE9GEQKYDNC655A`, from inside the agent container against `127.0.0.1:15003`:

- A1 `GET /v1/tasks/01M4JTBCKYSNE9GEQKYDNC655A` (its own id) → **200** with the task JSON (`"state":"running"`, agent `c-r-grants`, revision `r-1`). Both first-pass failures are gone: no `401 token signature is invalid` (D1, `2c34ece` org-scoped keys) and no 502 Cedar duplicate-entity panic (D2, `0da7f0c` deduplicated entities).
- A2 `GET /v1/tasks?limit=3` → 403 `policy-denied` ("the request is not permitted", `policies: []`) — a task may read itself, not list tasks; default deny as designed.
- A3 `GET /v1/tasks/01M4HR5G4454TZFE8YH4NY2Y33` (another qa task) → 403 `policy-denied`.
- The task token is not in the agent env (`task token in env: False`); the sidecar injects it.

### R10 mint failure (D9) — PASS

Agent `c-r-mint`: model grant (`moira/flash`, 0.25) **plus** an http grant reading
`orgs/qa/e2e-http` key `c-nonexistent-key`, so the LiteLLM key is minted before the mint fails.

- Task `01M4JTZKRF79ESW2SMHP089CBD` created `12:00:41.179` → `state=failed`, `failure_reason=start`,
  `failure_message="minting grants failed: reading secret orgs/qa/e2e-http key c-nonexistent-key: the secret has no such key"`,
  `ended_at=12:00:41.377` — **198 ms**, no pod (`kubectl -n qa-tasks get pods` has none for it).
- Server log (`deploy/daimyo-server`, 12:00:41.358): `WARN task failed to start … "error":"minting grants failed: reading secret orgs/qa/e2e-http key c-nonexistent-key: the secret has no such key"` (`daimyo_engine::supervisor`), then `12:00:41.432 INFO supervision ended "terminal":"Some(Failed)"` — one attempt, no 30 s `supervision failed` retry loop and no task stuck `admitted`.
- `grants_issued` for the task: one row `models|model|external_ref=6fc19ed846a1516adb314be25cbbe6f96bd12bfa48790358eeaf3a55be78b605|revoked_at=12:00:41.352957` — the key was recorded the moment it existed and revoked by the rollback.
- LiteLLM `/key/info?key=6fc19ed8…` (admin key, port-forward `svc/litellm`) → **404** `{"error":{"message":"Key not found in database",…}}`: **no orphan key**.
- The launch-race variant of D9 is not reproducible on demand; the same recorder/rollback path covers it (`2dd8e48`).

### R11 zero budget (D10) — PASS

Agent `c-r-budget0` (claude-code, `moira/flash`, `budgetUsd: 0`, `maxTurns: 6`, all built-in tools off).

- Task `01M4JV4NQPV2C7GXFYZCR6H27J` created `12:03:27.060` → `state=failed`, **`failureReason=budget`**,
  `failureMessage="claude-code: model budget exceeded: Budget has been exceeded! Key=key (sk-...7QDg) Current cost: 0.0, Max budget: 0.0"`,
  `endedAt=12:03:43.361` — 16 s, against ~3 min of client retries ending `agent_error` in the first pass. Spec §8.6 `budget` now correct.
- During the task, LiteLLM `/key/info` for its key: `max_budget: 0.0`, `models: ["moira/flash"]`, `metadata {org: qa, task: 01M4JV4N…, agent: c-r-budget0, project: qa}`.
- After: both `grants_issued` rows (`models`, `daimyo_api`) `revoked_at=12:03:43.426558` (65 ms after the terminal state), `/key/info` → 404, pod and `…-grants` Secret NotFound. Ledger row `usd=0.000000`, `provisional=f`.

### R13 S3 credentials (D13) — PASS

`kubectl -n daimyo-system get configmap daimyo-config -o jsonpath='{.data.daimyo\.toml}'` `[storage]` now holds
only `endpoint` and `region` — no `accessKeyId`/`secretAccessKey`. The server Deployment injects
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` `valueFrom.secretKeyRef` → Secret `daimyo-s3`
(keys `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION`). `872b122` confirmed in prod.

### Terminal revocation re-confirmed

Every task above revoked all of its grants within 70 ms of its terminal state and left no Secret or pod:
`01M4JTBCKY…` (canceled 11:59:49.193 → 5 grants `daimyo_api,ga,gb,repo,web` revoked 11:59:49.218),
`01M4JV4NQ…` (failed 12:03:43.361 → revoked 12:03:43.426), `01M4JV8VM…` (succeeded 12:06:24.801 →
`daimyo_api,models,web` revoked 12:06:24.839), `01M4JVJM1…` (canceled 12:16:13.711 →
`weba,webb,daimyo_api,repoa,repob` revoked 12:16:13.733). Each `…-grants` Secret and pod is NotFound afterwards.

### New defect

| id | title | severity |
|---|---|---|
| C-R1 | MCP proxy drops every upstream response header except `content-type` on the SSE path, including `Mcp-Session-Id`: no MCP client can complete the handshake through a grant, so a stateful Streamable HTTP server (Deskplane) yields zero tools | major (fix in flight: `McpSseHeaders`) |

C-R1 evidence and location are in R6. Repro: from a task pod with a Deskplane mcp grant, `POST
127.0.0.1:15006/<grant>/mcp` `initialize` → 200 whose response headers are only `content-type`,
`transfer-encoding`, `date`; the same request direct to `deskplane-mcp.deskplane.svc:8100/mcp` returns
`mcp-session-id: a64009b2a80947b8ad37893c3fbd08e4` plus `server`, `cache-control`, `connection`,
`x-accel-buffering`. The follow-up `tools/list` through the sidecar without that header → 400
`-32600 Missing session ID`. Suspected component: `bins/daimyo-sidecar/src/mcp.rs:270-279` — the
`content_type.starts_with("text/event-stream")` branch builds a new `Response` and inserts only
`header::CONTENT_TYPE`, discarding `response.into_parts().headers`; the JSON branch below (281-300) keeps them.

### Open limitation (unchanged, per Main not a re-run failure)

D7: the agent container reaches `deskplane-mcp.deskplane.svc:8100/mcp` directly (qa-tasks egress allows
it), so a **no-auth** mcp grant's allowlist is advisory: direct `initialize` → 200 and direct
`tools/list` → 200 with all **23** Deskplane tools (`run_desktop_task`, `map_site`, `start_crawl`, …).
This direct path is also the only way to obtain a session id while C-R1 is open.

### R2 addendum — a 2xx body through the https http grant

`c-r-grants` used the dummy `orgs/qa/e2e-http` value, so GitLab answered 401. To also show a 2xx relayed
over TLS by the **http** kind, agent `c-r-http2` (grant `gl`, `auth.secret` with header `PRIVATE-TOKEN`) was pointed at
three upstreams in turn, one task each:

| r | grant `gl` baseUrl / prefixes | probe | result |
|---|---|---|---|
| r-1 | `https://gitlab.home.shdr.ch/api/v4`, `[/version,/projects]`, secret `orgs/qa/gitlab` (a `read_repository` project access token) | `GET /gl/version` | **403** `{"error":"insufficient_scope","error_description":"The request requires higher privileges than provided by the access token.","scope":"read_user ai_features ai_workflows api read_api"}` in 795 ms — GitLab's own body, relayed |
| r-2 | `https://gitlab.home.shdr.ch/shdrch/daimyo-e2e-git.git`, `[/info/refs,/objects]` | `GET /gl/info/refs?service=git-upload-pack` | **401** "HTTP Basic: Access denied…" (the git endpoint needs Basic, an http grant injects a header); `GET /gl/objects/info/packs` → **302** with GitLab's HTML body; `/gl/info/refsX` and `/gl/../daimyo.git/info/refs?…` → 403 |
| r-3 | `https://daimyo.home.shdr.ch`, `[/orgs/qa/jwks.json]`, secret `orgs/qa/e2e-http` (dummy) | `GET /gl/orgs/qa/jwks.json` | **200** in 703 ms with the real body `{"keys":[{"kty":"EC","crv":"P-256","alg":"ES256","use":"sig","kid":"1",…}]}` |

r-3's controls, same task `01M4JWWG8VH5FSFNEATYPZT0Q2`: `/gl/orgs/personal/jwks.json` → 403,
`/gl/orgs/qa/jwks.jsonX` → 403 (segment boundary), `/gl/healthz` → 403 (outside the prefix),
`/gl/orgs/qa/../personal/jwks.json` → 403 (`..` refused, so an http grant cannot be walked into another
org's path), `/glX/orgs/qa/jwks.json` → 403 (unknown grant). `DAIMYO_HTTP_GL_URL=http://127.0.0.1:15004/gl`.

So the http kind relays a 2xx body, a 4xx JSON body and a 3xx from an https upstream — the first pass's
unconditional 502 is gone. Observation (not a defect): an http grant does relay an upstream 302 with its
`Location` (r-2 above), unlike the mcp kind which never relays a redirect (`3da5bce`). That is safe here
because the credential is injected by the sidecar and never held by the client, so following a redirect
leaks nothing.

### R9 revocation sweeper (D8) — PASS

Prod, both replicas of `deploy/daimyo-server` (pods `daimyo-server-c5b586cc8-nzmz4`, `-6t8lw`, started 11:03:35/11:03:44):

- `nzmz4` at boot: `11:03:38 INFO sweep lock is held by another replica; retrying` (`daimyo_broker::sweep`), `11:03:53 INFO sandbox reaper holds its lock` (`daimyo_sandbox::service` — its **own** lock now, was "holds the sweeps lock"), then **`11:08:38 INFO sweeper started every_secs=300`** and `sweep complete` every 5 minutes from then on. The first pass never saw a `sweeper started` line on any replica.
- `6t8lw` keeps logging `sweep lock is held by another replica; retrying` every 5 minutes (11:03:55, 11:08:55, 11:13:55, …) — the retry loop of `2dd8e48`, instead of the single try that returned.
- The sweeper does real work: `sweep complete revoked=2 tasks=1` (12:03:38), `revoked=225 tasks=2` (12:08:42), `revoked=435 tasks=2` (12:13:49), `revoked=1 tasks=1` (12:18:49) — grants that terminal revocation had missed (see C-R2 below).
- `select count(*) from grants_issued where revoked_at is null and expires_at < now()` → **0**: nothing expired is left unrevoked.

Crash drill (a task made terminal while no server runs, then the sweeper revokes on restart) in the disposable install: see "Re-run, install" below.

### New defect C-R2 — a session re-mints its whole grant set in a hot loop (major, found during the sweeper check)

While reading `grants_issued` for the sweeper check: **2112 rows across 31 ids have no `tasks` row** —
they are **session** ids (`grants_issued.task_id` holds the session id for session grants). Org `qa`,
agent `h-chat`, all three sessions now `closed`:

| session | life (UTC) | grant rows | mints | still unrevoked |
|---|---|---|---|---|
| `01M4JVBEEWJZDTT52GZGB5EKVV` | 12:07:09 → 12:09:51 | 658 (`models` + `daimyo_api`) | 329 | 0 |
| `01M4JW1TEJGQ0S7C1EGGZ113SP` | 12:19:22 → 12:24:06 | 1408 | 704 | 34 |
| `01M4JWF1PTXB1TXZ6GK27P14WQ` | 12:26:36 → 12:26:56 | 68 | 34 | 68 |

That is ~2 mints/second for the life of a session. The rows are real LiteLLM keys: three sampled live
`models` refs of `01M4JW1TEJGQ0S7C1EGGZ113SP` all answer `HTTP 200` on `/key/info` with `max_budget 0.25`
and `metadata {org: qa, task: 01M4JW1TEJGQ0S7C1EGGZ113SP, agent: h-chat, project: qa}`, and their
`expires` differ by fractions of a second (12:54:21.662 / 12:54:22.003 / 12:54:22.248). LiteLLM
`/key/list` `total_count` went 188 (12:02) → 238 (12:28).

Server logs show only 14 `session supervision failed, retrying` WARN lines in the hour
(`"session … lost its lease"`, `"no transition from running on CancelDone { deadline: false }"`,
`attempt: 1`, `backoff: 250ms`, `daimyo_engine::session::supervise`), so the mints are not that retry
path alone: the session launch/turn cycle re-mints continuously and nothing revokes a superseded mint.
Suspected component: `crates/daimyo-engine/src/session/supervise.rs` (mint once per launch) plus the
broker mint, which has no "revoke the previous mint for this session" step. The periodic sweeper is what
eventually cleans up (1374 rows of `01M4JW1T…` revoked at 12:23:50), i.e. D8's fix is load-bearing here.
Main has an owner on it (`SessionMintLoop`); recorded here because it surfaced in the grant tables.

### R9 addendum — the sweep contains C-R2, and what it cannot reach

Correction to the C-R2 table: the "still unrevoked" counts were a 12:28 snapshot. `sweep complete
revoked=1374 tasks=1` (12:24:21) and `revoked=102 tasks=2` (12:29:23) took them, then `revoked=2`
(12:34:23), `revoked=1` (12:39:23), `revoked=0` (12:44:23). At 12:45 the orphan rows (grants whose
`task_id` has no `tasks` row) are **2189 total, 0 unrevoked**, and
`revoked_at IS NULL AND expires_at < now()` → **0**.

That is not luck: `daimyo-store/src/grants.rs:139 list_sweep_candidates` selects

```sql
WHERE g.revoked_at IS NULL
  AND (g.expires_at <= now() OR r.id IS NULL OR r.state = ANY($1::text[]))   -- LEFT JOIN tasks r
```

so the `r.id IS NULL` branch picks up grants recorded under a **session** id on the next interval rather
than waiting for their expiry. The sweeper bounds C-R2's damage to about five minutes of live LiteLLM
keys; it does not stop the loop (704 keys for one 4m44s session; LiteLLM `total_count` 188 → 238 in
26 minutes).

### Observations outside area C (found while verifying the sweeper)

- **Closed sessions keep their pods.** Sessions `01M4JVBEEWJZDTT52GZGB5EKVV` (closed 12:09:51),
  `01M4JW1TEJGQ0S7C1EGGZ113SP` (closed 12:24:05) and `01M4JWF1PTXB1TXZ6GK27P14WQ` (closed 12:26:56),
  all agent `h-chat`, still have `pod_handle` set and their pods (`task-01m4jvbee…`, `task-01m4jw1te…`,
  `task-01m4jwf1p…`, label `daimyo.shdr.ch/task=<session id>`, container `agent`) are `Running` in
  `qa-tasks` 17-35 minutes after close. Every `sweep complete` reports `finished=0`: the finish step
  deletes the pod/Secret/ConfigMap of terminal **tasks**, so session pods are nobody's to tear down.
  Reported to Main; belongs with the session work (area E/H), same family as C-R2.
- **Two first-pass task pods are uncleanable.** `task-01m4hscpfv1g47h596ay0rkcxh` and
  `task-01m4hsft3f5xs82cn38g9970js` (agent `i-dsr`, created 02:13/02:15, phase `Failed`) have task rows
  `failed/start` with `backend_handle IS NULL`, so the finish step has no handle to key on. They predate
  the current build — my own `failed/start` task `01M4JTZKRF79ESW2SMHP089CBD` (12:00) created no pod at
  all — so this reads as a pre-fix leftover, but nothing ever deletes them. Not mine to remove; flagged to Main.

### Re-run, install — disposable `daimyo-e2e-c7e3a91d` (org `e2ec7e3a`)

Built with `scripts/e2e-aether.sh --keep --id c7e3a91d --tag main` after the registry came back
(it had been 502 for a registry metadata migration). Digests resolved to **exactly what prod runs**:
server `daimyo-server@sha256:d989b37cb5006da3b48da3c2774b8981deab6bd2eec28dc0eb08b8e526a8242c`,
sidecar `daimyo-sidecar@sha256:25f4569fb9b95632dea0ea8f8f6976a9afbe67545ed7a3f96e3700e1f84b61f4`.
The script's own gate task1 failed for an environmental reason — `fake-litellm` was SIGKILLed by its
liveness probe at 12:48:51 while it was still installing requirements, so the mint got
`model gateway request failed: error sending request for url (http://fake-litellm…:4000/key/generate)`
and the job hit its backoff limit (that failure is itself a clean D9 demonstration: the task ended
`failed/start` in one attempt). The install came up healthy afterwards and the drills below ran against it.
Static grant secrets were added to the install's rendered `daimyo.toml`
(`[secrets.values."orgs/e2e/http"] token`, `[secrets.values."orgs/e2ec7e3a/gitlab"] token`) and the server restarted.

Drill agents (namespace `org-e2ec7e3a`, instance `daimyo-e2e-c7e3a91d`): `c-sweep` (model `e2e-fake`
budget 1 + http `gl` + read git `repo` + the implicit api grant) and `c-xbackstop` (http `gl` only).
Both `Compiled=True/Valid Ready=True/Valid` at 12:58:35.

#### R9 crash drill (D8) — PASS

Task `01M4JY9NSPN56VX5F63KWXG25V` (`c-sweep`, `sleepMs` 900000, deadline 25m):

| time (UTC) | observation |
|---|---|
| 12:58:55 | pod `task-01m4jy9nspn56vx5f63kwxg25v` agent ready; 4 grants unrevoked (`models` ref `e2e-d4a13709b2df4c5a`, `gl`, `repo`, `daimyo_api`); fake-litellm `/key/info` → **200** `{"info":{"spend":0.0}}`; grants Secret and pod present |
| 12:58:56 | `scale deploy/daimyo-e2e-c7e3a91d-server --replicas=0`; server pod deleted (`condition met`) |
| 12:58:57 | with **no server running**: `update tasks set state='failed', failure_reason='crash', ended_at=now()` → `UPDATE 1`. Snapshot: all 4 grants `revoked=NULL`, Secret present, pod present, key still **200** |
| 12:58:59 | `--replicas=1`, rolled out |
| 12:59:01.533 | `INFO sandbox reaper holds its lock` (`daimyo_sandbox::service`) **and** `INFO sweeper started every_secs=300` (`daimyo_broker::sweep`) — two locks, both taken at boot |
| 12:59:01.796 | `INFO sweep complete revoked=4 tasks=1 finished=1` |
| 12:59:07 | all 4 grants `revoked_at=2026-10-10 12:59:01.572638`; task `handle=false`; grants Secret **NotFound**; pod **NotFound**; fake-litellm `/key/info?key=e2e-d4a13709b2df4c5a` → **404** `{"error":"unknown key"}` |

So a task made terminal while no replica ran had its grants revoked, its LiteLLM key deleted and its
pod + Secret finished **4.5 s after the replacement replica became ready** (263 ms after
`sweeper started`). The first pass waited 24.5 minutes and saw nothing revoked, no `sweeper started`
line ever, and `sandbox reaper holds the sweeps lock`. `finished=1` also shows the finish step
(pod/Secret/ConfigMap deletion, handle cleared) working, which prod's `finished=0` never exercised.

#### R1 mint backstop (D0) — PASS

The compile layer is proven in prod (R1). The broker's mint-time backstop needs a revision that is
Ready while its secret path is out-of-org, so it was driven in the install:

1. Org `e2ec7e3a` `spec.secrets.openbaoPath: orgs/e2e`; agent `c-xbackstop` grant `gl` reads
   `orgs/e2e/http` → Ready. Control task `01M4JYAPGHWTW1TRAVFR5P7GQ8` → admitted, `running`,
   2 grants issued (`gl`, `daimyo_api`), pod and Secret present: the mint path works.
2. `kubectl patch org e2ec7e3a --type=merge -p '{"spec":{"secrets":{"openbaoPath":"orgs/other"}}}'`.
   12 s later the agent is **still** `Compiled=True/Valid Ready=True/Valid` and its `revisions` row
   still carries `"secret": {"key": "token", "path": "orgs/e2e/http"}` — the controller did not
   recompile, which is exactly the window the backstop covers.
3. Task `01M4JYBRFKH34B1SY351AYHRT7` → **`failed/start`** in 118 ms with
   `minting grants failed: grant gl: secret path "orgs/e2e/http" is outside the org's OpenBao path orgs/other/`;
   no pod, no Secret, **no `grants_issued` rows at all** (the check runs before anything is minted or read).
   Server log: `WARN task failed to start … "error":"minting grants failed: grant gl: secret path \"orgs/e2e/http\" is outside the org's OpenBao path orgs/other/"` (`daimyo_engine::supervisor`, 12:59:45.098).
4. Org restored to `orgs/e2e`.

Integration tests corroborate both layers: `crates/daimyo-broker/tests/mint.rs::mint_refuses_a_secret_outside_the_org_path`
(refuses `orgs/personal/gitlab`, `orgs/seven30/../personal/gitlab` and `/orgs/seven30/gitlab`, and asserts
`gateway_calls("/key/generate") == 0`), and the mint-failure test asserting `/key/generate` 1,
`/key/delete` 1 and `count(*) … revoked_at IS NULL == 0` — the same shape R10 observed live in prod.

### Minor items queued during this re-run (both confirmed by my evidence above)

- **C-R3 (minor, controller): an Org `spec.secrets.openbaoPath` change does not re-reconcile the org's Agents.**
  Drill B step 2: 12 s after `kubectl patch org e2ec7e3a --type=merge -p '{"spec":{"secrets":{"openbaoPath":"orgs/other"}}}'`,
  agent `c-xbackstop` was still `Compiled=True/Valid Ready=True/Valid` and its `revisions` row still carried
  `"secret": {"key": "token", "path": "orgs/e2e/http"}`. Nothing recompiled, so the Ready revision no longer
  matches the org's secret scope; only the broker's mint backstop stops it (which it did, `failed/start` in 118 ms).
  The controller should enqueue the org's Agents when the Org changes, so the revision is either recompiled or
  held out of Ready with `SecretOutsideOrg` — the same protection the compile layer gives a fresh Agent.
  Suspected component: `daimyo-config` (the Org watch does not fan out to Agents).
- **C-R4 (minor, e2e infra): the gate's `fake-litellm` is killed by its own liveness probe while it installs requirements.**
  Pod `fake-litellm-679bfbcc6-87jvj` (install `daimyo-e2e-c7e3a91d`): `restartCount 1`,
  `lastState.terminated {exitCode: 137, reason: Error, startedAt 12:47:43, finishedAt 12:48:51}`, with events
  `Liveness probe failed: Get "http://10.244.0.115:4000/healthz": dial tcp 10.244.0.115:4000: connect: connection refused`
  and `Readiness probe failed: … connection refused`. The gate's `e2e-ctl-task1` ran inside that window, so its
  task `01M4JXR72ZZ4Z3TTVVHTSXXMDB` ended `failed/start` with
  `minting grants failed: model gateway request failed: error sending request for url (http://fake-litellm.daimyo-e2e-c7e3a91d.svc:4000/key/generate)`
  and the job hit `BackoffLimitExceeded` — a red gate for an environmental reason (and an accidental D9 demo).
  `deploy/e2e/fake-litellm.yaml` needs a startup grace (a `startupProbe`, or `initialDelaySeconds`/
  `failureThreshold` on liveness) so a slow `pip install` is not a restart loop.

### C6 re-check after the `McpSseHeaders` fix (prod on `9e161ce`) — PASS

Main rolled prod to `9e161ce` (server `daimyo-server@sha256:ebea5b6dd1f99fd1daf5a99c143d79923684b7eec23a4ed131dc65f8a09f96b4`,
sidecar `daimyo-sidecar@sha256:2de9bb108670409d4dc47f1bd689bd1c50365606af2b66eb83e4b7412900f556`) at ~13:38.
The re-check pod `task-01m4k0mhk0225ndk2sy2jnng0n` ran sidecar `2de9bb10…` (verified on the pod spec), agent `c-r-grants`:

- `POST /web/mcp` `initialize` → **200**, and the response now carries **all** upstream headers, including
  **`mcp-session-id: 4a2047b000984b7c96641f5091298521`** (`server: uvicorn`, `cache-control`,
  `x-accel-buffering: no`, `content-type: text/event-stream`). No 307. **C-R1 is fixed and verified.**
- `notifications/initialized` → 202; `tools/list` with that session id → **200 with exactly 2 tools
  `['scrape','search_web']`** (23 direct); `tools/call search_web` (allowed) → 200 with a real result
  (first hit "Daimyo - Wikipedia"); `tools/call map_site` → `-32001 not in this grant's allowlist`.
- Path rules unchanged: `/web/mcpX`, `/webX/mcp`, `/web/other`, `/web/mcp/../../x` → 403; `/web/mcp/` → 200 with a session id (forwarded to the exact grant URL, no redirect).
- D7 control unchanged: direct to `deskplane-mcp.deskplane.svc:8100` → `initialize` 200 and `tools/list`
  200 with all 23 tools (documented no-auth limitation).
- **Harness (the client that failed before):** task `01M4K0QJ8H655V4W8M4H8ZDKXB` (`c-r-mcph`, claude-code,
  `moira/flash`, budget 0.25, maxTurns 6) **succeeded** with
  `The first result title is: "Daimyo - Wikipedia" (https://en.wikipedia.org/wiki/Daimyo).` —
  it saw the allowed MCP tools and executed `search_web` through the grant. C6 is now **PASS**.

### http/git regression pass on the new sidecar — PASS

Task `01M4K0QJ1VKYENMYT5BBX6S8ZZ` (same `c-r-grants` grants, sidecar `2de9bb10…`), no regressions:
`H1 /ga/version` → 401 GitLab over TLS (1389 ms), `H2 /gb/projects` → 401, `H14` anonymous control → 200,
`H3/H5/H6/H7/H8/H9` prefixes/boundary/traversal → 403; `G1` info/refs → 200 HEAD `8be9b7b55ceeb3c1858aaf93d1ff3568a59737b5`,
`G12` clone → 200 `PACK` (2933 bytes, `0008NAK`, "Total 3 (delta 0)"), `G2/G3/G4` receive-pack variants → 403;
`M1` initialize → 200 (no 307); `A1` own task via 15003 → 200; no credential in env or files.

### Re-run cleanup (final)

- org-qa Agents deleted: `c-r-grants`, `c-r-multi`, `c-r-xorg`, `c-r-mint`, `c-r-budget0`, `c-r-mcph`, `c-r-http2`
  (0 `c-r-*` remain); no pods or grant Secrets of my tasks remain in `qa-tasks`.
- Disposable install `daimyo-e2e-c7e3a91d` torn down: Org `e2ec7e3a`, ClusterRole/Binding
  `daimyo-e2e-c7e3a91d-server`, namespaces `daimyo-e2e-c7e3a91d` / `org-e2ec7e3a` / `e2ec7e3a-tasks`;
  no CRDs were created by it (all shared). Its registry deploy token (id 74) revoked.
- GitLab: project access token 3800 revoked (204); probe repo `shdrch/daimyo-e2e-git` (project 437) deleted (202).
  **`kv/orgs/qa/gitlab` still holds the (now revoked) token value — Main resets it to the empty placeholder.**
- LiteLLM: no orphan keys from my tasks (every key verified 404 after its task ended); the two model tasks
  settled at `usd 0.000000`.

---

## Stabilization re-test 2026-10-10 (280b110)

Tester: StabCD. Prod server `daimyo-server@sha256:ad56e4ae39114056fb20bf2ea61c2b3efd49d9256fe1cbca82ea35bf0ab20c63`
(commit `280b110`), sidecar `daimyo-sidecar@sha256:2573c67f21dcb54d901d9027561e7547b0478e629b5b99a7ae160a97ceb5434d`
(the `ecb75b8` build, which carries the `9e161ce` fixes forward), harness
claude-code `…@sha256:594a483ece5394856f9ff8d689b8d7a4128a55b180a49dbab862e0a0e17da366`
(`280b110`), migrations 0019. Venue: prod org `qa` (`org-qa` / `qa-tasks`) for
the grant checks; a disposable install (`daimyo-e2e-stab00cd`, org `e2estab0`,
`--tag 280b11081fd18ba24b606ad2aedf21dc58ac38c2`, `E2E GREEN`, torn down
afterwards) for the Org-change drill, which must mutate an Org CR.

Model discipline: `moira/flash` only, one model task or session at a time,
`budgetUsd: 0.25` per agent, harness `maxTurns: 6`. Agents in `org-qa` with
`daimyo.shdr.ch/instance: daimyo` + `daimyo.shdr.ch/campaign: e2e`:
`sc-mcph` (claude-code, bash only, model grant + mcp grant `web` →
`http://deskplane-mcp.deskplane.svc:8100/mcp`, `tools: [search_web, scrape]`)
and `sc-sess` (claude-code, bash only, model grant,
`sessions: {enabled, idleTtl: 30m, maxLifetime: 2h}`). Both compiled
`Compiled=True/Valid, Ready=True/Valid` and are deleted again (see Cleanup).

### C-R1 MCP grant SSE headers (d40437f) — PASS on the prod sidecar

Task `01M4KC6DX4VRD59C4HJX6686R5` on `sc-mcph` (**succeeded**; ledger
`usd 0.009774`, `provisional=f`). The agent ran raw curl probes against
`127.0.0.1:15006` and its own MCP tools, and reported every raw result
verbatim:

- `POST /web/mcp` `initialize` → **200, no 307, no `Location`**; the response
  carries **all** upstream headers including
  **`mcp-session-id: d663aa9699f2417e903ff296eec64a8f`**
  (`server: uvicorn`, `cache-control`, `x-accel-buffering`,
  `content-type: text/event-stream`). The exact header the re-run proved
  missing is now relayed on the SSE path.
- `tools/list` with that session id → 200 with exactly **`['scrape',
  'search_web']`** (2, against 23 direct). `map_site` is not listed.
- `tools/call search_web` through the sidecar: the agent's first curl used
  the wrong argument shape (`count`; Deskplane's schema takes `limit`) and got
  a pydantic validation error — i.e. the call reached the upstream. Through
  its own agent tools the call worked end to end:
  `mcp__web__search_web` → first result **"Daimyo - Wikipedia"**. The grant
  registers and an allowed tool executes.
- `tools/call map_site` through the sidecar → `-32001 "tool 'map_site' is
  not in this grant's allowlist"`.

The task's grants (`models`, `web`, `daimyo_api`) all revoked at the terminal
state. This is the `9e161ce` C6 re-check scenario re-run against the prod
`2573c67f` sidecar: C-R1 stays fixed, C6 stays PASS. The D7 no-auth direct
path (allowlist advisory without client auth) is unchanged and remains the
documented limitation.

### C-R2 session grant mint loop (9e161ce) — PASS: one mint per session

`grants_issued.task_id` holds the session id for session grants, so the check
is a row count per session id. Two sessions on `sc-sess`:

- Session `01M4KCPEHQEFVTF7B71MZJAD2F` (created 17:10:15, one model turn
  `01M4KCPHQCB9VD9T27P93A1VZ6`, closed 17:13): `grants_issued` holds exactly
  **2 rows** — `models` and `daimyo_api`, both with the same mint-ULID suffix
  `01M4KCPETQB8GA8F03C8XVJPDY` — i.e. **one mint of the grant set**, against
  hundreds of mints (658–1408 rows, ~2/s) for the re-run's `h-chat` sessions
  on the old build. Closed cleanly: pod and Secret gone, both rows revoked,
  close recorded `workspace_ref`
  `sessions/qa/sc-sess/01M4KCPEHQEFVTF7B71MZJAD2F/workspace-1.tar.zst` with
  `snapshot_seq 1`.
- Session `01M4KD1EQN3BQ17F0FRFEZ9BXA` (created 17:16:15, `idleTtl 30m`, **no
  turns at all**, closed 17:23:40): sampled repeatedly while `hot`
  — always exactly **2 rows** (`models` + `daimyo_api`, one shared mint ULID
  `01M4KD1EXMC2MR1K5SFVACZ9TM`), 0 unrevoked-growth at every sample. Closed
  with the same clean teardown (pod/Secret gone, 2 rows, both revoked).

Two caveats, both other testers' scope, recorded here so the counts read
correctly:

- The session's model turn (`01M4KCPHQCB9VD9T27P93A1VZ6`) ended
  `failed/agent_error` on **`model API error 401: authentication_failed`**
  (10 model calls failed in a row), because the prod sweeper is currently
  revoking *live* session grants within ~5 min (StabE's SweepSessions finding,
  fix in flight). Per Main, session model calls are BLOCKED on that fix; the
  failure is surfaced correctly as a `reasoning` event
  (`claude error: model API error 401 …`) plus the terminal
  `failed/agent_error` state, which incidentally re-proves model-error
  surfacing on the `280b110` images. The mint count is unaffected by the
  sweeper bug (revocation touches `revoked_at`, minting adds rows).
- The two rows' early `revoked_at` (while the session was still `hot`) is
  that same sweeper bug — not a mint-loop re-mint: no new rows ever appeared
  after the initial mint.

### C-R3 an Org change recompiles its agents (5e25e0b) — PASS in the disposable install

The drill mutates an Org CR, so it ran in `daimyo-e2e-stab00cd` (server and
sidecar images exactly what prod runs). The install's rendered config has no
`[harness.images]` section, so harness kinds cannot compile there; the Org
watch → recompile path is harness-independent, so the drill uses an image
agent with the same `secret.path` compile check: `s-xbackstop3` (echo image,
http grant `gl` reading `orgs/e2e/http`, inside the install org's
`spec.secrets.openbaoPath: orgs/e2e`) → `Compiled=True/Valid,
Ready=True/Valid` (r-2; r-1 was an earlier SchemaMissing incarnation).

1. `kubectl patch org e2estab0 --type=merge
   -p '{"spec":{"secrets":{"openbaoPath":"orgs/other"}}}'`.
2. Within 20 s the agent is **`Compiled=False/SecretOutsideOrg,
   Ready=False/SecretOutsideOrg`**:
   `grant gl: secret path "orgs/e2e/http" is outside the org's OpenBao path
   orgs/other/`. The `revisions` row for the new r-3 carries the
   `SecretOutsideOrg` conditions (no content compiled). First pass: the agent
   stayed `Compiled=True/Valid Ready=True/Valid` with the stale revision 12 s
   after the same patch — the window the broker's mint backstop had to cover.
3. Org restored to `orgs/e2e` → the agent returns to
   `Compiled=True/Valid, Ready=True/Valid` on the pre-existing Ready r-2
   (the r-3 rejection row stays, not Ready, never routable).

`s-xbackstop3` (and the harness-shape probes that could not compile in the
install) deleted afterwards.

### Cleanup

- Prod `org-qa`: Agents `sc-mcph` and `sc-sess` deleted (0 `sc-*` remain); no
  `sc-*` pods, Secrets or ConfigMaps remain in `qa-tasks`. Both sessions are
  `closed`. Every `sc-*` task/session grant row is revoked.
- Disposable `daimyo-e2e-stab00cd` torn down: namespaces
  `daimyo-e2e-stab00cd` / `org-e2estab0` / `e2estab0-tasks` gone, Org
  `e2estab0` gone, deploy token revoked, shared CRDs untouched.

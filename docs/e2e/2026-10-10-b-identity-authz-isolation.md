# E2E area B: authentication, authorization, tenant separation (§7)

Tester: CampaignB2, 2026-10-10 (01:50–02:20Z). Spec: `docs/specs/2026-10-06-daimyo-v1-design.md` §7. Plan: `docs/plans/2026-10-10-e2e-campaign.md` area B.

Venues:
- **Prod** `https://daimyo.home.shdr.ch`, org `qa`, with `daimyo-smoke` client-credentials tokens (`/tmp/daimyo-token.sh`, Keycloak realm `aether`, RS256, `aud [daimyo, account]`, `preferred_username service-account-daimyo-smoke`).
- **Disposable** install `scripts/e2e-aether.sh --keep --m3 --id b2b20a01 --tag 53ef50e0691a92a7370a1c65616ed0ed77f31f20`: system ns `daimyo-e2e-b2b20a01`, org **X** = `e2eb2b20` (`org-e2eb2b20`, `e2eb2b20-tasks`, issuer `http://test-issuer.daimyo-e2e-b2b20a01.svc:8080`). The gate itself stopped at task 3 (`browser-probe.probe` ended `failed/agent_error`, area G); everything B needs (tasks 1, 2, 4 and the M3 Policies/agents) was up.
- Org **Y** = `e2eb2b2y` was added by hand: namespaces `org-e2eb2b2y` + `e2eb2b2y-tasks` (same labels and pull secret as X), the chart's tasks-ns Role/RoleBinding copied into `e2eb2b2y-tasks`, the e2e NetworkPolicies applied there, `[signer] orgs = ["e2eb2b20", "e2eb2b2y"]` patched into the server ConfigMap (+ rollout restart), and a **second test issuer** in `org-e2eb2b2y` (`http://test-issuer.org-e2eb2b2y.svc:8080`; same `issuer.py`, plus extra claims passed through from the `/token` body). Org Y CR: that issuer, `principal {claim: sub, prefix: "user:"}`, `requiredClaims: {tenant: "y-*"}`; Project `marrow`; Agent `echo` (echo-agent `sha256:14017071…`, `sessions.enabled`).
- API reached via `kubectl port-forward svc/daimyo-e2e-b2b20a01-api 18480:80` (`A=http://127.0.0.1:18480`). Tokens were minted in the issuer pods (`POST /token {"sub","aud","claims"}`). X user = `user:e2e`; Y user = `user:ybob` with `tenant: y-team`.

Summary:

| ID | Check | Result |
|---|---|---|
| B1 | smoke token in qa / other orgs | PASS (qa allowed; seven30 refused). FINDING: `personal` accepts it too (see D1) |
| B2 | expired / altered / missing / malformed credentials | PASS |
| B3 | task identity: discovery, JWKS, token claims | PASS (minor finding D5 on unknown orgs) |
| B4 | delegation recorded on the child task | PASS |
| B5 | Cedar default deny for tasks, then Policies grant | PASS for default deny. FAIL on revocation: deleting a Policy CR does not remove its permit (D2). Denials are not audited (D4) |
| B6 | tenant separation X vs Y (REST, SSE, A2A, MCP, RLS) | PASS. Approvals with real data: BLOCKED(WorkflowCrdFix) |
| B7 | network separation from a tasks namespace | FAIL: kube-apiserver reachable (D3); prod task-pod ingress open cluster-wide (D6). Postgres, NATS and other orgs' task pods blocked; sidecar localhost works |
| B8 | `requiredClaims` on an Org issuer | PASS |

Extra defect found while doing B6: a task reading its own task panics the handler (D7).

---

## B1: the smoke token in qa and in other orgs

How org access works (code + config):
- **Authentication**: the request's org (path `{org}`, `?org=`, or the resource row) selects `Org.spec.issuers` (`crates/daimyo-api/src/auth.rs` `authenticate`/`org_source`). `qa` and `personal` both trust `https://auth.shdr.ch/realms/aether` (`aud daimyo`, principal `preferred_username`, prefix `user:`, no `requiredClaims`). `seven30` trusts only `realms/seven30` and GitLab (`requiredClaims namespace_path: seven30*`).
- **Authorization**: `crates/daimyo-authz/baseline.cedar` has default permits for users and services of the org: `agent::invoke`, `agent::read`, `task::read`, `task::cancel` and others ("Default permits: users and services of an org may invoke and read agents…", ~line 151). Rule 1 (`baseline-org-boundary`) ties the principal to the org whose issuer authenticated it. Sandboxes in qa come from the org Policy `org-qa/g-smoke-sandbox` (permits `sandbox::create|use|delete` for `User::"user:service-account-daimyo-smoke"`).
- So the smoke client has rights in **every org that trusts the aether realm**, which today is `qa` **and** `personal`.

Steps and observations (`B=https://daimyo.home.shdr.ch`, `T=$(/tmp/daimyo-token.sh)`):
```
curl -H "Authorization: Bearer $T" $B/v1/orgs/qa/agents         -> 200, 25 qa agents (a-crash, a-deadline, …)
curl -H "Authorization: Bearer $T" $B/v1/orgs/personal/agents   -> 200, personal agents (echo, researcher, …)   <-- D1
curl -H "Authorization: Bearer $T" $B/v1/orgs/seven30/agents    -> 401 application/problem+json "issuer is not trusted for this org"
curl -H "Authorization: Bearer $T" $B/v1/orgs/nosuchorg/agents  -> 404 problem "organization nosuchorg does not exist"
POST $B/v1/orgs/qa/projects/qa/agents/echo/operations/say/tasks (Idempotency-Key, {"input":{"msg":"b1-campaign"}})
   -> 200 task 01M4HR3KY3N3HTXPT88NKJ8XSB admitted; 25 s later state succeeded, result {"echo":{"msg":"b1-campaign"}}
POST $B/v1/orgs/seven30/projects/marrow/agents/echo/operations/say/tasks -> 401 "issuer is not trusted for this org"
```
(Without `Idempotency-Key` the start is refused with 422 `invalid-input`, as designed.) Per the venue rules I made no write in `personal`, so whether the smoke token can *start* personal tasks is [INFERENCE] from the baseline default permits plus the successful authenticated read.

Result: **PASS** for qa and seven30. **Finding D1**: the smoke client can read `personal` (and by the baseline permits, invoke its agents).

## B2: credential validation

Script `/tmp/daimyo-b/b2.sh` (prod, `GET $B/v1/orgs/qa/agents`):

| Credential | Status | Body |
|---|---|---|
| valid (control) | 200 | agents list |
| payload altered (`preferred_username` → `shdrch`, original signature) | 401 `application/problem+json` | `{"type":".../errors/unauthenticated","title":"Unauthenticated","status":401,"detail":"token signature is invalid"}` |
| one signature character flipped | 401 problem | `token signature is invalid` |
| no `Authorization` header | 401 problem | `the request carries no bearer token` |
| `Authorization: Basic dXNlcjpwYXNz` | 401 problem | `the Authorization header is not a bearer token` |
| `Authorization: Bearer` (empty) | 401 problem | `the Authorization header is not a bearer token` |
| `Authorization: Bearer not-a-jwt` | 401 problem | `bearer token is not a JWT` |
| raw JWT without the scheme | 401 problem | `the Authorization header is not a bearer token` |
| `alg: none`, empty signature (extra) | 401 problem | `bearer token is not a JWT` |
| expired token: minted 01:51:41Z, `exp` 01:56:41Z | 200 at 01:57:34Z (inside the 60 s leeway), **401 at 01:57:44Z** | `token is expired` |

The leeway matches `LEEWAY_SECONDS = 60` in `crates/daimyo-identity/src/jwt.rs:27,207`.

Algorithm restrictions, covered by unit tests (cited, not re-run):
- `crates/daimyo-identity/src/jwt.rs:89-100` `EXTERNAL_ALGORITHMS` accepts only asymmetric algorithms (RS/PS/ES/EdDSA). `:105-114`: the header `alg` must be in that list and equal the JWK's pinned `alg`. `:71`: Daimyo task tokens must be ES256.
- `crates/daimyo-identity/src/tests.rs:141` `keycloak_rs256_token_verifies_and_hs256_confusion_is_rejected`: RS256 is accepted, and HS256 keyed with the public key is rejected.
- `crates/daimyo-identity/src/tests.rs:376` `rejects_wrong_audience_untrusted_issuer_expired_nbf_and_bad_signature`.
- No unit test covers `alg: none` explicitly; the live check above covers it (the header does not parse, so the token is rejected as malformed).

Result: **PASS**.

## B3: task identity (§7.2)

Prod discovery and JWKS (no auth):
```
GET $B/orgs/qa/.well-known/openid-configuration -> 200
  {"issuer":"https://daimyo.home.shdr.ch/orgs/qa","jwks_uri":"https://daimyo.home.shdr.ch/orgs/qa/jwks.json",
   "response_types_supported":["id_token"],"subject_types_supported":["public"],"id_token_signing_alg_values_supported":["ES256"]}
GET $B/orgs/qa/jwks.json -> 200 {"keys":[{"kty":"EC","crv":"P-256","alg":"ES256","use":"sig","kid":"1","x":"hwH_H7B-…","y":"xV6_8Ilk…"}]}
personal kid "1" x=eqTfyhQ9…, seven30 kid "1" x=z-k23Mdd…  -> distinct keys per org, but every org uses kid "1" (the root of Main's known TaskTokenKeys defect)
GET $B/orgs/nosuchorg/.well-known/openid-configuration -> 200 with a full document for a nonexistent org   (D5)
GET $B/orgs/nosuchorg/jwks.json -> 503 problem "the org's keys are unavailable: signer failed: transit request failed: error decoding response body for url (https://bao.home.shdr.ch/v1/transit/keys/daimyo-nosuchorg)"   (D5)
```

Disposable token capture while the task runs (org X; the local signer uses `iss http://127.0.0.1:8080/orgs/<org>`, the chart's e2e `publicBaseUrl`):
```
POST $A/v1/orgs/e2eb2b20/projects/marrow/agents/echo/operations/say/tasks {"input":{"text":"b3 slow","sleepMs":90000}}
  -> task 01M4HRN9KAF1R6J7TC0S2W33C9, deadline 2026-10-10T03:00:51.559Z
kubectl -n e2eb2b20-tasks get secret task-01m4hrn9kaf1r6j7tc0s2w33c9-grants -o json   (captured 02:00:53Z, pod Pending→Running; task state running at 02:01)
  grants: model (fake LiteLLM), daimyo_api (JWT, 531 chars)
GET $A/orgs/e2eb2b20/.well-known/openid-configuration -> issuer http://127.0.0.1:8080/orgs/e2eb2b20, ES256
GET $A/orgs/e2eb2b20/jwks.json -> kid local-e2eb2b20 ; GET $A/orgs/e2eb2b2y/jwks.json -> kid local-e2eb2b2y (different key)
```
Verification: `/tmp/daimyo-b/b3-verify.py`, run in the issuer pod with `cryptography`, doing a raw ES256 verify against the JWKS x/y:
```
header: {'alg': 'ES256', 'typ': 'JWT', 'kid': 'local-e2eb2b20'}
claims: {"iss": "http://127.0.0.1:8080/orgs/e2eb2b20", "sub": "task:e2eb2b20/marrow/echo/01M4HRN9KAF1R6J7TC0S2W33C9",
         "aud": "daimyo", "exp": 1791601551, "iat": 1791597651, "org": "e2eb2b20", "project": "marrow", "agent": "echo",
         "revision": "r-2", "operation": "say", "trigger": {"kind": "api", "by": "user:e2e"}}
org X JWKS: signature VALID with kid local-e2eb2b20
org Y JWKS: no key with kid local-e2eb2b20
exp - deadline = 299.4s (spec: +300s)
```
The `sub`, `aud`, `iss` and context claims match §7.2, and `exp` is the deadline + 5 min. A top-level (user-started) task carries no `act`, as expected. In prod, the matching live flow (qa task tokens against the API) is BLOCKED(TaskTokenKeys) per Main; discovery and JWKS themselves pass.

Result: **PASS** (D5 is a minor finding).

## B4: delegation (§7.3)

Disposable org X (Policies present):
```
POST $A/v1/orgs/e2eb2b20/projects/marrow/agents/caller/operations/relay/tasks {"input":{"text":"b4 delegation"}}
  -> caller 01M4HRQ5FM7B3202ZT1QEVFKMN succeeded, result {"echo":{"text":"b4 delegation"}}
psql (owner) SELECT id, agent, operation, state, principal, trigger, act FROM tasks WHERE id=<caller> OR principal LIKE '%<caller>%':
  01M4HRQ5FM7B3202ZT1QEVFKMN caller relay succeeded principal=user:e2e trigger={"by":"user:e2e","kind":"api"} act=NULL
  01M4HRQQWF51PZ60JQC6XZ5MDC echo   say   succeeded principal=task:e2eb2b20/marrow/caller/01M4HRQ5FM7B3202ZT1QEVFKMN
       trigger={"by":"task:e2eb2b20/marrow/caller/01M4HRQ5FM7B3202ZT1QEVFKMN","kind":"api"}
       act={"act": null, "sub": "task:e2eb2b20/marrow/caller/01M4HRQ5FM7B3202ZT1QEVFKMN"}
audit id 11: principal task:…/caller/01M4HRQ5…, act {"sub": caller}, action agent::invoke, resource agents/echo/marrow/operations/say, allow, policy_ids {e2e-task-invoke}, detail {"task": "01M4HRQQWF51…"}
```
The harness run's own task 4 shows the same (child `01M4HR7TB3BK2PGDWE1BP9ABH7` ← caller `01M4HR72JR72JZGRM9Q5GKTZFS`). The REST task view (`GET /v1/tasks/{id}`) exposes no principal or actor field, so the evidence is the DB row. Prod qa has no `caller` agent, and qa task-token calls are BLOCKED(TaskTokenKeys).

Result: **PASS**.

## B5: authorization defaults (§7.4)

Harness `/tmp/daimyo-b/b5run.sh`: start the task, capture its `daimyo_api` grant token from the grants Secret while it runs, then call the API directly with that token (exactly what the sidecar injects).

| Phase | caller.relay (calls `[echo.say]`) | direct `POST echo.say` with caller's token | direct `POST sandboxes class=browser` with browser-probe's token (`sandboxes: [browser]`) | out-of-revision control |
|---|---|---|---|---|
| Policies present | 01M4HRSQHDC0M83BB3BG3DXG9D **succeeded** | 200 admitted | 200 sandbox 01M4HRV3VNZ… (deleted, 204) | `browser-probe.probe` → 403 `baseline-task-calls`; class `shell` → 403 `baseline-task-sandboxes` |
| Policy CRs deleted (`kubectl -n org-e2eb2b20 delete policies --all`, 02:04Z) | 01M4HRZC7V8NTHCFFMH369ZRT9 **succeeded** (still allowed!) | 200 admitted | – | 403 `baseline-task-calls` |
| Policy rows removed from DB (`DELETE FROM policies WHERE org_id='e2eb2b20'`) | 01M4HS12HSQ30EG1HS0M5406AS **failed agent_error** | **403** `policy-denied`, `"policies":[]` | **403** `policy-denied`, `"policies":[]` (browser-probe 01M4HS1TSR1PE9YSBP9FWYC1GR) | 403 `baseline-task-*` |
| Policies re-applied (CRs re-created, 4 DB rows back) | 01M4HS2WBPZDSANPCZJDKA10YZ **succeeded** | 200 admitted | 200 sandbox 01M4HS4GPK7N… (deleted, 204) | 403 |

Notes:
- After the CR delete, the `policies` table still held all 4 rows for 100+ s and they kept granting: audit ids 17 and 18 at 02:06:23/43Z are `agent::invoke allow {e2e-task-invoke}` *after* the CR was gone. Code: `crates/daimyo-store/src/policies.rs:110` `delete()` has no callers; `crates/daimyo-config/src/controller.rs:1140` handles `Event::Delete` only by dropping the object from the watch queue (`WatchQueue::delete`, `:1043`). → **D2**.
- Without Policies the failing task's event stream shows only `failed/agent_error`. The 403 reaches the agent but no task event carries it. The `audit` table has **no deny rows** for any of the 403s above (it holds only allow rows) → **D4**.
- browser-probe ends `failed/agent_error` even with Policies (as in the harness run; area G). The sandbox-create half of B5 therefore rests on the direct token calls plus the sandbox row (`sandboxes 01M4HR8XBGVJ6QKGZ0V4Q6E512 class browser owner_kind task owner 01M4HR8HMPGY…`).

Result: **PASS** for default deny and grant-by-Policy. **FAIL** for revocation by deleting the Policy (D2).

## B6: tenant separation (X = e2eb2b20, Y = e2eb2b2y)

Y data created with Y's token: task `01M4HRGGA1Z7BPY5RPVX3S71QQ` (input `{"secret":"Y-ONLY-DATA"}`, succeeded) and session `01M4HRGGBGDXRY8BF81PZMPMJ4` (owner `user:ybob`, one turn `Y-SESSION-DATA`, state hot).

X user token (`/tmp/daimyo-b/b6.sh`, full log `b6-x-user.log`):

| Request | Result |
|---|---|
| GET /v1/orgs/Y/agents, /v1/orgs/Y/agents/echo | 401 problem "issuer is not trusted for this org" |
| GET /v1/tasks?org=Y | 401 problem |
| GET /v1/tasks (no org) | 401 "no organization could be determined for this request" |
| GET /v1/tasks?org=X (control) | 200, X's tasks only; Y task id occurrences: 0 |
| GET /v1/tasks/{Y task}, GET …/events (SSE), POST …:cancel | 401 problem each |
| GET /v1/approvals?org=Y | 401 problem |
| GET /v1/sessions?org=Y, GET /v1/sessions/{Y}, GET …/events (SSE), POST …/messages, POST …:close | 401 problem each |
| POST start Y echo.say; POST create Y session | 401 problem |
| A2A GET /a2a/Y/marrow/echo/.well-known/agent-card.json; POST message/send; tasks/get via Y path | 401 problem |
| A2A tasks/get, tasks/cancel, tasks/resubscribe of the Y task via **X's** path `/a2a/e2eb2b20/…` | JSON-RPC error -32002 "the request is not permitted", `policies ["baseline-org-boundary"]` |
| MCP `initialize` with `x-daimyo-org: Y` | 401 problem + RFC 9728 challenge |
| MCP session as X (`x-daimyo-org: X`), tools/call (`/tmp/daimyo-b/mcp.py`): agents_list org=Y | `{"agents":[]}` (no data) |
| … agent_get Y/echo | isError "agent e2eb2b2y/marrow/echo may not be read" |
| … task_get / task_events_tail / task_cancel (Y task), task_create Y, sessions_list org=Y, session_events_tail / session_send / session_close (Y session), session_create Y, approvals_list org=Y | isError "the request is not permitted" each |

X **task** token (from X task 01M4HRN9…, `iss …/orgs/e2eb2b20`, so the org is pinned to X and Cedar rule 1 decides):

| Request | Result |
|---|---|
| GET /v1/orgs/Y/agents | 200 `{"items":[]}` (empty; same as for X's own agents with a task token) |
| GET /v1/tasks/{Y task}, …/events, /v1/tasks?org=Y, /v1/sessions/{Y}, /v1/approvals?org=Y | 403 problem `policy-denied`, `policies ["baseline-org-boundary"]` |
| POST start Y echo.say | 403 `["baseline-org-boundary","baseline-task-calls"]` |
| A2A message/send to /a2a/Y/marrow/echo (valid params) | JSON-RPC -32002 policy-denied `baseline-org-boundary` |

Afterwards, Y's task is still `succeeded` (not cancelled), Y's session is still `hot`, `nextTurn 2` (no X turn), and the `tasks` table has 3 rows for Y, all created with Y's token.

RLS (`kubectl exec …-dev-postgres-0 -- psql -U daimyo_api -d daimyo`; `daimyo_api` is `rolbypassrls=f`, `tasks.relrowsecurity=t`):
```
BEGIN READ ONLY; SET LOCAL app.org_id='e2eb2b20'; SELECT org_id,count(*) FROM tasks GROUP BY 1;  -> e2eb2b20 | 5   (only X)
  SELECT count(*) FROM tasks WHERE org_id='e2eb2b2y'  -> 0 ; SELECT … WHERE id='01M4HRGGA1Z7…' (Y task) -> 0
BEGIN READ ONLY; SET LOCAL app.org_id='e2eb2b2y'; …  -> e2eb2b2y | 2 (only Y)
SELECT count(*) FROM tasks  (no GUC)                 -> 0
owner (superuser) view for reference: e2eb2b2y 2, e2eb2b20 5
```
(`daimyo_engine` has `rolbypassrls=t`: noted, presumably by design for the cross-org engine.)

Approvals: no Y approval could be created, because workflows don't work (Main's known WorkflowCrdFix defect). Every approval endpoint was still refused for X (401, 403 or MCP isError), but a data-bearing approval was not exercised → that sub-check is BLOCKED(WorkflowCrdFix).

Result: **PASS** (approvals data-bearing part BLOCKED).

## B7: network separation

Prod: a `g-shell` sandbox in `qa-tasks` (01M4HR7AY4A59ETQWM4PX4ZNPM, created by the smoke token, deleted afterwards with 204). It ran `/tmp/daimyo-b/probe.py` via `POST /v1/sandboxes/{id}/exec` (python socket connect, 5 s timeout):
```
control-daimyo-api   daimyo-api.daimyo-system.svc:80           CONNECTED
postgres-rw          daimyo-pg-rw.daimyo-system.svc:5432       TIMEOUT (dropped)
postgres-ro          daimyo-pg-ro.daimyo-system.svc:5432       TIMEOUT (dropped)
nats                 daimyo-nats.daimyo-system.svc:4222        TIMEOUT (dropped)
kube-api-svc         kubernetes.default.svc:443                CONNECTED      <-- D3
kube-api-ep          10.0.3.16:6443                            CONNECTED      <-- D3
other-org-task-pod   10.244.8.83:8080 (e2e5a01a-tasks)         TIMEOUT (dropped)
other-org-task-pod2  10.244.8.126:8080 (e2e1ec15-tasks)        TIMEOUT (dropped)
external-example     example.com:443                           TIMEOUT (dropped)
litellm              litellm.litellm.svc:4000                  CONNECTED (allowed by daimyo-tasks-egress; also open to sandboxes)
kube API from the sandbox: GET /version 200 (v1.36), GET /api 403 system:anonymous, GET /api/v1/namespaces/qa-tasks/secrets 403 anonymous; no SA token mounted
```
Cause of D3: `ciliumclusterwidenetworkpolicy/aether-cluster-baseline` (`endpointSelector: {}`) allows egress `toEntities: [kube-apiserver]` on 443/6443 for every pod. Cilium allows are a union, so `qa-tasks/daimyo-tasks-egress` (default-deny egress) cannot take it away.

Prod ingress (D6): `qa-tasks/daimyo-tasks-egress` has `enableDefaultDeny: {egress: true, ingress: false}`, so its ingress rule (daimyo server → 8080) does **not** isolate task pods. From the disposable install's test-issuer pod (namespace `daimyo-e2e-b2b20a01`, no egress policy) to a running prod qa task pod (task 01M4HSA2E87DEWTFHVP3R43Q9H, 10.244.8.123, cancelled afterwards):
```
qa-task-agent    10.244.8.123:8080   CONNECTED ; HTTP GET / -> 405 Method Not Allowed (the agent server answered)
qa-task-sidecar  10.244.8.123:15000  Connection refused (reached the pod; nothing listening on the pod IP)
```
Disposable: from the agent container of a running X task pod (`task-01m4hs5xgehwv1wadvfqtd8s8h`, labels `daimyo.shdr.ch/{org,project,agent,task}`, no SA token mounted):
```
control-api-svc        daimyo-e2e-b2b20a01-api…:80                     CONNECTED
postgres               daimyo-e2e-b2b20a01-dev-postgres…:5432          TIMEOUT (dropped)
nats                   daimyo-e2e-b2b20a01-nats…:4222                  TIMEOUT (dropped)
kube-api-svc           kubernetes.default.svc:443                      CONNECTED   (D3; the e2e policy also allows 443 broadly)
kube-api-ep            10.0.3.16:6443                                  CONNECTED   (D3)
org-Y-task-pod-agent   10.244.8.23:8080  (e2eb2b2y-tasks, running)     TIMEOUT (dropped)
org-Y-task-pod-sidecar 10.244.8.23:15000                               TIMEOUT (dropped)
prod-daimyo-pg / prod-daimyo-nats (daimyo-system)                      TIMEOUT (dropped)
sidecar API grant  http://127.0.0.1:15003/v1/orgs/e2eb2b20/agents      HTTP 200 {"items":[],"nextCursor":null}
sidecar model grant http://127.0.0.1:15001/v1/models                   HTTP 404 from the fake LiteLLM upstream (proxy works; the fake serves no /v1/models)
sidecar git 15002                                                      connection refused (the agent has no git grant)
```
Prod sidecar localhost → API is BLOCKED(TaskTokenKeys) for qa (task tokens 401), so the sidecar positive path was shown in the disposable install.

Result: **FAIL** (D3, D6). Postgres, NATS and cross-org task pods: PASS.

## B8: `requiredClaims` on an Org issuer

Org Y issuer `requiredClaims: {tenant: "y-*"}`; `GET $A/v1/orgs/e2eb2b2y/agents` with Y-issuer tokens:
```
claims=none              401 problem "issuer is not trusted for this org"
claims={"tenant":"x-team"} 401 problem
claims={"tenant":"y"}    401 problem          (glob "y-*" needs the dash)
claims={"tenant":"y-team"} 200 {"items":["echo"]}
claims={"tenant":"y-ops"}  200 {"items":["echo"]}
```
Unit tests: `crates/daimyo-identity/src/tests.rs:302` `required_claims_scope_a_shared_issuer_to_one_namespace`, `:342` `required_claims_reject_a_missing_claim_and_exact_values_match`.

Result: **PASS**.

---

## Defects

- **D1 (medium, config): `personal` trusts every aether-realm token.** `Org personal` issuer `realms/aether` has no `requiredClaims`, so any aether-realm client with `aud daimyo` (incl. the `daimyo-smoke` test client) is a `User` of `personal` and gets the baseline default permits. Repro: `curl -H "Authorization: Bearer $(/tmp/daimyo-token.sh)" https://daimyo.home.shdr.ch/v1/orgs/personal/agents` → 200. Component: aether `daimyo.tf` Org issuers (scope with `requiredClaims`, e.g. `azp`/`groups`, or separate clients/audiences per org).
- **D2 (high): deleting a Policy CR does not revoke it.** (Duplicate of the known defect, tracked by ControllerRobust: deleting any Daimyo CR leaves its DB row.) The DB row stays and keeps permitting (audit allows with `{e2e-task-invoke}` after the CR is gone). Repro (disposable): delete the `e2e-task-invoke` Policy, then run `caller.relay` → still `succeeded`; `SELECT * FROM policies` still lists it. Code: `daimyo-store/src/policies.rs:110 delete()` has no callers; `daimyo-config/src/controller.rs:1140` `Event::Delete` → `WatchQueue::delete` only. [INFERENCE] Other mirrored kinds may share the gap.
- **D3 (high, infra): task and sandbox pods can reach the Kubernetes API server.** Prod qa sandbox and disposable task pod both CONNECTED to `kubernetes.default.svc:443` and `10.0.3.16:6443` (`/version` 200 anonymous). Cause: `aether-cluster-baseline` CCNP allows `kube-apiserver` egress for all endpoints. Component: aether cluster baseline / `daimyo-tasks-egress` (needs an `egressDeny` for `kube-apiserver` in task namespaces, or exclude them from the baseline).
- **D4 (medium): authorization denials are not audited.** §7.4 says "Every admission decision is written to the audit log". After several 403 `policy-denied` responses (task principal `agent::invoke`, `sandbox::create`, cross-org reads), `audit` contains only `allow` rows. Repro: run any 403 above, then `SELECT decision, count(*) FROM audit GROUP BY 1`. Component: daimyo-engine/api audit writer. (A self-artifact write was also audited with `policy_ids {}`.)
- **D5 (low): issuer endpoints for unknown orgs.** `GET /orgs/nosuchorg/.well-known/openid-configuration` → 200 with a full document; `/orgs/nosuchorg/jwks.json` → 503 whose detail leaks `https://bao.home.shdr.ch/v1/transit/keys/daimyo-nosuchorg`, and each request triggers an unauthenticated OpenBao Transit call for an arbitrary name. Component: daimyo-api `meta::openid_configuration`/`meta::jwks`.
- **D6 (medium, infra): prod task pods accept ingress from any pod.** `qa-tasks/daimyo-tasks-egress` sets `enableDefaultDeny.ingress: false`, so the server-only ingress rule does not isolate. A pod in another namespace connected to a running qa task's agent port 8080 (HTTP 405 answered). Component: aether `daimyo.tf` CNP (set `ingress: true`).
- **D7 (medium): a task reading its own task panics the request.** With a task's own token, `GET /v1/tasks/{own id}` and `GET /v1/tasks/{own id}/events` → empty reply (connection closed). Server log: `panicked at crates/daimyo-authz/src/entities.rs:55:10: constructed entities conform to the schema: Duplicate(… Task::"01M4HRN9KAF1R6J7TC0S2W33C9")`. The principal entity `Task::<id>` and the resource entity `Task::<id>` are both inserted into `Entities::from_entities`. Repro: capture a running task's `daimyo_api` token from its grants Secret and GET its own task. Component: daimyo-authz `entities::compile`.

Known blockers applied: BLOCKED(TaskTokenKeys) for prod task-token flows (B3/B4/B7 prod parts, covered in the disposable install instead); BLOCKED(WorkflowCrdFix) for B6 approvals with real data.

## Cleanup

- Prod: sandbox 01M4HR7AY4A59ETQWM4PX4ZNPM deleted (204); qa tasks 01M4HR3KY3N3HTXPT88NKJ8XSB (finished) and 01M4HSA2E87DEWTFHVP3R43Q9H (cancelled). No CRs created in `org-qa`.
- Disposable (02:15Z): deleted namespaces daimyo-e2e-b2b20a01, org-e2eb2b20, e2eb2b20-tasks, org-e2eb2b2y, e2eb2b2y-tasks; Org CRs e2eb2b20 and e2eb2b2y; ClusterRole and ClusterRoleBinding daimyo-e2e-b2b20a01-server; GitLab deploy token 59. Verified 60 s later: no namespaces, Orgs or RBAC left, token 59 absent from the deploy-token list. The 7 shared daimyo CRDs were untouched (the harness created none). Port-forward stopped; local workdir removed.

---

## Re-run 2026-10-10 (e7be2e6)

Tester: RerunB, 2026-10-10 (11:14–11:5x Z). Re-ran every check that FAILED or was BLOCKED in the first pass: B1-personal (D1), B3-unknown-org issuer endpoints (D5), B4 in prod qa (was BLOCKED(TaskTokenKeys)), B5 revocation + denial audit (D2, D4), B7 kube-apiserver egress + cross-namespace ingress + sidecar (D3, D6, BLOCKED(TaskTokenKeys)), and D7 (a task reading its own task).

Venue: **prod** `https://daimyo.home.shdr.ch`, org `qa` only. `daimyo-smoke` token from `/tmp/daimyo-token.sh` (1270 chars). Running server image `daimyo-server@sha256:d989b37cb5006da3b48da3c2774b8981deab6bd2eec28dc0eb08b8e526a8242c` (= tag `main` at the time of the run, which the disposable-install script resolved to the same digest). Disposable install for the D6 source pod: `scripts/e2e-aether.sh --keep --id b7d6a11c` first (server crashed on the signer mount — see N1), cleaned up, then re-run with `--id b7e2e66a` on the fixed script. Sibling re-run testers were active in `org-qa` at the same time (Policies `j-audit-admin`, `j-smoke-sandbox`, `h-smoke-workflows`, `f-workflows`; agents `a-deadline`, `a-unknownop` appearing), so audit counts include their traffic.

Summary:

| ID | Check | Result |
|---|---|---|
| B1 | smoke token refused on `personal`, accepted on `qa` | PASS (D1 fixed) |
| B3 | unknown-org issuer endpoints | PASS (D5 fixed: 404, no OpenBao URL leak) |
| B4 | delegation in prod qa (was BLOCKED(TaskTokenKeys)) | PASS (act chain on the child, audit row carries it) |
| B5 | deleting a Policy revokes it; denials audited | PASS (D2 fixed: 403 <1 s after the CR delete, DB row gone; D4 fixed: deny rows) |
| B7 | kube-apiserver egress, cross-ns ingress, sidecar API in prod qa | PASS (D3 fixed, D6 fixed, sidecar unblocked) |
| D7 | a task reading its own task | PASS (200, no panic) |
| New | disposable install: signer Secret mount | FAIL (N1) on the b7d6a11c install; Main fixed it as a72b797, re-verification blocked by the GitLab registry outage (502) |

### B1: the smoke token on `personal` (D1)

```
curl -H "Authorization: Bearer $T" $B/v1/orgs/qa/agents         -> 200
curl -H "Authorization: Bearer $T" $B/v1/orgs/personal/agents   -> 401 problem "issuer is not trusted for this org"
curl -H "Authorization: Bearer $T" $B/v1/orgs/seven30/agents    -> 401 problem "issuer is not trusted for this org"
POST $B/v1/orgs/qa/projects/qa/agents/echo/operations/say/tasks (Idempotency-Key b-rerun-echo-1, {"input":{"text":"b-rerun sleep","sleepMs":150000}})
   -> 200 task 01M4JRCQ3H5PNT2MWWZ91BY6W3 admitted -> succeeded, result {"echo":{"text":"b-rerun sleep","sleepMs":150000}}
```
The first pass read `personal` with the same token (200, D1). Result: **PASS**.

Mechanism (read-only check of `Org personal`): its aether-realm issuer now carries `requiredClaims: {"preferred_username": "shdrch"}` (audiences `[daimyo]`, principal claim `preferred_username` prefix `user:`), so only the `shdrch` user is a principal of `personal`; the smoke service account (`preferred_username service-account-daimyo-smoke`) no longer matches the issuer's trust scope and is refused at authentication (401), before any authorization.

### B3: issuer endpoints for unknown orgs (D5)

```
GET $B/orgs/nosuchorg/.well-known/openid-configuration -> 404 problem {"status":404,"detail":"organization nosuchorg does not exist"}   (was 200 with a full document)
GET $B/orgs/nosuchorg/jwks.json                        -> 404 problem, same detail, no OpenBao URL anywhere                            (was 503 leaking https://bao.home.shdr.ch/v1/transit/keys/daimyo-nosuchorg)
```
Known orgs unchanged: `/orgs/qa/.well-known/openid-configuration` -> 200 (issuer `https://daimyo.home.shdr.ch/orgs/qa`, ES256), `/orgs/qa/jwks.json` -> 200 (kid `1`, x `hwH_H7B-…`), `/orgs/personal/.well-known/openid-configuration` -> 200. Result: **PASS**.

### B4: delegation in prod qa (was BLOCKED(TaskTokenKeys))

`POST $B/v1/orgs/qa/projects/qa/agents/g-caller/operations/relay/tasks` (Idempotency-Key `b-rerun-relay-1`, `{"input":{"text":"b4 prod rerun delegation"}}`) -> task **01M4JRD3D1D82NT2WAM8EHJ6J2** `succeeded` at 11:16:05 with result `{"echo":{"text":"b4 prod rerun delegation"}}` — the caller invoked `echo.say` with its own task token, which now verifies in prod qa.

```
psql: SELECT id, agent, operation, state, principal, trigger, act FROM tasks WHERE principal LIKE '%01M4JRD3D1D82NT2WAM8EHJ6J2%' OR id='01M4JRD3D1D82NT2WAM8EHJ6J2';
  01M4JRD3D1D82NT2WAM8EHJ6J2 g-caller relay   succeeded principal=user:service-account-daimyo-smoke act=NULL
  01M4JRDHB1J2Z0T3QB0TFZ9TY9 echo   say       succeeded principal=task:qa/qa/g-caller/01M4JRD3D1D82NT2WAM8EHJ6J2
       trigger={"by":"task:qa/qa/g-caller/01M4JRD3D1D82NT2WAM8EHJ6J2","kind":"api"}
       act={"act": null, "sub": "task:qa/qa/g-caller/01M4JRD3D1D82NT2WAM8EHJ6J2"}
audit: id 332/333 11:15:51 principal task:qa/qa/g-caller/01M4JRD3… act {"act":null,"sub":"task:…/g-caller/01M4JRD3…"} allow agent::invoke orgs/qa/projects/qa/agents/echo/operations/say {task-invoke#0}
       id 334     11:15:51 caller task reads its child task allow {task-read-own#0}
```
Result: **PASS**.

### B5: Policy revocation and denial audit (D2, D4)

`GET /v1/orgs/qa/audit:verify` requires `audit::verify`, which no baseline policy permits. Applied in `org-qa` (labels `daimyo.shdr.ch/instance: daimyo`, `daimyo.shdr.ch/campaign: e2e`):

```yaml
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Policy
metadata: {name: b-audit-verify, namespace: org-qa}
spec:
  text: 'permit (principal == User::"user:service-account-daimyo-smoke", action == Action::"audit::verify", resource is Org);'
```

Timeline (all from the smoke token):
```
11:18:46.85  kubectl apply -> policy.daimyo.shdr.ch/b-audit-verify created; policies row appears (generation 1, updated_at 11:18:46.89)
11:19:02.4   GET audit:verify -> 200 {"ok":true,"records":379}; audit id 385/390 allow {b-audit-verify#0}
11:19:11     kubectl -n org-qa delete policy b-audit-verify
11:19:11.96  GET audit:verify -> 403 problem "audit::verify is not permitted for this principal"; audit id 391 deny {}
             policies WHERE org_id='qa' AND name='b-audit-verify' -> 0 rows
```
Revocation was effective within the first poll (<=1 s after the delete). (An earlier 200 at 11:18:46.72 was allowed by sibling area J's transient `j-audit-admin` policy, not mine.)

Denials are audited:
```
SELECT decision, count(*) FROM audit WHERE org_id='qa' GROUP BY 1;  -> allow 314 | deny 20   (11:16:4x, mid-run; recount at the end: see below)
Sample deny rows from this run:
  id 337 task:qa/qa/echo/01M4JRCQ3H5PNT2MWWZ91BY6W3 deny task::read  orgs/qa/projects/qa/agents/g-caller/tasks/01M4JRD3… {}   (my cross-task read)
  id 338-343 task:qa/qa/echo/… deny agent::read x6 (a-deadline, a-unknownop, echo, g-caller, g-caller-nocalls, g-probe) {}  (my task-token GET /v1/orgs/qa/agents -> 200 {"items":[]})
  id 391 user:service-account-daimyo-smoke deny audit::verify orgs/qa {}
```
Result: **PASS** (D2 and D4 fixed).

### B7: network separation (D3, D6) and the sidecar (was BLOCKED(TaskTokenKeys))

CNP `qa-tasks/daimyo-tasks-egress` now carries `egressDeny: [{toEntities: [kube-apiserver]}]` and `enableDefaultDeny: {egress: true, ingress: true}`, with the only ingress allow being `app.kubernetes.io/component: server, app.kubernetes.io/name: daimyo, io.kubernetes.pod.namespace: daimyo-system` on 8080.

**Task pod** (echo 01M4JRJHBP4TNY2QPMQ6B6HZVE, pod `task-01m4jrjhbp4tny2qpmq6b6hzve` 10.244.8.122, probe run from the agent container; note the pod's sidecar is a native sidecar, and `/` and `/tmp` are read-only, so the probe ran from `/workspace/bprobe.py`):
```
daimyo-api-svc     daimyo-api.daimyo-system.svc:80    CONNECTED      (control)
kube-api-svc       kubernetes.default.svc:443         BLOCKED (TimeoutError)   <-- D3 fixed
kube-api-ep        10.0.3.16:6443                     BLOCKED (TimeoutError)   <-- D3 fixed
nats               daimyo-nats.daimyo-system.svc:4222 BLOCKED (TimeoutError)
postgres           daimyo-pg-rw.daimyo-system.svc:5432 BLOCKED (TimeoutError)
litellm            litellm.litellm.svc:4000           CONNECTED (allowed egress)
sidecar-api        127.0.0.1:15003                    CONNECTED
sidecar-model      127.0.0.1:15001                    CONNECTED
sidecar-git        127.0.0.1:15002                    BLOCKED (ConnectionRefusedError; no git grant)
```
**Sandbox** (`g-shell` 01M4JRT9ZEJ4VHGMBDGHR9VS3P created by the smoke token, probe uploaded with `PUT /v1/sandboxes/{id}/files/bprobe.py` and run with `POST …/exec`; SSE `exit 0`; sandbox deleted 204):
```
daimyo-api-svc     daimyo-api.daimyo-system.svc:80    CONNECTED
kube-api-svc       kubernetes.default.svc:443         BLOCKED (TimeoutError)   <-- D3 fixed
kube-api-ep        10.0.3.16:6443                     BLOCKED (TimeoutError)   <-- D3 fixed
nats / postgres                                       BLOCKED (TimeoutError)
litellm            litellm.litellm.svc:4000           CONNECTED
external-example   example.com:443                    BLOCKED (OSError)
```
**Sidecar API from prod qa** (agent container of the same running echo task, through the sidecar grants — the path the SDK uses):
```
GET http://127.0.0.1:15003/v1/orgs/qa/agents                    -> 200 {"items":[],"nextCursor":null}
GET http://127.0.0.1:15003/v1/tasks/01M4JRJHBP4TNY2QPMQ6B6HZVE  -> 200 (own task, state running)
GET http://127.0.0.1:15001/v1/models                            -> 200 {"data":[{"id":"moira/flash",…}]}   (model grant; list only, no model call)
```
The grants Secret `qa-tasks/task-01m4jrcq3h5pnt2mwwz91by6w3-grants` now holds one `grants.json` with the model grant (upstream `http://litellm.litellm.svc.cluster.local:4000/`) and the `daimyo_api` JWT (`ES256`, kid `1`, `iss https://daimyo.home.shdr.ch/orgs/qa`, `sub task:qa/qa/echo/<id>`, `aud daimyo`, `exp` = deadline + 5 min).

**Cross-namespace ingress to a task pod (D6)**: from the disposable install `daimyo-e2e-b7d6a11c` (foreign namespace; its `dev-postgres` pod used as the TCP prober with `psql connect_timeout=5`) to the running prod qa task pod 10.244.8.67:
```
qa-task-agent    10.244.8.67:8080   -> timeout expired (BLOCKED)   <-- was CONNECTED + HTTP 405 in the first pass
qa-task-sidecar  10.244.8.67:15000  -> timeout expired (BLOCKED)
control kube-apiserver 10.0.3.16:6443 -> connected (closed on the postgres handshake; reachable, as the cluster baseline allows for non-task pods)
control own postgres   127.0.0.1:5432 -> connected (FATAL role "probe" does not exist)
```
Result: **PASS** (D3 and D6 fixed; the sidecar path works in prod qa). Positive control that the server itself still reaches task pods: every task in this run streamed its state events and completed (the engine attaches to 8080).

### D7: a task reading its own task

With the task's own `daimyo_api` token (from its grants Secret):
```
GET $B/v1/tasks/01M4JRCQ3H5PNT2MWWZ91BY6W3            -> 200 task JSON (was an empty reply / connection closed)
GET $B/v1/tasks/01M4JRCQ3H5PNT2MWWZ91BY6W3/events     -> 200 SSE (daimyo.task.state.v1 sequence 1 admitted, 2 starting)
GET $B/v1/tasks/01M4JRD3D1D82NT2WAM8EHJ6J2 (another task) -> 403 problem policy-denied "the request is not permitted" policies []
audit: id 336 allow task::read {task-read-own#0}; id 337 deny task::read {}
```
No panic; the task kept running and later `succeeded`. Result: **PASS** (entity dedup, 0da7f0c).

### New defect: disposable installs fail to start (signer Secret mount)

**N1 (high, e2e chart/script): `scripts/e2e-aether.sh --tag main` produced an install whose server and migrate pods cannot start.** Id `b7d6a11c`, 11:26–11:33Z. The `signer-keys` Secret is mounted at `/etc/daimyo/signer`, inside the read-only config mount, so runc fails:
```
Warning Failed  spec.containers{migrate}: Error: failed to create containerd task: … error mounting "…/volumes/kubernetes.io~secret/signer-keys" to rootfs at "/etc/daimyo/signer": make mountpoint "/etc/daimyo/signer": create next directory component failed: mkdirat … Read-only file system (os error 30)
daimyo-e2e-b7d6a11c-server-…  0/1 CrashLoopBackOff (7 restarts)
daimyo-e2e-b7d6a11c-migrate-… StartError x4
```
Suspected component: helm chart values-e2e `pemDir` (introduced by 4fe6a9b). Main fixed it on main as a72b797 "fix(e2e): mount the signer keys at /etc/daimyo-signer"; this area re-ran the script on a72b797 (id `b7e2e66a`) — see the re-run result below.

The re-run on the fixed script (id `b7e2e66a`, 11:36:30 and 11:37:4x Z) could not get past image resolution: the GitLab container registry is down for an operator-run metadata migration (`registry-database import`) and `https://registry.gitlab.home.shdr.ch/v2/` returned **502** at 11:37 and again at 11:40, so the script stopped with `WARN: daimyo-server has no tag main` / `no digest for daimyo-server`. Those runs created nothing (verified: no `daimyo-e2e-b7e2e66a`/`org-e2eb7e2e`/`e2eb7e2e-tasks` namespaces, no Org CR, no ClusterRole, no deploy token; only tokens 69/70 of other testers exist). Per Main, installs resume after the registry returns, so **N1's fix (a72b797) is not re-verified by area B in this window** — the D6 evidence above stands on the b7d6a11c install, whose `dev-postgres` pod is a valid foreign-namespace prober (the disposable server's crash does not affect its own network path, and both of its controls connected).

Static verification of the fix (needs no registry): `git show a72b797` touches only `deploy/helm/values-e2e.yaml` — `pemDir: /etc/daimyo/signer` → `/etc/daimyo-signer` and `mountPath: /etc/daimyo/signer` → `/etc/daimyo-signer`, so the signer Secret no longer mounts inside the read-only `/etc/daimyo` config volume, and its commit message documents exactly the failure observed here ("the server and migrate pods failed with StartError and every disposable install wedged"). The runtime confirmation (server and migrate pods actually starting) still needs the registry back.

Registry watch: `https://registry.gitlab.home.shdr.ch/v2/` polled every 2 min from 11:47:29 to 12:05:30Z (10 checks) — all **502**. Area B closed its re-run without a second disposable install; N1's runtime re-verification is left to the next install run once the registry returns (the chart fix is confirmed statically above, and no area-B check depends on it — D6 evidence stands on the b7d6a11c prober).

### Still open from the first pass (out of this re-run's assignment)

- B6 approvals with real data was BLOCKED(WorkflowCrdFix) in the first pass (no approval could be created because workflows did not work). The workflow fixes (3c51d53, 39d84a9) are being re-verified by the workflow/approval area; the cross-org refusal of every approval endpoint (401/403/MCP isError) was already PASS in the first pass and its mechanism (issuer trust + org boundary + audited Cedar) is unchanged here — the 401/403 path re-verified above (B1, B5) covers it. No new B-side evidence in this window.

### Cleanup (re-run)

Prod qa:
- Tasks all terminal, pods and grants Secrets swept by the engine: 01M4JRCQ3H5PNT2MWWZ91BY6W3 succeeded, 01M4JRJHBP4TNY2QPMQ6B6HZVE succeeded, 01M4JRD3D1D82NT2WAM8EHJ6J2 succeeded (+ delegated child 01M4JRDHB1J2Z0T3QB0TFZ9TY9 succeeded), 01M4JRX4WB5GXCDX6F777WYVW0 canceled (11:33, swept by 11:35), 01M4JSCK8R72BYEFRSABFCMGSB canceled (11:41:34, pod swept; the cancel took ~50 s to land, noted not investigated — area A/K territory). `qa-tasks` holds no pod or Secret of this run.
- Sandbox 01M4JRT9ZEJ4VHGMBDGHR9VS3P deleted (204).
- Policy `b-audit-verify` created for the revocation check and deleted at 11:19:11; no `b-*` Policy remains in `org-qa`; no other CR was created.
- The two pre-existing `Error` task pods in `qa-tasks` (task-01m4hscpfv…, task-01m4hsft3f…, 9 h old) are from the first pass, not this run; left untouched.
Disposable b7d6a11c (11:35Z): namespaces `daimyo-e2e-b7d6a11c`, `org-e2eb7d6a`, `e2eb7d6a-tasks` deleted; Org CR `e2eb7d6a` deleted; ClusterRole/ClusterRoleBinding `daimyo-e2e-b7d6a11c-server` deleted; deploy token 71 deleted. The 7 shared CRDs were untouched (none created by the run).

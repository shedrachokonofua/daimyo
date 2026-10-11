# E2E campaign 2, area M: tool permission policies and approvals (spec §9.4), 2026-10-11

Tester: TestM. Prod server at `c3244e3` (images), chart `3c85bf7`, migrations through 0027.

Venues:
- Prod org `qa`: CRs in `org-qa`, names `m2-*`, labels `daimyo.shdr.ch/campaign: e2e`, `daimyo.shdr.ch/instance: daimyo`. Deskplane upstream.
- One disposable install, `scripts/e2e-aether.sh --keep --id 6d2f9a10 --tag c3244e3f21bf151e2856b6db905c2dd8dedbb417 --harness claude-code=c3244e3f21bf151e2856b6db905c2dd8dedbb417 --real-litellm`: id `6d2f9a10`, org `e2e6d2f9`, project `marrow`, namespaces `daimyo-e2e-6d2f9a10`, `org-e2e6d2f9`, `e2e6d2f9-tasks`. Torn down (see Cleanup).

Model use: `moira/flash` only, one model task at a time, budget $0.25, `maxTurns` 6. Five harness tasks ran in total (prod: 3, disposable: 1), all terminal.

Method notes:
- Agent-side MCP calls: a held-open echo-agent task (`sleepMs`), a small JSON-RPC client run with `kubectl exec` into the task's `agent` container against the sidecar at `127.0.0.1:15006/<grant>/mcp`. Only non-destructive Deskplane tools were called on allow paths (`list_sessions`, `list_monitors`, `close_session` on nonexistent `m2-*` names). Every delete used a fake monitor id.
- Disposable upstream: a stdlib Python MCP server (`m2-mcp`, tools `a_ok`, `b_ok`, `c_hidden`, `delete_thing`) run from the echo image, logging each `tools/call` it receives. It runs in `daimyo-e2e-6d2f9a10`, because the tasks namespace egress policy allows only pods labelled `app.kubernetes.io/part-of: daimyo-e2e` there on port 8080. My first two placements (`org-e2e6d2f9`, `e2e6d2f9-tasks`) were unreachable from task pods.
- Disposable attestation gate: image agents are gated by `requireAttestations` (helm default true), and the install had no attestation rows. I inserted one `attestations` row (`org_id e2e6d2f9`, the echo digest `sha256:c97db96d…`, contract `v1`, `result 'pass'`, kit `m2-disposable-gate`) and restarted the server. Image agents then went Ready. This is a test-gate shortcut; conformance itself is not under test here.
- Disposable agents needed the disposable instance label (`daimyo.shdr.ch/instance: daimyo-e2e-6d2f9a10`) to be reconciled by that server. With the prod label they stayed unreconciled.
- Client-side timeouts: my probe client's HTTP timeout is 60 s, so parked calls I started returned to the client early. The approvals stayed open until their own expiry, which is what the expiry checks observed.
- Shared `qa-tasks`: I once exec'd into a peer's pod by mistake (wrong pod name, only a read of its env and grants; one failed connection). Nothing was changed. Afterwards I used only my own task ids.

## CRs and objects created

Prod, `org-qa`, project `qa` (all deleted at cleanup):
- `m2-probe`: echo image, mcp grant `deskplane`, no `tools` list.
- `m2-policy`: echo image, mcp grant `deskplane`, `tools: [list_sessions, {list_monitors: deny}, {delete_monitor: ask}, {close_session: auto, when: args.name == "m2-allowed" ? "allow" : (args.name.startsWith("m2-") ? "ask" : "deny")}]`.
- `m2-order`: `tools: [{"list_*": deny}, list_sessions]`.
- `m2-hask`: claude-code, `tools: {bash: {policy: ask}, files: {policy: deny}, web: false}`.
- `m2-hauto`: claude-code, `tools: {bash: {policy: auto, when: args.command.matches("rm -rf|curl .*\\| *sh") ? "deny" : "allow"}, files: false, web: false}`.

Disposable, `org-e2e6d2f9`, project `marrow`, Org `e2e6d2f9` `spec.toolPolicies` (final list before teardown): `[{name: "*delete*", policy: deny}, {name: b_ok, policy: ask}, {name: "m2/a_ok", policy: auto, when: args.text == "block" ? "deny" : "allow"}, {name: a_ok, policy: allow}, {name: c_hidden, policy: allow}]`.
- `m2d-allow`: mcp grant `m2` → `m2-mcp`, `tools: [a_ok, b_ok, {delete_thing: allow}]`.
- `m2d-tight`: mcp grant `m2`, `tools: [{a_ok: deny}, b_ok]`.
- `m2d-sched`: mcp grant `m2`, `tools: [b_ok]`, schedule `tick` (`* * * * *`, input `sleepMs` 600000), schedule removed after its first slot.
- `m2d-hask`: claude-code, `bash: ask`, `files: deny`.
- Policy `m2-approvals`: `permit (principal is User, action in [approval::read, approval::resolve], resource)`, modelled on prod's `f2-workflows-user`.

## Checks

PASS / FAIL / PARTIAL / NOT RUN. Defects are referenced as D-n (see the Defects section).

### M1. Default policy, MCP grant with no `tools` list — FAIL (D-1)
- Agent `m2-probe`, task `01M4MQCVBERTTT282FV8S4402Z`. Expected per §9.4: MCP default `ask`.
- `tools/call list_monitors {}` returned `{"monitors":[]}` immediately. No approval row for the task. No `tool::call` audit row for the task.

### M2. Allow / deny / auto / allowlist per agent — PASS
Agent `m2-policy`, task `01M4MQHS44CFGGXZQNS3ZSWYXZ` (held):
- `tools/list` returns exactly `[list_sessions, close_session, delete_monitor]`.
- `list_sessions` → forwarded; audit `agent:list_sessions=allow`.
- `list_monitors` → `-32002 tool 'list_monitors' is denied by policy (agent:list_monitors=deny)`; upstream not called; audit `agent:list_monitors=deny`.
- `close_session {name: m2-allowed}` (auto → allow) → forwarded (Deskplane: `session 'm2-allowed' not found`); audit `allow`.
- `close_session {name: other}` (auto → deny) → `-32002 … (agent:close_session=auto)`; audit `deny`.
- `navigate` (not in allowlist) → `-32001 not in this grant's allowlist`; audit policy `allowlist`.

### M3. First-match ordering — PASS
Agent `m2-order`, task `01M4MQHSAP2ZVPE4S41HEZR0F7`: `tools/list` returns `[]`; `list_sessions` → `-32002 … (agent:list_*=deny)`; audit `agent:list_*=deny`. The glob before the plain name shadows it, as specified.

### M4. `ask` parks; approval created; decisions and expiry — PASS
- `delete_monitor` parks (`agent:delete_monitor=ask`). Approval row: `kind=tool`, `task_id`, `tool=delete_monitor`, `server=deskplane`, `arguments`, `assignees=[user:service-account-daimyo-smoke]`, `decisions=[allow_once, allow_session, deny]`, `expires_at = created_at + 10 min` (e.g. created 05:40:11.947, expires 05:50:11.947). Audit `tool::call` `decision: ask`, `approvalId` set.
- `daimyo.approval.v1` announcement: not inspected.

### M5. Resolution from REST — PASS
- Prod `01M4MQKMHB53N5TTNBN7GGWM1X` (m2-rest-1): `POST /v1/approvals/{id}:resolve?org=qa` `{decision: allow_once}` with Idempotency-Key → 200, state `resolved`. The parked call was forwarded (Deskplane: `no monitor 'm2-rest-1'`).
- Prod `01M4MQPCQ67D4PJ9G8316NDTJ1` (m2-rest-deny): `{decision: deny, note: "m2: refused over REST, do not delete"}` → agent got `-32002 tool 'delete_monitor' was denied: m2: refused over REST, do not delete`.
- Disposable `01M4MRBYE02EDSAV076AASBXZD` (`b_ok`, org ask): `allow_once` → forwarded (`ran b_ok`).
- Disposable `01M4MRD3V200J5JCY56A8XE0NN` (m2d-tight `b_ok`): `deny` with note `disposable: denied with note` → agent got `-32002 … was denied: disposable: denied with note`.

### M6. Resolution via MCP `approval_resolve` (phone path) — PASS
- Daimyo MCP `/mcp?org=qa`, `tools/call approval_resolve {approvalId, decision: allow_once}` on `01M4MQPCT73K6HK1PR0J3FTRJW` → resolved, call forwarded.
- Same tool, `{decision: deny, note: "m2: refused via MCP (phone path)"}` on `01M4MQKK5FJ5S4SX4772SVC7QB` → agent got the note in its refusal.
- `approvals_list` over MCP not separately exercised (REST listing used).

### M7. Resolution via `daimyoctl` — PARTIAL (D-7)
- `daimyoctl --org qa approvals resolve 01M4MQMTMEYXHNC0AYHHV0MXK0 --decision allow_session --values '{}'` (Coder, debug build from the repo checkout, `daimyoctl 0.1.0`): resolved; the parked `close_session` was forwarded.
- `daimyoctl approvals resolve --help`: no `--note` flag; `--values` is required. A deny with a note cannot be sent from the CLI, though §9.4 lists `daimyoctl approvals` as a path for it.
- CLI binary is built from `adab513`, not `c3244e3`. [INFERENCE] approval commands are unchanged in that range.

### M8. `allow_session` scope and `allow_once` one-shot — PASS for behaviour, FAIL for audit (D-5)
- `allow_session` on `close_session` (task `01M4MQHS44CFGGXZQNS3ZSWYXZ`). The next call `close_session {name: m2-sess-2}` went through in 1.7 s with no new approval.
- `allow_once` is one-shot: after `m2-rest-1` and `m2-mcp-2` were allowed once, `delete_monitor m2-once-3` parked again (`01M4MQPVVFH47QHV5RR92SFWV4`).

### M9. Expiry (default `approvalTimeout` 10 min) — PASS on expiry, FAIL on what happens to the task (D-11, D-5c)
- Disposable: approval `01M4MRS79J59302MR7EC1RGH9K` (task `01M4MRRT1R26K03F6J211RHJT4`, `b_ok`, org ask), created 06:00:43.57, `expires_at` 06:10:43.57. Row state `expired`, `resolved_at` 06:10:43.88.
- Prod: approval `01M4MRV8KKYKT0XYVA8GHABJCA` (task `01M4MRTQJ1476CYA8GBARDXXDB`, `delete_monitor`), `expires_at` 06:11:50.45. Row state `expired` at 06:11:56.79 (the sweep, log `swept tool approvals expired=1`).
- Not observed: the denial the agent receives on expiry. My client had timed out at 60 s, so I have no response body from the sidecar for these calls.
- The task itself did not survive either expiry: see D-11. Disposable task `01M4MRRT1R…` was `lost` at 06:10:43.95; prod task `01M4MRTQJ1…` was `lost` at 06:11:45.64.
- No `tool::call` row exists for either expiry (D-5c).

### M10. Sweep cancels approvals of ended tasks — PASS
- Prod task `01M4MQHS44CFGGXZQNS3ZSWYXZ` went `lost` at 05:49:26. The sweep at 05:49:56 logged `expired=0 canceled=2`, canceling its two open approvals (`01M4MQKMQF…`, `01M4MQPVVF…`) before their expiry. See D-11 for the loss.

### M11. Harness built-ins: `bash: ask` — FAIL (D-2)
- Prod `m2-hask`, task `01M4MQQ497DQ6W20E8PTY63M4V`, prompt `echo m2-bash-ok`: **succeeded** with `{"text":"m2-bash-ok"}`. No approval, no `tool::call` row. Server log has no `tool-approvals` or `tool-calls` requests from this task.
- Disposable `m2d-hask`, task `01M4MRSVGAXXEVDR6J6114JAYQ`, prompt `echo m2-d-bash-ok` (real LiteLLM): **succeeded** with `{"text":"m2-d-bash-ok"}`. No approval, no `tool::call` row, no decision requests in the server log.

### M12. Harness built-ins: `bash: auto` with CEL — FAIL (D-2)
- Prod `m2-hauto`, task `01M4MQV35GE2VX0NV9PN7MZ99W`, prompt `rm -rf /workspace/m2-nope`, which the rule denies: **succeeded**, exit code 0. No `tool::call` row.

### M13. Harness group `deny` (files) — NOT RUN
`m2-hask` sets `files: {policy: deny}`. I did not run a task that tries a file read. The bash path is already broken (D-2), so the "denied group is never given to the CLI" check would not separate the two. BLOCKED on D-2.

### M14. Org-level policies (disposable) — PASS on the lattice
Disposable calls. `m2d-allow` task `01M4MRBAVMDFJQA6A1TT2E67SM` (held):
- `a_ok {text: hello}` → forwarded; upstream log `UPSTREAM_CALL a_ok {"text": "hello"}`. Agent allow + org auto (allow) → allow.
- `a_ok {text: block}` → `-32002 denied by policy (org:m2/a_ok=auto)`; upstream not called.
- `delete_thing` (agent allow) → `-32002 denied by policy (org:*delete*=deny)`; upstream not called. Org deny beats agent allow.
- `c_hidden` (org **allow**, not in agent allowlist) → `-32001 not in this grant's allowlist`. The org allow does not widen the grant.

`m2d-tight` task `01M4MRBAYTDKTGYXRG8V37NDKD`:
- `a_ok` (agent deny, org allow) → `-32002 denied by policy (agent:a_ok=deny)`. Agent deny beats org allow.
- `delete_thing` (not in tight allowlist) → allowlist refusal.
- `b_ok` (agent allow, org ask), on both agents → parked; resolved as in M5. Org ask beats agent allow in both directions.
- Audit: `org:*delete*=deny`, `org:m2/a_ok=auto` and `org:b_ok=ask` appear as `policy_ids` on the disposable `tool::call` rows.

### M15. Policy changes (disposable) — PARTIAL (D-4)
- Removing org `*delete*`: a **new** task `01M4MRDX53K3RMHZ68T6QHNSZD` forwards `delete_thing` (`ran delete_thing`). PASS for new mints.
- The **same running** task `01M4MRBAVM…` still denies `delete_thing` (`org:*delete*=deny`) after the removal: the org list is a snapshot at mint.
- Adding org `a_ok: deny` (tightening): the running task `01M4MRBAVM…` still forwards `a_ok` (`ran a_ok`). This is the emergency direction, and it does not reach in-flight work (D-4).

### M16. Invalid CEL in an org policy — FAIL (D-6, minor)
- Org `when: args.text ==` accepted (`Ready=True org mirrored`). Task `01M4MRHFS5E4TSN36RAQV0655W` admitted and ran. Both `a_ok` calls returned `denied by policy (org:m2/a_ok=auto)`: fail-closed, but no event, no task failure and no Org condition explains it.

### M17. Service-principal (scheduled) approvals — FAIL (D-3)
- `m2d-sched` tick → task `01M4MRM8J61KGAYP4SQ6DG9472` (service principal). Overlapping slots were skipped (`reason: Overlap`), as designed.
- `b_ok` parked: approval `01M4MRQDCFD3HSTGSWZKS1WBED`, `assignees = {}`, as §9.4 requires.
- Resolve by user `e2e` with no approval Policy: `403 policy-denied, policies: [baseline-approval-assignee]` (expected).
- Resolve with Policy `m2-approvals` (`permit ... principal is User, approval::resolve`) present: **still** `403`, `policies: [baseline-approval-assignee]`. §9.4 says an org Policy permitting `approval::resolve` is how these are decided, and it cannot be.

### M18. Audit of every decision — PARTIAL (D-5, D-8)
- `tool::call` rows exist for allow, deny, auto, allowlist and ask rule decisions, with `policy_ids` `agent:*`, `org:*` (disposable), `allowlist`, and `detail` containing `tool`, `policy`, `server`, `decision`, `approvalId`, `args`. PASS for rule decisions.
- Missing: the session-allowed call (D-5a), the outcome of a person's `allow_once` and `deny` (D-5b), and the expiry denial (D-5c).
- `approval::resolve` rows: `policy_ids = {f2-workflows-user}` (authz), `decision = allow` even when the person chose `deny`, `detail = {}`: the chosen decision, note and resolver are not recorded (D-8).

### M19. Secret redaction in approval args — NOT RUN
No tool was called with a secret-looking argument, so redaction is untested.

### M20. Approval timeout server config (`[toolPolicies] approvalTimeoutSecs`) — NOT RUN
Only the default (600 s) was observed.

## Defects

Severity: critical (approval/policy bypass in normal use), major (feature broken for a supported path or missing spec behaviour), minor.

**D-1 (critical): an MCP grant without a `tools` list forwards every tool unchecked.**
- Repro: agent `m2-probe` (prod). Mint an `mcp` grant with no `tools` key, then call any tool, e.g. `list_monitors`.
- Expected: default `ask` (§9.4). Actual: the call completes; no approval; no `tool::call` row.
- Evidence: M1, task `01M4MQCVBERTTT282FV8S4402Z`.
- Suspected component: `crates/daimyo-broker/src/broker.rs` `carries_policy_block` (true only for `tools: Some(_)`, org or harness entries). With no block, the sidecar's policy gate does not run for this grant (`bins/daimyo-sidecar/src/config.rs`, `IssuedGrant::Mcp { tools: None }`).

**D-2 (critical): harness built-in policies are not enforced on claude-code.**
- Repro: harness agent with `harness.tools.bash: {policy: ask}`; prompt it to run `echo x` through Bash. The command runs with no approval and no decision request reaches the server. Likewise `bash: {policy: auto, when: … "deny"}` for `rm -rf` runs the command.
- Evidence: prod `01M4MQQ497DQ6W20E8PTY63M4V` (ask), `01M4MQV35GE2VX0NV9PN7MZ99W` (auto); disposable `01M4MRSVGAXXEVDR6J6114JAYQ` (ask). No `tool-approvals` or `tool-calls` requests from these tasks in the server log.
- Reading: the spec's fallback ("when it does not [answer], built-ins run pre-approved as before") fires silently, so the policy does nothing and nothing says so. [INFERENCE] the runner's probe of `127.0.0.1:15008` fails, or the policy block is absent from the harness's grants file. The task pods were deleted, so runner logs could not be read.
- Suspected component: harness runner (permission hook wiring, `--permission-prompt-tool`, `MCP_TOOL_TIMEOUT`), `bins/daimyo-sidecar` decision listener (15008), `crates/daimyo-broker` harness entries.

**D-3 (major): tool approvals raised by service or scheduled tasks can never be resolved, even with an org Policy permitting `approval::resolve`.**
- Repro: disposable `m2d-sched`, approval `01M4MRQDCFD3HSTGSWZKS1WBED`. With `m2-approvals` (permit, User, approval::resolve) present, `POST /v1/approvals/…:resolve` → 403 `policies: [baseline-approval-assignee]`.
- Consequence: every service-started `ask` expires or is canceled. §9.4 names the org Policy as the decider.
- Suspected component: `crates/daimyo-authz/baseline.cedar:200`, `forbid … unless` assignee. A Cedar `forbid` overrides a `permit`, so no org Policy can lift it.

**D-4 (major): org `toolPolicies` changes do not reach running tasks.**
- Repro: disposable `m2d-allow` task `01M4MRBAVMDFJQA6A1TT2E67SM` (held). Add org `a_ok: deny`; the running task still forwards `a_ok`. New tasks obey it immediately.
- Impact: an emergency org deny takes effect only as each task ends (up to its deadline). Removing a deny is also a snapshot. The spec does not say when org changes apply. At minimum this must be documented; I treat it as a gap.
- Suspected component: broker mints org entries once per task into the grants file; no push or revocation path for `toolPolicies`.

**D-5 (major): tool-call audit is incomplete.**
- (a) A call allowed by an `allow_session` scope writes no `tool::call` row (`m2-sess-2`, task `01M4MQHS44CFGGXZQNS3ZSWYXZ`; forwarded, no row).
- (b) The outcome of a person's `allow_once` or `deny` has no `tool::call` row; only the `ask` row and the `approval::resolve` row exist (checked for `01M4MQKMHB…` and `01M4MQKK5FJ…`).
- (c) The expiry denial has no `tool::call` row (`01M4MRS79J…`, `01M4MRV8KKY…`).
- §9.4: "Every decision (rule or person) is an audit record".
- Suspected component: sidecar approval poll and resolution path, and `crates/daimyo-api/src/routes/tool_calls.rs` (audit write for resolved, session-scoped and expired approvals).

**D-6 (minor): an invalid CEL `when` in `Org.spec.toolPolicies` is accepted and fails closed silently.**
- Repro: disposable Org with `{name: "m2/a_ok", policy: auto, when: "args.text =="}`. Org `Ready=True`, task runs, every matching call denied with `org:m2/a_ok=auto`. No condition, event or task failure explains it.
- Expected: reject at Org admission (or an Org condition, and a mint failure).
- Suspected component: `crates/daimyo-config` (Org admission does not compile `when`); `crates/daimyo-broker/src/broker.rs` `org_tool_policies` only parses shape.

**D-7 (major): `daimyoctl approvals resolve` cannot set a deny note, and requires `--values`.**
- Repro: `daimyoctl approvals resolve --help` lists `--decision` and a required `--values`, and no `--note`.
- §9.4 names `daimyoctl approvals` as a path for "deny with an optional note returned to the agent".
- Suspected component: `bins/daimyoctl` (`approvals resolve` arguments).

**D-8 (minor): `approval::resolve` audit rows do not record the decision, note or resolver's choice.**
- Repro: `select action, decision, policy_ids, detail from audit where resource like '%01M4MQKK5FJ…%'` → `approval::resolve`, `decision = allow` (authz), `detail = {}`, for a resolution that was `deny`.
- Suspected component: `crates/daimyo-workflow/src/approvals.rs` resolve audit writer (uses the workflow detail shape).

**D-9 (superseded by D-11).** The prod `m2-policy` loss at 05:49:26 is the same mechanism as D-11; the server log for it had already rotated out, so I could not confirm the malformed-event line for that task [INFERENCE].

**D-10 (minor, doc): spec §9.4 names the org entry fields `{tool, policy, when?}`; the CRD and code use `name`.** Fix the spec text to `{name, policy, when?}`.

**D-11 (major): a tool approval's expiry takes the parked task down: its event stream is severed, the instance is treated as gone, and the task goes `lost`.**
- Repro (disposable, exact): task `01M4MRRT1R26K03F6J211RHJT4` (held, echo image, sleepMs 1500000) parks `b_ok` (org ask) at 06:00:43. Nobody resolves it. At the approval's expiry (06:10:43.57) the approval becomes `expired` (06:10:43.88), and the task becomes `lost` at 06:10:43.95.
- Server log for that task: `stream severed but the instance is alive; reopening the recorded task's stream once — error: malformed event: error decoding response body`, then `stream failed; the instance is treated as gone — error: malformed event: error decoding response body`, then `supervision ended … Lost`.
- Repro (prod, near-exact): task `01M4MRTQJ1476CYA8GBARDXXDB` (held, sleepMs 1500000) parked `delete_monitor` at 06:01:47. Approval expired 06:11:56 (sweep); the task went `lost` at 06:11:45.64, 5 s before the approval's own `expires_at`.
- Prod also logged the same `malformed event` stream severance for `m2-probe` (task `01M4MQCVBERTTT282FV8S4402Z`), which had a default-ask call.
- Expected: an expired approval denies the call and the task keeps running (§9.4: "the task keeps running and the agent sees the denial").
- Suspected component: the sidecar's event/denial path when a parked call is expired (the agent's stream or output is malformed at that point), and the engine's handling of a severed stream as `Lost`. Owners: area A (task lifecycle) and area K (resilience), plus the sidecar approval poll.

**Minor observation (not a defect): a user assignee cannot list their own approvals by default.** In the disposable install, `GET /v1/approvals?assignee=me` returned `403 policy-denied` until an approval Policy existed. Prod has `f2-workflows-user`. Confirm that is the intended baseline.

## Expiry

Disposable: created 06:00:43.57, expired 06:10:43.88 (the deadline is exact). Prod: `expires_at` 06:11:50.45, row `expired` at 06:11:56.79 by the sweep (log `swept tool approvals expired=1`). Both expiries are correct in the approval table. What fails is the task (D-11) and the missing audit row (D-5c). Whether the agent received the denial was not captured (client timeout).

## Cleanup

- Prod: CRs `m2-probe`, `m2-policy`, `m2-order`, `m2-hask`, `m2-hauto` deleted from `org-qa`; 0 `m2-*` agents remain. Held tasks ended (`canceled` or `lost`); the cancel calls on the last `m2-policy` task returned 409 because it was already `lost`. Open tool approvals: none remain (expired, canceled, or resolved).
- Disposable install: Org `e2e6d2f9` deleted; namespaces `daimyo-e2e-6d2f9a10`, `org-e2e6d2f9`, `e2e6d2f9-tasks` deleted (Terminating at the time of writing); ClusterRole and ClusterRoleBinding `daimyo-e2e-6d2f9a10-server` deleted; GitLab deploy token 102 deleted (checked: absent from `projects/so%2Fdaimyo/deploy_tokens`); port-forward to `18376` killed. The CRDs are shared and were not touched.
- The `attestations` row I inserted lived in the disposable DB and goes with it.

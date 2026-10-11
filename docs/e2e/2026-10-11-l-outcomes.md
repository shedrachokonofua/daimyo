# E2E campaign 2, area L: outcomes (spec §6.4)

Tester: L. Venue: prod org `qa` (`org-qa` / `qa-tasks`, project `qa`), server `daimyo-server@sha256:76afcc50…` (pods up since 05:31Z). Shared `qa` quota hit twice during the run (10 active org tasks, 5 hot sessions); those refusals are recorded below, not hidden. Objects were named `l2-*`, labelled `daimyo.shdr.ch/instance: daimyo` + `daimyo.shdr.ch/campaign: e2e`.

## Setup

- Attestation (grader image, contract v1): `POST /v1/orgs/qa/attestations` → 200, id `01M4MQG0B4TACK2SDHS8ZP23DP`, `imageDigest sha256:17f0bed5…`, `result pass`, `kitVersion l2-manual-gate`, report note says it is manual. Job-mode conformance cannot produce a `pass` (see i-quality-loop), so this follows the M6 gate pattern. There is no delete route; the row stays.
- ConfigMap `l2-rubric` (key `rubric.md`, markdown rubric "# Must not be a draft").
- Agents (all Ready=True/Valid, Compiled=True/Valid):
  - `l2-grader`: image `rubric-grader@sha256:17f0bed5…`, op `grade`, deterministic. Verdict: passes when the rendered result has no `draft`, or has `feedback`.
  - `l2-echo`: image `echo-agent@sha256:fcc30586…`, op `say`, `calls: [l2-grader.grade, l2-echo.say]`.
  - `l2-nocalls`: echo image, `calls: [l2-nocalls.say]` (grader NOT listed).
  - `l2-noself`: echo image, `calls: [l2-grader.grade]` (own operation NOT listed).
  - `l2-judge`: harness claude-code, `moira/flash`, budget $0.25, `maxTurns 2`, tools off, op `grade` with grade outputSchema, promptTemplate built from rubric and `result.text`.
  - `l2-harness`: harness claude-code, `moira/flash`, budget $0.25, `maxTurns 2`, `sessions.enabled`, op `say`, template returns `{"text":"draft report"}` without feedback and `{"text":"final report"}` with feedback. `calls: [l2-grader.grade, l2-judge.grade, l2-harness.say]`.
  - `l2-draftor`: harness, same model, template always returns draft. `calls: [l2-grader.grade, l2-draftor.say]`.
  - `l2-budget0`: harness, `moira/flash` grant budget `0`.
- Requests were `POST …/projects/qa/agents/<agent>/operations/<op>/tasks` with `Idempotency-Key`. Task views were read with `GET /v1/tasks/{id}`, events with `GET /v1/tasks/{id}/events` (SSE), DB with `psql` on `daimyo-pg-1`, metrics with Prometheus.
- Cleanup (done): all 8 `l2-*` Agent CRs and both ConfigMaps (`l2-rubric`, `l2-rubric-big`) deleted from `org-qa`. Sessions closed. Zero non-terminal `l2-*` tasks at cleanup. Left behind: 44 `l2-*` task rows (immutable history), and the revision rows of the deleted agents (known, D-12 in campaign 1).

## Checks

| ID | What | Task / ids | Result |
|---|---|---|---|
| L1 | First grade passes, rubric from ConfigMap | `01M4MQGRZE6ZMEFHRDSJWSFC97`, grader `01M4MQH3CMAJW8FAVTRXYJF5TV` | PASS: `succeeded`, grades `[1: passed]`, one `daimyo.task.graded.v1` on the caller |
| L2 | Fail then pass, image agent, follow-up | caller `01M4MQR7NY587FJW0A5CS4S3A4`, follow-up `01M4MQS0CSDAF2NXZK1QGNEYQ3` (`outcome.caller` = caller, iteration 1), graders `01M4MQRJ9RRGM6K0NRXPP2GH5Q` (fail), `01M4MQSGZ85T23FBY729YB2MQZ` (pass) | PASS: caller `succeeded`, grades `[1: failed, 2: passed]` on the caller only |
| L3 | Exhausted, `maxIterations: 1`, inline rubric | `01M4MQT6R5VM5X49WFDWW3T4HM` | PASS: `failed/outcome`, "the result failed its rubric after 1 attempts", rejected result kept, grades `[1: failed]` |
| L4 | Grader not listed in `calls` | `01M4MQV3VJXQW413XS95G1TNK6` | PASS (with D-3): `failed/outcome`, "the grader was not admitted: the request is not permitted" |
| L5 | Grader listed, own operation not listed → follow-up refused | `01M4MQV714RS4RXMZ8SS9Z4A50` | PASS (with D-3): grade 1 `failed` recorded; `failed/outcome`, "the follow-up was not admitted: the request is not permitted" |
| L6 | Grader output does not match grade schema (echo as grader, `l2-echo.say`) | `01M4MQW5QZ2SXWDGJQMQ7KAV43` | PASS: `failed/outcome`, "grader output did not match its schema", no grades, no retry |
| L7 | Harness fail then pass, same pod, deterministic grader | `01M4MQXC57MJV55T8CYD7E6H9F` | PASS: `succeeded` `{"text":"final report"}`, grades `[1: failed, 2: passed]`, two `daimyo.task.graded.v1` events, no follow-up row (one task row) |
| L8 | Harness fail then pass, model judge (`l2-judge`), spend | `01M4MQZ5W7PPXBW80NF8PZXA25`; judges `01M4MQZN09JWQQJJ5G9PQANZS3` (fail), `01M4MR0BDWZWD77ZDFF0EMVS6W` (pass) | Verdicts PASS (judge's notes are model-written). Spend FAIL, see D-1 |
| L9 | Harness exhausted, `maxIterations: 2`, same pod | `01M4MR1E5KT95K2H14HY53V5D6` | PASS: `failed/outcome`, "the result failed its rubric after 2 attempts", grades `[1: failed, 2: failed]`, no follow-up row |
| L10 | Attempt fails on budget (grant $0), grader must not run | `01M4MR3531FMYZV110T7XH6J19` | PASS: `failed/budget`; no grader task has it as caller (see D-5 for message content) |
| L11 | Session turn outcome, fail then pass in same session | session `01M4MR5NSFYM2H1QGKC21SBP9G`, turn `01M4MR5P35EHTGEZKDTZAFMSY0` | PASS: `succeeded`, grades `[1: failed, 2: passed]`, no follow-up row; session closed afterwards |
| L12 | Inline rubric first-grade pass, grader as `project/agent.op` (`qa/l2-grader.grade`) | `01M4MR7MQF6E3FJWBD8MKDNG37`, grader `01M4MR8248737PB595SR9FCQTT` | PASS: `succeeded`, grades `[1: passed]` |
| L13 | Grades on task view | from L1–L12 | PASS: `grades` absent on admitted tasks; present, ordered, every attempt once terminal |
| L14 | Events: `daimyo.task.graded.v1` on the caller | L1, L7 SSE | PASS: data `{passed, criteria, iteration, graderTask}`, subject = caller's subject |
| L15 | Metrics: `daimyo_outcome_grades_total{org="qa"}` | Prometheus, after scrape lag | PASS: failed 10, passed 6 = `task_grades` rows since the pods started (05:31Z). Note the counter lagged by one pass for ~1 min right after L12 (scrape interval, not a defect) |
| L16 | Metrics: `daimyo_spend_usd_total` includes grader spend | Prometheus `sum by (agent)` | FAIL: `agent="l2-judge"` series absent (see D-1) |
| L17 | Archive record has `grades` and summed cost | `daimyo-qa/tasks/qa/l2-harness/2026/10/01M4MQZ5W7PPXBW80NF8PZXA25/task.json` | BLOCKED: the bucket answers `403 AccessDenied` anonymously; no S3 credentials on the tester path. Needs Main to supply a read path; ledger numbers below stand in for it |
| L18 | Grader spend counts against the caller's budget (ledger) | DB `ledger` | FAIL (D-1): caller row `0.005891`; both judge rows `0.000000` |
| L19 | Image follow-up is a new task with `outcome.caller`; harness/session retry stays in one pod | L2 vs L7/L9/L11 | PASS (same-pod: no follow-up row, two grades on one task; the single pod launch is not directly observable, since pods are gone and server logs have no launch lines) |
| L20 | Calls rule (§6.4 / §7.4 rule 2) | L4, L5 | PASS: unlisted grader refused; unlisted own-operation refuses the follow-up |
| L21 | Attempt failure stops the loop, no grader | L10 | PASS |
| L22 | Grader admission contention | L2 retries (see D-4) | observation, see D-4 |

### Validation (API, admission-time, no tasks created unless noted)

| ID | Request | Observed | Result |
|---|---|---|---|
| V1 | ConfigMap key missing | 422 invalid-input "configmap l2-rubric/nope.md does not exist" | PASS |
| V2 | ConfigMap missing | 422 invalid-input | PASS |
| V3 | `rubric: ""` | 422 "the rubric is empty" | PASS |
| V4 | `rubric: "   \n  "` (whitespace only) | **200 admitted** (`01M4MQR745EMNHC7439GWR72KQ`) | FAIL (D-2) |
| V5 | `maxIterations: 0` | 422 "between 1 and 10" | PASS |
| V6 | `maxIterations: 11` | 422 | PASS |
| V7 | grader agent does not exist | 422 "grader qa/l2-nosuch has no ready revision serving grade" | PASS |
| V8 | grader operation does not exist | 422 | PASS |
| V9 | no grader and no built-in `grader/grader` | 422 "grader grader/grader has no ready revision serving grade" | PASS |
| V10 | `grader: "nodot"` | 422 | PASS |
| V11 | grader agent exists, wrong op | 422 | PASS |
| V12 | inline rubric 65,537 bytes | 422 "over the 65536 byte limit" | PASS |
| V13 | ConfigMap rubric 71,687 bytes | 422 | PASS |
| V14 | `rubric: {configMap}` without key | 422 (shape error, serde message) | PASS |

## Defects

**D-1 (major): grader spend is not ledgered or metered; the judge's model calls cost $0.**
- Repro: `l2-harness` (claude-code, `moira/flash`, budget $0.25) with `outcome: {rubric, grader: "l2-judge.grade", maxIterations: 3}`, input `{text:"report"}`. Task `01M4MQZ5W7PPXBW80NF8PZXA25`, result `{"text":"final report"}` after two grades.
- Evidence: the judge produced real model output (events show a `StructuredOutput` tool call and a text event, `01M4MR05S0CYG0Z9AXHVM681HD`, `01M4MR06J4RGHBB9GAK2DN3TXP`) and grades that differ by content ("identifies itself as a draft"). Yet `ledger` rows for `01M4MQZN09JWQQJJ5G9PQANZS3` and `01M4MR0BDWZWD77ZDFF0EMVS6W` are `usd 0.000000, provisional f`. The harness caller carries `0.005891` for its own two attempts. `daimyo_spend_usd_total{agent="l2-judge"}` has no series.
- Inference: the judges' real spend (≈ same magnitude as the harness attempts) is missing. I could not confirm the LiteLLM-side cost from the tester path.
- Spec: §6.4 "grader spend counts against the same budget".
- Suspected component: ledger/settlement for harness tasks that are grader calls (`daimyo-engine` completion; `daimyo-store::ledger`).

**D-2 (minor): whitespace-only rubric is accepted.**
- Repro: `POST …/tasks` with `outcome: {rubric: "   \n  ", grader: "l2-grader.grade"}` → 200. Spec §6.4: an empty rubric is `invalid-input`.
- Evidence: V4 (`01M4MQR745EMNHC7439GWR72KQ`); the empty string is rejected (V3), so the check is not trimmed.
- Suspected component: `daimyo-api` `outcome::resolve_for` (rubric emptiness check).

**D-3 (minor): calls-refusal message does not name the missing `calls` entry.**
- Repro: L4 and L5 above. Messages read "the grader was not admitted: the request is not permitted" / "the follow-up was not admitted: the request is not permitted". The operator cannot tell that `calls` is the cause.
- Suspected component: `daimyo-engine` call admission (policy denial text for task calls).

**D-4 (minor, decision needed): grader and follow-up admission refusals fail the caller.**
- Repro (happened 4 times while the shared org quota was full): caller attempt succeeded, its grader is refused by the org task quota, caller ends `failed/outcome`, "the grader was not admitted: 10 org tasks are active, the limit is 10". Same for follow-ups. Examples: `01M4MQKCDKQEB6A2BSFWFYXY42`, `01M4MQNB926K0C4YVX7VW40PK0`, `01M4MQP5Q7PY7D5DM3WAWJTS6C`, `01M4MQM0XE05RV30RD4BY78HKK`, `01M4MQR745EMNHC7439GWR72KQ`.
- Spec §6.4 covers grader failure in a terminal state; it is silent on admission refusal. A grader consumes an extra org slot, so an outcome task at quota can never complete its loop. Main should decide: wait for a slot, or accept and document.

**D-5 (minor): budget failure message exposes part of the LiteLLM key.**
- Repro: L10 `01M4MR3531FMYZV110T7XH6J19`, message "claude-code: model budget exceeded: Budget has been exceeded! Key=key (sk-...cwaA) …". Four trailing characters of a provider key.
- Suspected component: harness error passthrough (sidecar/harness message filter).

**D-6 (minor, unconfirmed): zero-spend ledger rows stay `provisional = t`.**
- Evidence: rows for `l2-echo` and `l2-grader` (recorded 05:39–05:45Z) were still `provisional = t` at 05:52Z, while the rows with nonzero usd had settled to `f` within minutes. The spec says the 5-minute sweep reconciles provisional rows.
- Suspected component: reconciliation sweep (`daimyo-store::ledger::provisional`).

## Not tested

- Archive record (L17): BLOCKED, see above.
- Outcome on a session turn with a ConfigMap rubric and an omitted grader (built-in grader absent → invalid-input is covered by V9 on the task route only).
- Cancel cascade of an in-flight grader (covered by A/G areas).
- Durable/resume + outcome (area O).

## Notes for Main

- The shared `qa` org quota (10 tasks, 5 hot sessions) starves outcome runs: a grader or follow-up needs its own slot. Retries were needed to get L2, L11 and L12.
- The grader attestation `01M4MQG0B4TACK2SDHS8ZP23DP` is manual (`kitVersion l2-manual-gate`), not a conformance-kit run.

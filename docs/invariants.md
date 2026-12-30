# Daimyo runtime invariants

The single registry of what the runtime promises, with stable IDs. Every
invariant names the code that keeps it and the evidence that it holds, one
column per verification layer:

| Layer | What it checks | Where |
|---|---|---|
| **K** — kernel + proptest | the pure decision, for all inputs proptest generates | `crates/daimyo-kernel` (`cargo test -p daimyo-kernel`) |
| **T** — Stateright | the protocol: interleavings, crashes, retries, within bounds, with every decision made by the kernel functions production calls | `crates/daimyo-models` (`cargo test -p daimyo-models`) |
| **P** — Postgres | the real SQL under real concurrency on PostgreSQL 17 | `crates/*/tests`, `DAIMYO_TEST_DATABASE_URL` |
| **P19** — PG-19 | the same against `aether-postgres:19.0` (pg_cedar, pg_lattice, pg_loro) | `deploy/dev/pg19-live.sh` |
| **V** — Verus / Kani | a machine-checked proof (Verus) or bounded model check (Kani) of the pure decision | `verification/` (isolated jobs) |
| **CI** | the job that runs the evidence | `.gitlab-ci.yml`: `test` is `rust-test` / `rust-test-engine` (every MR, PostgreSQL 17); layer K also runs in `verify:kernel`, T in `verify:models`; nightly `verify:*:deep` and `verify:pg19` |

`planned (Pn)` marks evidence the verification track (roadmap, *Layered
verification*) delivers in phase *n*; it is replaced by the artifact when it
lands. An invariant with no evidence in a layer says `—`.

Kinds: **S** safety (nothing bad ever happens), **L** liveness (something
good eventually happens, under the fairness stated in *Assumptions*).

## Inbox, pump and transitions (`INV-INBOX-*`)

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-INBOX-1 | S | An inbox item leaves `pending` at most once, and only through a commit that wins the instance compare-and-swap on `version`. The settlement, the journal row, the new snapshot, the timers and the outbox effects of one decision commit together or not at all. | `daimyo-store/src/machines.rs` `commit`; `daimyo-engine/src/machine_host/pump.rs` |
| INV-INBOX-2 | S | A delivery repeating a `dedupe_key` returns the first receipt and appends nothing. | `machines.rs` `deliver` |
| INV-INBOX-3 | L | No lost wakeup: while an instance has a pending item, `needs_pump` is true or a pump holding the instance lock is running; under fair pumping every pending item is eventually settled. A decision that leaves work never clears a flag a later delivery set (`needs_pump OR $6`). | `machines.rs` `deliver`, `commit`, `clear_pump`; `machine_host/reconcile.rs` |
| INV-INBOX-4 | S | A `turnEnded` for a turn other than the one the instance awaits never clears `turn_in_flight` (a turn end beaten by a timeout cannot end the next state's turn). | `daimyo-machine/src/eval.rs` `evaluate` |
| INV-INBOX-5 | S | A machine-to-machine signal whose causal hop count exceeds the cap is dead-lettered, never delivered. | `eval.rs`; `machine_host/swarm.rs` `signal` |
| INV-INBOX-6 | S+L | Every outbox effect a commit records is applied at least once and its application is idempotent (`(instance, journal_seq, ordinal)`); a crash between commit and dispatch replays it; an effect failing `EFFECT_ATTEMPTS` times is settled failed, not retried forever. | `machines.rs` `claim_effects`, `finish_effect`; `machine_host/reconcile.rs` `apply_outboxed` |
| INV-INBOX-7 | S | Edge selection is deterministic: the first edge (in declaration order) whose guard passes is taken; an absent guard passes; a guard error is an error, never a silent skip. | `daimyo-kernel/src/edges.rs` `first_passing` (CEL evaluation: `daimyo-machine/src/edges.rs`) |
| INV-INBOX-8 | S | Transition budget: a non-terminal transition taken with `transitions ≥ maxTransitions` lands on `onLimit` (when it differs from the current state) or fails; a terminal target is always allowed. | `daimyo-kernel/src/edges.rs` `budgeted` |
| INV-INBOX-9 | A state excludes the union of its own and assigned item queue waits within the visit. Timer claim checks durable lease or exit records before delivery. | `machine_wait`, `machine_host::reconcile` | `swarms::delegated_wait_*` |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-INBOX-1 | — | `inbox` (one decision commits as one step), "quiescence settles everything" | `machines_test.rs` `two_pumps_deciding_on_one_version_commit_once` | — | — | `test` |
| INV-INBOX-2 | — | `inbox` "a duplicate delivery gets a receipt" (**D1**) | `machines_test.rs` `a_concurrent_duplicate_delivery_returns_the_first_receipt`; `swarms.rs` `swarm_messaging_hop_cap_and_owner_reset` | — | — | `test` |
| INV-INBOX-3 | — | `inbox` "no lost wakeup", "quiescence settles everything", "no lock cycle" (**D2**, **D3**) | `machines_test.rs` `the_timer_sweep_skips_a_timer_whose_instance_a_pump_holds`, `pending_items_of_a_stopped_instance_are_rejected_once`; `sessions.rs` `a_message_to_a_completed_machine_is_settled_rejected`; `swarms.rs` `a_fenced_write_commits_only_while_its_lease_is_held` (the stranded item) | — | — | `test` |
| INV-INBOX-4 | — | `inbox` "a stale turn end never ends a later turn" | `kernel.rs` `a_turn_end_beaten_by_a_timeout_cannot_clear_the_next_states_turn` | — | — | `test` |
| INV-INBOX-5 | — | — | `kernel.rs` `causal_hops_are_capped_across_machine_signals` | — | — | `test` |
| INV-INBOX-6 | — | `inbox` "an effect applies" (with a crash between commit and dispatch) | `machines_test.rs` `an_outboxed_delivery_survives_crashes_and_applies_once` (crash after commit, crash mid-dispatch, repeated apply), `a_failing_effect_is_settled_failed_at_the_attempt_cap` | — | — | `test` |
| INV-INBOX-7 | `settlement.rs` `the_first_passing_guard_wins` | — | `edges.rs` unit tests | — | — | `test` |
| INV-INBOX-8 | `settlement.rs` `the_transition_budget_holds` | — | `kernel.rs` `the_transition_budget_diverts_to_on_limit` | — | — | `test` |

## Machine supervision (`INV-SUP-*`)

| ID | Invariant | Verification |
|---|---|---|
| INV-SUP-1 | A v2 evaluation failure commits the offending dead letter and fault with its event ID together. No effects or transition survive the poisoned decision. A v1 dead letter alerts without freezing its controller. | `supervision_fault_recover_and_redeliver`, `supervision_broken_fallback_dead_letters_and_recovers_the_engine_receipt` |
| INV-SUP-2 | Nonterminal v2 states have a deadline or an entry question. Losing that question faults the machine. Repeated reads serialize by visit. No transition renews the host lifetime. A held machine captures inbox and deadline evidence without running ordinary handlers. | `supervision_probes_never_overlap_and_deadlines_fire_while_faulted`, `supervision_approval_inside_group_is_a_visible_wait` |
| INV-SUP-3 | At most one open operation holds a tenant resource. The recorded generation and semantic inputs identify the operation across callers. Each join requires fresh authority and identical request parameters. Only the reserving effect may retry, using a fresh precondition check or the original deduplication key. An ambiguous once write or exhausted ambiguity keeps the reservation until evidence settles it. | `one_resource_writer`, `supervision_retries_serialize_and_join_across_authorized_grants`, `supervision_chaos_worker_crash_after_apply_only_probes_and_escalates` |
| INV-SUP-4 | Recovery fences dispatch, binds preflight to the cut, preserves original deadlines and open reservations, and copies approved receipts with original provenance. A session retains its revision and capability ceiling. | `supervision_drain_fences_lost_dispatch_and_preserves_the_resource`, `supervision_drain_and_recover_a_waiting_session_without_losing_revision` |
| INV-SUP-5 | The request pins the selected workflow member's output envelope. Producer drift cannot publish an incompatible successful board result. | `supervision_workflow_members_pin_and_enforce_distinct_results` |

## Leases (`INV-LEASE-*`)

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-LEASE-1 | S | Mutual exclusion: two held leases in one scope whose resources conflict are both `shared`, or both `capacity` on the identical resource. | `daimyo-kernel/src/lease.rs` `grantable`, `promotion`; applied by `daimyo-store/src/leases.rs` `acquire`, `promote` |
| INV-LEASE-2 | S | Capacity: the held `capacity` leases on one resource never outnumber the smallest capacity any of them declared (a later, larger request cannot widen a pool). | `daimyo-kernel/src/lease.rs` `grantable` |
| INV-LEASE-3 | S | Resources conflict iff equal or one is a `/`-segment prefix of the other (`repo` vs `repo/main`, never `repo/main` vs `repo/mainline`). | `daimyo-kernel/src/lease.rs` `conflicts` (also filtering `daimyo-store/src/leases.rs` `wait_edges`) |
| INV-LEASE-4 | S | FIFO without overtaking: a waiter is never granted while an earlier waiter in its scope whose resource conflicts with it is still waiting. | `daimyo-kernel/src/lease.rs` `promotion` |
| INV-LEASE-5 | S | Fencing: tokens strictly increase across grants (one database sequence); a fenced write commits only while a lease with that resource and token is `held`, so a zombie holder's write is refused. | `leases.rs` `grant`, `lock_fence` (via `daimyo-engine/src/stores/mod.rs` `check_fence`) |
| INV-LEASE-6 | L | No stranded waiter: every release, expiry and acquire promotes its scope under the scope's advisory lock, so a waiter that fits is granted in the same transaction. | `leases.rs` `acquire`, `release`, `heartbeat_and_expire`, `lock_scope(s)` |
| INV-LEASE-7 | S | Deadlock reporting: a cycle in the wait-for graph (waiting instance → holding instance over conflicting resources) is reported. | `daimyo-kernel/src/lease.rs` `cycles`; `leases.rs` `wait_edges`; `daimyo-engine/src/swarm/machine.rs` `detect_deadlocks` |
| INV-LEASE-8 | S | Size: places in a lease group are given only while fewer count than its capacity, plus the overflow for the priorities that may use it. At capacity 0 none is given. Only work that already runs may exceed it. | `daimyo-kernel/src/lease.rs` `places`; `daimyo-store/src/lease_groups.rs` `fill`, `put` |
| INV-LEASE-9 | L | Order follows the longest overdue wait, then preferred operations, then priority, then optional order key (absent first), then fewest places, least recent grant and oldest work. All waiters age from lease creation regardless of their order key. | `daimyo-kernel/src/lease.rs` `places` |
| INV-LEASE-10 | L | Waiting costs nothing: a turn in line uses no deadline, lifetime or quota, and a turn that waits for a person or an agent it called does not count, so a group cannot freeze. | `daimyo-store/src/lease_groups.rs` `begin`, `blocked`; `tasks.rs` `begun` |
| INV-LEASE-11 | S | A turn of a project in a turn group starts only with a place, and its place ends in the statement that ends the turn. | `lease_groups.rs` `stand`; migration 0151 `release_turn_place`; `daimyo-engine/src/supervisor.rs` `take_place`, `session/supervise.rs` `stand` |
| INV-LEASE-12 | S | A call that names an older ask of a key changes nothing, and new work cannot pass the line by calling itself continuing. | `lease_groups.rs` `put`, `rest`, `remove` |
| INV-LEASE-13 | S | A run is told of each grant exactly once. | `daimyo-workflow/src/grants.rs` `tell_next` |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-LEASE-1 | `lease.rs` `grants_keep_exclusion_and_capacity`, `promotion_is_fifo_and_consistent`, and exhaustively `grants_keep_exclusion_and_capacity_exhaustively`, `promotion_is_fifo_and_consistent_exhaustively` | `leases` "held leases are consistent" | `swarms.rs` `leases_queue_fifo_fence_monotonically_and_deadlocks_are_reported` | `swarms.rs` (live) | not qualified (see *Exploration bounds*) | `test` |
| INV-LEASE-2 | `lease.rs` `capacity_is_the_smallest_declared`, `grants_keep_exclusion_and_capacity_exhaustively` | — (one capacity pool: kernel only) | `leases.rs` `a_larger_capacity_request_cannot_widen_a_smaller_pool` | — | not qualified | `test` |
| INV-LEASE-3 | `lease.rs` `conflicts_on_segment_prefixes_only` | `leases` (`r` vs `r/x`) | `leases.rs` `prefixes_conflict_on_segment_boundaries_only`; `machines_test.rs` `wait_edges_follow_the_kernel_not_like_patterns` (**D5**) | — | Kani `conflicts_on_segment_boundaries_only` | `test` |
| INV-LEASE-4 | `lease.rs` `promotion_is_fifo_and_consistent`, `promotion_is_fifo_and_consistent_exhaustively` | `leases` "no waiter overtakes a conflicting one" | `swarms.rs` `leases_queue_fifo_fence_monotonically_and_deadlocks_are_reported` | — | — | `test` |
| INV-LEASE-5 | — | `leases` "tokens increase", "fenced writes are ordered", "a zombie token is refused after expiry" | `swarms.rs` `a_fenced_write_commits_only_while_its_lease_is_held`; `machines_test.rs` `a_fenced_write_and_a_release_race_without_a_zombie_write` | `swarms.rs` (live) | — | `test` |
| INV-LEASE-6 | `lease.rs` `promotion_strands_no_waiter_that_fits` (decision side) | `leases` "no waiter that fits is stranded", "no lock cycle" (**D4**) | `swarms.rs` `concurrent_lease_release_and_acquire_never_strand_a_waiter`, `the_lease_sweep_never_waits_on_a_busy_instance` | — | — | `test` |
| INV-LEASE-7 | `lease.rs` `cycles_are_real`, `a_closed_walk_is_reported` | `leases` "no machine waits forever" | `swarms.rs` `leases_queue_fifo_fence_monotonically_and_deadlocks_are_reported` | — | — | `test` |
| INV-LEASE-8 | `lease.rs` `places_fill_the_group_exactly` | `lease-groups` "a grant never passes the size"; `lease-places` "the capacity holds unless work under way went on" | `lease_groups_test.rs` `places_are_never_lost_or_given_twice`, `a_group_of_size_zero_is_paused`; `engine_test.rs` `two_hundred_requests_wait_in_line` | — | — | `test` |
| INV-LEASE-9 | `lease.rs` `places_go_in_the_order_the_rules_say`, `nobody_starves`, `explicit_order_is_lexicographic_in_priority_and_key` | `lease-groups` "nobody overdue is passed over"; `lease-urgent`; `lease-turns` | `lease_groups_test.rs`; `engine_test.rs` `a_caller_leaves_its_place_to_the_agent_it_waits_for` | — | — | `test` |
| INV-LEASE-10 | — | `lease-groups` "the group never freezes" (a parent that kept its place freezes it) | `engine_test.rs` `a_caller_leaves_its_place_to_the_agent_it_waits_for`; `sessions.rs` `turns_in_a_lease_group_run_one_at_a_time` | — | — | `test` |
| INV-LEASE-11 | — | `lease-places` "no swarm starts without a place", "nothing freezes and nothing leaks" | `engine_test.rs` `a_place_survives_a_restart_and_ends_with_its_turn`, `a_project_without_a_group_is_as_before` | — | — | `test` |
| INV-LEASE-12 | — | `lease-places` "a late call never touches a newer place" (fails without numbers), "only work under way goes on" | `lease_groups_test.rs` `new_work_cannot_call_itself_continuing`; `daimyo-api/tests/swarms.rs` `places_in_a_lease_group_http_roundtrip` | — | — | `test` |
| INV-LEASE-13 | — | — | `daimyo-workflow/tests/engine.rs` `a_run_is_told_once_of_its_place` | — | — | `test` |

## Board and task settlement (`INV-BOARD-*`)

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-BOARD-1 | S | A settled board item (`completion` set, or `canceled` / `failed`) never changes status again. | `daimyo-kernel/src/board.rs` `update`, `next`; `daimyo-store/src/board.rs` (`completion IS NULL` guards) and the `board_settle` trigger |
| INV-BOARD-2 | S | An item is `in_progress` for at most one assignee; a claim is a compare-and-swap on `version`. | `daimyo-kernel/src/board.rs` `update`; `daimyo-engine/src/swarm/mod.rs` `update_item` (CAS on `version`) |
| INV-BOARD-3 | S+L | An `in_progress` item whose lease expires returns to `open` with `attempts + 1` while attempts remain, else fails; a live holder's lease is renewed before it lapses. | `daimyo-kernel/src/board.rs` `retryable`, `next`; `daimyo-store/src/board.rs` `settle`, `sweep` |
| INV-BOARD-4 | S+L | Cancelling an `in_progress` item is cooperative: `cancel_requested`, then `canceled` when the cancel turn ends; an item not in progress is `canceled` at once. | `daimyo-kernel/src/board.rs` `next`; `daimyo-store/src/board.rs` `cancel_with_mode`, `end_turn` |
| INV-BOARD-5 | S | Task states follow exactly the §8.1 edges; terminal states (`succeeded`, `needs_review`, `failed`, `canceled`, `timed_out`, `lost`, `rejected`) have no outgoing edge. | `daimyo-kernel/src/task.rs` `next` (via `daimyo-engine/src/machine.rs` `next_state`); `daimyo-store/src/tasks.rs` `transition` (CAS on `from`) |
| INV-BOARD-6 | S+L | A `scaleOn: board` pool recruits exactly the role items that no free (idle or booting) member takes, up to `max`; busy members are not capacity, and a later pass over the same queue recruits nothing. | `daimyo-kernel/src/pool.rs` `growth`; `daimyo-engine/src/swarm/machine.rs` `reconcile_pools` |
| INV-BOARD-7 | S | An item a machine requests passes the same board checks as any create: its `blockedBy` ids exist in the swarm, number at most 32 and form no cycle, or nothing is created; it opens only when every blocker is `done`. Its `resultSchema` (checked when the machine is validated, and by `create_item`) binds its `done` result as on any item. | `daimyo-machine/src/eval.rs` (`requestBoard.blockedBy`); `daimyo-engine/src/swarm/machine.rs` `requestBoard` → `swarm/mod.rs` `create_item`, `validate_blockers` |
| INV-BOARD-8 | S+L | Workflow member runs follow ownership: an explicit item cancel cancels the item's run whatever the policy; a swarm closing cancels a member's active runs only when it declared `onParentClose: cancel` (`abandon`, the default, lets them finish and settle their items); a swarm no longer open starts no run, so one that closes because its machine completed first waits for each open item of an `abandon` member to get its run. What a close leaves without a run, blocked items included, fails `swarm_closed`; no request enters a swarm that is closing. A run settlement, refusal, removal or close publishes one `swarm.item` update per newly completed item in the same transaction. Active and faulted controllers receive `board/<status>` before any group barrier. | `daimyo-kernel/src/member.rs` `starts_run`, `cancels_run`, `delays_completion`; `daimyo-store/src/board_members.rs` `dispatchable`, `canceled_runs`, `delays_completion`, `close`; `daimyo-store/src/swarms.rs` `claim_completed`, `stays_open`; `daimyo-workflow/src/board_members.rs` `dispatch_once` |
| INV-BOARD-9 | S | Acceptance is a ruling on finished work by someone other than the worker: only a `done` item is accepted, never by its assignee or its completion's author, once. Memory upkeep learns from a swarm member's turn only through an item accepted after it began. Acceptors: the owner or a reviewer member (`POST …/items/{id}/accept`), the swarm's machine (`settleBoard` outcome `accepted`), a workflow (`board.accept`, e.g. after an approval). | `daimyo-kernel/src/board.rs` `acceptable`; `daimyo-store/src/board.rs` `accept` and the `board_acceptance` trigger; `daimyo-engine/src/swarm/mod.rs` `accept_in`; `daimyo-store/src/memory.rs` `dream_eligible` |
| INV-BOARD-10 | S | A fan-out (`requestBoardMany`) creates a batch of keyed items, at most 100, in one transaction or not at all: each `blockedBy` names a key in the batch, an existing key or an item id; the batch's own edges form no cycle (existing items cannot wait on new ones, so none closes through them); items are created dependencies first; a key is unique in its swarm, and keys that already exist are skipped, so a retried or repeated fan-out creates nothing twice. | `daimyo-kernel/src/fanout.rs` `plan`; `daimyo-machine/src/eval.rs` `fanout_items`; `daimyo-engine/src/swarm/mod.rs` `create_items_in`; `board_item_key` unique index |
| INV-BOARD-11 | S | A group's barrier is announced to the swarm's machine at most once and never lost: `board/group_settled` (with counts and items) once every item is `done`, or at the group's first failure or cancellation, from the settling transaction's commit, which locks the machine's row before it reads the group; `board.groups` in machine scope applies the same rule. | `daimyo-kernel/src/fanout.rs` `group_outcome`; `board_group_settle` trigger (migration 0125); `daimyo-engine/src/swarm/machine.rs` `project` |
| INV-BOARD-12 | S | A pool recruits an agent on a capped harness only on a cluster-wide count of that harness read after this pass's previous recruit, and recruits nobody when the count cannot be read. A pool that wants no member reads no count, and the pools a reached cap holds back share one count per pass. The cap itself is best effort: replicas that count at the same moment for different swarms can each recruit. | `daimyo-engine/src/swarm/machine.rs` `HarnessLoad`, `reconcile_pools` |
| INV-SWARM-OWN-1 | S+L | A swarm may be owned by a workflow run (`ownerRunId`, pending or running in the swarm's project at create). A continuation hands its swarms to the successor in its own transaction and never closes them; the chain's end (succeeded, failed, canceled, timed out) closes its `onParentClose: cancel` swarms (the default with an owner) exactly as an owner close does, cascading to members, machine, `scope: swarm` stores and their grants, sandboxes and `cancel` workflow members. `abandon` swarms outlive the owner. The close runs right after the end commits; the engine's sweep catches up after a crash in between. | `daimyo-kernel/src/member.rs` `RunEnd`, `owner_closes`; `daimyo-workflow/src/continuation.rs` (transfer); `daimyo-workflow/src/engine.rs` `finish_one` (`Orphan::OwnerEnded`); `daimyo-engine/src/swarm/mod.rs` `close_owned`, `admit_owner_run` |
| INV-SWARM-BOOT-1 | S | `POST /v1/swarms` creates a swarm with everything it declares (owner run, members, persistence, governance, role pools, workflow members, machine, store attachments, machine subscriptions) in one transaction, each part through its own endpoint's checks; any refusal creates nothing, and its idempotency key stays free. Role pools may live on the swarm itself and are reconciled with or without a machine; a role name is declared once (swarm or machine). | `daimyo-engine/src/swarm/mod.rs` `bootstrap_in`; `swarm/machine.rs` `put_roles_in`, `validate_roles`, `reconcile_pools` |
| INV-TRIG-1 | S | A swarm or session machine's external trigger subscription (a NATS subject pattern under its own org's `daimyo.<org>.ext.`, a CEL filter over `event`, `data`, `input`) receives each matching `TRIGGERS-<org>` event at most once (dedupe `trigger:<name>:<event id>`, the inbox's INV-INBOX-2), as an `external` item with `trust: external`, committed before the ack; only active machines hear, and a filter that does not evaluate to a boolean delivers nothing. Explain answers the same question without delivering. | `daimyo-machine/src/triggers.rs`; `daimyo-workflow/src/triggers.rs` `deliver_to_machines`; `daimyo-engine/src/machine_host/triggers.rs` |
| INV-APPROVAL-1 | S | A machine's `requestApproval` is decided whole by the kernel (key, title, message evaluated; decisions, assignees and form checked; assignees literal, never CEL) and outboxed in the decision's transaction. The host opens one row in the shared `approvals` table (`kind = 'machine'`), in the machine's own org and project, under the instance lock, at most once per effect (`<instance>:<journal seq>:<ordinal>`) and at most one open per key. It leaves `open` once (`resolved` only through `Approvals::resolve` under Cedar `approval::resolve`, its decisions and its form; `expired`; `canceled`), and whoever moves it writes the `daimyo.approval.v1` event, the terminal audit and — only to a machine still active — one `approvalResolved` item named by its key (dedupe `approval:<id>`), in that transaction. `withdrawApproval` may cancel only an earlier open request on this instance with that key. A racing resolution stands if it commits first. A machine that completes, fails or closes cancels its open approvals and hears none of it. | `daimyo-kernel/src/approval.rs`; `daimyo-machine/src/eval.rs` `request_approval`; `daimyo-engine/src/machine_host/approvals.rs`; `daimyo-store/src/machine_approvals.rs`; `daimyo-workflow/src/approvals.rs` `resolve_machine` |
| INV-WORKFLOW-CALL-1 | S | A workflow commits the running call attempt and deadline before credential or network I/O. Only the inserting advance may dispatch it. A result requires a locked active run and the same running attempt. Lease adoption never resends a request. If the deadline passes without a receipt, the outcome is unknown and automatic retry is suppressed. An explicit failure follows the declared retry policy. Use an upstream idempotency key for retryable mutations. | `daimyo-workflow/src/engine.rs` `PendingCall`, `step_timed_out`, `graph.rs` `retry_ready_at` |
| INV-CALL-1 | S | A machine's `call` is one HTTP request or MCP `tools/call`, decided whole by the kernel (every expression evaluated; grant and tool within the state's capabilities; timeout ≤ 5m, retries ≤ 5) and outboxed in the decision's transaction. The host makes it out of band, with no transaction open: it re-authorizes the machine's principal on its host with Cedar, uses the host's grants (a session's agent's; for a swarm, those of its `grantsFrom` agent, whose every operation the principal may invoke) narrowed by the effect's capabilities (INV-CAPS-1), and calls through the workflow `call` executor. Legacy HTTP attempts carry `Idempotency-Key: <instance>:<journal seq>:<ordinal>`. Supervised mutations use INV-SUP-3. Local refusals and HTTP 4xx other than 408/429 fail immediately. HTTP 429 and temporary pre-dispatch failures retry only on replayable calls. An ambiguous non-replayable mutation (including 408, 5xx, transport or response decoding failure, or an expired claim) waits for reconciliation without a receipt. The call ends once as `callEnded` (dedupe `call:<key>`); a machine that stopped is not called and hears nothing (INV-INBOX-3). | `daimyo-machine/src/eval.rs` `call`; `daimyo-engine/src/machine_host/calls.rs`; `daimyo-store/src/machines.rs` `claim_calls`, `finish_call`, `retry_call`; `daimyo-workflow/src/call.rs` `execute_resolved` |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-BOARD-1 | `settlement.rs` `settled_items_are_immutable` | `board` "a completion is written once and frozen", "every status change is legal" | `swarms.rs` `swarm_items_cas_cycles_unblock_and_spend_tail_safety` | — | — | `test` |
| INV-BOARD-2 | `settlement.rs` `leases_and_reserved_status_hold` | `board` "in progress means assigned" | `swarms.rs` `swarm_item_leases_expiry_release_and_verified_authors` | — | — | `test` |
| INV-BOARD-3 | `settlement.rs` `engine_settlements_follow_the_rules` | `board` "attempts stay below the cap", "an expired lease is retried" | `swarms.rs` `board_lease_retry_wakes_a_cold_member_and_exhaustion_is_terminal` | — | — | `test` |
| INV-BOARD-4 | `settlement.rs` `engine_settlements_follow_the_rules` | `board` "quiescence leaves no pending cancel", "a cooperative cancel completes" | `swarms.rs` `cooperative_cancellation_accepts_ack_or_done_and_settles_on_own_turn_end` | — | — | `test` |
| INV-BOARD-5 | `settlement.rs` `task_runs_follow_the_diagram` | — | `daimyo-engine` task-machine proptests | — | — | `test` |
| INV-BOARD-6 | `pool.rs` `growth_fills_the_queue_within_max`, `a_second_pass_recruits_nothing`, `busy_members_never_block_growth` | — | `swarms.rs` `scale_on_board_recruits_past_a_busy_member_without_double_recruiting` | — | — | `test` |
| INV-BOARD-12 | — | — | `swarms.rs` `harness_counts_follow_recruiting_not_the_number_of_pools`, `a_pool_that_needs_no_member_reads_no_harness_count`, `two_replicas_staff_one_pool_within_the_harness_cap`, `an_unreadable_harness_count_recruits_nobody_until_it_reads` | — | — | `test` |
| INV-BOARD-7 | — | — | `swarms.rs` `request_board_lays_out_a_dag_through_the_board_checks`, `request_board_result_schema_gates_the_items_done_result`, `swarm_items_cas_cycles_unblock_and_spend_tail_safety` | — | — | `test` |
| INV-BOARD-8 | `member.rs` `a_closed_swarm_starts_nothing`, `cancels_follow_ownership`, `only_a_start_that_outlives_the_swarm_delays_its_close` | `members` "a closed swarm starts no run", "a completed swarm leaves no abandoned run unstarted", "a close never cancels an abandoned run", "no cancel member's run outlives its swarm", "an explicit cancel reaches the run" | `daimyo-workflow` `engine.rs` `a_closing_swarm_cancels_or_abandons_member_runs_by_policy_and_starts_none`, `daimyo-engine` `workflow_member_settlement_publishes_the_item_and_wakes_the_controller_once`, `workflow_member_completion_waits_for_the_swarm_before_locking_the_item`, `completion_waits_until_work_that_outlives_the_swarm_has_its_run`, `work_that_never_got_a_run_says_that_its_swarm_closed`, `daimyo-workflow` `a_board_request_never_lands_in_a_swarm_that_is_closing`, `a_completed_machine_closes_its_swarm_after_its_last_item_has_a_run` | — | — | `test` |
| INV-BOARD-9 | `accept.rs` `acceptance_is_a_ruling_by_another` | — | `swarms.rs` `reviewers_and_the_swarm_machine_accept_work_the_worker_cannot`, `only_write_mounts_with_upkeep_and_opted_in_verified_swarm_turns_feed_dreams`; `daimyo-workflow` `engine.rs` `a_workflow_accepts_board_work_after_an_approval` | — | — | `test` |
| INV-BOARD-10 | `fanout.rs` `a_plan_exists_exactly_for_acyclic_batches_and_orders_dependencies_first`, `malformed_batches_are_refused` | — | `swarms.rs` `request_board_many_fans_out_a_dag_and_announces_each_group_once` | — | — | `test` |
| INV-BOARD-11 | `fanout.rs` `a_group_settles_on_all_done_or_its_first_failure_or_cancellation` | `groups` "a settled group is announced", "a group is announced at most once", "the announced outcome is the group's" | `swarms.rs` `request_board_many_fans_out_a_dag_and_announces_each_group_once` | — | — | `test` |
| INV-SWARM-OWN-1 | `member.rs` `only_an_ended_owner_closes_a_cancel_swarm`, `a_continuation_is_not_an_end` | `ownership` "a continuation never closes an owned swarm", "an abandon swarm outlives its owner", "no cancel swarm outlives its ended chain" | `swarms.rs` `a_workflow_owned_swarm_closes_with_its_run_and_not_with_its_continuation`; `daimyo-workflow` `engine.rs` `an_owned_swarm_follows_the_continuation_and_closes_at_the_real_end` | — | — | `test` |
| INV-SWARM-BOOT-1 | — | — | `swarms.rs` `a_swarm_bootstraps_atomically_or_not_at_all`, `standalone_roles_scale_a_swarm_without_a_machine` | — | — | `test` |
| INV-TRIG-1 | `daimyo-machine` `triggers.rs` unit tests | `inbox` "a duplicate delivery gets a receipt" (INV-INBOX-2) | `daimyo-workflow` `triggers.rs` `machine_trigger_subscriptions_deliver_matching_events_once`; `swarms.rs` `swarm_machines_subscribe_to_external_triggers_and_explain_them` | — | — | `test` |
| INV-APPROVAL-1 | `approval.rs` `only_open_moves_and_only_to_an_end`, `an_end_is_delivered_at_most_once_and_is_the_stored_one`; `daimyo-machine` `kernel.rs` `a_request_approval_is_decided_whole_and_its_end_is_an_event`, `request_approval_validation_refuses_what_cannot_run` | `inbox` "a duplicate delivery gets a receipt" (INV-INBOX-2) | `swarms.rs` `a_machine_approval_is_opened_once_resolved_by_its_assignee_and_heard_once`, `machine_approvals_expire_into_the_machine_and_close_with_it`, `machine_approval_withdrawal_is_scoped_and_replay_safe`, `machine_approval_withdrawal_does_not_override_an_owner` | — | — | `test` |
| INV-CALL-1 | `daimyo-machine` `kernel.rs` `a_call_is_decided_whole_within_the_states_capabilities` | `inbox` "a duplicate delivery gets a receipt" (INV-INBOX-2) | `swarms.rs` `a_machine_call_runs_out_of_band_retries_and_ends_once`, `machine_http_refusals_end_once_and_only_ambiguous_writes_need_reconciliation` | — | — | `test` |

## Capabilities (`INV-CAPS-*`)

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-CAPS-1 | S | Narrowing never widens: in every dimension, the narrowed list is covered by the parent's (`None` is "whatever the ceiling allows"). | `daimyo-kernel/src/caps.rs` `narrow_list` (via `daimyo-machine/src/caps.rs` `narrow`) |
| INV-CAPS-2 | S | `covers(p, n)`: `p` ends in `*` and `n` starts with the rest, or `p == n`. A child pattern is within a parent only under a parent pattern at least as wide. | `daimyo-kernel/src/caps.rs` `covers`, `within` |
| INV-CAPS-3 | S | Narrowing composes: if `b` narrows `a` and `c` narrows `b`, then `c` narrows `a` (state capabilities nest monotonically). | `daimyo-kernel/src/caps.rs` `is_narrowing_list` |
| INV-CAPS-4 | S | A turn a machine runs holds only grants that its state's capabilities allow and that no lease-bound grant withholds; MCP tools narrow per grant. | `caps.rs` `apply_to_grants`, `withheld_grants`; `daimyo-engine/src/session/mod.rs` `queue_turn_inner` |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-CAPS-1 | `caps.rs` `narrowing_never_widens` | — | `caps.rs` unit tests | — | Kani `narrowing_never_widens` | `test`, `verify:kani` |
| INV-CAPS-2 | `caps.rs` `within_preserves_coverage`, `within_is_a_preorder`, `star_is_the_top` | — | `caps.rs` unit tests | — | Kani `within_preserves_coverage`, `within_is_a_preorder` | `test`, `verify:kani` |
| INV-CAPS-3 | `caps.rs` `narrowing_composes`, `bounded_stays_bounded` | — | — | — | Kani `narrowing_composes` | `verify:kernel`, `verify:kani` |
| INV-CAPS-4 | — (grant shaping stays in `daimyo-machine`; it calls `caps::allows`) | — | `sessions.rs` `a_machine_states_capabilities_narrow_the_grants_of_the_turns_it_runs`, `a_lease_bound_grant_reaches_only_turns_run_while_the_lease_is_held` | — | — | `test` |

## Budgets (`INV-BUDGET-*`)

All amounts are integer micro-USD (`i64`).

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-BUDGET-1 | S | A reservation is positive and never exceeds the remaining balance of any budget on the chain: `0 < cap ≤ min_i(limit_i − max(settled_i, provider_i) − reserved_i)`; a chain with any disabled, unsynced or exhausted budget reserves nothing. | `daimyo-kernel/src/budget.rs` `reserve` (via `daimyo-engine/src/budgets.rs` `reserve_for_task`) |
| INV-BUDGET-2 | S | Budget arithmetic never overflows or wraps: every sum and difference is checked or saturating. | `daimyo-kernel/src/budget.rs` |
| INV-BUDGET-3 | S | Settlement is exactly-once: a task's reservation legs are released once, a final cost entry is immutable, and settled spend rolls up the chain by the delta only. | `daimyo-kernel/src/budget.rs` `cost_step` (via `budgets.rs` `record_task_cost_in_tx`); `daimyo-store/src/budgets.rs` `settle_task_reservations` |
| INV-BUDGET-4 | S | Reporting: `available = max(0, limit − reported)`, `overrun = max(0, reported − limit)`; at most one of them is positive. | `daimyo-kernel/src/budget.rs` `report` |
| INV-BUDGET-5 | S | A per-turn cap is at least 1 and at most the chain's smallest remaining balance when that is positive. | `daimyo-kernel/src/budget.rs` `turn_cap` (via `budgets.rs` `active_mint_info`) |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-BUDGET-1 | `budget.rs` `reservations_fit_every_ancestor` | `budget` "no reservation overcommits" | `budgets.rs` `parent_and_child_budgets_enforce_hierarchy_disable_and_fund`, `concurrent_session_turns_across_sessions_enforce_shared_budget_limit` | — | — | `test` |
| INV-BUDGET-2 | every `budget.rs` property, over amounts including `i64::MIN`/`MAX` | — | — | — | — | — |
| INV-BUDGET-3 | `budget.rs` `cost_settlement_is_exactly_once` | `budget` "settled spend equals recorded cost", "closed tasks hold no reservation" | `budgets.rs` `provisional_cost_reconciles_releases_reservation_and_avoids_double_counting`, `concurrent_identical_turn_sends_do_not_leak_reservation_legs` | — | — | `test` |
| INV-BUDGET-4 | `budget.rs` `reports_are_one_sided` | `budget` "reports are one-sided" | `budgets.rs` | — | — | `test` |
| INV-BUDGET-5 | `budget.rs` `turn_caps_are_bounded` | `budget` "turn caps are bounded" | — | — | — | — |

## Grant-derived egress (`INV-EGRESS-*`)

1. **INV-EGRESS-1** — Within a task namespace, an agent selector excludes
   sandboxes. It covers the union of ready and still-in-use Kata revisions.
   Molecule grants never widen pod policy. A sandbox receives only its class
   rules, cluster DNS and, on configured swarm pods, the Git proxy.
2. **INV-EGRESS-2** — Kata `mediated_egress` requires a verified policy,
   installation confirmation and client authentication on all direct
   upstreams across the union. Anonymous HTTP or MCP access anywhere in
   the union withholds the guarantee for every selected pod (D-3).
3. **INV-EGRESS-3** — A mandatory guarantee travels with the compiled
   revision. Admission and launch check a controller receipt bound to org,
   agent, generation and revision. Missing or expired evidence fails closed.
   Molecule supplies mediation through the server. The task tag records
   placement at admission and confers no authority.

See [grant-derived egress](grant-egress.md) for the enforcement boundary.

## Authorization (`INV-AUTH-*`)

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-AUTH-1 | S | Fail closed: with pg_cedar installed, a data-store call without a usable issuer, an active bundle, a registered principal or a grant is refused, never decided by the engine alone. | `daimyo-engine/src/stores/mod.rs` `db_gate`, `db_gate_all`; `stores/cedar.rs` |
| INV-AUTH-2 | S | The database grant never widens the attachment: `read ⊂ write ⊂ admin` action sets, and pg_cedar refuses any action outside the bound grant. | `daimyo-kernel/src/grant.rs` `actions` (via `cedar.rs` `actions_for`); `cedar.rs` `ensure_grant`, `require_all` |
| INV-AUTH-3 | S | A held grant is reused only for exactly the same access, at the store's current authority epoch, with more than a day of life left; anything else revokes it and issues anew. | `daimyo-kernel/src/grant.rs` `reusable` (via `cedar.rs` `reusable`); `cedar.rs` `ensure_grant` |
| INV-AUTH-4 | S | An assertion lives at most 30 s (pg_cedar caps 60 s), is bound to a single-use transaction challenge, names the live `session_user` as broker and the principal's current `subject_epoch`. | `cedar.rs` `claims_for`, `bind_and_require` |
| INV-AUTH-5 | S | Revoking an attachment or bumping a store's authority epoch retires every grant on it before the next call is decided, and no call authorized before the revocation commits after it. | `daimyo-store/src/data_stores.rs` `lock_authority` (shared per call, exclusive for detach / close / `close_scope`); `stores/mod.rs` detach / close; `machine_host/attach.rs` `close_host`; `cedar.rs` `revoke_store` |
| INV-AUTH-6 | S | A store wake carries no data (`{store, collection, key, version, op}`); a machine sees a changed record only as the host reads it when the machine decides, under the machine's authority and its attachment's field filter at that moment (`event.payload.record`). | `daimyo-store/src/data_stores.rs` `Wake`, `notify_subscribers`; `daimyo-engine/src/machine_host/pump.rs` `resolve_wakes`; `stores/mod.rs` `machine_read` |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-AUTH-1 | — | — | `stores/mod.rs` `an_installed_pg_cedar_without_an_issuer_fails_closed` (skips without pg_cedar) | same, and `swarms.rs` `the_database_refuses_without_a_bundle_or_a_live_grant` | — | `verify:pg19` |
| INV-AUTH-2 | `grant.rs` `actions_nest_strictly` | — | `cedar.rs` `write_attachments_map_to_write_actions_only` | `swarms.rs` `the_database_refuses_an_action_the_grant_does_not_carry` | — | `test` |
| INV-AUTH-3 | `grant.rs` `reuse_is_exact`, `a_write_grant_never_serves_a_read` | `grants` "no orphaned database grant" | `cedar.rs` `a_grant_is_reused_only_for_the_same_access_epoch_and_lifetime` | — | — | `test` |
| INV-AUTH-4 | — | — | `cedar.rs` `an_assertion_is_a_pinned_short_lived_es256_jws_bound_to_the_challenge` | `swarms.rs` (live) | — | `test` |
| INV-AUTH-5 | — | `grants` "no write outlives its revocation", "no live grant without authority" (**D6**, **D7**) | `swarms.rs` `data_store_attachments_are_the_only_grant_and_disclose_only_named_fields`, `a_revocation_waits_for_the_calls_holding_the_store` | `swarms.rs` `closing_a_host_revokes_its_stores_database_grants` | — | `test` |
| INV-AUTH-6 | — | — | `swarms.rs` `store_wakes_carry_no_data_and_guards_read_only_disclosed_fields` | — | — | `test` |

## Stores (`INV-STORE-*`)

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-STORE-1 | S | Per key, versions strictly increase; a write whose `expectedVersion` differs is refused; a tombstone blocks recreation at `expectedVersion: 0`. | `daimyo-store/src/data_stores.rs` `write` |
| INV-STORE-2 | S | A repeated `requestId` with the same operation returns the first receipt; with a different operation it is refused. | `data_stores.rs` receipts |
| INV-STORE-3 | S | A bounded `inc` / `dec` leaves the value within `[min, max]` or is refused, atomically under the row lock. | `daimyo-store/src/data_stores.rs` `increment` |
| INV-STORE-4 | S | A DocStore edit made against a stale read of the keys or containers it touches is refused (`stale_read`), unless it asked to merge. | `daimyo-engine/src/stores/doc.rs` |
| INV-STORE-5 | S | A fenced machine write commits only while the named lease is held with the token it was granted under (see INV-LEASE-5). | `stores/mod.rs` `check_fence` |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-STORE-1 | — | — | `swarms.rs` `a_state_store_is_versioned_idempotent_bounded_and_queried_through_projections` | same (live) | — | `test` |
| INV-STORE-2 | — | — | same | same (live) | — | `test` |
| INV-STORE-3 | — (decided in one SQL statement under the row lock) | — | `swarms.rs` `a_machine_counts_with_bounded_inc_and_dec_and_hears_the_floor` | same (live) | — | `test` |
| INV-STORE-4 | — | — | `swarms.rs` `a_doc_store_refuses_stale_reads_counts_and_forks_diffs_and_merges` | same (live; see *Unverified boundaries*) | — | `test` |
| INV-STORE-5 | — | `leases` "fenced writes are ordered" | `swarms.rs` `a_fenced_write_commits_only_while_its_lease_is_held` | same (live) | — | `test` |

## Workspaces (`INV-VFS-*`)

Session workspace mount tables (roadmap #42, D15): `crates/daimyo-vfs` over the pure rules in `daimyo-kernel/src/vfs.rs`, persisted by `daimyo-store/src/vfs.rs` (migration `0130_vfs_mounts.sql`).

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-VFS-1 | S | Mount narrowing: a mount is admitted only when some ceiling contains it (path within the ceiling's root by whole `/` segments, source covered by the ceiling's pattern, access no wider); narrowing ceilings never admits a mount the wider list refused. | `daimyo-kernel/src/vfs.rs` `contains`, `admitted`, `narrows`; applied by `daimyo-vfs/src/mount.rs` `MountTable::mount`, `fork` |
| INV-VFS-2 | S | Single live copy: a writable mount names at most one live copy (`live_at`, `live_epoch`); a claim needs a strictly larger epoch (in Postgres a fresh `lease_fencing_tokens` value) and supersedes the previous copy wherever it is; read-only and local-only (`scratch`, `cache`) mounts never have one. Read-only materializations of a version are unlimited. | `vfs.rs` `claim`, `releasable`; `daimyo-store/src/vfs.rs` `claim_live`, `release_live`; table checks in `0130_vfs_mounts.sql` |
| INV-VFS-3 | S | Fenced publish: a version becomes a mount's current version only from the live location, at the live epoch, on the base version it read; a superseded copy, a stale epoch or a racing publish is refused. | `vfs.rs` `check_write`; `daimyo-store/src/vfs.rs` `commit_version` (under the table's advisory lock and row lock); `daimyo-vfs/src/workspace.rs` `Workspace::snapshot` (checked before the upload and at the commit) |
| INV-VFS-4 | S | A mount table restored from a checkpoint or inherited by a forked session keeps its mounts and versions and has no live copy, so no writer from before the restore can publish into it (after `INV-REWIND-3`); epochs keep increasing across the restore (`INV-REWIND-4`). | `vfs.rs` `restored`; `MountTable::restored`; `daimyo-store/src/vfs.rs` `replace_table` |
| INV-VFS-5 | S | A table holds at most one mount per valid path and at most 64 mounts; a mount nested in another is excluded from the outer mount's snapshots and syncs. | `vfs.rs` `valid_path`, `mountable`, `nested`; `MountTable::filter` |
| INV-VFS-6 | S | Content: syncing or materializing version `v` leaves a target's covered files exactly `v`'s index (written only where content, mode or link differ; deletions applied), never touches an uncovered path (build outputs, nested mounts), and the version's journal chain replayed by `restore-journal` yields the same files. | `daimyo-vfs/src/backends/journal.rs` `snapshot`, `sync`; `daimyo-vfs/src/target.rs` `LocalDir` |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-VFS-1 | `vfs.rs` `containment_never_widens`, `narrowed_ceilings_admit_nothing_new`, `within_is_a_segment_prefix` | — | — | — | — | `test` |
| INV-VFS-2 | `vfs.rs` `claims_keep_one_live_copy_with_growing_epochs` | — | `vfs_test.rs` `only_the_newest_live_copy_publishes_and_a_restore_drops_it`, `constraints_hold_and_orgs_are_isolated` | — | — | `test` |
| INV-VFS-3 | `vfs.rs` `only_the_current_live_copy_writes` | — | `vfs_test.rs` `racing_publishes_from_one_copy_commit_once`, `a_claim_fences_a_publish_racing_it`; `daimyo-vfs/tests/pg.rs` `a_persisted_mount_publishes_only_from_its_live_copy`; `daimyo-vfs/tests/journal.rs` `only_the_live_copy_publishes_and_forks_copy_nothing` | — | — | `test` |
| INV-VFS-4 | `vfs.rs` `a_restore_fences_every_prior_writer` | — | `vfs_test.rs` `only_the_newest_live_copy_publishes_and_a_restore_drops_it` | — | — | `test` |
| INV-VFS-5 | `vfs.rs` `tables_hold_each_path_once`, `valid_paths_are_absolute_and_clean` | — | `vfs_test.rs` (admission refusals) | — | — | `test` |
| INV-VFS-6 | `daimyo-vfs/tests/journal.rs` `every_path_to_a_version_reaches_the_same_files` (proptest over generated edits: sync, fresh materialization and chain replay agree with the source) | — | — | — | — | `test` |

## Restoration & Timeline Safety (`INV-REWIND-*`)

These 12 safety properties are the P1c targets. The [coverage notes](execution-history.md) distinguish tested paths from outstanding work.

| ID | Kind | Statement | Target layer |
|---|---|---|---|
| INV-REWIND-1 | S | Rewind never refunds spent budget. | `daimyo-kernel` + `daimyo-engine` |
| INV-REWIND-2 | S | Rewind never restores revoked grants. | `daimyo-kernel` + `daimyo-authz` / `pg_cedar` |
| INV-REWIND-3 | S | Rewind never resurrects historical lease ownership. | `daimyo-kernel` + `daimyo-store/src/leases.rs` |
| INV-REWIND-4 | S | Rewind never decreases fencing tokens (or execution epochs). | `daimyo-kernel` + Postgres sequences |
| INV-REWIND-5 | S | Rewind never erases audit or journal history (append-only). | `daimyo-store` (`audit`, `machine_journal`) |
| INV-REWIND-6 | S | Rewind never invalidates existing idempotency receipts. | `daimyo-store` (`idempotency`, `state_receipts`) |
| INV-REWIND-7 | S | Rewind never silently reverses shared (`org`, `project`, `swarm`) state. | `daimyo-engine` restoration preflight |
| INV-REWIND-8 | S | Fork never implicitly inherits authority or store attachments. | `daimyo-engine` (`session/fork.rs`, `stores`) |
| INV-REWIND-9 | S | Prior-epoch completions, timers, or callbacks cannot mutate a restored timeline. | `daimyo-kernel` + `daimyo-models` |
| INV-REWIND-10 | S | Restoration never silently repeats an `uncertain` external operation without explicit reconciliation or policy. | `daimyo-engine` restoration preflight + effect ledger |
| INV-REWIND-11 | S | A checkpoint represents a consistent execution boundary across all participating resources (machine snapshot, workspace mount manifest, session stores, watermarks). | `daimyo-engine` + `daimyo-vfs` |
| INV-REWIND-12 | S | Interrupted restoration cannot expose a partially restored session as runnable (restoration transitions through a recoverable `restoring` lifecycle). | `session_restoring`, `session/rewind.rs`, `session/supervise.rs` |

## Defects found by verification

Each is fixed, kept as a failing `*-head` model run and pinned by a
regression test that failed on the old code.

| # | Found by | Defect | Fix | Regression test |
|---|---|---|---|---|
| D1 | `inbox` | `deliver` probed `dedupe_key` before locking the instance: a concurrent duplicate hit the unique index and errored instead of returning the first receipt. | lock the instance row, then probe | `machines_test.rs` `a_concurrent_duplicate_delivery_returns_the_first_receipt` |
| D2 | `inbox` | The timer sweep locked timer rows then the instance; a pump holds the instance then rewrites timer rows — a lock cycle Postgres broke by aborting one side. | `take_due_timers` locks `machine_timers` and the instance together, `SKIP LOCKED` | `machines_test.rs` `the_timer_sweep_skips_a_timer_whose_instance_a_pump_holds` |
| D3 | `inbox` | A message to a completed or stopped instance stayed `pending` forever: the pump cleared the flag without settling it. | the pump settles every pending item of a non-active instance `rejected` | `sessions.rs` `a_message_to_a_completed_machine_is_settled_rejected`; `machines_test.rs` `pending_items_of_a_stopped_instance_are_rejected_once` |
| D4 | `leases` | The lease expiry sweep held the scope and waited for each holder's instance row; a pump holds its instance and then waits for the scope. | `sweep_leases` try-locks holders (`machines::try_lock`) and rolls back when one is busy | `swarms.rs` `the_lease_sweep_never_waits_on_a_busy_instance` |
| D5 | `leases` | `wait_edges` matched resources with `LIKE`, so `_` and `%` in names made phantom wait edges and reported false deadlocks. | same-scope pairs filtered by the kernel's `conflicts` | `machines_test.rs` `wait_edges_follow_the_kernel_not_like_patterns` |
| D6 | `grants` | A call read its authority unlocked: a detach or close could commit between its check and its write, and the call then issued a fresh database grant under revoked authority. | a per-store authority lock, shared for calls and exclusive for revocations | `swarms.rs` `a_revocation_waits_for_the_calls_holding_the_store` |
| D7 | `grants` | Closing a swarm or session (`close_scope`) bumped its stores' epoch but never revoked their pg_cedar grants, which stayed live in the database. | `close_host` revokes the closed stores' grants; `close_scope` drops their attachments | `swarms.rs` `closing_a_host_revokes_its_stores_database_grants` (PG-19 live) |

### Defects found by review

Reported by an external review of the swarm runtime (December 2026), each
confirmed against the code, fixed and pinned by a regression test that
failed on the old code.

| # | Defect | Fix | Regression test |
|---|---|---|---|
| R1 | `requestBoard` put its input in `metadata.input` and `insert_item` never wrote the `input` column, so a workflow member's run started with `input: null`; API-created items lost it too. | items carry a structured `input` to the column the member dispatcher reads | `swarms.rs` `board_input_reaches_a_workflow_member_from_a_machine_and_the_api` |
| R2 | `scaleOn: board` subtracted every member, busy ones included, from the queue: one builder busy on a long item stranded the next build. | kernel `pool::growth` counts only free members (INV-BOARD-6) | `swarms.rs` `scale_on_board_recruits_past_a_busy_member_without_double_recruiting` |
| R3 | A store wake copied the whole record into each subscriber's inbox, past its attachment's field filter, and kept it after the attachment narrowed. | wakes name the record only; the host reads it at decision time, gated and filtered (INV-AUTH-6) | `swarms.rs` `store_wakes_carry_no_data_and_guards_read_only_disclosed_fields` |
| R4 | The workflow member dispatcher never looked at the swarm: it started runs for items of a closed swarm, and a member could not tie its runs to the swarm's lifetime (a close never cancelled them). Found modelling the close path. | `onParentClose` on workflow members; dispatch and cancel decided by kernel `member::starts_run` / `cancels_run` (INV-BOARD-8) | `engine.rs` (`daimyo-workflow`) `a_closing_swarm_cancels_or_abandons_member_runs_by_policy_and_starts_none`; model `members-head` |
| R5 | Swarm memory upkeep learned from any turn whose member settled its own item `done`, so a draft the owner later rejected was dreamed into memory. | upkeep keys on acceptance by someone other than the worker (INV-BOARD-9), reachable autonomously through a reviewer member, the swarm's machine or a workflow approval | `swarms.rs` `only_write_mounts_with_upkeep_and_opted_in_verified_swarm_turns_feed_dreams` |

## Assumptions

Proofs and model checks hold under these assumptions; a deployment that
breaks one is outside what is verified.

1. **PostgreSQL is serializable where it says so.** Row locks, advisory
   transaction locks, `UPDATE … WHERE version = $n` compare-and-swap,
   sequences (`lease_fencing_tokens`) and transaction atomicity behave as
   documented. Models treat one transaction as one atomic step.
2. **Fair scheduling.** The reconcile loop runs (each `tick` eventually
   happens) and every instance flagged `needs_pump` is eventually locked by
   some worker. Liveness invariants (`L`) assume weak fairness of these
   steps and nothing else.
3. **Clocks** only order expiries: `now()` is monotonic within one
   database. Lease and board TTLs assume clocks of the engine and database
   skew by less than the renewal margin (1 minute for board items).
4. **pg_cedar, pg_lattice, pg_loro** decide as their own documentation and
   tests say (they are trusted components, below).
5. **The engine role** is the only writer of `leases`, `machine_*`,
   `board_items` and budget tables; RLS and grants keep other roles out.

## Exploration bounds

Stateright models (`cargo test -p daimyo-models`) are checked
exhaustively, breadth-first over every reachable state, within the
constants below. Each model also runs as HEAD was before P3 (`*-head`): the
check asserts that exactly the listed properties fail there, so every
defect stays a counterexample the model must keep finding.
`DAIMYO_MODEL_REPORT=<dir>` writes `states.tsv` and one `<model>--<property>.trace`
per counterexample.

| Model | Bounds | Unique states | Generated | Depth | `*-head` |
|---|---|---|---|---|---|
| `inbox` | one instance (`working → retrying → done`, turn + timeout), two clients delivering the same `dedupe_key`, one timer, one pump crash between commit and dispatch, a stop | 5,422 | 21,412 | 16 | 14,318 states; fails "a duplicate delivery gets a receipt", "no lost wakeup", "no lock cycle", "quiescence settles everything" |
| `leases` | two machines, one scope (`a`: `r` then `q`; `b`: `q` then shared `r/x`), one close, one back-off each, one extra pump each, the expiry sweep with rollback, outbox dispatch, fenced writes with every remembered token | 23,047 | 57,992 | 24 | 23,127 states; fails "no lock cycle" |
| `lease-groups` | turns in a group: a caller, the agent it calls and one more of its key, and an urgent one of another; one shrink, a cancel, a person's answer | 2,114,132 | 9,161,912 | 25 | 976,230 states with the caller keeping its place; fails "the group never freezes" |
| `lease-places` | one intent from its investigation through two swarms, another that only asks, or a swarm from before the limit; one group of one place each, one run crash, one lost call, copies of calls that arrive late (at most 2 on their way, 7 numbers) | 19,748 | 66,799 | 30 | 95,259 states without numbers; fails "a late call never touches a newer place", "work under way has its place" |
| `lease-urgent` | a group of one with one extra place, three overdue waiters and urgent work that keeps coming; one pause (capacity 0) at any moment | 765 | 2,230 | 23 | — |
| `lease-turns` | three keys that ask again as soon as their turn ends, one place | 1,792 | 5,075 | 20 | 404 states with the oldest work first; fails "no key gets a second place while another waits for its first" |
| `lease-batches` | triage batches with an exclusive lease, and single signals | 32 | 49 | 10 | 20 states with the place first; fails both properties |
| `board` | one item, two members, two attempts, lease expiry, cooperative cancel, CAS against stale reads, the `board_settle` trigger | 494,801 | 3,315,432 | 27 | — (no defect) |
| `budget` | parent `p` (10) over leaves `a` (8) and `b` (6), asks of 5, cost readings {0, 3, 7}, a provider reading of 9 | 8,178 | 36,738 | 14 | — (no defect) |
| `grants` | one store, one attached recipient, a read and a write call, one detach, one close (direct or by host scope) | 43 | 81 | 9 | 160 states; fails "no write outlives its revocation", "no live grant without authority" |
| `members` | one `abandon` member with two items, one `cancel` member with one item, owner cancels while open, one close, runs that finish or are cancelled | 735 | 1,758 | 11 | 904 states; fails "a closed swarm starts no run", "no cancel member's run outlives its swarm" |
| `ownership` | a chain of three runs (continue or end), one `cancel` and one `abandon` swarm owned by the first, immediate close after commit, one crash losing queued closes, the sweep | 15 | 18 | 6 | no ownership: 6 states, fails "no cancel swarm outlives its ended chain"; no transfer on continue: 9, same; continuation counted as an end: 26, fails "a continuation never closes an owned swarm" |
| `groups` | one group of three items, each settled `done` or `failed` by its own transaction whose commit-time trigger locks the machine, reads the group under READ COMMITTED, and announces under a dedupe key | 425 | 841 | 13 | group read before the lock: 743 states, fails "a settled group is announced" and "the announced outcome is the group's"; no dedupe key: 476, fails "a group is announced at most once" |

Proptest suites run 256 cases per property by default, 2,048 in
`verify:kernel` and 100,000 in the nightly `verify:kernel:deep`.

Kani harnesses (`verification/kani`, Kani 0.68 / CBMC 6.11) prove the
kernel source for every input within their bounds: entries of up to 3
bytes over `a`, `b`, `/`, `*` (every case the decisions distinguish),
capability lists of `None` or up to 2 entries.

| Harness | Invariant | Bounds | Result |
|---|---|---|---|
| `within_preserves_coverage` | INV-CAPS-2 | 3 entries | verified, 4 s |
| `within_is_a_preorder` | INV-CAPS-2 | 3 entries | verified, 5 s |
| `conflicts_on_segment_boundaries_only` | INV-LEASE-3 | 2 entries | verified, 3 s |
| `narrowing_never_widens` | INV-CAPS-1 | 2 lists of up to 2, a name | verified, 107 s |
| `narrowing_composes` | INV-CAPS-3 | 3 lists of up to 1 entry of up to 2 bytes (wider bounds outran the time box; composition over longer lists reduces to `within` transitivity, proved at full bounds) | verified, 365 s |

Lease exclusion, capacity and promotion (INV-LEASE-1, 2, 4) did not
qualify under Kani within the time box. The exclusion harness returned a
counterexample (`held = [capacity "b"]`, `want = exclusive "a"`) that holds
when Kani's own concrete playback inputs are run, so the failure is in
CBMC's encoding of the kernel's pool vectors, not the kernel; the promotion
harness outran 30 minutes. Both are instead checked exhaustively, as
ordinary kernel tests, over the domain the harnesses used: every claim
on `a`, `a/b`, `ab`, `b` (each relation `conflicts` distinguishes), any
mode, no capacity or `i32::MIN`, -1, 0, 1, 2, 3, `i32::MAX` (with at most
three claims, every capacity of 3 or more and every one of 1 or less
behaves alike). That is 884,736 scopes of up to three claims for
exclusion and capacity, and 884,736 one-held / two-waiter promotions,
in under a second.
 A bound that a property needs (list lengths,
amount ranges) is stated next to it in the suite.

## Trusted components

Not verified here; their correctness is assumed:

- PostgreSQL 17 / 19, sqlx and the Rust compiler and standard library.
- `pg_cedar` (assertion verification, grant chains, Cedar evaluation),
  `pg_lattice`, `pg_loro` — each has its own qualification suite.
- The Cedar engine behind `daimyo-authz` (application-level decisions).
- CEL evaluation (`daimyo-expr`) of guards: the kernel decides *which* edge
  given guard results, not what a guard evaluates to.
- Stateright (its search is trusted; the models call the kernel, so the
  decisions they check are the production ones, but each model's
  abstraction of the SQL and the scheduler is hand-written).
- Kani and CBMC (their encoding of the kernel's Rust is trusted). Kani
  checks the kernel source itself, compiled by its own nightly rustc;
  production builds use stock rustc 1.97 on the same source.

## Unverified boundaries

- The SQL statements themselves are verified by integration tests, not
  proved: models abstract each transaction to one step, and a statement
  that diverges from its model is caught only by tests.
- Crash recovery of in-flight pods, NATS delivery and the sidecar's grant
  swap are tested, not modelled (the swap and its enforcement:
  `bins/daimyo-sidecar` `grants.rs` `a_rewritten_file_is_picked_up`,
  `mcp_tests.rs` `denied_tools_call_is_refused_without_any_upstream_contact`;
  the outbox's crash windows: `machines_test.rs`, at the transaction level).
- `pg_loro` `2dc8513` missed a conflicting write by a peer already present in
  the reader's version vector (found running INV-STORE-4 live). Fixed upstream
  in `pg-loro` `cf9d448` (`decode_version` strictly decodes version vectors
  without frontier ambiguity); until `aether-postgres:19.0` is rebuilt with
  `cf9d448`, INV-STORE-4 on the `pg_loro` backend holds only for writers absent
  from the reader's version vector.
- Field disclosure (cell-level masking) is decided by the engine; pg_cedar
  field actions are not delegated to the database.

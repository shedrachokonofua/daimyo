# Daimyo runtime invariants

The single registry of what the runtime promises, with stable IDs. Every
invariant names the code that keeps it and the evidence that it holds, one
column per verification layer:

| Layer | What it checks | Where |
|---|---|---|
| **K** — kernel + proptest | the pure decision, for all inputs proptest generates | `crates/daimyo-kernel` (`cargo test -p daimyo-kernel`) |
| **T** — TLA+ | the protocol: interleavings, crashes, retries, within bounds | `verification/tla/*.tla`, checked by EveryState |
| **P** — Postgres | the real SQL under real concurrency on PostgreSQL 17 | `crates/*/tests`, `DAIMYO_TEST_DATABASE_URL` |
| **P19** — PG-19 | the same against `aether-postgres:19.0` (pg_cedar, pg_lattice, pg_loro) | `deploy/dev/pg19-live.sh` |
| **V** — Verus | a machine-checked proof of the pure decision | `verification/verus` (isolated job) |
| **CI** | the job that runs the evidence | `.gitlab-ci.yml` |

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
| INV-INBOX-7 | S | Edge selection is deterministic: the first edge (in declaration order) whose guard passes is taken; an absent guard passes; a guard error is an error, never a silent skip. | `daimyo-machine/src/edges.rs` `first_passing` |
| INV-INBOX-8 | S | Transition budget: a non-terminal transition taken with `transitions ≥ maxTransitions` lands on `onLimit` (when it differs from the current state) or fails; a terminal target is always allowed. | `edges.rs` `budgeted` |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-INBOX-1 | — | planned (P3) `Inbox.tla` | planned (P4) | — | — | planned (P4) |
| INV-INBOX-2 | — | planned (P3) | `swarms.rs` `swarm_messaging_hop_cap_and_owner_reset` | — | — | `test` |
| INV-INBOX-3 | — | planned (P3) | `swarms.rs` `a_fenced_write_commits_only_while_its_lease_is_held` (regression for the stranded item) | — | — | `test` |
| INV-INBOX-4 | — | planned (P3) | `kernel.rs` `a_turn_end_beaten_by_a_timeout_cannot_clear_the_next_states_turn` | — | — | `test` |
| INV-INBOX-5 | — | — | `kernel.rs` `causal_hops_are_capped_across_machine_signals` | — | — | `test` |
| INV-INBOX-6 | — | planned (P3) | planned (P4) crash-after-commit replay | — | — | planned (P4) |
| INV-INBOX-7 | planned (P2) | — | `edges.rs` unit tests | — | — | `test` |
| INV-INBOX-8 | planned (P2) | — | `kernel.rs` `the_transition_budget_diverts_to_on_limit` | — | — | `test` |

## Leases (`INV-LEASE-*`)

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-LEASE-1 | S | Mutual exclusion: two held leases in one scope whose resources conflict are both `shared`, or both `capacity` on the identical resource. | `daimyo-store/src/leases.rs` `grantable`, `promote` |
| INV-LEASE-2 | S | Capacity: the held `capacity` leases on one resource never outnumber the smallest capacity any of them declared (a later, larger request cannot widen a pool). | `leases.rs` `grantable` |
| INV-LEASE-3 | S | Resources conflict iff equal or one is a `/`-segment prefix of the other (`repo` vs `repo/main`, never `repo/main` vs `repo/mainline`). | `leases.rs` `conflicts`, `wait_edges` |
| INV-LEASE-4 | S | FIFO without overtaking: a waiter is never granted while an earlier waiter in its scope whose resource conflicts with it is still waiting. | `leases.rs` `promote` |
| INV-LEASE-5 | S | Fencing: tokens strictly increase across grants (one database sequence); a fenced write commits only while a lease with that resource and token is `held`, so a zombie holder's write is refused. | `leases.rs` `grant`; `daimyo-engine/src/stores/mod.rs` `check_fence` |
| INV-LEASE-6 | L | No stranded waiter: every release, expiry and acquire promotes its scope under the scope's advisory lock, so a waiter that fits is granted in the same transaction. | `leases.rs` `acquire`, `release`, `heartbeat_and_expire`, `lock_scope(s)` |
| INV-LEASE-7 | S | Deadlock reporting: a cycle in the wait-for graph (waiting instance → holding instance over conflicting resources) is reported. | `leases.rs` `wait_edges`; `daimyo-engine/src/swarm/machine.rs` (deadlock report) |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-LEASE-1 | planned (P2) | planned (P3) `Leases.tla` | `swarms.rs` `leases_queue_fifo_fence_monotonically_and_deadlocks_are_reported` | `swarms.rs` (live) | planned (P5) | `test` |
| INV-LEASE-2 | planned (P2) | planned (P3) | `leases.rs` `a_larger_capacity_request_cannot_widen_a_smaller_pool` | — | planned (P5) | `test` |
| INV-LEASE-3 | planned (P2) | planned (P3) | `leases.rs` `prefixes_conflict_on_segment_boundaries_only` | — | planned (P5) | `test` |
| INV-LEASE-4 | planned (P2) | planned (P3) | `swarms.rs` `leases_queue_fifo_fence_monotonically_and_deadlocks_are_reported` | — | — | `test` |
| INV-LEASE-5 | — | planned (P3) | `swarms.rs` `a_fenced_write_commits_only_while_its_lease_is_held` | `swarms.rs` (live) | — | `test` |
| INV-LEASE-6 | — | planned (P3) | `swarms.rs` `concurrent_lease_release_and_acquire_never_strand_a_waiter` | — | — | `test` |
| INV-LEASE-7 | planned (P2) | planned (P3) | `swarms.rs` `leases_queue_fifo_fence_monotonically_and_deadlocks_are_reported` | — | — | `test` |

## Board and task settlement (`INV-BOARD-*`)

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-BOARD-1 | S | A settled board item (`completion` set, or `canceled` / `failed`) never changes status again. | `daimyo-store/src/board.rs` (`completion IS NULL` guards) |
| INV-BOARD-2 | S | An item is `in_progress` for at most one assignee; a claim is a compare-and-swap on `version`. | `board.rs`; `daimyo-engine/src/swarm` |
| INV-BOARD-3 | S+L | An `in_progress` item whose lease expires returns to `open` with `attempts + 1` while attempts remain, else fails; a live holder's lease is renewed before it lapses. | `board.rs` `settle`, expiry sweep |
| INV-BOARD-4 | S+L | Cancelling an `in_progress` item is cooperative: `cancel_requested`, then `canceled` when the cancel turn ends; an item not in progress is `canceled` at once. | `board.rs` `cancel_with_mode` |
| INV-BOARD-5 | S | Task states follow exactly the §8.1 edges; terminal states (`succeeded`, `needs_review`, `failed`, `canceled`, `timed_out`, `lost`, `rejected`) have no outgoing edge. | `daimyo-engine/src/machine.rs` `next_state`; `daimyo-store/src/tasks.rs` `transition` (CAS on `from`) |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-BOARD-1 | planned (P2) | planned (P3) `Board.tla` | `swarms.rs` `swarm_items_cas_cycles_unblock_and_spend_tail_safety` | — | — | `test` |
| INV-BOARD-2 | planned (P2) | planned (P3) | `swarms.rs` `swarm_item_leases_expiry_release_and_verified_authors` | — | — | `test` |
| INV-BOARD-3 | planned (P2) | planned (P3) | `swarms.rs` `board_lease_retry_wakes_a_cold_member_and_exhaustion_is_terminal` | — | — | `test` |
| INV-BOARD-4 | planned (P2) | planned (P3) | `swarms.rs` `cooperative_cancellation_accepts_ack_or_done_and_settles_on_own_turn_end` | — | — | `test` |
| INV-BOARD-5 | planned (P2) (moves the existing proptest) | — | `daimyo-engine` task-machine proptests | — | — | `test` |

## Capabilities (`INV-CAPS-*`)

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-CAPS-1 | S | Narrowing never widens: in every dimension, the narrowed list is covered by the parent's (`None` is "whatever the ceiling allows"). | `daimyo-machine/src/caps.rs` `narrow` |
| INV-CAPS-2 | S | `covers(p, n)`: `p` ends in `*` and `n` starts with the rest, or `p == n`. A child pattern is within a parent only under a parent pattern at least as wide. | `caps.rs` `covers`, `subset` |
| INV-CAPS-3 | S | Narrowing composes: if `b` narrows `a` and `c` narrows `b`, then `c` narrows `a` (state capabilities nest monotonically). | `caps.rs` `narrow`, `is_narrowing` |
| INV-CAPS-4 | S | A turn a machine runs holds only grants that its state's capabilities allow and that no lease-bound grant withholds; MCP tools narrow per grant. | `caps.rs` `apply_to_grants`, `withheld_grants`; `daimyo-engine/src/session/mod.rs` `queue_turn_inner` |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-CAPS-1 | planned (P2) | — | `caps.rs` unit tests | — | planned (P5) | `test` |
| INV-CAPS-2 | planned (P2) | — | `caps.rs` unit tests | — | planned (P5) | `test` |
| INV-CAPS-3 | planned (P2) | — | — | — | planned (P5) | — |
| INV-CAPS-4 | planned (P2) | planned (P3) `Grants.tla` | `sessions.rs` `a_machine_states_capabilities_narrow_the_grants_of_the_turns_it_runs`, `a_lease_bound_grant_reaches_only_turns_run_while_the_lease_is_held` | — | — | `test` |

## Budgets (`INV-BUDGET-*`)

All amounts are integer micro-USD (`i64`).

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-BUDGET-1 | S | A reservation is positive and never exceeds the remaining balance of any budget on the chain: `0 < cap ≤ min_i(limit_i − max(settled_i, provider_i) − reserved_i)`; a chain with any disabled, unsynced or exhausted budget reserves nothing. | `daimyo-engine/src/budgets.rs` `reserve_for_task` |
| INV-BUDGET-2 | S | Budget arithmetic never overflows or wraps: every sum and difference is checked or saturating. | `budgets.rs` |
| INV-BUDGET-3 | S | Settlement is exactly-once: a task's reservation legs are released once, a final cost entry is immutable, and settled spend rolls up the chain by the delta only. | `budgets.rs` `record_task_cost_in_tx`; `daimyo-store/src/budgets.rs` `settle_task_reservations` |
| INV-BUDGET-4 | S | Reporting: `available = max(0, limit − reported)`, `overrun = max(0, reported − limit)`; at most one of them is positive. | `budgets.rs` view |
| INV-BUDGET-5 | S | A per-turn cap is at least 1 and at most the chain's smallest remaining balance when that is positive. | `budgets.rs` `active_mint_info` |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-BUDGET-1 | planned (P2) | planned (P3) `Budget.tla` | `budgets.rs` `parent_and_child_budgets_enforce_hierarchy_disable_and_fund`, `concurrent_session_turns_across_sessions_enforce_shared_budget_limit` | — | — | `test` |
| INV-BUDGET-2 | planned (P2) | — | — | — | — | — |
| INV-BUDGET-3 | planned (P2) | planned (P3) | `budgets.rs` `provisional_cost_reconciles_releases_reservation_and_avoids_double_counting`, `concurrent_identical_turn_sends_do_not_leak_reservation_legs` | — | — | `test` |
| INV-BUDGET-4 | planned (P2) | — | `budgets.rs` | — | — | `test` |
| INV-BUDGET-5 | planned (P2) | — | — | — | — | — |

## Authorization (`INV-AUTH-*`)

| ID | Kind | Statement | Implementation |
|---|---|---|---|
| INV-AUTH-1 | S | Fail closed: with pg_cedar installed, a data-store call without a usable issuer, an active bundle, a registered principal or a grant is refused, never decided by the engine alone. | `daimyo-engine/src/stores/mod.rs` `db_gate`, `db_gate_all`; `stores/cedar.rs` |
| INV-AUTH-2 | S | The database grant never widens the attachment: `read ⊂ write ⊂ admin` action sets, and pg_cedar refuses any action outside the bound grant. | `cedar.rs` `actions_for`, `ensure_grant`, `require_all` |
| INV-AUTH-3 | S | A held grant is reused only for exactly the same access, at the store's current authority epoch, with more than a day of life left; anything else revokes it and issues anew. | `cedar.rs` `reusable`, `ensure_grant` |
| INV-AUTH-4 | S | An assertion lives at most 30 s (pg_cedar caps 60 s), is bound to a single-use transaction challenge, names the live `session_user` as broker and the principal's current `subject_epoch`. | `cedar.rs` `claims_for`, `bind_and_require` |
| INV-AUTH-5 | S | Revoking an attachment or bumping a store's authority epoch retires every grant on it before the next call is decided. | `stores/mod.rs` detach / delete; `cedar.rs` `revoke_store` |

| ID | K | T | P | P19 | V | CI |
|---|---|---|---|---|---|---|
| INV-AUTH-1 | — | — | planned (P4) | planned (P4) | — | planned (P4) |
| INV-AUTH-2 | planned (P2) | — | `cedar.rs` `write_attachments_map_to_write_actions_only` | `swarms.rs` `the_database_refuses_an_action_the_grant_does_not_carry` | — | `test` |
| INV-AUTH-3 | — | planned (P3) `Grants.tla` | `cedar.rs` `a_grant_is_reused_only_for_the_same_access_epoch_and_lifetime` | — | — | `test` |
| INV-AUTH-4 | — | — | `cedar.rs` `an_assertion_is_a_pinned_short_lived_es256_jws_bound_to_the_challenge` | `swarms.rs` (live) | — | `test` |
| INV-AUTH-5 | — | planned (P3) | `swarms.rs` `data_store_attachments_are_the_only_grant_and_disclose_only_named_fields` | — | — | `test` |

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
| INV-STORE-3 | planned (P2) | — | `swarms.rs` `a_machine_counts_with_bounded_inc_and_dec_and_hears_the_floor` | same (live) | — | `test` |
| INV-STORE-4 | — | — | `swarms.rs` `a_doc_store_refuses_stale_reads_counts_and_forks_diffs_and_merges` | same (live; see *Unverified boundaries*) | — | `test` |
| INV-STORE-5 | — | planned (P3) `Leases.tla` | `swarms.rs` `a_fenced_write_commits_only_while_its_lease_is_held` | same (live) | — | `test` |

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

TLA+ models are checked exhaustively within small constants (filled in by
P3 with the exact constants and distinct states explored per model).
Proptest suites run 256 cases per property by default, `PROPTEST_CASES`
deeper in the nightly job. A bound that a property needs (list lengths,
amount ranges) is stated next to it in the suite.

## Trusted components

Not verified here; their correctness is assumed:

- PostgreSQL 17 / 19, sqlx and the Rust compiler and standard library.
- `pg_cedar` (assertion verification, grant chains, Cedar evaluation),
  `pg_lattice`, `pg_loro` — each has its own qualification suite.
- The Cedar engine behind `daimyo-authz` (application-level decisions).
- CEL evaluation (`daimyo-expr`) of guards: the kernel decides *which* edge
  given guard results, not what a guard evaluates to.
- The kernel's Rust-to-Verus correspondence: Verus checks the kernel
  source itself, but production builds use stock rustc 1.97 on the same
  source.

## Unverified boundaries

- The SQL statements themselves are verified by integration tests, not
  proved: models abstract each transaction to one step, and a statement
  that diverges from its model is caught only by tests.
- Crash recovery of in-flight pods, NATS delivery and the sidecar's grant
  swap are tested, not modelled.
- pg_loro 2dc8513 misses a conflicting write by a peer already present in
  the reader's version vector (found running INV-STORE-4 live; reported
  upstream). Until fixed, INV-STORE-4 on the pg_loro backend holds only for
  writers absent from the reader's version vector.
- Field disclosure (cell-level masking) is decided by the engine; pg_cedar
  field actions are not delegated to the database.

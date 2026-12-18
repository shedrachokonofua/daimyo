# Verification jobs (roadmap V5)

Machine-checked qualification of `crates/daimyo-kernel`, isolated from the
production workspace: nothing here is a workspace member, a dependency of
a production crate, or built by `cargo build` / `cargo test` at the root,
so the pinned Rust 1.97 toolchain and normal CI never depend on it.

## Kani (`kani/`)

[Kani](https://model-checking.github.io/kani/) bounded proofs that run the
kernel's own source, unmodified (no restatement, so no drift between what
is proved and what ships): capability narrowing (`INV-CAPS-1..3`) and lease
resource conflicts (`INV-LEASE-3`). Harnesses and their bounds are in
`kani/src/lib.rs`; results and times in `docs/invariants.md`
(*Exploration bounds*). The nightly `verify:kani` job runs them and never
blocks a pipeline.

Lease exclusion, capacity and promotion did not qualify within the time
box (a spurious counterexample, refuted by Kani's own concrete playback,
and a timeout); `crates/daimyo-kernel/tests/lease.rs` checks them
exhaustively over the same domain instead.

```sh
cargo install --locked kani-verifier && cargo kani setup   # once
cd verification/kani && cargo kani
```

## Verus

Evaluated, not adopted: Verus proves code written inside its `verus!`
macro, so proving the kernel would mean either annotating the production
source (a Verus toolchain in every build) or restating each function in a
second copy (the spec-to-code drift the kernel exists to remove). Kani
checks the shipped source as is. The kernel stays written Verus-shaped
(bounded types, checked arithmetic, no clocks or globals) should a
non-intrusive Verus path appear.

//! Bounded protocol models of the Daimyo runtime (roadmap *Layered
//! verification*, V3; `docs/invariants.md` layer **T**).
//!
//! The models live in `tests/` and run under `cargo test -p daimyo-models`:
//! each is a [Stateright](https://www.stateright.rs) model whose every
//! decision is made by the production code (`daimyo-kernel`, and the
//! machine evaluator `daimyo_machine::settle`), while the SQL transactions
//! around it are abstracted to the locks and steps they take on HEAD.
//!
//! Each model checks breadth-first, exhaustively within its bounds, and
//! reports the unique states it explored. `DAIMYO_MODEL_REPORT=<dir>`
//! writes the counts (`states.tsv`) and every counterexample trace there;
//! `DAIMYO_MODEL_THREADS` sets the checker's threads.
//!
//! Where a model found a defect, it keeps a `head` switch: the protocol as
//! it was is checked to still produce the counterexample, and the fixed
//! protocol to be free of it.

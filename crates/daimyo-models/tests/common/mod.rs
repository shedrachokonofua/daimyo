//! Shared checking, reporting and trace retention for the models.

#![allow(dead_code)]

use std::fmt::Debug;
use std::hash::Hash;
use std::io::Write;

use stateright::{Checker, Model};

/// What one exhaustive check explored.
#[derive(Debug)]
pub struct Explored {
    /// Distinct states.
    pub unique: usize,
    /// States generated, duplicates included.
    pub generated: usize,
    /// Deepest path.
    pub depth: usize,
    /// Properties with a counterexample (always/eventually) found.
    pub violated: Vec<&'static str>,
}

fn threads() -> usize {
    std::env::var("DAIMYO_MODEL_THREADS")
        .ok()
        .and_then(|t| t.parse().ok())
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, usize::from))
}

/// Checks `model` exhaustively (BFS), records the counts and any
/// counterexample traces, and returns what it explored without asserting.
pub fn explore<M>(name: &str, model: M) -> Explored
where
    M: Model + Send + Sync + 'static,
    M::State: Clone + Debug + Hash + PartialEq + Send + Sync + 'static,
    M::Action: Clone + Debug + PartialEq + Send + Sync + 'static,
{
    let checker = model.checker().threads(threads()).spawn_bfs().join();
    assert!(checker.is_done(), "{name}: the check did not finish");
    let mut violated = Vec::new();
    for p in checker.model().properties() {
        let counter = matches!(
            p.expectation,
            stateright::Expectation::Always | stateright::Expectation::Eventually
        );
        if let (true, Some(path)) = (counter, checker.discovery(p.name)) {
            violated.push(p.name);
            record_trace(name, p.name, &format!("{path:#?}"));
        }
    }
    let explored = Explored {
        unique: checker.unique_state_count(),
        generated: checker.state_count(),
        depth: checker.max_depth(),
        violated,
    };
    eprintln!(
        "{name}: {} unique states, {} generated, depth {}, violated {:?}",
        explored.unique, explored.generated, explored.depth, explored.violated
    );
    record_counts(name, &explored);
    // Sometimes-properties guard against a vacuous model.
    for p in checker.model().properties() {
        if matches!(p.expectation, stateright::Expectation::Sometimes) {
            assert!(
                checker.discovery(p.name).is_some(),
                "{name}: no example of `{}`: the model is vacuous there",
                p.name
            );
        }
    }
    explored
}

/// Checks `model` and fails on any counterexample.
pub fn verify<M>(name: &str, model: M) -> Explored
where
    M: Model + Send + Sync + 'static,
    M::State: Clone + Debug + Hash + PartialEq + Send + Sync + 'static,
    M::Action: Clone + Debug + PartialEq + Send + Sync + 'static,
{
    let explored = explore(name, model);
    assert!(
        explored.violated.is_empty(),
        "{name}: counterexamples for {:?} (traces under DAIMYO_MODEL_REPORT)",
        explored.violated
    );
    explored
}

fn report_dir() -> Option<std::path::PathBuf> {
    let dir = std::path::PathBuf::from(std::env::var_os("DAIMYO_MODEL_REPORT")?);
    std::fs::create_dir_all(&dir).ok()?;
    Some(dir)
}

fn record_counts(name: &str, e: &Explored) {
    if let Some(dir) = report_dir()
        && let Ok(mut f) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join("states.tsv"))
    {
        let _ = writeln!(
            f,
            "{name}\t{}\t{}\t{}\t{}",
            e.unique,
            e.generated,
            e.depth,
            e.violated.join(",")
        );
    }
}

fn record_trace(model: &str, property: &str, trace: &str) {
    if let Some(dir) = report_dir() {
        let file = format!("{model}--{property}.trace").replace([' ', '/'], "_");
        let _ = std::fs::write(dir.join(file), trace);
    }
}

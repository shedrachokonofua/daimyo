use daimyo_kernel::board::{Dependencies, DependencyState::*, MAX_CAUSES, Status::*};

#[test]
fn only_done_satisfies_and_a_terminal_item_cuts_off_its_own_history() {
    let failed = ["failed".into()];
    let graph = Dependencies::new([
        ("failed", Failed, &[][..]),
        ("done", Done, &failed),
        ("canceled", Canceled, &failed),
        ("left", Open, &failed),
        ("right", Blocked, &failed),
        ("running", InProgress, &[]),
        ("canceling", CancelRequested, &[]),
    ]);
    assert_eq!(graph.resolve(&[]), (Ready, vec![]));
    assert_eq!(graph.resolve(&["done".into()]), (Ready, vec![]));
    for id in ["running", "canceling", "missing"] {
        assert_eq!(graph.resolve(&[id.into()]), (Waiting, vec![]));
    }
    assert_eq!(
        graph.resolve(&["canceled".into()]),
        (Impossible, vec!["canceled".into()])
    );
    assert_eq!(
        graph.resolve(&[
            "right".into(),
            "running".into(),
            "left".into(),
            "canceled".into()
        ]),
        (Impossible, vec!["canceled".into(), "failed".into()])
    );
}

#[test]
fn deep_converging_paths_have_a_bounded_order_independent_explanation() {
    let roots: Vec<_> = (0..80).map(|i| format!("r{i:03}")).collect();
    let mut rows: Vec<_> = roots
        .iter()
        .map(|id| (id.clone(), Failed, vec![]))
        .collect();
    for (i, chunk) in roots.chunks(20).enumerate() {
        rows.push((format!("b{i}"), Blocked, chunk.to_vec()));
    }
    rows.push((
        "0".to_owned(),
        Open,
        (0..4).map(|i| format!("b{i}")).collect(),
    ));
    for i in 1..1500 {
        rows.push((i.to_string(), Blocked, vec![(i - 1).to_string()]));
    }
    for _ in 0..2 {
        let graph = Dependencies::new(
            rows.iter()
                .map(|(id, s, d)| (id.as_str(), *s, d.as_slice())),
        );
        assert_eq!(
            graph.resolve(&["1499".into()]),
            (Impossible, roots[..MAX_CAUSES].to_vec())
        );
        rows.reverse();
    }
}

//! Regression tests for loading a `Policy` resource's text as a Cedar policy
//! set: several statements with annotations (spec §7.4).
//!
//! The evaluating assertions (a decision's `policy_ids` reporting an `@id`)
//! live in the crate's unit-test module, which alone can drive evaluation;
//! these integration tests cover loading: statement ids, clean parse errors
//! and duplicate-id rejection.
use daimyo_authz::Authorizer;

/// A text mixing an annotated and a bare statement must load both.
#[test]
fn annotated_and_bare_statements_load() {
    let text = r#"
@id("org-wide-read")
permit(principal, action == Action::"task::read", resource);
permit(principal, action == Action::"agent::read", resource);
"#;
    let authorizer = Authorizer::new(&[("org-extra".to_owned(), text.to_owned())]);
    assert!(
        authorizer.is_ok(),
        "annotated plus bare statements must load: {:?}",
        authorizer.err()
    );
}

/// A single annotated statement keeps its `@id`, so audit `policy_ids` stay
/// meaningful.
#[test]
fn annotated_statement_keeps_its_id() {
    let text =
        r#"@id("org-wide-read") permit(principal, action == Action::"task::read", resource);"#;
    let authorizer = Authorizer::new(&[("org-extra".to_owned(), text.to_owned())])
        .expect("annotated statement loads");
    let debug = format!("{authorizer:?}");
    assert!(
        debug.contains("org-wide-read"),
        "the loaded policies must carry the @id, got {debug}"
    );
}

/// Bare statements take `<name>#<n>` ids with the 0-based statement index.
#[test]
fn bare_statements_take_indexed_ids() {
    let text = r#"
permit(principal, action == Action::"task::read", resource);
permit(principal, action == Action::"agent::read", resource);
"#;
    let authorizer = Authorizer::new(&[("org-extra".to_owned(), text.to_owned())])
        .expect("two bare statements load");
    let debug = format!("{authorizer:?}");
    for expected in ["org-extra#0", "org-extra#1"] {
        assert!(
            debug.contains(expected),
            "the loaded policies must carry {expected}, got {debug}"
        );
    }
}

/// Text that is not Cedar at all is a clean `Parse` error naming the CR.
#[test]
fn unparseable_text_names_the_cr() {
    let err = Authorizer::new(&[("org-extra".to_owned(), "permit (".to_owned())])
        .expect_err("unparseable text must be rejected");
    assert!(
        err.to_string().contains("org-extra"),
        "the error must name the CR, got {err}"
    );
}

/// Two statements claiming the same `@id` collide instead of loading.
#[test]
fn duplicate_ids_are_rejected() {
    let text = r#"
@id("same") permit(principal, action == Action::"task::read", resource);
@id("same") permit(principal, action == Action::"agent::read", resource);
"#;
    let err = Authorizer::new(&[("org-extra".to_owned(), text.to_owned())])
        .expect_err("duplicate @id must be rejected");
    assert!(
        err.to_string().contains("same"),
        "the error must name the colliding id, got {err}"
    );
}

/// An `@id` colliding with a baseline id collides instead of replacing it.
#[test]
fn baseline_id_collision_is_rejected() {
    let text = r#"@id("baseline-org-boundary") permit(principal, action == Action::"task::read", resource);"#;
    let err = Authorizer::new(&[("org-extra".to_owned(), text.to_owned())])
        .expect_err("baseline id collision must be rejected");
    assert!(
        err.to_string().contains("baseline-org-boundary"),
        "the error must name the colliding id, got {err}"
    );
}

/// An `@id` colliding with another CR's id collides instead of loading.
#[test]
fn cross_cr_id_collision_is_rejected() {
    let text = r#"@id("shared") permit(principal, action == Action::"task::read", resource);"#;
    let err = Authorizer::new(&[
        ("org-a".to_owned(), text.to_owned()),
        ("org-b".to_owned(), text.to_owned()),
    ])
    .expect_err("cross-CR id collision must be rejected");
    assert!(
        err.to_string().contains("shared"),
        "the error must name the colliding id, got {err}"
    );
}

/// A template with slots authorizes nothing, so it is rejected outright.
#[test]
fn template_with_slots_is_rejected() {
    let text = r#"permit(principal == ?principal, action, resource);"#;
    let err = Authorizer::new(&[("org-extra".to_owned(), text.to_owned())])
        .expect_err("a template with slots must be rejected");
    assert!(
        err.to_string().contains("org-extra"),
        "the error must name the CR, got {err}"
    );
}

/// A bare `@id` names nothing, so the statement keeps its indexed id.
#[test]
fn bare_annotation_keeps_the_indexed_id() {
    let text = r#"@id permit(principal, action == Action::"task::read", resource);"#;
    let authorizer = Authorizer::new(&[("org-extra".to_owned(), text.to_owned())])
        .expect("a bare @id loads with the indexed id");
    let debug = format!("{authorizer:?}");
    assert!(
        debug.contains("org-extra#0"),
        "the statement must carry org-extra#0, got {debug}"
    );
}

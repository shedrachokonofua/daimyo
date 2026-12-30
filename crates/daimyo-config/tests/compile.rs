//! Acceptance tests for the revision compiler, reconcile loop and endpoint
//! resolution (§6.2, §15.3).
//!
//! These need the dev stack:
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-config`.

use std::collections::BTreeMap;

use rand::SeedableRng;
use rand::rngs::StdRng;
use serde_json::{Value, json};

use daimyo_store::Store;
use daimyo_types::crd::{
    Agent, BundleVersion, ConfigBundleSpec, ConfigRef, Duration, EndpointSpec, HarnessKind,
    OperationSpec, Org, PromptSource, Resources, RevisionRef, SchemaRef, Status,
};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId};
use std::sync::Arc;

use daimyo_config::reason;
use daimyo_config::{
    ControllerConfig, HarnessImages, INSTANCE_LABEL, InMemorySchemas, ReconcileOutcome, apply_org,
    compile_revision, reconcile_agent, resolve_endpoint, waits_on_dependency,
};
use daimyo_types::git_route::{GitRestriction, RunnerGitSupport};

const DIGEST: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with \
             `task dev:up` and export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

async fn fresh_store() -> Store {
    let owner = daimyo_store::create_test_database(&base_url())
        .await
        .expect("create test database");
    Store::migrate(&owner).await.expect("migrate");
    Store::connect(&owner, &owner).await.expect("connect")
}

fn schema() -> Value {
    json!({"type": "object"})
}

fn agent(image: &str, version: u32) -> daimyo_types::crd::AgentSpec {
    daimyo_types::crd::AgentSpec {
        requirements: Vec::new(),
        trust: Default::default(),
        project: ProjectName::new("marrow").unwrap(),
        description: None,
        contract: "v1".to_owned(),
        image: Some(image.to_owned()),
        harness: None,
        resources: Resources {
            cpu: "1".to_owned(),
            memory: "2Gi".to_owned(),
            workspace: "4Gi".to_owned(),
            requests: None,
        },
        operations: vec![OperationSpec {
            name: OperationName::new("say").unwrap(),
            input_schema: Some(SchemaRef::Inline(schema().into())),
            output_schema: Some(SchemaRef::Inline(schema().into())),
            deadline: Some(Duration::parse("45m").unwrap()),
            prompt_template: None,
            harness: None,
        }],
        config: Some(ConfigRef {
            bundle: "marrow".to_owned(),
            version,
        }),
        grants: Vec::new(),
        sandboxes: Vec::new(),
        calls: Vec::new(),
        triggers: Vec::new(),
        schedules: Vec::new(),
        endpoints: BTreeMap::from([(
            "stable".to_owned(),
            EndpointSpec {
                revision: RevisionRef::Latest,
                weight: None,
            },
        )]),
        sessions: None,
        durability: None,
        memory: Vec::new(),
        mounts: Vec::new(),
        git: None,
    }
}

fn bundle(versions: &[(u32, Value)]) -> ConfigBundleSpec {
    ConfigBundleSpec {
        versions: versions
            .iter()
            .map(|(version, contents)| BundleVersion::inline(*version, contents.clone()))
            .collect(),
    }
}

fn org() -> OrgName {
    OrgName::new("seven30").unwrap()
}

fn agent_name() -> AgentName {
    AgentName::new("echo").unwrap()
}

/// Attestation gating off: the pre-M5 tests predate attestations.
fn open_config() -> ControllerConfig {
    ControllerConfig {
        require_attestations: false,
        ..ControllerConfig::default()
    }
}

fn git_grant(repo: &str) -> daimyo_types::crd::GrantSpec {
    serde_json::from_value(json!({
        "name": "source", "git": {"repo": repo, "access": "read"}
    }))
    .unwrap()
}

#[tokio::test]
async fn external_agents_reject_personal_capabilities_and_match_exact_hosts() {
    use daimyo_types::crd::AgentTrust;
    let mut spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    spec.config = None;
    spec.trust = AgentTrust::External;
    let images = HarnessImages::default();
    let schemas = InMemorySchemas::new();
    for grant in [
        json!({"name":"source", "git":{"repo":"group/*", "access":"read"}}),
        json!({"name":"cluster", "kubernetes":{"serviceAccount":"reader"}}),
        json!({"name":"personal-files", "s3":{"prefixes":[{"prefix":"<owner>", "access":"read"}]}}),
        json!({"name":"ambiguous", "model":{"models":["safe"]}, "git":{"repo":"group/*", "access":"read"}}),
        json!({"name":"remote", "mcp":{"url":"https://blocked.example/mcp"}}),
        json!({"name":"remote", "http":{"baseUrl":"https://allowed.example.attacker.test/", "pathPrefixes":["/"]}}),
        json!({"name":"remote", "mcp":{"url":"https://allowed.example@attacker.test/mcp"}}),
    ] {
        spec.grants = vec![serde_json::from_value(grant).unwrap()];
        let failures =
            compile_revision(&spec, None, &schemas, &images, &["allowed.example".into()])
                .await
                .unwrap_err();
        assert!(
            failures
                .iter()
                .any(|condition| condition.reason == "ExternalAgentGrantDenied"
                    && condition.message.contains(&spec.grants[0].name))
        );
    }
    spec.grants = vec![
        serde_json::from_value(json!({
            "name":"remote", "mcp":{"url":"https://ALLOWED.example/mcp"}
        }))
        .unwrap(),
    ];
    assert!(
        compile_revision(&spec, None, &schemas, &images, &[])
            .await
            .is_err()
    );
    let revision = compile_revision(&spec, None, &schemas, &images, &["allowed.example".into()])
        .await
        .unwrap();
    assert_eq!(revision.trust, AgentTrust::External);
    for grant in [
        json!({"name":"model", "model":{"models":["safe"]}}),
        json!({"name":"public", "http":{"baseUrl":"https://allowed.example/", "pathPrefixes":["/"]}}),
    ] {
        spec.grants = vec![serde_json::from_value(grant).unwrap()];
        assert!(
            compile_revision(&spec, None, &schemas, &images, &["allowed.example".into()])
                .await
                .is_ok()
        );
    }
    spec.grants.clear();
    spec.calls.push("other.ask".into());
    assert!(
        compile_revision(&spec, None, &schemas, &images, &[])
            .await
            .unwrap_err()
            .iter()
            .any(|condition| condition.reason == "ExternalAgentGrantDenied"
                && condition.message.contains("other.ask"))
    );
    spec.calls.clear();
    spec.memory.push(daimyo_types::memory::MemoryMount {
        store: "personal-notes".into(),
        ..Default::default()
    });
    assert!(
        compile_revision(&spec, None, &schemas, &images, &[])
            .await
            .unwrap_err()
            .iter()
            .any(|condition| condition.reason == "ExternalAgentGrantDenied"
                && condition.message.contains("personal-notes"))
    );
    spec.memory.clear();
    spec.trust = AgentTrust::Private;
    let revision = compile_revision(&spec, None, &schemas, &images, &[])
        .await
        .unwrap();
    let legacy = serde_json::to_value(revision).unwrap();
    assert!(
        legacy.get("trust").is_none(),
        "preserve private revision hashes"
    );
    assert_eq!(
        serde_json::from_value::<daimyo_config::CompiledRevision>(legacy)
            .unwrap()
            .trust,
        AgentTrust::Private
    );
}

#[test]
fn legacy_agents_and_revisions_default_to_private() {
    use daimyo_types::crd::AgentTrust;
    let spec: daimyo_types::crd::AgentSpec =
        serde_json::from_value(json!({"project":"marrow"})).unwrap();
    assert_eq!(spec.trust, AgentTrust::Private);
    let mut serialized = serde_json::to_value(&spec).unwrap();
    serialized["trust"] = json!("external");
    assert_eq!(
        serde_json::from_value::<daimyo_types::crd::AgentSpec>(serialized)
            .unwrap()
            .trust,
        AgentTrust::External
    );
}

#[tokio::test]
async fn malformed_git_pattern_is_git_grant_invalid() {
    let mut spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    spec.grants = vec![git_grant("so/*/project")];
    let conditions = compile_revision(
        &spec,
        Some(&json!({})),
        &InMemorySchemas::new(),
        &HarnessImages::default(),
        &[],
    )
    .await
    .unwrap_err();
    assert!(
        conditions
            .iter()
            .any(|c| c.reason == reason::GIT_GRANT_INVALID)
    );
}

#[tokio::test]
async fn git_grants_are_bounded_by_the_org_allowlist() {
    let store = fresh_store().await;
    let mut generation = 0;
    for (allowed, repo, ready) in [
        (json!(["so/*"]), "so2/project", false),
        (json!(["so/project"]), "so/*", false),
        (json!(["so/*"]), "so/sub/*", true),
        (json!([]), "other/sub/*", true),
    ] {
        generation += 1;
        let mut conn = store.engine_conn().await.unwrap();
        daimyo_store::orgs::upsert(
            &mut conn,
            org().as_str(),
            &json!({
                "git": {"allowedRepos": allowed},
                "secrets": {"openbaoPath": "orgs/seven30"}
            }),
            generation,
        )
        .await
        .unwrap();
        drop(conn);
        let mut spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
        spec.grants = vec![git_grant(repo)];
        let (outcome, conditions) = reconcile_agent(
            &store,
            &InMemorySchemas::new(),
            &org(),
            &agent_name(),
            generation,
            &spec,
            Some(&bundle(&[(1, json!({}))])),
            &open_config(),
        )
        .await
        .unwrap();
        assert_eq!(
            matches!(outcome, ReconcileOutcome::Compiled { ready: true, .. }),
            ready,
            "{repo}: {outcome:?} {conditions:?}"
        );
        if !ready {
            assert!(
                conditions
                    .iter()
                    .any(|c| c.reason == reason::GIT_GRANT_INVALID)
            );
        }
    }
}

#[tokio::test]
async fn kubernetes_grants_require_org_service_account_allowlist() {
    let store = fresh_store().await;
    for (index, (kubernetes, name, ready)) in [
        (Value::Null, "dev", false),
        (json!({"serviceAccounts": []}), "dev", false),
        (json!({"serviceAccounts": ["other"]}), "dev", false),
        (json!({"serviceAccounts": ["dev"]}), "dev", true),
        (json!({"serviceAccounts": ["Bad_Name"]}), "Bad_Name", false),
    ]
    .into_iter()
    .enumerate()
    {
        let generation = index as i64 + 1;
        let mut conn = store.engine_conn().await.unwrap();
        daimyo_store::orgs::upsert(
            &mut conn,
            org().as_str(),
            &json!({
                "kubernetes": kubernetes, "secrets": {"openbaoPath": "orgs/seven30"}
            }),
            generation,
        )
        .await
        .unwrap();
        drop(conn);
        let mut spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
        spec.grants = vec![
            serde_json::from_value(json!({
                "name": "cluster", "kubernetes": {"serviceAccount": name}
            }))
            .unwrap(),
        ];
        let (outcome, conditions) = reconcile_agent(
            &store,
            &InMemorySchemas::new(),
            &org(),
            &agent_name(),
            generation,
            &spec,
            Some(&bundle(&[(1, json!({}))])),
            &open_config(),
        )
        .await
        .unwrap();
        assert_eq!(
            matches!(outcome, ReconcileOutcome::Compiled { ready: true, .. }),
            ready,
            "{conditions:?}"
        );
        if !ready {
            assert!(
                conditions
                    .iter()
                    .any(|c| c.reason == reason::KUBERNETES_GRANT_INVALID)
            );
        }
    }
}

#[tokio::test]
async fn two_kubernetes_grants_are_kubernetes_grant_invalid() {
    let store = fresh_store().await;
    let mut conn = store.engine_conn().await.unwrap();
    daimyo_store::orgs::upsert(
        &mut conn,
        org().as_str(),
        &json!({
            "kubernetes": {"serviceAccounts": ["dev", "reader"]},
            "secrets": {"openbaoPath": "orgs/seven30"}
        }),
        1,
    )
    .await
    .unwrap();
    drop(conn);
    let mut spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    spec.grants = ["dev", "reader"]
        .into_iter()
        .map(|name| {
            serde_json::from_value(json!({
                "name": name, "kubernetes": {"serviceAccount": name}
            }))
            .unwrap()
        })
        .collect();
    let (outcome, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        1,
        &spec,
        Some(&bundle(&[(1, json!({}))])),
        &open_config(),
    )
    .await
    .unwrap();
    assert!(
        !matches!(outcome, ReconcileOutcome::Compiled { ready: true, .. }),
        "{outcome:?}"
    );
    assert!(
        conditions
            .iter()
            .any(|condition| condition.reason == reason::KUBERNETES_GRANT_INVALID),
        "{conditions:?}"
    );
}

#[tokio::test]
async fn tag_only_image_is_not_ready_with_image_not_digest() {
    let failure = compile_revision(
        &agent("registry.example/echo:latest", 1),
        Some(&json!({"prompt": "hi"})),
        &InMemorySchemas::new(),
        &HarnessImages::new(),
        &[],
    )
    .await
    .expect_err("a tag is not a digest");
    assert!(
        failure.iter().any(|condition| {
            condition.r#type == "Ready"
                && condition.status == "False"
                && condition.reason == reason::IMAGE_NOT_DIGEST
        }),
        "{failure:?}"
    );
}

#[tokio::test]
async fn bad_schema_is_schema_invalid() {
    let mut spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    spec.operations[0].input_schema = Some(SchemaRef::Inline(json!({"type": "nope"}).into()));
    let failure = compile_revision(
        &spec,
        Some(&json!({})),
        &InMemorySchemas::new(),
        &HarnessImages::new(),
        &[],
    )
    .await
    .expect_err("schema does not compile");
    assert!(
        failure
            .iter()
            .any(|condition| condition.reason == reason::SCHEMA_INVALID),
        "{failure:?}"
    );
}

#[tokio::test]
async fn same_inputs_keep_the_revision() {
    let store = fresh_store().await;
    let spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    let pinned = bundle(&[(1, json!({"prompt": "hi"}))]);
    let (first, _) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        1,
        &spec,
        Some(&pinned),
        &open_config(),
    )
    .await
    .expect("first compile");
    let ReconcileOutcome::Compiled { revision, ready } = first else {
        panic!("first reconcile must create a revision, got {first:?}");
    };
    assert!(ready);
    assert_eq!(revision, RevisionId::new("r-1").unwrap());

    let (second, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        2,
        &spec,
        Some(&pinned),
        &open_config(),
    )
    .await
    .expect("second compile");
    assert_eq!(
        second,
        ReconcileOutcome::Unchanged {
            revision: RevisionId::new("r-1").unwrap(),
        }
    );
    assert!(conditions.iter().any(|condition| {
        condition.r#type == "Ready"
            && condition.status == "True"
            && condition.reason == reason::VALID
    }));
}

/// The aether regression: an Agent reconciled before its ConfigBundle is
/// mirrored waits on the bundle, and the retry at the same generation (the
/// agent watch, which reads the store) or the bundle's recompile (which
/// passes the bundle) makes it Ready once the bundle lands.
#[tokio::test]
async fn agent_before_bundle_becomes_ready_once_the_bundle_lands() {
    let store = fresh_store().await;
    let spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);

    let (outcome, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        1,
        &spec,
        None,
        &open_config(),
    )
    .await
    .expect("agent before bundle");
    assert!(
        matches!(outcome, ReconcileOutcome::Compiled { ready: false, .. }),
        "{outcome:?}"
    );
    assert!(
        conditions
            .iter()
            .any(|condition| condition.reason == reason::BUNDLE_VERSION_MISSING),
        "{conditions:?}"
    );
    assert!(
        waits_on_dependency(&conditions),
        "a missing bundle version must be retried, not settled"
    );

    // The bundle watch mirrors the version; the agent's retry (no bundle
    // passed, as the agent watch does) compiles at the same generation.
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::config_bundles::upsert_version(
        &mut tx,
        "seven30",
        "marrow",
        1,
        &json!({"prompt": "hi"}),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let (outcome, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        1,
        &spec,
        None,
        &open_config(),
    )
    .await
    .expect("retry after the bundle landed");
    assert!(
        matches!(outcome, ReconcileOutcome::Compiled { ready: true, .. }),
        "{outcome:?}"
    );
    assert!(!waits_on_dependency(&conditions), "{conditions:?}");
    assert!(
        conditions
            .iter()
            .any(|condition| { condition.r#type == "Ready" && condition.status == "True" })
    );

    // The bundle's own recompile of the live agent agrees.
    let (outcome, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        1,
        &spec,
        Some(&bundle(&[(1, json!({"prompt": "hi"}))])),
        &open_config(),
    )
    .await
    .expect("bundle recompile");
    assert!(
        matches!(outcome, ReconcileOutcome::Unchanged { .. }),
        "{outcome:?}"
    );
    assert!(!waits_on_dependency(&conditions));
}

/// The stale-spec race: a bundle reconcile that read generation 1 must not
/// revert generation 2, nor compile a revision from the older spec.
#[tokio::test]
async fn older_generation_reconcile_is_superseded() {
    let store = fresh_store().await;
    let pinned = bundle(&[(1, json!({"prompt": "hi"}))]);
    let newer = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    let (outcome, _) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        2,
        &newer,
        Some(&pinned),
        &open_config(),
    )
    .await
    .expect("generation 2");
    assert!(
        matches!(outcome, ReconcileOutcome::Compiled { .. }),
        "{outcome:?}"
    );

    let mut older = newer.clone();
    older.description = Some("the spec before the edit".to_owned());
    let (outcome, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        1,
        &older,
        Some(&pinned),
        &open_config(),
    )
    .await
    .expect("generation 1");
    assert_eq!(outcome, ReconcileOutcome::Superseded);
    assert!(conditions.is_empty());

    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::agents::get(&mut tx, "seven30", "echo")
        .await
        .unwrap()
        .expect("agent row");
    assert_eq!(row.generation, 2);
    assert_eq!(row.spec, serde_json::to_value(&newer).unwrap());
    let revisions = daimyo_store::revisions::list(&mut tx, "seven30", "echo")
        .await
        .unwrap();
    assert_eq!(revisions.len(), 1, "the older spec compiled no revision");
}

#[tokio::test]
async fn bundle_version_bump_allocates_the_next_revision() {
    let store = fresh_store().await;
    let schemas = InMemorySchemas::new();
    let first = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    let (outcome, _) = reconcile_agent(
        &store,
        &schemas,
        &org(),
        &agent_name(),
        1,
        &first,
        Some(&bundle(&[(1, json!({"prompt": "one"}))])),
        &open_config(),
    )
    .await
    .expect("version 1");
    assert_eq!(
        outcome,
        ReconcileOutcome::Compiled {
            revision: RevisionId::new("r-1").unwrap(),
            ready: true,
        }
    );

    let second = agent(&format!("registry.example/echo@{DIGEST}"), 2);
    let (outcome, _) = reconcile_agent(
        &store,
        &schemas,
        &org(),
        &agent_name(),
        2,
        &second,
        Some(&bundle(&[
            (1, json!({"prompt": "one"})),
            (2, json!({"prompt": "two"})),
        ])),
        &open_config(),
    )
    .await
    .expect("version 2");
    assert_eq!(
        outcome,
        ReconcileOutcome::Compiled {
            revision: RevisionId::new("r-2").unwrap(),
            ready: true,
        }
    );
}

#[tokio::test]
async fn latest_resolves_to_the_newest_ready_revision() {
    let store = fresh_store().await;
    let schemas = InMemorySchemas::new();
    let image = format!("registry.example/echo@{DIGEST}");
    reconcile_agent(
        &store,
        &schemas,
        &org(),
        &agent_name(),
        1,
        &agent(&image, 1),
        Some(&bundle(&[(1, json!({"n": 1}))])),
        &open_config(),
    )
    .await
    .unwrap();
    reconcile_agent(
        &store,
        &schemas,
        &org(),
        &agent_name(),
        2,
        &agent(&image, 2),
        Some(&bundle(&[(1, json!({"n": 1})), (2, json!({"n": 2}))])),
        &open_config(),
    )
    .await
    .unwrap();

    let mut tx = store.engine_tx().await.unwrap();
    let resolved = resolve_endpoint(
        &mut tx,
        org().as_str(),
        agent_name().as_str(),
        "stable",
        &mut StdRng::seed_from_u64(1),
    )
    .await
    .expect("latest");
    assert_eq!(resolved, RevisionId::new("r-2").unwrap());
}

/// D-9: reverting the spec to an earlier revision's content creates nothing
/// (the hash dedups to that revision), and `latest` must follow the spec back
/// to it rather than stay on the highest revision number.
#[tokio::test]
async fn latest_follows_a_spec_reverted_to_an_earlier_revision() {
    let store = fresh_store().await;
    let schemas = InMemorySchemas::new();
    let image = format!("registry.example/echo@{DIGEST}");
    let bundles = bundle(&[(1, json!({"n": 1})), (2, json!({"n": 2}))]);
    let mut outcomes = Vec::new();
    for (generation, version) in [(1, 1), (2, 2), (3, 1)] {
        let (outcome, _) = reconcile_agent(
            &store,
            &schemas,
            &org(),
            &agent_name(),
            generation,
            &agent(&image, version),
            Some(&bundles),
            &open_config(),
        )
        .await
        .unwrap();
        outcomes.push(outcome);
    }
    assert_eq!(
        outcomes[2],
        ReconcileOutcome::Unchanged {
            revision: RevisionId::new("r-1").unwrap(),
        },
        "{outcomes:?}"
    );

    let mut tx = store.engine_tx().await.unwrap();
    let resolved = resolve_endpoint(
        &mut tx,
        org().as_str(),
        agent_name().as_str(),
        "stable",
        &mut StdRng::seed_from_u64(1),
    )
    .await
    .expect("latest");
    assert_eq!(resolved, RevisionId::new("r-1").unwrap());
}

/// An agent that declares no endpoints (the §6.3 example) still gets a
/// `stable` endpoint on `latest`, so tasks can reach it.
#[tokio::test]
async fn an_agent_without_endpoints_gets_stable_on_latest() {
    let store = fresh_store().await;
    let mut spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    spec.endpoints.clear();
    reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        1,
        &spec,
        Some(&bundle(&[(1, json!({"n": 1}))])),
        &open_config(),
    )
    .await
    .unwrap();

    let mut tx = store.engine_tx().await.unwrap();
    let resolved = resolve_endpoint(
        &mut tx,
        org().as_str(),
        agent_name().as_str(),
        "stable",
        &mut StdRng::seed_from_u64(1),
    )
    .await
    .expect("default stable endpoint");
    assert_eq!(resolved, RevisionId::new("r-1").unwrap());
}

/// An endpoint removed from `Agent.spec.endpoints` stops routing: its row is
/// deleted on the next reconcile, even when the content (and so the revision)
/// is unchanged.
#[tokio::test]
async fn an_endpoint_removed_from_the_spec_is_deleted() {
    let store = fresh_store().await;
    let schemas = InMemorySchemas::new();
    let image = format!("registry.example/echo@{DIGEST}");
    let bundles = bundle(&[(1, json!({"n": 1}))]);
    let mut with_canary = agent(&image, 1);
    with_canary.endpoints.insert(
        "canary".to_owned(),
        EndpointSpec {
            revision: RevisionRef::Pinned(RevisionId::new("r-1").unwrap()),
            weight: Some(10),
        },
    );
    let without_canary = agent(&image, 1);
    for (generation, spec) in [(1, &with_canary), (2, &without_canary)] {
        reconcile_agent(
            &store,
            &schemas,
            &org(),
            &agent_name(),
            generation,
            spec,
            Some(&bundles),
            &open_config(),
        )
        .await
        .unwrap();
        let mut tx = store.engine_tx().await.unwrap();
        let rows = daimyo_store::endpoints::list(&mut tx, org().as_str(), agent_name().as_str())
            .await
            .unwrap();
        let names: Vec<_> = rows.iter().map(|row| row.name.as_str()).collect();
        let expected: &[&str] = if generation == 1 {
            &["canary", "stable"]
        } else {
            &["stable"]
        };
        assert_eq!(names, expected, "generation {generation}: {rows:?}");
        if generation == 2 {
            assert_eq!(rows[0].canary_revision, None, "{rows:?}");
        }
    }
}

/// The aether regression (§6.5): an Agent deleted and created again under the
/// same name with the same content compiles a fresh revision, and an endpoint
/// pinning the deleted agent's `r-1` resolves nothing, even after an
/// attestation recheck.
#[tokio::test]
async fn a_recreated_agent_never_resolves_a_retired_revision() {
    let store = fresh_store().await;
    let schemas = InMemorySchemas::new();
    let spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    let bundles = bundle(&[(1, json!({"n": 1}))]);
    let (first, _) = reconcile_agent(
        &store,
        &schemas,
        &org(),
        &agent_name(),
        1,
        &spec,
        Some(&bundles),
        &open_config(),
    )
    .await
    .unwrap();
    assert_eq!(first.revision().map(RevisionId::as_str), Some("r-1"));

    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::mirror::delete(
        &mut tx,
        daimyo_store::mirror::MirroredKind::Agent,
        org().as_str(),
        agent_name().as_str(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Created again with the same content, `stable` pinned to the old `r-1`.
    let mut pinned = spec.clone();
    pinned.endpoints.insert(
        "stable".to_owned(),
        EndpointSpec {
            revision: RevisionRef::Pinned(RevisionId::new("r-1").unwrap()),
            weight: None,
        },
    );
    let (recreated, _) = reconcile_agent(
        &store,
        &schemas,
        &org(),
        &agent_name(),
        1,
        &pinned,
        Some(&bundles),
        &open_config(),
    )
    .await
    .unwrap();
    assert_eq!(
        recreated,
        ReconcileOutcome::Compiled {
            revision: RevisionId::new("r-2").unwrap(),
            ready: true,
        },
        "the same content compiles afresh instead of reviving the retired r-1"
    );
    daimyo_config::recheck_attestations(&store, &org(), &agent_name(), false)
        .await
        .unwrap();
    let mut tx = store.engine_tx().await.unwrap();
    let resolved = resolve_endpoint(
        &mut tx,
        org().as_str(),
        agent_name().as_str(),
        "stable",
        &mut StdRng::seed_from_u64(1),
    )
    .await;
    assert!(
        matches!(resolved, Err(daimyo_config::ResolveError::NotReady { .. })),
        "a retired pin resolves nothing: {resolved:?}"
    );
    let retired = daimyo_store::revisions::get(&mut tx, "seven30", "echo", "r-1")
        .await
        .unwrap()
        .expect("r-1 is kept for history");
    assert!(
        !retired.ready && retired.retired_at.is_some(),
        "{retired:?}"
    );
    drop(tx);

    // Back on `latest`, the recreated agent runs its own revision.
    reconcile_agent(
        &store,
        &schemas,
        &org(),
        &agent_name(),
        2,
        &spec,
        Some(&bundles),
        &open_config(),
    )
    .await
    .unwrap();
    let mut tx = store.engine_tx().await.unwrap();
    let resolved = resolve_endpoint(
        &mut tx,
        org().as_str(),
        agent_name().as_str(),
        "stable",
        &mut StdRng::seed_from_u64(1),
    )
    .await
    .unwrap();
    assert_eq!(resolved.as_str(), "r-2");
}

#[tokio::test]
async fn canary_weight_boundaries_are_exact() {
    let store = fresh_store().await;
    let schemas = InMemorySchemas::new();
    let image = format!("registry.example/echo@{DIGEST}");
    reconcile_agent(
        &store,
        &schemas,
        &org(),
        &agent_name(),
        1,
        &agent(&image, 1),
        Some(&bundle(&[(1, json!({"n": 1}))])),
        &open_config(),
    )
    .await
    .unwrap();
    let mut canary = agent(&image, 2);
    canary.endpoints.insert(
        "stable".to_owned(),
        EndpointSpec {
            revision: RevisionRef::Pinned(RevisionId::new("r-1").unwrap()),
            weight: None,
        },
    );
    canary.endpoints.insert(
        "canary".to_owned(),
        EndpointSpec {
            revision: RevisionRef::Pinned(RevisionId::new("r-2").unwrap()),
            weight: Some(0),
        },
    );
    reconcile_agent(
        &store,
        &schemas,
        &org(),
        &agent_name(),
        2,
        &canary,
        Some(&bundle(&[(1, json!({"n": 1})), (2, json!({"n": 2}))])),
        &open_config(),
    )
    .await
    .unwrap();

    let mut tx = store.engine_tx().await.unwrap();
    for seed in 0..32u64 {
        let resolved = resolve_endpoint(
            &mut tx,
            org().as_str(),
            agent_name().as_str(),
            "stable",
            &mut StdRng::seed_from_u64(seed),
        )
        .await
        .unwrap();
        assert_eq!(
            resolved.as_str(),
            "r-1",
            "weight 0 never selects the canary"
        );
    }

    canary.endpoints.get_mut("canary").unwrap().weight = Some(100);
    reconcile_agent(
        &store,
        &schemas,
        &org(),
        &agent_name(),
        3,
        &canary,
        Some(&bundle(&[(1, json!({"n": 1})), (2, json!({"n": 2}))])),
        &open_config(),
    )
    .await
    .unwrap();
    for seed in 0..32u64 {
        let resolved = resolve_endpoint(
            &mut tx,
            org().as_str(),
            agent_name().as_str(),
            "stable",
            &mut StdRng::seed_from_u64(seed),
        )
        .await
        .unwrap();
        assert_eq!(
            resolved.as_str(),
            "r-2",
            "weight 100 always selects the canary"
        );
    }
}

#[tokio::test]
async fn gated_revision_is_not_ready_without_an_attestation() {
    let store = fresh_store().await;
    let image = format!("registry.example/echo@{DIGEST}");
    let (outcome, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        1,
        &agent(&image, 1),
        Some(&bundle(&[(1, json!({"n": 1}))])),
        &ControllerConfig::default(),
    )
    .await
    .expect("reconcile");
    let ReconcileOutcome::Compiled { revision, ready } = outcome else {
        panic!("must compile, got {outcome:?}");
    };
    assert!(!ready, "no attestation exists yet");
    assert!(
        conditions.iter().any(|condition| {
            condition.r#type == "Ready"
                && condition.status == "False"
                && condition.reason == reason::ATTESTATION_MISSING
        }),
        "{conditions:?}"
    );
    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::revisions::get(&mut tx, "seven30", "echo", revision.as_str())
        .await
        .unwrap()
        .expect("revision stored");
    assert!(!row.ready);
}

#[tokio::test]
async fn attestation_flips_the_revision_ready() {
    let store = fresh_store().await;
    let image = format!("registry.example/echo@{DIGEST}");
    let (outcome, _) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        1,
        &agent(&image, 1),
        Some(&bundle(&[(1, json!({"n": 1}))])),
        &ControllerConfig::default(),
    )
    .await
    .expect("reconcile");
    let ReconcileOutcome::Compiled { revision, ready } = outcome else {
        panic!("must compile, got {outcome:?}");
    };
    assert!(!ready);

    let digest = DIGEST.trim_start_matches("sha256:");
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::attestations::insert(
        &mut tx,
        "seven30",
        &format!("sha256:{digest}"),
        "v1",
        daimyo_store::attestations::AttestationResult::Pass,
        "0.1.0",
        "ci:seven30/marrow",
        &serde_json::json!({}),
        daimyo_store::attestations::AttestationSource::Manual,
    )
    .await
    .expect("attestation inserts");
    tx.commit().await.expect("commit");

    // The controller may run on another replica than the API that recorded
    // the attestation: the flip is announced so it refreshes the Agent status
    // at once rather than at its next periodic recheck.
    let mut gate = daimyo_store::log_wake::LogWake::gate(&store);
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        daimyo_store::log_wake::listener_attached_for(&store),
    )
    .await
    .expect("gate listener attached");
    let changed = daimyo_config::recheck_attestations(&store, &org(), &agent_name(), true)
        .await
        .expect("recheck");
    assert_eq!(changed, 1);
    let flipped = tokio::time::timeout(std::time::Duration::from_secs(10), gate.next_gate())
        .await
        .expect("the gate flip is announced");
    assert_eq!(flipped.as_deref(), Some("seven30/echo"));
    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::revisions::get(&mut tx, "seven30", "echo", revision.as_str())
        .await
        .unwrap()
        .expect("revision stored");
    assert!(row.ready, "the attestation flips the revision ready");
    // `stable: latest` routes to the newly ready revision without a reconcile.
    let stable = daimyo_store::endpoints::get(&mut tx, "seven30", "echo", "stable")
        .await
        .unwrap()
        .expect("the recheck writes the stable endpoint");
    assert_eq!(stable.revision, revision.as_str());

    // A reconcile after the attestation reports the stored row unchanged and ready.
    let (outcome, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        2,
        &agent(&image, 1),
        Some(&bundle(&[(1, json!({"n": 1}))])),
        &ControllerConfig::default(),
    )
    .await
    .expect("second reconcile");
    assert_eq!(outcome, ReconcileOutcome::Unchanged { revision });
    assert!(
        conditions
            .iter()
            .any(|condition| { condition.r#type == "Ready" && condition.status == "True" })
    );
}

/// The §6.3 researcher on the claude-code harness, `moira/strong` granted.
fn researcher(system_prompt: &str) -> daimyo_types::crd::AgentSpec {
    serde_json::from_value(json!({
        "project": "personal",
        "harness": {
            "kind": "claude-code",
            "model": "moira/strong",
            "systemPrompt": system_prompt,
            "tools": {"bash": true, "files": true, "web": true},
            "maxTurns": 200
        },
        "grants": [
            {"name": "models", "model": {"models": ["moira/strong"], "budgetUsd": 5}}
        ],
        "sessions": {"enabled": true},
        "endpoints": {"stable": {"revision": "latest"}}
    }))
    .expect("the researcher spec parses")
}

/// Attestations required (the cluster default) plus a claude-code harness image.
fn harness_config() -> ControllerConfig {
    ControllerConfig {
        harness_images: HarnessImages::from([(
            HarnessKind::ClaudeCode,
            format!("registry.example/daimyo-harness-claude-code@{DIGEST}"),
        )]),
        ..ControllerConfig::default()
    }
}

#[tokio::test]
async fn harness_agent_is_ready_pinned_to_the_harness_digest() {
    let store = fresh_store().await;
    let name = AgentName::new("researcher").unwrap();
    let (outcome, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &name,
        1,
        &researcher("You research topics and write cited reports."),
        None,
        &harness_config(),
    )
    .await
    .expect("reconcile");
    let ReconcileOutcome::Compiled { revision, ready } = outcome else {
        panic!("must compile, got {outcome:?}");
    };
    assert!(
        ready,
        "the server's harness image needs no org attestation: {conditions:?}"
    );

    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::revisions::get(&mut tx, "seven30", "researcher", revision.as_str())
        .await
        .unwrap()
        .expect("revision stored");
    assert!(row.ready);
    let compiled: daimyo_config::CompiledRevision = serde_json::from_value(row.compiled).unwrap();
    assert_eq!(
        compiled.image,
        format!("registry.example/daimyo-harness-claude-code@{DIGEST}")
    );
    assert_eq!(compiled.harness, Some(HarnessKind::ClaudeCode));
    assert_eq!(compiled.operations[0].name.as_str(), "ask");
    assert_eq!(compiled.config_contents["harness"]["model"], "moira/strong");
    let stable = daimyo_store::endpoints::get(&mut tx, "seven30", "researcher", "stable")
        .await
        .unwrap()
        .expect("stable endpoint");
    assert_eq!(stable.revision, revision.as_str());
    tx.commit().await.unwrap();

    // The attestation recheck leaves the harness revision ready.
    let changed = daimyo_config::recheck_attestations(&store, &org(), &name, true)
        .await
        .expect("recheck");
    assert_eq!(changed, 0);

    // A new system prompt is a new revision; the old one is untouched.
    let mut changed = researcher("You write haiku.");
    if let Some(harness) = changed.harness.as_mut() {
        assert!(matches!(
            harness.system_prompt,
            Some(PromptSource::Inline(_))
        ));
    }
    let (outcome, _) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &name,
        2,
        &changed,
        None,
        &harness_config(),
    )
    .await
    .expect("second reconcile");
    assert_eq!(
        outcome,
        ReconcileOutcome::Compiled {
            revision: RevisionId::new("r-2").unwrap(),
            ready: true,
        }
    );
}

/// A custom `harness.image` runs an org image, so it needs a passing
/// attestation for that digest exactly as `spec.image` does (§6.3).
#[tokio::test]
async fn custom_harness_image_needs_an_attestation() {
    let store = fresh_store().await;
    let name = AgentName::new("researcher").unwrap();
    let digest = format!("sha256:{}", "a".repeat(64));
    let image = format!("registry.example/ivy@{digest}");
    let mut spec = researcher("You research topics and write cited reports.");
    spec.harness.as_mut().unwrap().image = Some(image.clone());

    let (outcome, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &name,
        1,
        &spec,
        None,
        &harness_config(),
    )
    .await
    .expect("reconcile");
    let ReconcileOutcome::Compiled { revision, ready } = outcome else {
        panic!("must compile, got {outcome:?}");
    };
    assert!(!ready, "the org's harness image needs an attestation");
    assert!(
        conditions.iter().any(|condition| {
            condition.r#type == "Ready"
                && condition.status == "False"
                && condition.reason == reason::ATTESTATION_MISSING
        }),
        "{conditions:?}"
    );

    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::revisions::get(&mut tx, "seven30", "researcher", revision.as_str())
        .await
        .unwrap()
        .expect("revision stored");
    assert!(!row.ready);
    let compiled: daimyo_config::CompiledRevision = serde_json::from_value(row.compiled).unwrap();
    assert_eq!(compiled.image, image);
    assert_eq!(compiled.harness, Some(HarnessKind::ClaudeCode));
    assert!(compiled.harness_image_custom);
    assert_eq!(compiled.config_contents["harness"]["model"], "moira/strong");

    let attestation = daimyo_store::attestations::insert(
        &mut tx,
        "seven30",
        &digest,
        "v1",
        daimyo_store::attestations::AttestationResult::Pass,
        "0.1.0",
        "ci:seven30/ivy",
        &serde_json::json!({}),
        daimyo_store::attestations::AttestationSource::Manual,
    )
    .await
    .expect("attestation inserts");
    tx.commit().await.expect("commit");

    let changed = daimyo_config::recheck_attestations(&store, &org(), &name, true)
        .await
        .expect("recheck");
    assert_eq!(changed, 1);
    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::revisions::get(&mut tx, "seven30", "researcher", revision.as_str())
        .await
        .unwrap()
        .expect("revision stored");
    assert!(
        row.ready,
        "the attestation flips the harness revision ready"
    );

    // Revoking it takes the custom-image revision back out of `Ready`.
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::attestations::revoke(&mut tx, "seven30", &attestation, "admin", "withdrawn")
        .await
        .expect("attestation revokes");
    tx.commit().await.expect("commit");
    let changed = daimyo_config::recheck_attestations(&store, &org(), &name, true)
        .await
        .expect("recheck");
    assert_eq!(changed, 1);
    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::revisions::get(&mut tx, "seven30", "researcher", revision.as_str())
        .await
        .unwrap()
        .expect("revision stored");
    assert!(
        !row.ready,
        "a revoked attestation closes the custom-image gate again"
    );
}

/// The `researcher` with `harness.models` merged in and a grant covering
/// `moira/strong` and `moira/smol` (§6.3).
fn researcher_with_slots(kind: &str, models: Value) -> daimyo_types::crd::AgentSpec {
    let mut harness = json!({
        "kind": kind,
        "model": "moira/strong",
        "systemPrompt": "You research topics and write cited reports.",
        "tools": {"bash": true, "files": true, "web": true},
        "maxTurns": 200
    });
    harness["models"] = models;
    serde_json::from_value(json!({
        "project": "personal",
        "harness": harness,
        "grants": [
            {"name": "models", "model": {"models": ["moira/strong", "moira/smol"], "budgetUsd": 5}}
        ],
        "sessions": {"enabled": true},
        "endpoints": {"stable": {"revision": "latest"}}
    }))
    .expect("the slot spec parses")
}

/// Every kind's harness image for slot tests.
fn slot_images() -> HarnessImages {
    HarnessImages::from([
        (
            HarnessKind::ClaudeCode,
            format!("registry.example/daimyo-harness-claude-code@{DIGEST}"),
        ),
        (
            HarnessKind::Omp,
            format!("registry.example/daimyo-harness-omp@{DIGEST}"),
        ),
    ])
}

/// A slot alias outside the model grant refuses the revision with
/// `HarnessModelSlotNotGranted` (§6.3): the grant is the allowlist the
/// sidecar's model key is minted with, so the CLI could never call it.
#[tokio::test]
async fn harness_model_slot_outside_the_grant_is_refused() {
    let mut spec = researcher_with_slots("claude-code", json!({}));
    let harness = spec.harness.as_mut().expect("harness");
    harness.models.small = Some("moira/unknown".to_owned());
    harness.models.subagent = Some("moira/unknown".into());
    let failure = compile_revision(&spec, None, &InMemorySchemas::new(), &slot_images(), &[])
        .await
        .expect_err("a slot outside the grant must refuse the revision");
    let refused: Vec<&daimyo_types::crd::Condition> = failure
        .iter()
        .filter(|condition| condition.reason == reason::HARNESS_MODEL_SLOT_NOT_GRANTED)
        .collect();
    assert_eq!(refused.len(), 2, "{failure:?}");
    assert!(
        refused
            .iter()
            .all(|condition| condition.r#type == "Ready" && condition.status == "False")
    );
    assert!(
        refused
            .iter()
            .any(|condition| condition.message.contains("small")),
        "{failure:?}"
    );
    assert!(
        refused
            .iter()
            .any(|condition| condition.message.contains("subagent")),
        "{failure:?}"
    );
}

/// A slot the kind's CLI has no dial for is refused with
/// `HarnessModelSlotUnsupported` (§6.3), not silently ignored: Claude Code
/// 2.1.123 compacts on the conversation model.
#[tokio::test]
async fn harness_model_slot_unsupported_by_the_kind_is_refused() {
    let cases = [researcher_with_slots(
        "claude-code",
        json!({"compaction": "moira/smol"}),
    )];
    for spec in &cases {
        let failure = compile_revision(spec, None, &InMemorySchemas::new(), &slot_images(), &[])
            .await
            .expect_err("an unsupported slot must refuse the revision");
        assert!(
            failure.iter().any(|condition| {
                condition.r#type == "Ready"
                    && condition.status == "False"
                    && condition.reason == reason::HARNESS_MODEL_SLOT_UNSUPPORTED
            }),
            "{failure:?}"
        );
    }
}

/// Granted slots on a supporting kind compile, and the rendered harness
/// config the revision pins carries exactly the set slots (§6.3).
#[tokio::test]
async fn harness_model_slots_compile_into_the_config() {
    let claude = researcher_with_slots(
        "claude-code",
        json!({"small": "moira/smol", "subagent": "moira/smol"}),
    );
    let compiled = compile_revision(&claude, None, &InMemorySchemas::new(), &slot_images(), &[])
        .await
        .expect("granted slots compile");
    assert_eq!(
        compiled.config_contents["harness"]["models"],
        json!({"small": "moira/smol", "subagent": "moira/smol"})
    );
    let omp = researcher_with_slots(
        "omp",
        json!({"small": "moira/smol", "subagent": "moira/smol", "compaction": "moira/smol"}),
    );
    let compiled = compile_revision(&omp, None, &InMemorySchemas::new(), &slot_images(), &[])
        .await
        .expect("omp takes every slot");
    assert_eq!(
        compiled.config_contents["harness"]["models"],
        json!({"small": "moira/smol", "subagent": "moira/smol", "compaction": "moira/smol"})
    );
    let bare = researcher_with_slots("claude-code", json!({}));
    let compiled = compile_revision(&bare, None, &InMemorySchemas::new(), &slot_images(), &[])
        .await
        .expect("a harness without slots compiles");
    assert!(compiled.config_contents["harness"].get("models").is_none());
}

#[tokio::test]
async fn harness_fallback_models_validate_narrow_and_build_chains() {
    let mut spec = researcher_with_slots("omp", json!({"subagent": "moira/smol"}));
    // Add a third granted alias so primary -> smol -> backup all validate.
    spec.grants[0]
        .model
        .as_mut()
        .unwrap()
        .models
        .push("moira/backup".to_owned());
    spec.harness.as_mut().unwrap().fallback_models =
        vec!["moira/smol".to_owned(), "moira/backup".to_owned()];

    let compiled = compile_revision(&spec, None, &InMemorySchemas::new(), &slot_images(), &[])
        .await
        .expect("granted fallbackModels compile");
    assert_eq!(
        compiled.config_contents["harness"]["fallbackModels"],
        json!(["moira/smol", "moira/backup"])
    );
    let op: daimyo_types::ids::OperationName = "ask".parse().unwrap();
    let narrowed = compiled.harness_narrowed_models(&op, None).unwrap();
    assert!(narrowed.contains(&"moira/smol".to_owned()));
    assert!(narrowed.contains(&"moira/backup".to_owned()));

    let chains = compiled.harness_model_fallbacks(Some(&op), None);
    let primary = spec.harness.as_ref().unwrap().model.clone();
    assert_eq!(
        chains.get(&primary).cloned(),
        Some(vec!["moira/smol".to_owned(), "moira/backup".to_owned()])
    );
    assert_eq!(
        chains.get("moira/smol").cloned(),
        Some(vec!["moira/backup".to_owned()])
    );

    // Ungranted fallback alias fails admission cleanly.
    spec.harness
        .as_mut()
        .unwrap()
        .fallback_models
        .push("moira/ungranted".to_owned());
    let conditions = compile_revision(&spec, None, &InMemorySchemas::new(), &slot_images(), &[])
        .await
        .expect_err("ungranted fallback model must be refused");
    assert!(
        conditions
            .iter()
            .any(|c| c.message.contains("moira/ungranted"))
    );
}

/// An http grant reading `path` with a static secret sent as a declared
/// header, under org `seven30`.
fn http_secret_grant(path: &str) -> daimyo_types::crd::GrantSpec {
    daimyo_types::crd::GrantSpec {
        name: "gl".to_owned(),
        model: None,
        git: None,
        http: Some(daimyo_types::crd::HttpGrant {
            base_url: "https://gitlab.example/api/v4".parse().unwrap(),
            path_prefixes: vec!["/projects".to_owned()],
            auth: Some(daimyo_types::crd::GrantAuth::Secret {
                secret: daimyo_types::crd::SecretRef {
                    path: path.to_owned(),
                    key: "token".to_owned(),
                },
                header: daimyo_types::crd::HeaderRef {
                    name: "PRIVATE-TOKEN".to_owned(),
                },
                prefix: None,
            }),
            internal: false,
        }),
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

/// The E2E D0 regression: a grant secret path outside the org's
/// `spec.secrets.openbaoPath`, or one that climbs out of it, leaves the
/// revision not ready with `SecretOutsideOrg`; a path inside it is ready.
#[tokio::test]
async fn grant_secret_outside_the_org_path_is_not_ready() {
    let store = fresh_store().await;
    let mut conn = store.engine_conn().await.unwrap();
    daimyo_store::orgs::upsert(
        &mut conn,
        org().as_str(),
        &json!({"secrets": {"openbaoPath": "orgs/seven30"}}),
        1,
    )
    .await
    .unwrap();
    drop(conn);
    let pinned = bundle(&[(1, json!({"prompt": "hi"}))]);

    let mut generation = 0;
    for path in [
        "orgs/personal/gitlab",
        "orgs/seven30/../personal/gitlab",
        "/orgs/seven30/gitlab",
    ] {
        generation += 1;
        let mut spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
        spec.grants = vec![http_secret_grant(path)];
        let (outcome, conditions) = reconcile_agent(
            &store,
            &InMemorySchemas::new(),
            &org(),
            &agent_name(),
            generation,
            &spec,
            Some(&pinned),
            &open_config(),
        )
        .await
        .expect("reconcile");
        // A failed compile hashes the same for every refused path, so the
        // later ones reuse the first not-ready revision.
        assert!(
            !matches!(outcome, ReconcileOutcome::Compiled { ready: true, .. }),
            "{path}: {outcome:?}"
        );
        assert!(
            conditions.iter().any(|condition| {
                condition.r#type == "Ready"
                    && condition.status == "False"
                    && condition.reason == reason::SECRET_OUTSIDE_ORG
            }),
            "{path}: {conditions:?}"
        );
    }

    let mut spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    spec.grants = vec![http_secret_grant("orgs/seven30/gitlab")];
    let (outcome, _) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        generation + 1,
        &spec,
        Some(&pinned),
        &open_config(),
    )
    .await
    .expect("reconcile");
    assert!(
        matches!(outcome, ReconcileOutcome::Compiled { ready: true, .. }),
        "{outcome:?}"
    );
}

/// A kube client answering requests with `responses` in order, recording
/// each request as `(method and uri, body)`. An unscripted request fails.
fn scripted_kube(
    responses: Vec<Value>,
) -> (
    kube::Client,
    tokio::sync::mpsc::UnboundedReceiver<(String, Value)>,
) {
    type Body = kube::client::Body;
    let (service, mut handle) =
        tower_test::mock::pair::<http::Request<Body>, http::Response<Body>>();
    handle.allow(16);
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut responses = responses.into_iter();
        while let Some((request, send)) = handle.next_request().await {
            let line = format!("{} {}", request.method(), request.uri());
            let body = request.into_body().collect_bytes().await.unwrap();
            let body = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let _ = tx.send((line, body));
            let Some(response) = responses.next() else {
                continue;
            };
            // A scripted API error answers with its own status code.
            let status = match response["kind"] == "Status" {
                true => response["code"].as_u64().unwrap() as u16,
                false => 200,
            };
            send.send_response(
                http::Response::builder()
                    .status(status)
                    .body(Body::from(serde_json::to_vec(&response).unwrap()))
                    .unwrap(),
            );
        }
    });
    (kube::Client::new(service, "default"), rx)
}

/// The E2E C-R3 regression: a new Org generation recompiles the org's
/// agents, so narrowing `spec.secrets.openbaoPath` away from a ready
/// agent's grant secret patches that agent `Ready=False` with
/// `SecretOutsideOrg` instead of leaving it ready until the mint refuses it.
#[tokio::test]
async fn an_org_change_recompiles_its_agents() {
    for scope in 0..3 {
        let git_scope = scope == 1;
        let external_scope = scope == 2;
        let store = fresh_store().await;
        let config = open_config();
        let labels = BTreeMap::from([(INSTANCE_LABEL.to_owned(), config.instance.clone())]);
        let mut conn = store.engine_conn().await.unwrap();
        daimyo_store::orgs::upsert(
            &mut conn,
            org().as_str(),
            &json!({"secrets": {"openbaoPath": "orgs/seven30"},
                "externalAgents": {"allowedHosts": ["allowed.example"]}}),
            1,
        )
        .await
        .unwrap();
        drop(conn);

        // Generation 1 compiles with unrestricted git and an in-scope secret.
        let mut spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
        if external_scope {
            spec.trust = daimyo_types::crd::AgentTrust::External;
        }
        spec.grants = vec![if git_scope {
            git_grant("so/sub/*")
        } else if external_scope {
            serde_json::from_value(
                json!({"name":"public", "mcp":{"url":"https://allowed.example/mcp"}}),
            )
            .unwrap()
        } else {
            http_secret_grant("orgs/seven30/gitlab")
        }];
        let (outcome, conditions) = reconcile_agent(
            &store,
            &InMemorySchemas::new(),
            &org(),
            &agent_name(),
            1,
            &spec,
            Some(&bundle(&[(1, json!({"prompt": "hi"}))])),
            &config,
        )
        .await
        .expect("reconcile");
        assert!(
            matches!(outcome, ReconcileOutcome::Compiled { ready: true, .. }),
            "{outcome:?}"
        );
        let mut live = Agent::new(agent_name().as_str(), spec);
        live.metadata.namespace = Some("org-seven30".to_owned());
        live.metadata.uid = Some("agent-uid".to_owned());
        live.metadata.generation = Some(1);
        live.metadata.resource_version = Some("1".to_owned());
        live.metadata.labels = Some(labels.clone());
        live.status = Some(Status { conditions });

        // Generation 2 narrows the relevant org-wide grant scope.
        let mut changed: Org = serde_json::from_value(json!({
            "apiVersion": "daimyo.shdr.ch/v1alpha1",
            "kind": "Org",
            "metadata": {"name": org().as_str(), "uid": "org-uid", "generation": 2},
            "spec": {
                "issuers": [],
                "namespaces": {"config": "org-seven30", "tasks": "seven30-tasks"},
                "storage": {"bucket": "daimyo"},
                "secrets": {"openbaoPath": if git_scope {"orgs/seven30"} else {"orgs/other"}},
                "git": {"allowedRepos": ["other/*"]},
            },
        }))
        .expect("org");
        changed.metadata.labels = Some(labels);
        let agents = json!({
            "apiVersion": "daimyo.shdr.ch/v1alpha1",
            "kind": "AgentList",
            "metadata": {"resourceVersion": "2"},
            "items": [&live],
        });
        let (client, mut requests) = scripted_kube(vec![
            agents,
            serde_json::to_value(&live).unwrap(),
            serde_json::to_value(&live).unwrap(),
            json!({"apiVersion": "daimyo.shdr.ch/v1alpha1", "kind": "ScheduleList", "metadata": {}, "items": []}),
            serde_json::to_value(&changed).unwrap(),
        ]);
        apply_org(&store, client, &changed, &config)
            .await
            .expect("org applied");

        let (list, _) = requests.recv().await.unwrap();
        assert!(
            list.starts_with("GET /apis/daimyo.shdr.ch/v1alpha1/namespaces/org-seven30/agents?")
                && list.contains("labelSelector="),
            "{list}"
        );
        let (get, _) = requests.recv().await.unwrap();
        assert!(get.starts_with("GET "), "{get}");
        let (patch, body) = requests.recv().await.unwrap();
        assert!(
            patch.starts_with(
                "PATCH /apis/daimyo.shdr.ch/v1alpha1/namespaces/org-seven30/agents/echo/status?"
            ),
            "{patch}"
        );
        let ready = body["status"]["conditions"]
            .as_array()
            .and_then(|conditions| conditions.iter().find(|c| c["type"] == "Ready"))
            .unwrap_or_else(|| panic!("a Ready condition in {body}"));
        assert_eq!(ready["status"], "False", "{body}");
        assert_eq!(
            ready["reason"],
            if external_scope {
                reason::EXTERNAL_AGENT_GRANT_DENIED
            } else if git_scope {
                reason::GIT_GRANT_INVALID
            } else {
                reason::SECRET_OUTSIDE_ORG
            },
            "{body}"
        );
        let (schedule_list, _) = requests.recv().await.unwrap();
        assert!(
            schedule_list
                .starts_with("GET /apis/daimyo.shdr.ch/v1alpha1/namespaces/org-seven30/schedules?"),
            "{schedule_list}"
        );
        let (org_patch, _) = requests.recv().await.unwrap();
        assert!(
            org_patch.starts_with("PATCH /apis/daimyo.shdr.ch/v1alpha1/orgs/seven30/status?"),
            "{org_patch}"
        );
    }
}

#[tokio::test]
async fn org_tool_policy_conditions_validate_when_and_auto_shape() {
    let store = fresh_store().await;
    let config = open_config();
    for (entry, expected_status, expected_reason) in [
        (
            json!({"name": "m2/a_ok", "policy": "auto", "when": "args.text =="}),
            "False",
            reason::TOOL_POLICY_INVALID,
        ),
        (
            json!({"name": "m2/a_ok", "policy": "auto"}),
            "False",
            reason::TOOL_POLICY_INVALID,
        ),
        (
            json!({"name": "m2/a_ok", "policy": "auto", "when": "args.text == 'block' ? 'deny' : 'allow'"}),
            "True",
            "Valid",
        ),
    ] {
        let org: Org = serde_json::from_value(json!({
            "apiVersion": "daimyo.shdr.ch/v1alpha1",
            "kind": "Org",
            "metadata": {"name": "seven30", "uid": "org-uid", "generation": 1},
            "spec": {
                "issuers": [],
                "namespaces": {"config": "org-seven30", "tasks": "seven30-tasks"},
                "storage": {"bucket": "daimyo"},
                "secrets": {"openbaoPath": "orgs/seven30"},
                "toolPolicies": [entry],
            },
        }))
        .unwrap();
        let (client, mut requests) = scripted_kube(vec![
            json!({"apiVersion": "daimyo.shdr.ch/v1alpha1", "kind": "AgentList", "metadata": {}, "items": []}),
            serde_json::to_value(&org).unwrap(),
        ]);
        apply_org(&store, client, &org, &config).await.unwrap();
        let (list, _) = requests.recv().await.unwrap();
        assert!(list.starts_with("GET "), "{list}");
        let (patch, body) = requests.recv().await.unwrap();
        assert!(
            patch.starts_with("PATCH /apis/daimyo.shdr.ch/v1alpha1/orgs/seven30/status?"),
            "{patch}"
        );
        let ready = body["status"]["conditions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|condition| condition["type"] == "Ready")
            .unwrap();
        assert_eq!(ready["status"], expected_status, "{body}");
        assert_eq!(ready["reason"], expected_reason, "{body}");
        if expected_status == "False" {
            assert!(
                ready["message"]
                    .as_str()
                    .unwrap()
                    .contains("toolPolicies[0]"),
                "{body}"
            );
        }
    }
}

#[tokio::test]
async fn the_built_in_runner_is_ready_without_an_attestation() {
    let store = fresh_store().await;
    let image = format!("registry.example/daimyo-harness-workflow-runner@{DIGEST}");
    daimyo_config::ensure_runner(
        &store,
        &org(),
        &image,
        std::time::Duration::from_secs(8 * 3600),
    )
    .await
    .expect("the runner mirrors");
    let mut tx = store.engine_tx().await.unwrap();
    let resolved = resolve_endpoint(
        &mut tx,
        org().as_str(),
        daimyo_config::RUNNER_AGENT,
        "stable",
        &mut StdRng::seed_from_u64(1),
    )
    .await
    .expect("the stable runner resolves");
    let row = daimyo_store::revisions::get(
        &mut tx,
        org().as_str(),
        daimyo_config::RUNNER_AGENT,
        resolved.as_str(),
    )
    .await
    .unwrap()
    .expect("revision stored");
    assert!(
        row.ready,
        "the server owns the runner image: no attestation gate"
    );
    let compiled: daimyo_config::CompiledRevision = serde_json::from_value(row.compiled).unwrap();
    assert_eq!(compiled.image, image);
    assert!(compiled.harness.is_none());
    assert!(compiled.grants.is_empty(), "the runner needs no grant");
    let names: Vec<&str> = compiled
        .operations
        .iter()
        .map(|operation| operation.name.as_str())
        .collect();
    assert_eq!(names, ["job"]);
}

#[tokio::test]
async fn an_agent_may_not_take_the_built_in_runner_name() {
    let store = fresh_store().await;
    let image = format!("registry.example/echo@{DIGEST}");
    let runner = AgentName::new(daimyo_config::RUNNER_AGENT).unwrap();
    let (outcome, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &runner,
        1,
        &agent(&image, 1),
        None,
        &open_config(),
    )
    .await
    .expect("reconcile");
    assert_eq!(outcome, ReconcileOutcome::Reserved);
    assert!(
        conditions.iter().any(|condition| {
            condition.r#type == "Ready"
                && condition.status == "False"
                && condition.reason == reason::RESERVED_AGENT_NAME
        }),
        "{conditions:?}"
    );
    let mut tx = store.engine_tx().await.unwrap();
    assert!(
        daimyo_store::agents::get(&mut tx, org().as_str(), daimyo_config::RUNNER_AGENT)
            .await
            .unwrap()
            .is_none(),
        "nothing is mirrored under the reserved name"
    );
}

#[tokio::test]
async fn a_runner_image_that_is_not_a_digest_is_refused() {
    let store = fresh_store().await;
    let error = daimyo_config::ensure_runner(
        &store,
        &org(),
        "registry.example/runner:latest",
        std::time::Duration::from_secs(8 * 3600),
    )
    .await
    .expect_err("a tag is not a pinned image");
    assert!(
        matches!(
            &error,
            daimyo_config::ControllerError::PlatformNotReady(why) if why.contains("sha256")
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_mount_of_another_projects_store_is_not_ready() {
    let store = fresh_store().await;
    let mut tx = store.engine_tx().await.unwrap();
    for (name, project) in [("board", "harbor"), ("notes", "marrow")] {
        daimyo_store::memory::insert_store(
            &mut tx,
            org().as_str(),
            &daimyo_store::memory::NewStore {
                owner: String::new(),
                name: name.to_owned(),
                project: project.to_owned(),
                description: None,
                search: false,
                upkeep: serde_json::json!({}),
                created_by: "user:ada".to_owned(),
            },
        )
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();

    // A store is project-scoped: `board` belongs to harbor, so an agent in
    // marrow may not mount it, while its own `notes` mounts cleanly (§11c.3).
    let mut echo = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    echo.config = None;
    echo.memory = ["board", "notes"]
        .into_iter()
        .map(|store| daimyo_types::memory::MemoryMount {
            store: store.to_owned(),
            ..Default::default()
        })
        .collect();
    let (_, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &agent_name(),
        1,
        &echo,
        None,
        &open_config(),
    )
    .await
    .expect("reconcile");
    let refused: Vec<&str> = conditions
        .iter()
        .filter(|condition| {
            condition.r#type == "Ready" && condition.reason == reason::MEMORY_MOUNT_INVALID
        })
        .map(|condition| condition.message.as_str())
        .collect();
    assert_eq!(refused.len(), 1, "{conditions:?}");
    assert!(refused[0].contains("board"), "{refused:?}");
    assert!(
        conditions
            .iter()
            .any(|c| c.r#type == "Ready" && c.status == "False"),
        "{conditions:?}"
    );
}

#[tokio::test]
async fn the_built_in_dreamer_is_ready_on_the_configured_model_without_an_attestation() {
    let store = fresh_store().await;
    let image = format!("registry.example/daimyo-harness-claude-code@{DIGEST}");
    daimyo_config::ensure_dreamer(&store, &org(), &image, "moira/flash", 0.25)
        .await
        .expect("the dreamer mirrors");
    let mut tx = store.engine_tx().await.unwrap();
    let resolved = resolve_endpoint(
        &mut tx,
        org().as_str(),
        daimyo_config::DREAMER_AGENT,
        "stable",
        &mut StdRng::seed_from_u64(1),
    )
    .await
    .expect("the stable dreamer resolves");
    let row = daimyo_store::revisions::get(
        &mut tx,
        org().as_str(),
        daimyo_config::DREAMER_AGENT,
        resolved.as_str(),
    )
    .await
    .unwrap()
    .expect("revision stored");
    assert!(
        row.ready,
        "the server owns the dreamer image: no attestation gate"
    );
    let compiled: daimyo_config::CompiledRevision = serde_json::from_value(row.compiled).unwrap();
    assert_eq!(compiled.image, image);
    assert!(compiled.harness.is_some(), "a claude-code harness");
    let models: Vec<&daimyo_types::crd::ModelGrant> = compiled
        .grants
        .iter()
        .filter_map(|grant| grant.model.as_ref())
        .collect();
    assert_eq!(models.len(), 1, "{:?}", compiled.grants);
    assert_eq!(models[0].models, ["moira/flash"]);
    assert_eq!(models[0].budget_usd, Some(0.25));
}

#[tokio::test]
async fn an_agent_may_not_take_the_built_in_dreamer_name() {
    let store = fresh_store().await;
    let image = format!("registry.example/echo@{DIGEST}");
    let dreamer = AgentName::new(daimyo_config::DREAMER_AGENT).unwrap();
    let (outcome, conditions) = reconcile_agent(
        &store,
        &InMemorySchemas::new(),
        &org(),
        &dreamer,
        1,
        &agent(&image, 1),
        None,
        &open_config(),
    )
    .await
    .expect("reconcile");
    assert_eq!(outcome, ReconcileOutcome::Reserved);
    assert!(
        conditions.iter().any(|condition| {
            condition.r#type == "Ready"
                && condition.status == "False"
                && condition.reason == reason::RESERVED_AGENT_NAME
        }),
        "{conditions:?}"
    );
}

fn live_schedule(uid: &str, instance: &str) -> daimyo_types::crd::Schedule {
    serde_json::from_value(json!({
        "apiVersion": "daimyo.shdr.ch/v1alpha1", "kind": "Schedule",
        "metadata": {"name": "hourly", "namespace": "org-seven30", "uid": uid,
            "generation": 1, "resourceVersion": "1",
            "labels": {"daimyo.shdr.ch/instance": instance}},
        "spec": {"project": "marrow", "target": {"agent": "echo", "operation": "ask"},
            "cron": "0 * * * *"}
    }))
    .unwrap()
}

#[tokio::test]
async fn schedule_apply_rechecks_live_uid_and_installation_before_mirroring() {
    for (uid, instance) in [("uid-new", "daimyo"), ("uid-old", "another-install")] {
        let store = fresh_store().await;
        let cached = live_schedule("uid-old", "daimyo");
        let live = live_schedule(uid, instance);
        let (client, mut requests) = scripted_kube(vec![serde_json::to_value(live).unwrap()]);
        let settled = daimyo_config::apply_schedule(&store, client, &cached)
            .await
            .unwrap();
        assert_eq!(settled, daimyo_config::Settled::Done);
        let (get, _) = requests.recv().await.unwrap();
        assert!(
            get.starts_with(
                "GET /apis/daimyo.shdr.ch/v1alpha1/namespaces/org-seven30/schedules/hourly"
            ),
            "{get}"
        );
        assert!(
            requests.try_recv().is_err(),
            "a stale object must not patch the replacement"
        );
        let mut tx = store.engine_tx().await.unwrap();
        assert!(
            daimyo_store::schedules::list_resource_keys(&mut tx)
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[tokio::test]
async fn schedule_apply_replaces_a_missed_uid_and_patches_target_status() {
    let store = fresh_store().await;
    let old = live_schedule("uid-old", "daimyo");
    daimyo_config::reconcile_schedule(&store, &org(), &old, chrono::Utc::now())
        .await
        .unwrap();
    let current = live_schedule("uid-new", "daimyo");
    let (client, mut requests) = scripted_kube(vec![
        serde_json::to_value(&current).unwrap(),
        serde_json::to_value(&current).unwrap(),
    ]);
    assert_eq!(
        daimyo_config::apply_schedule(&store, client, &current)
            .await
            .unwrap(),
        daimyo_config::Settled::Waiting
    );
    requests.recv().await.unwrap();
    let (patch, body) = requests.recv().await.unwrap();
    assert!(
        patch.starts_with(
            "PATCH /apis/daimyo.shdr.ch/v1alpha1/namespaces/org-seven30/schedules/hourly/status?"
        ),
        "{patch}"
    );
    assert_eq!(body["metadata"]["uid"], "uid-new");
    assert_eq!(body["metadata"]["resourceVersion"], "1");
    let ready = body["status"]["conditions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|condition| condition["type"] == "Ready")
        .unwrap();
    assert_eq!(ready["status"], "False");
    assert_eq!(ready["reason"], daimyo_config::TARGET_NOT_FOUND);
    let mut tx = store.engine_tx().await.unwrap();
    let row = daimyo_store::schedules::get(&mut tx, org().as_str(), "agent", "echo", "hourly")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.resource_uid.as_deref(), Some("uid-new"));
    assert!(!row.target_ready);
}

#[tokio::test]
async fn schedule_invalid_recreation_cannot_leave_the_previous_uid_firing() {
    let store = fresh_store().await;
    let old = live_schedule("uid-old", "daimyo");
    daimyo_config::reconcile_schedule(&store, &org(), &old, chrono::Utc::now())
        .await
        .unwrap();
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::schedules::set_target_ready(&mut tx, org().as_str(), "hourly", "uid-old", true)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let mut current = live_schedule("uid-new", "daimyo");
    current.spec.cron = "invalid".into();
    let (client, mut requests) = scripted_kube(vec![
        serde_json::to_value(&current).unwrap(),
        serde_json::to_value(&current).unwrap(),
    ]);
    assert_eq!(
        daimyo_config::apply_schedule(&store, client, &current)
            .await
            .unwrap(),
        daimyo_config::Settled::Done
    );
    requests.recv().await.unwrap();
    let (_, body) = requests.recv().await.unwrap();
    assert!(
        body["status"]["conditions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|condition| condition["reason"] == daimyo_config::SCHEDULE_INVALID)
    );
    let mut tx = store.engine_tx().await.unwrap();
    assert!(
        daimyo_store::schedules::get(&mut tx, org().as_str(), "agent", "echo", "hourly")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        daimyo_store::schedules::claim_due(
            &mut tx,
            chrono::Utc::now() + chrono::Duration::days(1),
            10
        )
        .await
        .unwrap()
        .is_empty()
    );
}

#[tokio::test]
async fn schedule_apply_waits_for_definition_lock_before_reading_live_identity() {
    let store = fresh_store().await;
    let current = live_schedule("uid-current", "daimyo");
    daimyo_config::reconcile_schedule(&store, &org(), &current, chrono::Utc::now())
        .await
        .unwrap();
    let mut deleting = store.engine_tx().await.unwrap();
    daimyo_store::schedules::lock_config(&mut deleting, org().as_str())
        .await
        .unwrap();
    let (client, mut requests) = scripted_kube(vec![serde_json::to_value(&current).unwrap()]);
    let applying_store = store.share();
    let application = tokio::spawn(async move {
        daimyo_config::apply_schedule(
            &applying_store,
            client,
            &live_schedule("uid-stale", "daimyo"),
        )
        .await
        .unwrap()
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), requests.recv())
            .await
            .is_err(),
        "the authoritative live GET must wait behind definition deletion/recreation"
    );
    deleting.commit().await.unwrap();
    assert_eq!(application.await.unwrap(), daimyo_config::Settled::Done);
    let (get, _) = requests.recv().await.unwrap();
    assert!(get.starts_with("GET "));
    assert!(
        requests.try_recv().is_err(),
        "a stale incarnation cannot patch current status"
    );
    let mut tx = store.engine_tx().await.unwrap();
    assert_eq!(
        daimyo_store::schedules::get(&mut tx, org().as_str(), "agent", "echo", "hourly")
            .await
            .unwrap()
            .unwrap()
            .resource_uid
            .as_deref(),
        Some("uid-current")
    );
}

#[tokio::test]
async fn agent_target_refresh_updates_only_affected_installation_schedules() {
    let store = fresh_store().await;
    let current = live_schedule("uid-current", "daimyo");
    daimyo_config::reconcile_schedule(&store, &org(), &current, chrono::Utc::now())
        .await
        .unwrap();
    let mut tx = store.engine_tx().await.unwrap();
    daimyo_store::schedules::set_target_ready(
        &mut tx,
        org().as_str(),
        "hourly",
        "uid-current",
        true,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let mut unrelated = live_schedule("uid-other", "daimyo");
    unrelated.metadata.name = Some("unrelated".into());
    unrelated.spec.target.agent = AgentName::new("other-agent").unwrap();
    let foreign = live_schedule("uid-foreign", "other-install");
    let listed = json!({"apiVersion": "daimyo.shdr.ch/v1alpha1", "kind": "ScheduleList",
        "metadata": {"resourceVersion": "2"}, "items": [&current, &unrelated, &foreign]});
    let (client, mut requests) = scripted_kube(vec![
        listed,
        serde_json::to_value(&current).unwrap(),
        serde_json::to_value(&current).unwrap(),
    ]);
    daimyo_config::refresh_agent_schedules(&store, &client, &open_config(), &org(), "echo")
        .await
        .unwrap();
    let (list, _) = requests.recv().await.unwrap();
    assert!(
        list.starts_with("GET /apis/daimyo.shdr.ch/v1alpha1/namespaces/org-seven30/schedules?"),
        "{list}"
    );
    assert!(list.contains("labelSelector="), "{list}");
    let (get, _) = requests.recv().await.unwrap();
    assert!(get.contains("/schedules/hourly"), "{get}");
    let (patch, body) = requests.recv().await.unwrap();
    assert!(patch.contains("/schedules/hourly/status"), "{patch}");
    assert!(
        body["status"]["conditions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|condition| condition["status"] == "False"
                && condition["reason"] == daimyo_config::TARGET_NOT_FOUND)
    );
    assert!(
        requests.try_recv().is_err(),
        "unrelated targets/installations must not reconcile"
    );
    let mut tx = store.engine_tx().await.unwrap();
    assert!(
        !daimyo_store::schedules::get(&mut tx, org().as_str(), "agent", "echo", "hourly")
            .await
            .unwrap()
            .unwrap()
            .target_ready
    );
}

#[tokio::test]
async fn an_agent_apply_immediately_recovers_its_waiting_schedule() {
    let store = fresh_store().await;
    let current = live_schedule("uid-current", "daimyo");
    daimyo_config::reconcile_schedule(&store, &org(), &current, chrono::Utc::now())
        .await
        .unwrap();
    let mut spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    spec.config = None;
    spec.operations[0].name = OperationName::new("ask").unwrap();
    let mut live_agent = Agent::new("echo", spec);
    live_agent.metadata.namespace = Some("org-seven30".into());
    live_agent.metadata.uid = Some("agent-uid".into());
    live_agent.metadata.generation = Some(1);
    live_agent.metadata.resource_version = Some("1".into());
    let list = json!({"apiVersion": "daimyo.shdr.ch/v1alpha1", "kind": "ScheduleList",
        "metadata": {"resourceVersion": "2"}, "items": [&current]});
    let (client, mut requests) = scripted_kube(vec![
        serde_json::to_value(&live_agent).unwrap(),
        serde_json::to_value(&live_agent).unwrap(),
        list,
        serde_json::to_value(&current).unwrap(),
        serde_json::to_value(&current).unwrap(),
    ]);
    assert_eq!(
        daimyo_config::apply_agent(&store, client, &live_agent, &open_config())
            .await
            .unwrap(),
        daimyo_config::Settled::Done
    );
    let (get, _) = requests.recv().await.unwrap();
    assert!(get.starts_with("GET "), "{get}");
    let (agent_patch, _) = requests.recv().await.unwrap();
    assert!(agent_patch.contains("/agents/echo/status"), "{agent_patch}");
    let (list, _) = requests.recv().await.unwrap();
    assert!(list.contains("/schedules?"), "{list}");
    requests.recv().await.unwrap();
    let (schedule_patch, body) = requests.recv().await.unwrap();
    assert!(
        schedule_patch.contains("/schedules/hourly/status"),
        "{schedule_patch}"
    );
    assert!(
        body["status"]["conditions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|condition| condition["status"] == "True"
                && condition["reason"] == daimyo_config::SCHEDULE_READY)
    );
    let mut tx = store.engine_tx().await.unwrap();
    assert!(
        daimyo_store::schedules::get(&mut tx, org().as_str(), "agent", "echo", "hourly")
            .await
            .unwrap()
            .unwrap()
            .target_ready
    );
}

#[tokio::test]
async fn schedule_recreated_during_status_write_cannot_commit_an_orphan() {
    type Body = kube::client::Body;
    let store = fresh_store().await;
    let current = live_schedule("uid-deleted", "daimyo");
    let response = serde_json::to_value(&current).unwrap();
    let (service, mut handle) =
        tower_test::mock::pair::<http::Request<Body>, http::Response<Body>>();
    handle.allow(2);
    let server = tokio::spawn(async move {
        let (get, send) = handle.next_request().await.unwrap();
        assert_eq!(get.method(), http::Method::GET);
        send.send_response(
            http::Response::builder()
                .status(200)
                .body(Body::from(serde_json::to_vec(&response).unwrap()))
                .unwrap(),
        );
        let (patch, send) = handle.next_request().await.unwrap();
        assert_eq!(patch.method(), http::Method::PATCH);
        let body: Value =
            serde_json::from_slice(&patch.into_body().collect_bytes().await.unwrap()).unwrap();
        assert_eq!(body["metadata"]["uid"], "uid-deleted");
        send.send_response(
            http::Response::builder()
                .status(409)
                .body(Body::from(
                    serde_json::to_vec(
                        &json!({"apiVersion": "v1", "kind": "Status", "status": "Failure",
                "reason": "Conflict", "message": "the schedule was recreated", "code": 409}),
                    )
                    .unwrap(),
                ))
                .unwrap(),
        );
    });
    let result =
        daimyo_config::apply_schedule(&store, kube::Client::new(service, "default"), &current)
            .await;
    assert!(result.is_err(), "a stale status precondition is retryable");
    server.await.unwrap();
    let mut tx = store.engine_tx().await.unwrap();
    assert!(
        daimyo_store::schedules::list_resource_keys(&mut tx)
            .await
            .unwrap()
            .is_empty(),
        "a snapshot invalidated before status write must not commit a firing definition"
    );
}

/// Runners whose report changes under a running controller.
#[derive(Debug, Default)]
struct Runners(std::sync::Mutex<RunnerGitSupport>);

#[async_trait::async_trait]
impl daimyo_config::MoleculeGitSupport for Runners {
    async fn git_support(&self) -> RunnerGitSupport {
        self.0.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn a_molecule_agent_is_ready_only_while_a_runner_enforces_its_git_restrictions() {
    let store = fresh_store().await;
    let mut conn = store.engine_conn().await.unwrap();
    daimyo_store::orgs::upsert(
        &mut conn,
        org().as_str(),
        &json!({"git": {"allowedRepos": ["so/*"]}, "secrets": {"openbaoPath": "orgs/seven30"}}),
        1,
    )
    .await
    .unwrap();
    drop(conn);
    let mut spec = agent("unused", 1);
    spec.image = None;
    spec.operations.clear();
    spec.config = None;
    spec.harness = Some(
        serde_json::from_value(json!({
            "kind": "molecule", "model": "moira/strong", "systemPrompt": "Push.",
            "tools": {"web": false}
        }))
        .unwrap(),
    );
    spec.grants = serde_json::from_value(json!([
        {"name": "models", "model": {"models": ["moira/strong"], "budgetUsd": 5.0}},
        {"name": "repo", "git": {"repo": "so/project", "access": "write", "allowPushOptions": false}}
    ]))
    .unwrap();
    let runners = Arc::new(Runners::default());
    let config = ControllerConfig {
        harness_images: HarnessImages::from([(
            daimyo_types::crd::HarnessKind::Molecule,
            format!("molecule-agent@{DIGEST}"),
        )]),
        molecule_git: runners.clone(),
        ..open_config()
    };
    // The same generation throughout: only the runners change.
    for (reported, ready) in [
        (vec![], false),
        (vec![[GitRestriction::PushOptions].into()], true),
        (vec![[GitRestriction::Refs].into()], false),
    ] {
        *runners.0.lock().unwrap() = RunnerGitSupport(reported);
        let (_, conditions) = reconcile_agent(
            &store,
            &InMemorySchemas::new(),
            &org(),
            &agent_name(),
            1,
            &spec,
            None,
            &config,
        )
        .await
        .unwrap();
        let condition = conditions.iter().find(|c| c.r#type == "Ready").unwrap();
        assert_eq!(condition.status == "True", ready, "{conditions:?}");
        if !ready {
            assert_eq!(condition.reason, reason::GIT_RESTRICTION_UNSUPPORTED);
            assert!(condition.message.ends_with(": allowPushOptions"));
        }
    }
}

fn live_echo(uid: &str, generation: i64, resource_version: &str) -> daimyo_types::crd::Agent {
    let mut spec = agent(&format!("registry.example/echo@{DIGEST}"), 1);
    spec.config = None;
    let mut live = daimyo_types::crd::Agent::new("echo", spec);
    live.metadata.namespace = Some("org-seven30".into());
    live.metadata.uid = Some(uid.into());
    live.metadata.generation = Some(generation);
    live.metadata.resource_version = Some(resource_version.into());
    live
}

fn no_schedules() -> Value {
    json!({"apiVersion": "daimyo.shdr.ch/v1alpha1", "kind": "ScheduleList",
        "metadata": {}, "items": []})
}

fn api_error(code: u16, reason: &str) -> Value {
    json!({"apiVersion": "v1", "kind": "Status", "status": "Failure",
        "reason": reason, "message": reason, "code": code})
}

/// Applies `observed` against an API server answering with `responses`, and
/// returns the body of every status write of an Agent.
async fn agent_writes(
    store: &Store,
    observed: &daimyo_types::crd::Agent,
    responses: Vec<Value>,
) -> Vec<Value> {
    let (client, mut requests) = scripted_kube(responses);
    daimyo_config::apply_agent(store, client, observed, &open_config())
        .await
        .expect("applied");
    let mut writes = Vec::new();
    while let Ok((line, body)) = requests.try_recv() {
        if line.starts_with("PATCH ") && line.contains("/agents/") {
            writes.push(body);
        }
    }
    writes
}

fn compiled(body: &Value) -> &Value {
    let matching: Vec<&Value> = body["status"]["conditions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["type"] == "Compiled")
        .collect();
    assert_eq!(matching.len(), 1, "{body}");
    matching[0]
}

/// `live` as the API server holds it after `write`.
fn written(live: &daimyo_types::crd::Agent, write: &Value) -> daimyo_types::crd::Agent {
    let mut live = live.clone();
    live.status = Some(serde_json::from_value(write["status"].clone()).unwrap());
    live
}

fn json_of(agent: &daimyo_types::crd::Agent) -> Value {
    serde_json::to_value(agent).unwrap()
}

#[tokio::test]
async fn compiled_names_the_generation_it_was_compiled_from() {
    let store = fresh_store().await;
    let first = live_echo("uid-1", 51, "10");
    let writes = agent_writes(
        &store,
        &first,
        vec![json_of(&first), json_of(&first), no_schedules()],
    )
    .await;
    assert_eq!(compiled(&writes[0])["status"], "True");
    assert_eq!(compiled(&writes[0])["observedGeneration"], 51);
    assert_eq!(writes[0]["metadata"]["uid"], "uid-1");
    assert_eq!(writes[0]["metadata"]["resourceVersion"], "10");
    let ready = writes[0]["status"]["conditions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["type"] == "Ready")
        .unwrap();
    assert!(ready.get("observedGeneration").is_none(), "{ready}");

    // A newer generation compiles to the same outcome: only the generation
    // moves, and it is still published.
    let mut next = written(&first, &writes[0]);
    next.metadata.generation = Some(52);
    next.metadata.resource_version = Some("11".into());
    let again = agent_writes(
        &store,
        &next,
        vec![json_of(&next), json_of(&next), no_schedules()],
    )
    .await;
    let (before, after) = (compiled(&writes[0]), compiled(&again[0]));
    assert_eq!(after["observedGeneration"], 52);
    for field in ["status", "reason", "message", "lastTransitionTime"] {
        assert_eq!(before[field], after[field], "{field}");
    }

    // The same observation again writes nothing.
    let settled = written(&next, &again[0]);
    let repeat = agent_writes(&store, &settled, vec![json_of(&settled), no_schedules()]).await;
    assert!(repeat.is_empty(), "{repeat:?}");

    // A lagging read of the older generation is superseded by the stored one.
    let stale = agent_writes(&store, &next, vec![json_of(&first)]).await;
    assert!(stale.is_empty(), "{stale:?}");

    // The observed object was deleted, or replaced under the same name.
    let replaced = json_of(&live_echo("uid-2", 1, "20"));
    let mut deleting = json_of(&next);
    deleting["metadata"]["deletionTimestamp"] = json!("2026-01-01T00:00:00Z");
    for response in [api_error(404, "NotFound"), replaced, deleting] {
        let writes = agent_writes(&store, &next, vec![response]).await;
        assert!(writes.is_empty(), "{writes:?}");
    }
}

#[tokio::test]
async fn a_conflicted_status_write_compiles_the_fresh_agent() {
    let store = fresh_store().await;
    let old = live_echo("uid-1", 1, "10");
    let mut new = live_echo("uid-1", 2, "11");
    new.spec.image = Some("registry.example/echo:latest".into());
    let writes = agent_writes(
        &store,
        &old,
        vec![
            json_of(&old),
            api_error(409, "Conflict"),
            json_of(&new),
            json_of(&new),
            no_schedules(),
        ],
    )
    .await;
    let seen: Vec<_> = writes
        .iter()
        .map(|write| {
            (
                write["metadata"]["resourceVersion"].as_str().unwrap(),
                compiled(write)["observedGeneration"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(seen, [("10", 1), ("11", 2)]);
    assert_eq!(compiled(&writes[0])["status"], "True");
    assert_eq!(compiled(&writes[1])["status"], "False");
}

#[tokio::test]
async fn a_refused_or_undecodable_agent_cannot_keep_a_success() {
    let store = fresh_store().await;
    let good = live_echo("uid-1", 1, "10");
    let writes = agent_writes(
        &store,
        &good,
        vec![json_of(&good), json_of(&good), no_schedules()],
    )
    .await;

    // Generation 2 is refused by compilation.
    let mut refused = written(&good, &writes[0]);
    refused.metadata.generation = Some(2);
    refused.spec.image = Some("registry.example/echo:latest".to_owned());
    let writes = agent_writes(
        &store,
        &refused,
        vec![json_of(&refused), json_of(&refused), no_schedules()],
    )
    .await;
    assert_eq!(compiled(&writes[0])["status"], "False", "{writes:?}");
    assert_eq!(compiled(&writes[0])["observedGeneration"], 2);

    // The live object no longer decodes.
    let mut undecodable = json_of(&written(&good, &writes[0]));
    undecodable["metadata"]["generation"] = json!(3);
    undecodable["spec"] = json!({"newest": true});
    let writes = agent_writes(&store, &good, vec![undecodable.clone(), undecodable]).await;
    assert_eq!(compiled(&writes[0])["status"], "False");
    assert_eq!(compiled(&writes[0])["reason"], reason::INVALID_SPEC);
    assert_eq!(compiled(&writes[0])["observedGeneration"], 3);

    // A reserved name is refused at its own generation.
    let mut reserved = live_echo("uid-r", 4, "30");
    reserved.metadata.name = Some(daimyo_config::RUNNER_AGENT.to_owned());
    let writes = agent_writes(
        &store,
        &reserved,
        vec![json_of(&reserved), json_of(&reserved), no_schedules()],
    )
    .await;
    assert_eq!(compiled(&writes[0])["status"], "False", "{writes:?}");
    assert_eq!(compiled(&writes[0])["observedGeneration"], 4);
}

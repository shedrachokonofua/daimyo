//! Authorization behaviour required by spec §7.4 and plan Task 2.

use std::str::FromStr;

use crate::{Action, Authorizer, AuthzContext, AuthzRequest, Resource};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, TaskId,
};
use daimyo_types::principal::Principal;
use daimyo_types::workload::Workload;

fn org(name: &str) -> OrgName {
    OrgName::new(name).expect("org name")
}

fn project(name: &str) -> ProjectName {
    ProjectName::new(name).expect("project name")
}

fn agent(name: &str) -> AgentName {
    AgentName::new(name).expect("agent name")
}

fn operation(name: &str) -> OperationName {
    OperationName::new(name).expect("operation name")
}

fn task_id() -> TaskId {
    TaskId::new("01J00000000000000000000000").expect("task id")
}

fn session_id() -> SessionId {
    SessionId::new("01J00000000000000000000001").expect("session id")
}

fn user(org_name: &str, id: &str, groups: &[&str]) -> Principal {
    Principal::User {
        org: org(org_name),
        id: id.to_owned(),
        groups: groups.iter().map(|group| (*group).to_owned()).collect(),
    }
}

fn service(org_name: &str, id: &str) -> Principal {
    Principal::Service {
        org: org(org_name),
        id: id.to_owned(),
    }
}

fn task_principal(org_name: &str) -> Principal {
    Principal::Workload {
        trust: Default::default(),
        org: org(org_name),
        project: project("marrow"),
        agent: agent("marrow"),
        workload: Workload::Task(task_id()),
        revision: RevisionId::from_str("r-1").expect("revision"),
        act: None,
        swarm: None,
    }
}

fn session_principal(org_name: &str) -> Principal {
    Principal::Workload {
        trust: Default::default(),
        org: org(org_name),
        project: project("marrow"),
        agent: agent("marrow"),
        workload: Workload::Session(session_id()),
        revision: RevisionId::from_str("r-1").expect("revision"),
        act: None,
        swarm: None,
    }
}

fn operation_resource(org_name: &str, op: &str) -> Resource {
    Resource::Operation {
        org: org(org_name),
        project: project("marrow"),
        agent: agent("marrow"),
        operation: operation(op),
    }
}

fn agent_resource(org_name: &str) -> Resource {
    Resource::Agent {
        org: org(org_name),
        project: project("marrow"),
        agent: agent("marrow"),
    }
}

fn task_resource(org_name: &str, owner: &str) -> Resource {
    Resource::Task {
        org: org(org_name),
        project: project("marrow"),
        agent: agent("marrow"),
        task: task_id(),
        owner: owner.to_owned(),
    }
}

fn request(principal: Principal, action: Action, resource: Resource) -> AuthzRequest {
    AuthzRequest {
        principal,
        action,
        resource,
        context: AuthzContext::default(),
    }
}

#[test]
fn baseline_policies_validate_against_the_full_schema() {
    Authorizer::new(&[]).expect("every baseline policy validates against the full Cedar schema");
}

#[test]
fn baseline_loads_share_the_validated_schema_and_policies() {
    let initial = Authorizer::new(&[]).unwrap();
    let loads: Vec<_> = (0..4)
        .map(|_| std::thread::spawn(|| Authorizer::for_org(&[]).unwrap()))
        .collect();
    for load in loads {
        let next = load.join().unwrap();
        assert!(std::sync::Arc::ptr_eq(&initial.schema, &next.schema));
        assert!(std::sync::Arc::ptr_eq(&initial.policies, &next.policies));
    }
}

#[test]
fn baseline_reuse_keeps_fresh_org_policies_strict_and_isolated() {
    let baseline = Authorizer::new(&[]).unwrap();
    // Unlike invocation, configuration writes need an admin or an org permit.
    let req = request(
        user("personal", "writer", &[]),
        Action::AgentUpdate,
        agent_resource("personal"),
    );
    assert!(!baseline.evaluate(&req).allowed);
    let policies = vec![(
        "update".to_owned(),
        r#"permit(principal is User, action == Action::"agent::update", resource is Agent);"#
            .to_owned(),
    )];
    let permitted = Authorizer::for_org(&policies).unwrap();
    assert!(std::sync::Arc::ptr_eq(&baseline.schema, &permitted.schema));
    assert!(permitted.evaluate(&req).allowed);
    assert!(!Authorizer::for_org(&[]).unwrap().evaluate(&req).allowed);

    let invalid = vec![(
        "invalid".to_owned(),
        "permit(principal is User, action, resource) when { principal.missing };".to_owned(),
    )];
    assert!(matches!(
        Authorizer::new(&invalid),
        Err(crate::AuthzError::Invalid { .. })
    ));
    assert!(matches!(
        Authorizer::for_org(&invalid),
        Err(crate::AuthzError::Invalid { .. })
    ));

    let baseline_id = baseline
        .policies
        .policies()
        .next()
        .unwrap()
        .id()
        .to_string();
    let collision = vec![(
        "collision".to_owned(),
        format!("@id(\"{baseline_id}\") permit(principal, action, resource);"),
    )];
    assert!(matches!(
        Authorizer::new(&collision),
        Err(crate::AuthzError::PolicySet { .. })
    ));
    let ignored = Authorizer::for_org(&collision).unwrap();
    assert!(!ignored.evaluate(&req).allowed);
}

#[test]
fn external_workloads_cannot_escape_own_task_even_with_org_permits() {
    let authz = authorizer(&[("wide", "permit(principal, action, resource);")]);
    let mut principal = task_principal("personal");
    if let Principal::Workload { trust, .. } = &mut principal {
        *trust = daimyo_types::crd::AgentTrust::External;
    }
    assert!(
        authz
            .evaluate(&request(
                principal.clone(),
                Action::TaskRead,
                task_resource("personal", "user:owner")
            ))
            .allowed
    );
    assert!(
        !authz
            .evaluate(&request(
                principal.clone(),
                Action::AgentRead,
                agent_resource("personal")
            ))
            .allowed
    );
    assert!(
        !authz
            .evaluate(&request(
                principal.clone(),
                Action::DatasetRead,
                Resource::Dataset {
                    org: org("personal"),
                    name: "private".into()
                }
            ))
            .allowed
    );
    let mut other = task_resource("personal", "user:owner");
    if let Resource::Task { task, .. } = &mut other {
        *task = TaskId::generate();
    }
    assert!(
        !authz
            .evaluate(&request(principal.clone(), Action::TaskRead, other))
            .allowed
    );
    assert!(
        !authz
            .evaluate(&request(
                principal,
                Action::TaskRead,
                task_resource("elsewhere", "user:owner")
            ))
            .allowed
    );
}

#[test]
fn external_session_scope_requires_server_resolved_active_turn() {
    let authz = authorizer(&[("wide", "permit(principal, action, resource);")]);
    let mut principal = session_principal("personal");
    if let Principal::Workload { trust, .. } = &mut principal {
        *trust = daimyo_types::crd::AgentTrust::External;
    }
    let mut req = request(
        principal,
        Action::TaskRead,
        task_resource("personal", "user:owner"),
    );
    assert!(!authz.evaluate(&req).allowed);
    req.context.external_own_task = Some(task_id());
    assert!(authz.evaluate(&req).allowed);
    req.resource = Resource::Artifact {
        org: org("personal"),
        id: "result".into(),
        task: task_id(),
    };
    req.action = Action::ArtifactWrite;
    assert!(authz.evaluate(&req).allowed);
    req.resource = agent_resource("personal");
    req.action = Action::AgentRead;
    assert!(!authz.evaluate(&req).allowed);
}

fn authorizer(policies: &[(&str, &str)]) -> Authorizer {
    let owned: Vec<(String, String)> = policies
        .iter()
        .map(|(id, text)| ((*id).to_owned(), (*text).to_owned()))
        .collect();
    Authorizer::new(&owned).expect("policies validate")
}

fn workflow_resource(org_name: &str) -> Resource {
    Resource::Workflow {
        org: org(org_name),
        project: project("marrow"),
        workflow: "release".to_owned(),
    }
}

fn bundle_resource(org_name: &str) -> Resource {
    Resource::Bundle {
        org: org(org_name),
        bundle: "skills".to_owned(),
    }
}

fn configuration_writes(org_name: &str) -> Vec<(Action, Resource, &'static str)> {
    let project_resource = Resource::Project {
        org: org(org_name),
        project: project("marrow"),
    };
    vec![
        (
            Action::ProjectCreate,
            project_resource.clone(),
            "baseline-default-project-admin-write",
        ),
        (
            Action::ProjectDelete,
            project_resource,
            "baseline-default-project-admin-write",
        ),
        (
            Action::AgentCreate,
            agent_resource(org_name),
            "baseline-default-agent-admin-write",
        ),
        (
            Action::AgentUpdate,
            agent_resource(org_name),
            "baseline-default-agent-admin-write",
        ),
        (
            Action::AgentDelete,
            agent_resource(org_name),
            "baseline-default-agent-admin-write",
        ),
        (
            Action::WorkflowCreate,
            workflow_resource(org_name),
            "baseline-default-workflow-admin-write",
        ),
        (
            Action::WorkflowUpdate,
            workflow_resource(org_name),
            "baseline-default-workflow-admin-write",
        ),
        (
            Action::WorkflowDelete,
            workflow_resource(org_name),
            "baseline-default-workflow-admin-write",
        ),
        (
            Action::BundleCreate,
            bundle_resource(org_name),
            "baseline-default-bundle-admin-write",
        ),
        (
            Action::BundleUpdate,
            bundle_resource(org_name),
            "baseline-default-bundle-admin-write",
        ),
        (
            Action::BundleDelete,
            bundle_resource(org_name),
            "baseline-default-bundle-admin-write",
        ),
    ]
}

#[test]
fn configuration_writes_default_to_org_admins_only() {
    let authz = authorizer(&[]);
    for (action, resource, policy_id) in configuration_writes("seven30") {
        let allowed = authz.evaluate(&request(
            user("seven30", "shdrch", &["admin"]),
            action,
            resource.clone(),
        ));
        assert!(allowed.allowed, "admin {action}: {allowed:?}");
        assert_eq!(allowed.policy_ids, vec![policy_id.to_owned()]);
        for principal in [
            user("seven30", "shdrch", &[]),
            user("seven30", "shdrch", &["reader"]),
            service("seven30", "ci:seven30/marrow"),
            task_principal("seven30"),
        ] {
            let denied = authz.evaluate(&request(principal, action, resource.clone()));
            assert!(!denied.allowed, "nonadmin {action}: {denied:?}");
            assert!(denied.policy_ids.is_empty());
        }
        let cross_org = authz.evaluate(&request(
            user("attaining", "shdrch", &["admin"]),
            action,
            resource,
        ));
        assert!(
            !cross_org.allowed,
            "cross-org admin {action}: {cross_org:?}"
        );
        assert!(
            cross_org
                .policy_ids
                .iter()
                .any(|id| id == "baseline-org-boundary")
        );
    }
}

#[test]
fn org_policies_can_grant_or_forbid_configuration_writes() {
    let permitting = authorizer(&[("org-writer", "permit(principal, action, resource);")]);
    let forbidding = authorizer(&[("org-no-writes", "forbid(principal, action, resource);")]);
    for (action, resource, _) in configuration_writes("seven30") {
        let allowed = permitting.evaluate(&request(
            user("seven30", "shdrch", &[]),
            action,
            resource.clone(),
        ));
        assert!(allowed.allowed, "explicit writer {action}: {allowed:?}");
        let denied = forbidding.evaluate(&request(
            user("seven30", "shdrch", &["admin"]),
            action,
            resource,
        ));
        assert!(!denied.allowed, "org forbid {action}: {denied:?}");
        assert!(denied.policy_ids.iter().any(|id| id == "org-no-writes#0"));
    }
}

#[test]
fn configuration_write_defaults_leave_agent_reads_unchanged() {
    let authz = authorizer(&[]);
    for groups in [vec![], vec!["admin"], vec!["reader"]] {
        let decision = authz.evaluate(&request(
            user("seven30", "shdrch", &groups),
            Action::AgentRead,
            agent_resource("seven30"),
        ));
        assert!(decision.allowed);
        assert_eq!(
            decision.policy_ids,
            vec!["baseline-default-agent-read".to_owned()]
        );
    }
}

#[test]
fn configuration_write_actions_have_stable_wire_names() {
    for (action, name) in [
        (Action::ProjectCreate, "project::create"),
        (Action::ProjectDelete, "project::delete"),
        (Action::AgentCreate, "agent::create"),
        (Action::AgentUpdate, "agent::update"),
        (Action::AgentDelete, "agent::delete"),
        (Action::WorkflowCreate, "workflow::create"),
        (Action::WorkflowUpdate, "workflow::update"),
        (Action::WorkflowDelete, "workflow::delete"),
        (Action::BundleRead, "bundle::read"),
        (Action::BundleCreate, "bundle::create"),
        (Action::BundleUpdate, "bundle::update"),
        (Action::BundleDelete, "bundle::delete"),
    ] {
        assert_eq!(action.cedar_id(), name);
        assert_eq!(action.to_string(), name);
    }
    assert_eq!(
        bundle_resource("seven30").to_string(),
        "orgs/seven30/bundles/skills"
    );
}

#[test]
fn configuration_write_actions_reject_wrong_resource_types() {
    let authz = authorizer(&[("org-allow-all", "permit(principal, action, resource);")]);
    let project_resource = Resource::Project {
        org: org("seven30"),
        project: project("marrow"),
    };
    for action in [Action::ProjectCreate, Action::ProjectDelete] {
        assert!(
            authz
                .evaluate(&request(
                    user("seven30", "shdrch", &[]),
                    action,
                    project_resource.clone(),
                ))
                .allowed
        );
        assert!(
            !authz
                .evaluate(&request(
                    user("seven30", "shdrch", &[]),
                    action,
                    agent_resource("seven30"),
                ))
                .allowed
        );
    }
    for action in [
        Action::AgentCreate,
        Action::AgentUpdate,
        Action::AgentDelete,
    ] {
        assert!(
            authz
                .evaluate(&request(
                    user("seven30", "shdrch", &[]),
                    action,
                    agent_resource("seven30"),
                ))
                .allowed
        );
        assert!(
            !authz
                .evaluate(&request(
                    user("seven30", "shdrch", &[]),
                    action,
                    project_resource.clone(),
                ))
                .allowed
        );
    }
    for action in [
        Action::WorkflowCreate,
        Action::WorkflowUpdate,
        Action::WorkflowDelete,
    ] {
        assert!(
            authz
                .evaluate(&request(
                    user("seven30", "shdrch", &[]),
                    action,
                    workflow_resource("seven30"),
                ))
                .allowed
        );
        assert!(
            !authz
                .evaluate(&request(
                    user("seven30", "shdrch", &[]),
                    action,
                    bundle_resource("seven30"),
                ))
                .allowed
        );
    }
    for action in [
        Action::BundleRead,
        Action::BundleCreate,
        Action::BundleUpdate,
        Action::BundleDelete,
    ] {
        assert!(
            authz
                .evaluate(&request(
                    user("seven30", "shdrch", &[]),
                    action,
                    bundle_resource("seven30"),
                ))
                .allowed
        );
        assert!(
            !authz
                .evaluate(&request(
                    user("seven30", "shdrch", &[]),
                    action,
                    workflow_resource("seven30"),
                ))
                .allowed
        );
    }
}

#[test]
fn ci_service_policy_can_permit_workflow_and_bundle_writes_in_org_only() {
    let authz = authorizer(&[(
        "ci-deploy",
        r#"
        permit(
            principal == Service::"ci:foundry",
            action in [
                Action::"workflow::create",
                Action::"workflow::update",
                Action::"workflow::delete"
            ],
            resource is Workflow
        );
        permit(
            principal == Service::"ci:foundry",
            action in [
                Action::"bundle::create",
                Action::"bundle::update",
                Action::"bundle::delete"
            ],
            resource is Bundle
        );
        "#,
    )]);
    let ci = service("seven30", "ci:foundry");
    let other_ci = service("seven30", "ci:other");
    for (action, resource, cross_org_resource) in [
        (
            Action::WorkflowCreate,
            workflow_resource("seven30"),
            workflow_resource("attaining"),
        ),
        (
            Action::WorkflowUpdate,
            workflow_resource("seven30"),
            workflow_resource("attaining"),
        ),
        (
            Action::WorkflowDelete,
            workflow_resource("seven30"),
            workflow_resource("attaining"),
        ),
        (
            Action::BundleCreate,
            bundle_resource("seven30"),
            bundle_resource("attaining"),
        ),
        (
            Action::BundleUpdate,
            bundle_resource("seven30"),
            bundle_resource("attaining"),
        ),
        (
            Action::BundleDelete,
            bundle_resource("seven30"),
            bundle_resource("attaining"),
        ),
    ] {
        assert!(
            authz
                .evaluate(&request(ci.clone(), action, resource.clone()))
                .allowed
        );
        assert!(
            !authz
                .evaluate(&request(ci.clone(), action, cross_org_resource))
                .allowed
        );
        assert!(
            !authz
                .evaluate(&request(other_ci.clone(), action, resource.clone()))
                .allowed
        );
        assert!(
            !authz
                .evaluate(&request(task_principal("seven30"), action, resource))
                .allowed
        );
    }
}

#[test]
fn bundle_read_defaults_to_org_users_and_services_and_honors_org_boundary_and_forbid() {
    let authz = authorizer(&[]);
    let bundle = bundle_resource("seven30");
    let other_org = bundle_resource("attaining");

    // Org user and service may read bundles in their own org.
    for principal in [
        user("seven30", "bob", &[]),
        user("seven30", "alice", &["admin"]),
        service("seven30", "ci:foundry"),
    ] {
        let allowed = authz.evaluate(&request(
            principal.clone(),
            Action::BundleRead,
            bundle.clone(),
        ));
        assert!(
            allowed.allowed,
            "{principal:?} must read in-org bundle: {allowed:?}"
        );
        let cross_org = authz.evaluate(&request(principal, Action::BundleRead, other_org.clone()));
        assert!(!cross_org.allowed, "cross-org bundle::read must be denied");
        assert!(
            cross_org
                .policy_ids
                .iter()
                .any(|id| id == "baseline-org-boundary")
        );
    }

    // Tasks get no default bundle::read permit unless an org policy grants it.
    let task_denied = authz.evaluate(&request(
        task_principal("seven30"),
        Action::BundleRead,
        bundle.clone(),
    ));
    assert!(!task_denied.allowed);

    // An org forbid overrides the baseline permit.
    let restricted = authorizer(&[(
        "deny-bundle-read",
        r#"forbid(principal == User::"user:bob", action == Action::"bundle::read", resource is Bundle);"#,
    )]);
    assert!(
        !restricted
            .evaluate(&request(
                user("seven30", "bob", &[]),
                Action::BundleRead,
                bundle.clone(),
            ))
            .allowed
    );
    assert!(
        restricted
            .evaluate(&request(
                user("seven30", "alice", &["admin"]),
                Action::BundleRead,
                bundle,
            ))
            .allowed
    );
}

#[test]
fn cross_org_is_denied_even_when_an_org_policy_permits_it() {
    let authz = authorizer(&[("org-allow-all", r#"permit(principal, action, resource);"#)]);
    let decision = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::AgentInvoke,
        operation_resource("attaining", "say"),
    ));
    assert!(!decision.allowed);
    assert!(
        decision
            .policy_ids
            .iter()
            .any(|id| id == "baseline-org-boundary"),
        "the org boundary must be a determining policy, got {:?}",
        decision.policy_ids
    );
}

#[test]
fn task_principal_cannot_invoke_an_operation_outside_its_calls() {
    let authz = authorizer(&[]);
    let mut req = request(
        task_principal("seven30"),
        Action::AgentInvoke,
        operation_resource("seven30", "say"),
    );
    req.context.calls = vec!["marrow.shape".to_owned()];
    let decision = authz.evaluate(&req);
    assert!(!decision.allowed);
    assert!(
        decision
            .policy_ids
            .iter()
            .any(|id| id == "baseline-task-calls")
    );

    req.context.calls = vec!["marrow.say".to_owned()];
    // A task still needs an org policy to permit the call; the baseline only
    // forbids calls outside the revision. Grant exactly that one action.
    let permitting = authorizer(&[(
        "org-task-invoke",
        r#"permit(principal is Task, action == Action::"agent::invoke", resource is Operation);"#,
    )]);
    let decision = permitting.evaluate(&req);
    assert!(
        decision.allowed,
        "a listed call must be permitted, got {decision:?}"
    );
}

#[test]
fn workload_tokens_cancel_only_their_own_child_tasks() {
    let authz = authorizer(&[]);
    let child = |org_name: &str, owner: &str| Resource::Task {
        org: org(org_name),
        project: project("marrow"),
        agent: agent("marrow"),
        task: TaskId::new("01J00000000000000000000002").unwrap(),
        owner: owner.to_owned(),
    };
    for principal in [task_principal("seven30"), session_principal("seven30")] {
        let owner = principal.sub();
        let allowed = authz.evaluate(&request(
            principal.clone(),
            Action::TaskCancel,
            child("seven30", &owner),
        ));
        assert!(allowed.allowed, "{allowed:?}");
        for (org, other_owner) in [
            ("seven30", "user:shdrch"),
            ("seven30", "task:unrelated"),
            ("other", owner.as_str()),
        ] {
            let denied = authz.evaluate(&request(
                principal.clone(),
                Action::TaskCancel,
                child(org, other_owner),
            ));
            assert!(!denied.allowed, "{denied:?}");
        }
        let forbid = authorizer(&[(
            "no-child-cancel",
            r#"forbid(principal, action == Action::"task::cancel", resource is Task);"#,
        )]);
        let denied = forbid.evaluate(&request(
            principal,
            Action::TaskCancel,
            child("seven30", &owner),
        ));
        assert!(!denied.allowed, "{denied:?}");
    }
}

#[test]
fn org_forbid_overrides_the_default_permit() {
    let authz = authorizer(&[(
        "org-no-cancel",
        r#"forbid(principal, action == Action::"task::cancel", resource is Task);"#,
    )]);
    let decision = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::TaskCancel,
        task_resource("seven30", "user:shdrch"),
    ));
    assert!(!decision.allowed);
    assert!(
        decision.policy_ids.iter().any(|id| id == "org-no-cancel#0"),
        "the org forbid must be determining, got {:?}",
        decision.policy_ids
    );
}

#[test]
fn decision_names_the_determining_policies() {
    let authz = authorizer(&[]);
    let decision = authz.evaluate(&request(
        service("seven30", "ci:seven30/marrow"),
        Action::AgentRead,
        agent_resource("seven30"),
    ));
    assert!(decision.allowed);
    assert_eq!(
        decision.policy_ids,
        vec!["baseline-default-agent-read-service".to_owned()]
    );
}

#[test]
fn annotated_statement_id_is_reported_in_policy_ids() {
    let authz = authorizer(&[(
        "org-extra",
        r#"@id("org-wide-read") permit(principal, action == Action::"task::read", resource);"#,
    )]);
    let decision = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::TaskRead,
        task_resource("seven30", "user:shdrch"),
    ));
    assert!(
        decision.allowed,
        "the org permit must allow, got {decision:?}"
    );
    assert!(
        decision.policy_ids.iter().any(|id| id == "org-wide-read"),
        "the @id must be determining, got {:?}",
        decision.policy_ids
    );
}

#[test]
fn two_bare_statements_both_load_with_indexed_ids() {
    let authz = authorizer(&[(
        "org-extra",
        r#"permit(principal, action == Action::"task::read", resource);
permit(principal, action == Action::"agent::read", resource);"#,
    )]);
    let read = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::TaskRead,
        task_resource("seven30", "user:shdrch"),
    ));
    assert!(read.allowed, "the first statement must allow, got {read:?}");
    assert!(
        read.policy_ids.iter().any(|id| id == "org-extra#0"),
        "the first statement id must be determining, got {:?}",
        read.policy_ids
    );
    let agent = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::AgentRead,
        agent_resource("seven30"),
    ));
    assert!(
        agent.allowed,
        "the second statement must allow, got {agent:?}"
    );
    assert!(
        agent.policy_ids.iter().any(|id| id == "org-extra#1"),
        "the second statement id must be determining, got {:?}",
        agent.policy_ids
    );
}

#[test]
fn users_and_services_get_the_default_permits_inside_their_org() {
    let authz = authorizer(&[]);
    let cases = [
        (
            user("seven30", "shdrch", &[]),
            Action::AgentInvoke,
            operation_resource("seven30", "say"),
        ),
        (
            user("seven30", "shdrch", &[]),
            Action::AgentRead,
            agent_resource("seven30"),
        ),
        (
            user("seven30", "shdrch", &[]),
            Action::TaskRead,
            task_resource("seven30", "user:shdrch"),
        ),
        (
            user("seven30", "shdrch", &[]),
            Action::TaskCancel,
            task_resource("seven30", "user:shdrch"),
        ),
        (
            service("seven30", "ci:seven30/marrow"),
            Action::AgentInvoke,
            operation_resource("seven30", "say"),
        ),
        (
            service("seven30", "ci:seven30/marrow"),
            Action::TaskCancel,
            task_resource("seven30", "ci:seven30/marrow"),
        ),
    ];
    for (principal, action, resource) in cases {
        let decision = authz.evaluate(&request(principal.clone(), action, resource));
        assert!(
            decision.allowed,
            "{principal:?} {action} must be allowed, got {decision:?}"
        );
    }
}

#[test]
fn task_principals_are_not_covered_by_the_default_permits() {
    let authz = authorizer(&[]);
    let decision = authz.evaluate(&request(
        task_principal("seven30"),
        Action::TaskRead,
        task_resource(
            "seven30",
            "task:seven30/marrow/marrow/01J00000000000000000000000",
        ),
    ));
    assert!(!decision.allowed);
    assert!(
        decision.policy_ids.is_empty(),
        "no baseline permit applies to tasks, got {decision:?}"
    );
}

/// A task reading its own record (its token through the implicit API grant)
/// makes the principal and the resource the same `Task` entity with
/// different attributes (the stored record's owner is the submitting user).
/// Cedar rejected that slice as `Duplicate` and the handler panicked.
#[test]
fn a_task_reading_itself_is_decided_without_panicking() {
    let own_record = || {
        request(
            task_principal("seven30"),
            Action::TaskRead,
            task_resource("seven30", "user:shdrch"),
        )
    };
    let denied = authorizer(&[]).evaluate(&own_record());
    assert!(
        !denied.allowed,
        "no baseline permit applies, got {denied:?}"
    );

    let permitting = authorizer(&[(
        "org-task-self-read",
        r#"permit(principal is Task, action == Action::"task::read", resource is Task) when { resource == principal };"#,
    )]);
    let allowed = permitting.evaluate(&own_record());
    assert!(allowed.allowed, "an org permit applies, got {allowed:?}");
}

#[test]
fn ids_with_cedar_metacharacters_are_plain_ids() {
    let authz = authorizer(&[]);
    let decision = authz.evaluate(&request(
        user("seven30", r#"sh"d\rch"#, &[r#"re"viewers"#]),
        Action::TaskRead,
        task_resource("seven30", "user:shdrch"),
    ));
    assert!(decision.allowed, "got {decision:?}");
}

#[test]
fn approval_resolve_requires_an_assignee_match() {
    let authz = authorizer(&[(
        "org-resolve",
        r#"permit(principal, action == Action::"approval::resolve", resource is Approval);"#,
    )]);
    let approval = |assignees: &[&str]| Resource::Approval {
        org: org("seven30"),
        workflow_run: None,
        id: "approval-1".to_owned(),
        assignees: assignees.iter().map(|id| (*id).to_owned()).collect(),
    };

    let by_user = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::ApprovalResolve,
        approval(&["user:shdrch"]),
    ));
    assert!(
        by_user.allowed,
        "the assignee user must resolve, got {by_user:?}"
    );

    let by_group = authz.evaluate(&request(
        user("seven30", "shdrch", &["reviewers"]),
        Action::ApprovalResolve,
        approval(&["reviewers"]),
    ));
    assert!(
        by_group.allowed,
        "a member of an assignee group must resolve, got {by_group:?}"
    );

    let stranger = authz.evaluate(&request(
        user("seven30", "other", &["observers"]),
        Action::ApprovalResolve,
        approval(&["user:shdrch", "reviewers"]),
    ));
    assert!(!stranger.allowed);
    assert!(
        stranger
            .policy_ids
            .iter()
            .any(|id| id == "baseline-approval-assignee")
    );

    let machine = authz.evaluate(&request(
        service("seven30", "ci:seven30/marrow"),
        Action::ApprovalResolve,
        approval(&["ci:seven30/marrow"]),
    ));
    assert!(!machine.allowed, "rule 3 matches users, not services");
}

#[test]
fn unassigned_approval_resolve_is_allowed_by_an_org_permit() {
    let authz = authorizer(&[(
        "org-resolve",
        r#"permit(principal is User, action == Action::"approval::resolve", resource is Approval);"#,
    )]);
    let decision = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::ApprovalResolve,
        Resource::Approval {
            org: org("seven30"),
            workflow_run: None,
            id: "approval-1".to_owned(),
            assignees: vec![],
        },
    ));
    assert!(decision.allowed, "an org permit applies, got {decision:?}");
    assert!(decision.policy_ids.iter().any(|id| id == "org-resolve#0"));
}

#[test]
fn unassigned_approval_resolve_without_an_org_permit_is_denied() {
    let decision = authorizer(&[]).evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::ApprovalResolve,
        Resource::Approval {
            org: org("seven30"),
            workflow_run: None,
            id: "approval-1".to_owned(),
            assignees: vec![],
        },
    ));
    assert!(!decision.allowed, "no org permit applies, got {decision:?}");
    assert!(
        decision.policy_ids.is_empty(),
        "unassigned approvals must default deny, got {decision:?}"
    );
}

#[test]
fn task_principal_writes_artifacts_only_for_itself() {
    let authz = authorizer(&[(
        "org-artifact-write",
        r#"permit(principal is Task, action == Action::"artifact::write", resource is Artifact);"#,
    )]);
    let artifact = |task: &str| Resource::Artifact {
        org: org("seven30"),
        id: "log".to_owned(),
        task: TaskId::new(task).expect("task id"),
    };
    let own = authz.evaluate(&request(
        task_principal("seven30"),
        Action::ArtifactWrite,
        artifact("01J00000000000000000000000"),
    ));
    assert!(
        own.allowed,
        "a task may write its own artifact, got {own:?}"
    );

    let other = authz.evaluate(&request(
        task_principal("seven30"),
        Action::ArtifactWrite,
        artifact("01J00000000000000000000001"),
    ));
    assert!(!other.allowed);
    assert!(
        other
            .policy_ids
            .iter()
            .any(|id| id == "baseline-task-artifacts")
    );
}

#[test]
fn task_principal_sandbox_rules() {
    let authz = authorizer(&[
        (
            "org-sandbox-create",
            r#"permit(principal is Task, action == Action::"sandbox::create", resource is SandboxClass);"#,
        ),
        (
            "org-sandbox-use",
            r#"permit(principal is Task, action == Action::"sandbox::use", resource is Sandbox);"#,
        ),
    ]);
    let class = Resource::SandboxClass {
        org: org("seven30"),
        class: "siege".to_owned(),
    };
    let mut req = request(task_principal("seven30"), Action::SandboxCreate, class);
    req.context.sandboxes = vec!["build".to_owned()];
    let denied = authz.evaluate(&req);
    assert!(!denied.allowed);
    assert!(
        denied
            .policy_ids
            .iter()
            .any(|id| id == "baseline-task-sandboxes")
    );

    req.context.sandboxes = vec!["siege".to_owned()];
    let allowed = authz.evaluate(&req);
    assert!(
        allowed.allowed,
        "a listed sandbox class must be creatable, got {allowed:?}"
    );

    let sandbox = |owner: &str| Resource::Sandbox {
        org: org("seven30"),
        id: "sb-1".to_owned(),
        owner: owner.to_owned(),
        class: "siege".to_owned(),
        swarm: None,
        swarm_members: Vec::new(),
    };
    // A task-owned sandbox records the bare task id as its owner.
    let own = authz.evaluate(&request(
        task_principal("seven30"),
        Action::SandboxUse,
        sandbox("01J00000000000000000000000"),
    ));
    assert!(own.allowed, "a task may use its own sandbox, got {own:?}");
    for owner in [
        "01J00000000000000000000009",
        "task:seven30/marrow/marrow/01J00000000000000000000000",
        "user:shdrch",
    ] {
        let foreign = authz.evaluate(&request(
            task_principal("seven30"),
            Action::SandboxUse,
            sandbox(owner),
        ));
        assert!(!foreign.allowed, "owner {owner} must be refused");
    }
}

#[test]
fn a_policy_that_does_not_match_the_schema_is_rejected() {
    let err = Authorizer::new(&[(
        "org-bad".to_owned(),
        r#"permit(principal is NoSuch, action, resource);"#.to_owned(),
    )]);
    assert!(
        err.is_err(),
        "an unknown principal type must fail validation"
    );
}

#[test]
fn org_services_may_write_attestations_but_tasks_may_not() {
    let authz = authorizer(&[]);
    let org_resource = Resource::Org {
        org: org("seven30"),
    };
    let user_decision = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::AttestationWrite,
        org_resource.clone(),
    ));
    assert!(
        user_decision.allowed,
        "users may attest, got {user_decision:?}"
    );
    let service_decision = authz.evaluate(&request(
        service("seven30", "ci:seven30/marrow"),
        Action::AttestationWrite,
        org_resource.clone(),
    ));
    assert!(
        service_decision.allowed,
        "services may attest, got {service_decision:?}"
    );
    let task_decision = authz.evaluate(&request(
        task_principal("seven30"),
        Action::AttestationWrite,
        org_resource,
    ));
    assert!(
        !task_decision.allowed,
        "tasks may not attest, got {task_decision:?}"
    );
    let cross_org = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::AttestationWrite,
        Resource::Org {
            org: org("attaining"),
        },
    ));
    assert!(
        !cross_org.allowed,
        "attestations stay in-org, got {cross_org:?}"
    );
}

fn session_resource(org_name: &str, owner: &str, call: &str) -> Resource {
    Resource::Session {
        org: org(org_name),
        project: project("marrow"),
        agent: agent("marrow"),
        session: session_id(),
        owner: owner.to_owned(),
        call: call.to_owned(),
    }
}

#[test]
fn session_create_follows_agent_invoke_defaults() {
    let authz = authorizer(&[]);
    let user_create = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::SessionCreate,
        operation_resource("seven30", "say"),
    ));
    assert!(
        user_create.allowed,
        "users may create sessions, got {user_create:?}"
    );
    assert_eq!(
        user_create.policy_ids,
        vec!["baseline-default-session-create".to_owned()]
    );

    let service_create = authz.evaluate(&request(
        service("seven30", "ci:seven30/marrow"),
        Action::SessionCreate,
        operation_resource("seven30", "say"),
    ));
    assert!(
        service_create.allowed,
        "services may create sessions, got {service_create:?}"
    );

    let task_create = authz.evaluate(&request(
        task_principal("seven30"),
        Action::SessionCreate,
        operation_resource("seven30", "say"),
    ));
    assert!(
        !task_create.allowed,
        "tasks get no default create permit, got {task_create:?}"
    );

    let cross_org = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::SessionCreate,
        operation_resource("attaining", "say"),
    ));
    assert!(
        !cross_org.allowed,
        "session creation stays in-org, got {cross_org:?}"
    );
}

#[test]
fn task_principal_creates_sessions_only_on_agents_in_calls() {
    let authz = authorizer(&[]);
    for op in ["say", "shape"] {
        let mut req = request(
            task_principal("seven30"),
            Action::SessionCreate,
            operation_resource("seven30", op),
        );
        req.context.calls = vec!["marrow.say".to_owned()];
        let decision = authz.evaluate(&req);
        match op {
            "say" => assert!(
                decision.policy_ids.is_empty(),
                "a listed call is not forbidden, got {decision:?}"
            ),
            _ => {
                assert!(!decision.allowed);
                assert!(
                    decision
                        .policy_ids
                        .iter()
                        .any(|id| id == "baseline-task-session-create")
                );
            }
        }
    }

    let permitting = authorizer(&[(
        "org-task-session-create",
        r#"permit(principal is Task, action == Action::"session::create", resource is Operation);"#,
    )]);
    let mut req = request(
        task_principal("seven30"),
        Action::SessionCreate,
        operation_resource("seven30", "say"),
    );
    req.context.calls = vec!["marrow.say".to_owned()];
    let decision = permitting.evaluate(&req);
    assert!(
        decision.allowed,
        "a listed call must be creatable, got {decision:?}"
    );
}

#[test]
fn session_use_read_close_are_owner_only() {
    let authz = authorizer(&[(
        "org-widen-sessions",
        r#"permit(principal, action in [Action::"session::use", Action::"session::read", Action::"session::close", Action::"session::rewind"], resource is Session);"#,
    )]);
    let mine = || session_resource("seven30", "user:shdrch", "marrow.say");
    for action in [
        Action::SessionUse,
        Action::SessionRead,
        Action::SessionClose,
    ] {
        let owner =
            authorizer(&[]).evaluate(&request(user("seven30", "shdrch", &[]), action, mine()));
        assert!(owner.allowed, "the owner may {action}, got {owner:?}");
        assert!(
            owner
                .policy_ids
                .iter()
                .any(|id| id == "baseline-default-session-owner")
        );

        let stranger =
            authorizer(&[]).evaluate(&request(user("seven30", "other", &[]), action, mine()));
        assert!(
            !stranger.allowed,
            "a non-owner may not {action} by default, got {stranger:?}"
        );

        let widened = authz.evaluate(&request(user("seven30", "other", &[]), action, mine()));
        assert!(
            widened.allowed,
            "an org policy may widen session access, got {widened:?}"
        );

        let cross_org = authorizer(&[]).evaluate(&request(
            user("seven30", "shdrch", &[]),
            action,
            session_resource("attaining", "user:shdrch", "marrow.say"),
        ));
        assert!(
            !cross_org.allowed,
            "sessions stay in-org even for the owner, got {cross_org:?}"
        );
    }
}

#[test]
fn org_admins_may_read_but_not_drive_any_session_in_their_org() {
    let authz = authorizer(&[]);
    let admin = || user("seven30", "operator", &["admin"]);
    let members = || session_resource("seven30", "service:cicada", "marrow.say");

    let read = authz.evaluate(&request(admin(), Action::SessionRead, members()));
    assert!(read.allowed, "an org admin may read, got {read:?}");
    assert_eq!(
        read.policy_ids,
        vec!["baseline-session-admin-read".to_owned()]
    );

    for action in [
        Action::SessionUse,
        Action::SessionClose,
        Action::SessionRewind,
    ] {
        let denied = authz.evaluate(&request(admin(), action, members()));
        assert!(
            !denied.allowed,
            "an org admin may not {action} another's session, got {denied:?}"
        );
    }

    let cross_org = authz.evaluate(&request(
        admin(),
        Action::SessionRead,
        session_resource("attaining", "service:cicada", "marrow.say"),
    ));
    assert!(
        !cross_org.allowed,
        "an admin may not read another org's sessions, got {cross_org:?}"
    );

    let other_admin = authz.evaluate(&request(
        user("attaining", "operator", &["admin"]),
        Action::SessionRead,
        members(),
    ));
    assert!(
        !other_admin.allowed,
        "another org's admin may not read, got {other_admin:?}"
    );

    for groups in [&[][..], &["developers"][..]] {
        let non_admin = authz.evaluate(&request(
            user("seven30", "other", groups),
            Action::SessionRead,
            members(),
        ));
        assert!(
            !non_admin.allowed,
            "a non-admin user may not read others' sessions ({groups:?}), got {non_admin:?}"
        );
    }

    let service_reader = authz.evaluate(&request(
        service("seven30", "ci:seven30/marrow"),
        Action::SessionRead,
        members(),
    ));
    assert!(
        !service_reader.allowed,
        "services get no admin read, got {service_reader:?}"
    );
}

fn schedule_workflow_resource(workflow: &str) -> Resource {
    Resource::Workflow {
        org: org("seven30"),
        project: project("marrow"),
        workflow: workflow.to_owned(),
    }
}

fn schedule_run_resource(owner: &str) -> Resource {
    Resource::WorkflowRun {
        org: org("seven30"),
        project: project("marrow"),
        workflow: "every-min".to_owned(),
        id: "01J00000000000000000000001".to_owned(),
        owner: owner.to_owned(),
    }
}

#[test]
fn a_workflow_schedule_starts_and_reads_only_its_own_workflow() {
    let own = "schedule:seven30/workflow/every-min/tick";
    let authz = authorizer(&[]);
    for action in [Action::WorkflowStart, Action::WorkflowRead] {
        let decision = authz.evaluate(&request(
            service("seven30", own),
            action,
            schedule_workflow_resource("every-min"),
        ));
        assert!(
            decision.allowed,
            "a schedule may {action} its own workflow, got {decision:?}"
        );
        assert!(
            decision
                .policy_ids
                .iter()
                .any(|id| id == "baseline-workflow-schedule-start"),
            "the schedule permit must determine the decision, got {:?}",
            decision.policy_ids
        );
        let other = authz.evaluate(&request(
            service("seven30", own),
            action,
            schedule_workflow_resource("nightly"),
        ));
        assert!(
            !other.allowed,
            "a schedule may not {action} another workflow, got {other:?}"
        );
    }
    let agent_schedule = authz.evaluate(&request(
        service("seven30", "schedule:seven30/agent/marrow/tick"),
        Action::WorkflowStart,
        schedule_workflow_resource("every-min"),
    ));
    assert!(
        !agent_schedule.allowed,
        "an agent schedule has no workflow to start, got {agent_schedule:?}"
    );
    let plain_service = authz.evaluate(&request(
        service("seven30", "svc-ci"),
        Action::WorkflowStart,
        schedule_workflow_resource("every-min"),
    ));
    assert!(
        !plain_service.allowed,
        "a service without a schedule may not start a workflow by default, got {plain_service:?}"
    );
}

#[test]
fn a_workflow_schedule_reads_only_its_own_runs() {
    let own = "schedule:seven30/workflow/every-min/tick";
    let authz = authorizer(&[]);
    let decision = authz.evaluate(&request(
        service("seven30", own),
        Action::WorkflowRead,
        schedule_run_resource(own),
    ));
    assert!(
        decision.allowed,
        "a schedule may read its own runs, got {decision:?}"
    );
    assert!(
        decision
            .policy_ids
            .iter()
            .any(|id| id == "baseline-workflow-schedule-run-read"),
        "the run permit must determine the decision, got {:?}",
        decision.policy_ids
    );
    for owner in [
        "schedule:seven30/workflow/every-min/nightly",
        "schedule:seven30/workflow/nightly/tick",
        "schedule:seven30/agent/marrow/tick",
        "user:shdrch",
    ] {
        let stranger = authz.evaluate(&request(
            service("seven30", own),
            Action::WorkflowRead,
            schedule_run_resource(owner),
        ));
        assert!(
            !stranger.allowed,
            "a schedule may not read runs owned by {owner}, got {stranger:?}"
        );
    }
}

fn approval_resource(assignees: &[&str]) -> Resource {
    Resource::Approval {
        org: org("seven30"),
        workflow_run: None,
        id: "approval-1".to_owned(),
        assignees: assignees.iter().map(|id| (*id).to_owned()).collect(),
    }
}

#[test]
fn an_assignee_reads_its_approval_with_no_org_policy() {
    let authz = authorizer(&[]);
    let by_user = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::ApprovalRead,
        approval_resource(&["user:shdrch"]),
    ));
    assert!(
        by_user.allowed,
        "the assignee user must read, got {by_user:?}"
    );
    assert!(
        by_user
            .policy_ids
            .iter()
            .any(|id| id == "baseline-approval-read-assignee"),
        "the assignee permit must determine the decision, got {:?}",
        by_user.policy_ids
    );
    let by_group = authz.evaluate(&request(
        user("seven30", "shdrch", &["group:seven30-developer"]),
        Action::ApprovalRead,
        approval_resource(&["user:other", "group:seven30-developer"]),
    ));
    assert!(
        by_group.allowed,
        "a member of an assignee group must read, got {by_group:?}"
    );
    let stranger = authz.evaluate(&request(
        user("seven30", "other", &["observers"]),
        Action::ApprovalRead,
        approval_resource(&["user:shdrch", "reviewers"]),
    ));
    assert!(
        !stranger.allowed,
        "a non-assignee must not read, got {stranger:?}"
    );
    assert!(
        stranger.policy_ids.is_empty(),
        "no permit applies to a non-assignee, got {stranger:?}"
    );
    let unassigned = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::ApprovalRead,
        approval_resource(&[]),
    ));
    assert!(
        !unassigned.allowed,
        "an unassigned approval has no baseline reader, got {unassigned:?}"
    );
    let machine = authz.evaluate(&request(
        service("seven30", "ci:seven30/marrow"),
        Action::ApprovalRead,
        approval_resource(&["ci:seven30/marrow"]),
    ));
    assert!(!machine.allowed, "rule 3 matches users, not services");
    let other_org = authz.evaluate(&request(
        user("attaining", "shdrch", &[]),
        Action::ApprovalRead,
        approval_resource(&["user:shdrch"]),
    ));
    assert!(!other_org.allowed, "rule 1 confines the read to its org");
}

fn user_workflow_resource(workflow: &str) -> Resource {
    Resource::Workflow {
        org: org("seven30"),
        project: project("marrow"),
        workflow: workflow.to_owned(),
    }
}

fn user_run_resource(owner: &str) -> Resource {
    Resource::WorkflowRun {
        org: org("seven30"),
        project: project("marrow"),
        workflow: "nightly".to_owned(),
        id: "01J00000000000000000000002".to_owned(),
        owner: owner.to_owned(),
    }
}

#[test]
fn a_user_starts_and_reads_workflows_with_no_org_policy() {
    let authz = authorizer(&[]);
    let starter = user("seven30", "shdrch", &[]);
    for (action, policy) in [
        (Action::WorkflowStart, "baseline-default-workflow-start"),
        (Action::WorkflowRead, "baseline-default-workflow-read"),
    ] {
        let decision = authz.evaluate(&request(
            starter.clone(),
            action,
            user_workflow_resource("nightly"),
        ));
        assert!(decision.allowed, "a user may {action}, got {decision:?}");
        assert!(
            decision.policy_ids.iter().any(|id| id == policy),
            "{policy} must determine {action}, got {:?}",
            decision.policy_ids
        );
        let other_org = authz.evaluate(&request(
            user("attaining", "shdrch", &[]),
            action,
            user_workflow_resource("nightly"),
        ));
        assert!(!other_org.allowed, "rule 1 confines {action} to the org");
    }
}

#[test]
fn a_user_reads_and_cancels_only_the_runs_it_started() {
    let authz = authorizer(&[]);
    let starter = user("seven30", "shdrch", &[]);
    for action in [Action::WorkflowRead, Action::WorkflowCancel] {
        let own = authz.evaluate(&request(
            starter.clone(),
            action,
            user_run_resource("user:shdrch"),
        ));
        assert!(own.allowed, "a user may {action} its own run, got {own:?}");
        assert!(
            own.policy_ids
                .iter()
                .any(|id| id.starts_with("baseline-workflow-run-owner")),
            "the owner permit must determine {action}, got {:?}",
            own.policy_ids
        );
        for owner in ["user:other", "", "schedule:seven30/workflow/nightly/tick"] {
            let stranger =
                authz.evaluate(&request(starter.clone(), action, user_run_resource(owner)));
            assert!(
                !stranger.allowed,
                "a user may not {action} a run owned by {owner:?}, got {stranger:?}"
            );
        }
        let other_user = authz.evaluate(&request(
            user("seven30", "other", &[]),
            action,
            user_run_resource("user:shdrch"),
        ));
        assert!(
            !other_user.allowed,
            "another user may not {action} shdrch's run, got {other_user:?}"
        );
    }
}

/// Regression (campaign 2 A-D1 follow-up): a forbid that errors does not apply
/// in Cedar, so it must deny rather than let the permit through (§7.4).
#[test]
fn an_erroring_forbid_denies_the_request() {
    let authz = authorizer(&[
        ("org-allow-all", r#"permit(principal, action, resource);"#),
        (
            "org-broken-forbid",
            r#"forbid(principal, action, resource) when { 9223372036854775807 + 1 == 0 };"#,
        ),
    ]);
    let decision = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::AgentInvoke,
        operation_resource("seven30", "say"),
    ));
    assert!(
        !decision.allowed,
        "an erroring forbid allowed: {decision:?}"
    );
    assert!(
        decision
            .policy_ids
            .iter()
            .any(|id| id == "org-broken-forbid#0")
    );
}

#[test]
fn an_erroring_permit_denies_and_names_the_policy() {
    let authz = authorizer(&[(
        "org-broken-permit",
        r#"permit(principal, action, resource) when { 9223372036854775807 + 1 == 0 };"#,
    )]);
    let decision = authz.evaluate(&request(
        user("seven30", "shdrch", &[]),
        Action::AgentInvoke,
        operation_resource("seven30", "say"),
    ));
    assert!(!decision.allowed, "{decision:?}");
    assert!(
        decision
            .policy_ids
            .iter()
            .any(|id| id == "org-broken-permit#0")
    );
    let registry = prometheus::Registry::new();
    crate::register_metrics(&registry).expect("metric registers");
    let metrics = registry.gather();
    let family = metrics
        .iter()
        .find(|family| family.name() == "daimyo_authz_policy_errors_total")
        .expect("counter is exposed");
    assert!(family.get_metric().iter().any(|metric| {
        metric
            .get_label()
            .iter()
            .any(|label| label.name() == "policy" && label.value() == "org-broken-permit#0")
            && metric.get_counter().value() >= 1.0
    }));
}

/// Regression (campaign 2 A-D1 follow-up): Cedar reports a shallow stack as a
/// policy error, so a deep caller must get the same decision on a small stack
/// as on a large one. The task-calls forbid must still deny on a 256 KiB stack.
#[test]
fn a_shallow_caller_stack_does_not_change_the_decision() {
    let authz = authorizer(&[(
        "org-task-invoke",
        r#"permit(principal is Task, action == Action::"agent::invoke", resource is Operation);"#,
    )]);
    let mut req = request(
        task_principal("seven30"),
        Action::AgentInvoke,
        operation_resource("seven30", "say"),
    );
    req.context.calls = vec!["marrow.shape".to_owned()];
    let decision = std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(move || authz.evaluate(&req))
        .expect("thread spawns")
        .join()
        .expect("evaluation completes");
    assert!(!decision.allowed, "a shallow stack allowed: {decision:?}");
    assert!(
        decision
            .policy_ids
            .iter()
            .any(|id| id == "baseline-task-calls"),
        "{decision:?}"
    );
}

#[test]
fn engine_principal_kinds_evaluate_baseline_without_errors() {
    let authz = authorizer(&[(
        "org-task-invoke",
        r#"permit(principal is Task, action == Action::"agent::invoke", resource is Operation);"#,
    )]);
    for principal in [
        task_principal("seven30"),
        session_principal("seven30"),
        service("seven30", "engine"),
        user("seven30", "shdrch", &[]),
    ] {
        let mut req = request(
            principal,
            Action::AgentInvoke,
            operation_resource("seven30", "say"),
        );
        req.context.calls = vec!["marrow.say".to_owned()];
        let compiled = crate::entities::compile(authz.schema(), &req).expect("request compiles");
        let response = stacker::grow(4 * 1024 * 1024, || {
            authz
                .cedar
                .is_authorized(&compiled.request, &authz.policies, &compiled.entities)
        });
        assert_eq!(
            response.diagnostics().errors().count(),
            0,
            "{:?}",
            response.diagnostics()
        );
        assert!(authz.evaluate(&req).allowed);
    }

    // §7.4: a session pod is the same `Task` entity type as a one-shot task,
    // so `workload_kind` is the attribute that tells them apart.
    let sessions_only = authorizer(&[(
        "org-session-invoke",
        r#"permit(principal is Task, action == Action::"agent::invoke", resource is Operation) when { principal.workload_kind == "session" };"#,
    )]);
    let mut req = request(
        session_principal("seven30"),
        Action::AgentInvoke,
        operation_resource("seven30", "say"),
    );
    req.context.calls = vec!["marrow.say".to_owned()];
    assert!(
        sessions_only.evaluate(&req).allowed,
        "a session principal must carry workload_kind session"
    );
    req.principal = task_principal("seven30");
    assert!(
        !sessions_only.evaluate(&req).allowed,
        "a task principal must not match a session-only permit"
    );

    let tasks_only = authorizer(&[(
        "org-task-only-invoke",
        r#"permit(principal is Task, action == Action::"agent::invoke", resource is Operation) when { principal.workload_kind == "task" };"#,
    )]);
    req.principal = session_principal("seven30");
    assert!(
        !tasks_only.evaluate(&req).allowed,
        "a session principal must not match a task-only permit"
    );
    req.principal = task_principal("seven30");
    assert!(
        tasks_only.evaluate(&req).allowed,
        "a task principal must carry workload_kind task"
    );
}

#[test]
fn a_deep_caller_on_a_small_stack_evaluates_cleanly() {
    #[inline(never)]
    fn deep(authz: &Authorizer, req: &AuthzRequest, depth: usize) -> crate::Decision {
        let reserve = [0_u8; 8192];
        std::hint::black_box(&reserve);
        let decision = if depth == 0 {
            authz.evaluate(req)
        } else {
            deep(authz, req, depth - 1)
        };
        std::hint::black_box(&reserve);
        decision
    }
    let authz = authorizer(&[]);
    let req = request(
        service("seven30", "engine"),
        Action::AgentInvoke,
        operation_resource("seven30", "say"),
    );
    let decision = std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(move || deep(&authz, &req, 12))
        .expect("thread spawns")
        .join()
        .expect("deep evaluation completes");
    assert!(decision.allowed, "{decision:?}");
}

#[test]
fn caller_stack_above_the_old_red_zone_still_evaluates_cleanly() {
    #[inline(never)]
    fn deep(authz: &Authorizer, req: &AuthzRequest) -> crate::Decision {
        let reserve = [0_u8; 8192];
        std::hint::black_box(&reserve);
        let remaining = stacker::remaining_stack().expect("thread stack known");
        let decision = if remaining > 340 * 1024 {
            deep(authz, req)
        } else {
            assert!(remaining > 256 * 1024, "former in-place band: {remaining}");
            authz.evaluate(req)
        };
        std::hint::black_box(&reserve);
        decision
    }
    std::thread::Builder::new().stack_size(1024 * 1024).spawn(|| {
        let authz = authorizer(&[("org-task-invoke", r#"permit(principal is Task, action == Action::"agent::invoke", resource is Operation);"#)]);
        for principal in [task_principal("seven30"), service("seven30", "engine"), user("seven30", "shdrch", &[])] {
            let mut req = request(principal, Action::AgentInvoke, operation_resource("seven30", "say"));
            req.context.calls = vec!["marrow.say".to_owned()];
            let decision = deep(&authz, &req);
            assert!(decision.allowed, "{decision:?}");
        }
    }).expect("thread spawns").join().expect("evaluation completes");
}

fn file_resource(org_name: &str, key: &str, owner: &str) -> Resource {
    Resource::File {
        org: org(org_name),
        key: key.to_owned(),
        owner: owner.to_owned(),
        project: String::new(),
        prefix: "users/".to_owned(),
    }
}

/// §11c.2: a person writes and reads its own `users/<person>/` prefix. The
/// owner the decision reads is the key's person, so another person's prefix
/// is denied whoever registers it (campaign 2 H2-03, N-D1).
#[test]
fn a_person_writes_only_its_own_users_prefix() {
    let authz = authorizer(&[]);
    for action in [Action::FileWrite, Action::FileRead, Action::FileDelete] {
        let own = authz.evaluate(&request(
            user("seven30", "ada", &[]),
            action,
            file_resource("seven30", "users/ada/n.txt", "ada"),
        ));
        assert!(
            own.allowed,
            "{action:?} on the caller's own prefix: {own:?}"
        );
        let other = authz.evaluate(&request(
            user("seven30", "ada", &[]),
            action,
            file_resource("seven30", "users/bob/n.txt", "bob"),
        ));
        assert!(!other.allowed, "{action:?} on bob's prefix: {other:?}");
    }
}

/// The bare person is the name under `users/`: a principal whose `sub` is
/// `user:ada` does not own a key named `users/user:ada/`, which is the
/// pre-canonical form (§11c.2).
#[test]
fn the_person_is_the_bare_name_not_the_sub() {
    let authz = authorizer(&[]);
    let decision = authz.evaluate(&request(
        user("seven30", "ada", &[]),
        Action::FileWrite,
        file_resource("seven30", "users/user:ada/n.txt", "user:ada"),
    ));
    assert!(!decision.allowed, "{decision:?}");
}

/// A service writes under `users/<service id>/`, its person (§11c.2).
#[test]
fn a_service_writes_under_its_own_person_prefix() {
    let authz = authorizer(&[]);
    let own = authz.evaluate(&request(
        service("seven30", "ci:marrow"),
        Action::FileWrite,
        file_resource("seven30", "users/ci:marrow/n.txt", "ci:marrow"),
    ));
    assert!(own.allowed, "{own:?}");
    let other = authz.evaluate(&request(
        service("seven30", "ci:marrow"),
        Action::FileWrite,
        file_resource("seven30", "users/ada/n.txt", "ada"),
    ));
    assert!(!other.allowed, "{other:?}");
}

/// §11c.3, SPEC-0004: a store with an owner is that person's alone. The owner
/// is the bare name the files use, so a `user:` sub names nobody's store. A
/// store with no owner is everyone's. Attaching follows the same rule.
#[test]
fn a_person_reaches_only_its_own_memory_stores() {
    let authz = authorizer(&[]);
    let store = |owner: &str| Resource::MemoryStore {
        org: org("seven30"),
        project: project("marrow"),
        name: "notes".to_owned(),
        owner: owner.to_owned(),
    };
    for action in [
        Action::MemoryRead,
        Action::MemoryWrite,
        Action::MemoryAttach,
    ] {
        let own = authz.evaluate(&request(user("seven30", "ada", &[]), action, store("ada")));
        assert!(own.allowed, "{action:?} on the caller's own: {own:?}");
        let shared = authz.evaluate(&request(user("seven30", "ada", &[]), action, store("")));
        assert!(shared.allowed, "{action:?} on the shared: {shared:?}");
        let other = authz.evaluate(&request(user("seven30", "ada", &[]), action, store("bob")));
        assert!(!other.allowed, "{action:?} on bob's: {other:?}");
        let sub = authz.evaluate(&request(
            user("seven30", "ada", &[]),
            action,
            store("user:ada"),
        ));
        assert!(!sub.allowed, "{action:?} on the sub spelling: {sub:?}");
        let service_own = authz.evaluate(&request(
            service("seven30", "ci:marrow"),
            action,
            store("ci:marrow"),
        ));
        assert!(
            service_own.allowed,
            "{action:?} on the service's own: {service_own:?}"
        );
        let service_other = authz.evaluate(&request(
            service("seven30", "ci:marrow"),
            action,
            store("ada"),
        ));
        assert!(
            !service_other.allowed,
            "{action:?} on ada's: {service_other:?}"
        );
    }
}

fn standalone_schedule(org_name: &str) -> Resource {
    Resource::Schedule {
        org: org(org_name),
        project: project("marrow"),
        kind: "agent".to_owned(),
        owner: "echo".to_owned(),
        name: "hourly".to_owned(),
    }
}

#[test]
fn an_org_admin_controls_its_named_schedule() {
    let authz = authorizer(&[]);
    for principal in [user("seven30", "ada", &["admin"])] {
        for action in [
            Action::ScheduleCreate,
            Action::ScheduleUpdate,
            Action::ScheduleDelete,
            Action::ScheduleRead,
            Action::SchedulePause,
            Action::ScheduleResume,
            Action::ScheduleRun,
        ] {
            let decision = authz.evaluate(&request(
                principal.clone(),
                action,
                standalone_schedule("seven30"),
            ));
            assert!(decision.allowed, "{principal:?} {action:?}: {decision:?}");
        }
    }
}

#[test]
fn another_org_cannot_control_a_named_schedule() {
    let authz = authorizer(&[]);
    let decision = authz.evaluate(&request(
        user("other", "ada", &[]),
        Action::ScheduleRun,
        standalone_schedule("seven30"),
    ));
    assert!(!decision.allowed, "{decision:?}");
}

#[test]
fn a_task_cannot_control_a_named_schedule() {
    let authz = authorizer(&[]);
    let decision = authz.evaluate(&request(
        task_principal("seven30"),
        Action::SchedulePause,
        standalone_schedule("seven30"),
    ));
    assert!(!decision.allowed, "{decision:?}");
}

fn schedule_actions() -> [Action; 7] {
    [
        Action::ScheduleCreate,
        Action::ScheduleUpdate,
        Action::ScheduleDelete,
        Action::ScheduleRead,
        Action::SchedulePause,
        Action::ScheduleResume,
        Action::ScheduleRun,
    ]
}

#[test]
fn external_workloads_cannot_manage_schedules_even_with_org_permits() {
    let authz = authorizer(&[("wide", "permit(principal, action, resource);")]);
    for mut principal in [task_principal("seven30"), session_principal("seven30")] {
        if let Principal::Workload { trust, .. } = &mut principal {
            *trust = daimyo_types::crd::AgentTrust::External;
        }
        for action in schedule_actions() {
            let mut req = request(principal.clone(), action, standalone_schedule("seven30"));
            req.context.external_own_task = Some(task_id());
            let decision = authz.evaluate(&req);
            assert!(!decision.allowed, "{principal:?} {action:?}: {decision:?}");
            assert!(
                decision
                    .policy_ids
                    .iter()
                    .any(|id| id == "baseline-external-own-task"),
                "the external trust forbid must determine the denial: {decision:?}"
            );
        }
    }
}

#[test]
fn private_workloads_users_and_services_can_manage_schedules_with_org_permits() {
    let authz = authorizer(&[("wide", "permit(principal, action, resource);")]);
    for principal in [
        task_principal("seven30"),
        session_principal("seven30"),
        user("seven30", "ada", &[]),
        service("seven30", "orion"),
    ] {
        for action in schedule_actions() {
            let decision = authz.evaluate(&request(
                principal.clone(),
                action,
                standalone_schedule("seven30"),
            ));
            assert!(decision.allowed, "{principal:?} {action:?}: {decision:?}");
        }
    }
}

#[test]
fn a_service_schedule_policy_is_restricted_by_name_project_and_org() {
    let authz = authorizer(&[(
        "orion-schedules",
        r#"
permit(principal == Service::"orion", action, resource is Schedule)
when { resource.org == "personal" && resource.project == "personal"
    && resource.name like "orion-*" && resource.kind == "agent" && resource.owner == "runner" };
"#,
    )]);
    for action in schedule_actions() {
        for (org_name, project_name, name, allowed) in [
            ("personal", "personal", "orion-test", true),
            ("personal", "personal", "other-test", false),
            ("personal", "other", "orion-test", false),
            ("other", "personal", "orion-test", false),
        ] {
            let resource = Resource::Schedule {
                org: org(org_name),
                project: project(project_name),
                kind: "agent".to_owned(),
                owner: "runner".to_owned(),
                name: name.to_owned(),
            };
            let decision = authz.evaluate(&request(
                service("personal", "orion"),
                action,
                resource.clone(),
            ));
            assert_eq!(
                decision.allowed, allowed,
                "{action:?} {resource:?}: {decision:?}"
            );
            let stranger =
                authz.evaluate(&request(service("personal", "stranger"), action, resource));
            assert!(!stranger.allowed, "{stranger:?}");
        }
    }
}

#[test]
fn schedule_services_have_no_implicit_control_and_old_parent_permits_are_gone() {
    let authz = authorizer(&[]);
    for action in schedule_actions() {
        for principal in [service("seven30", "orion"), user("seven30", "ada", &[])] {
            let decision =
                authz.evaluate(&request(principal, action, standalone_schedule("seven30")));
            assert!(!decision.allowed, "{decision:?}");
        }
        for resource in [
            agent_resource("seven30"),
            schedule_workflow_resource("every-min"),
        ] {
            let decision = authz.evaluate(&request(
                user("seven30", "ada", &["admin"]),
                action,
                resource,
            ));
            assert!(!decision.allowed, "{decision:?}");
        }
    }
}

#[test]
fn schedule_project_and_org_ancestry_support_scoped_group_policies() {
    let authz = authorizer(&[(
        "project-schedulers",
        r#"
permit(principal is User in Group::"schedulers", action, resource is Schedule)
when { resource in Project::"marrow" && resource in Org::"seven30" };
"#,
    )]);
    for action in schedule_actions() {
        let own = standalone_schedule("seven30");
        assert!(
            authz
                .evaluate(&request(
                    user("seven30", "ada", &["schedulers"]),
                    action,
                    own
                ))
                .allowed
        );
        let mut other = standalone_schedule("seven30");
        if let Resource::Schedule {
            project: target, ..
        } = &mut other
        {
            *target = project("other");
        }
        assert!(
            !authz
                .evaluate(&request(
                    user("seven30", "ada", &["schedulers"]),
                    action,
                    other
                ))
                .allowed
        );
    }
}

#[test]
fn schedule_authoring_grant_does_not_bypass_target_invocation_or_workload_calls() {
    let authz = authorizer(&[
        (
            "schedule-author",
            r#"permit(principal == Service::"orion", action, resource is Schedule);"#,
        ),
        (
            "target-boundary",
            r#"
forbid(principal == Service::"orion", action == Action::"agent::invoke", resource is Operation)
unless { resource.org == "seven30" && resource.call == "marrow.say" };
"#,
        ),
        (
            "task-invoke",
            r#"permit(principal is Task, action == Action::"agent::invoke", resource is Operation);"#,
        ),
    ]);
    assert!(
        authz
            .evaluate(&request(
                service("seven30", "orion"),
                Action::ScheduleCreate,
                standalone_schedule("seven30")
            ))
            .allowed
    );
    for (target, allowed) in [("say", true), ("secret", false)] {
        assert_eq!(
            authz
                .evaluate(&request(
                    service("seven30", "orion"),
                    Action::AgentInvoke,
                    operation_resource("seven30", target)
                ))
                .allowed,
            allowed
        );
    }
    let mut req = request(
        task_principal("seven30"),
        Action::AgentInvoke,
        operation_resource("seven30", "say"),
    );
    assert!(
        !authz.evaluate(&req).allowed,
        "empty caller context must fail closed"
    );
    req.context.calls.push("marrow.say".to_owned());
    assert!(authz.evaluate(&req).allowed);
}

/// A memory agent's task carries a namespace's memory in its result (§11c.3),
/// so only the principal it runs as reads it. Any other task keeps the
/// default, and no org policy opens a memory agent's.
#[test]
fn a_memory_agents_task_is_read_only_by_who_it_runs_as() {
    let task_of = |name: &str, owner: &str| Resource::Task {
        org: org("seven30"),
        project: project("marrow"),
        agent: agent(name),
        task: task_id(),
        owner: owner.to_owned(),
    };
    let authz = authorizer(&[]);
    for name in ["dreamer", "memory-checker", "memory-observer"] {
        let own = authz.evaluate(&request(
            user("seven30", "ada", &[]),
            Action::TaskRead,
            task_of(name, "user:ada"),
        ));
        assert!(own.allowed, "ada reads her own {name} task, got {own:?}");
        for stranger in [user("seven30", "bob", &[]), service("seven30", "orion")] {
            let other = authz.evaluate(&request(
                stranger.clone(),
                Action::TaskRead,
                task_of(name, "user:ada"),
            ));
            assert!(
                !other.allowed,
                "{stranger:?} must not read ada's {name} task, got {other:?}"
            );
            assert!(
                other
                    .policy_ids
                    .iter()
                    .any(|id| id == "baseline-memory-agent-task"),
                "the memory rule must decide it, got {:?}",
                other.policy_ids
            );
        }
    }
    // The shared namespace's upkeep run belongs to the upkeep service.
    let upkeep = authz.evaluate(&request(
        service("seven30", "service:memory-upkeep"),
        Action::TaskRead,
        task_of("dreamer", "service:memory-upkeep"),
    ));
    assert!(upkeep.allowed, "{upkeep:?}");
    // Another agent's task is still anyone's of the org to read.
    let ordinary = authz.evaluate(&request(
        user("seven30", "bob", &[]),
        Action::TaskRead,
        task_of("marrow", "user:ada"),
    ));
    assert!(ordinary.allowed, "{ordinary:?}");
    // A forbid is not undone by an org's permit.
    let open = authorizer(&[(
        "open",
        "permit (principal, action == Action::\"task::read\", resource is Task);",
    )]);
    let still = open.evaluate(&request(
        user("seven30", "bob", &[]),
        Action::TaskRead,
        task_of("dreamer", "user:ada"),
    ));
    assert!(!still.allowed, "{still:?}");
}

#[test]
fn swarm_baseline_permits_owner_and_own_member_only_and_blocks_external() {
    let authz = authorizer(&[]);
    let swarm_id = daimyo_types::ids::SwarmId::generate();
    let other_swarm_id = daimyo_types::ids::SwarmId::generate();
    let swarm_res = Resource::Swarm {
        org: org("seven30"),
        project: project("marrow"),
        swarm: swarm_id.clone(),
        owner: "service:metatron".into(),
        state: "open".into(),
    };
    let project_res = Resource::Project {
        org: org("seven30"),
        project: project("marrow"),
    };

    // Users and services can create and list swarms in their org; workloads cannot.
    assert!(
        authz
            .evaluate(&request(
                service("seven30", "service:metatron"),
                Action::SwarmCreate,
                project_res.clone(),
            ))
            .allowed
    );
    assert!(
        !authz
            .evaluate(&request(
                session_principal("seven30"),
                Action::SwarmCreate,
                project_res,
            ))
            .allowed
    );

    // Owner gets all swarm actions; non-owner user gets none.
    for action in [
        Action::SwarmRead,
        Action::SwarmPost,
        Action::SwarmManage,
        Action::SwarmClose,
    ] {
        assert!(
            authz
                .evaluate(&request(
                    service("seven30", "service:metatron"),
                    action,
                    swarm_res.clone(),
                ))
                .allowed,
            "owner should be allowed {action:?}"
        );
        assert!(
            !authz
                .evaluate(&request(
                    user("seven30", "bob", &[]),
                    action,
                    swarm_res.clone(),
                ))
                .allowed,
            "non-owner should be denied {action:?}"
        );
    }

    // Own member gets read/post only, not manage/close.
    let mut member = session_principal("seven30");
    if let Principal::Workload { swarm, .. } = &mut member {
        *swarm = Some(daimyo_types::swarm::SwarmIdentity {
            id: swarm_id.clone(),
            alias: "auth".into(),
        });
    }
    assert!(
        authz
            .evaluate(&request(
                member.clone(),
                Action::SwarmRead,
                swarm_res.clone()
            ))
            .allowed
    );
    assert!(
        authz
            .evaluate(&request(
                member.clone(),
                Action::SwarmPost,
                swarm_res.clone()
            ))
            .allowed
    );
    assert!(
        !authz
            .evaluate(&request(
                member.clone(),
                Action::SwarmManage,
                swarm_res.clone()
            ))
            .allowed
    );
    assert!(
        !authz
            .evaluate(&request(
                member.clone(),
                Action::SwarmClose,
                swarm_res.clone()
            ))
            .allowed
    );

    // Member of another swarm is denied.
    let mut other_member = session_principal("seven30");
    if let Principal::Workload { swarm, .. } = &mut other_member {
        *swarm = Some(daimyo_types::swarm::SwarmIdentity {
            id: other_swarm_id,
            alias: "auth".into(),
        });
    }
    assert!(
        !authz
            .evaluate(&request(other_member, Action::SwarmPost, swarm_res.clone()))
            .allowed
    );

    // External member is still confined by baseline-external-own-task.
    let mut ext_member = member;
    if let Principal::Workload { trust, .. } = &mut ext_member {
        *trust = daimyo_types::crd::AgentTrust::External;
    }
    assert!(
        !authz
            .evaluate(&request(ext_member, Action::SwarmPost, swarm_res))
            .allowed
    );
}

#[test]
fn signal_is_confined_to_run_owners_by_default() {
    let authz = authorizer(&[]);
    for owner in [
        user("seven30", "alice", &[]),
        service("seven30", "trigger:nightly"),
    ] {
        for (sub, allowed) in [(owner.sub(), true), ("user:bob".into(), false)] {
            let decision = authz.evaluate(&request(
                owner.clone(),
                Action::WorkflowSignal,
                user_run_resource(&sub),
            ));
            assert_eq!(decision.allowed, allowed, "{decision:?}");
        }
    }
    for foreign in [
        user("other", "alice", &[]),
        service("other", "trigger:nightly"),
    ] {
        let run = user_run_resource(&foreign.sub());
        assert!(
            !authz
                .evaluate(&request(foreign, Action::WorkflowSignal, run))
                .allowed
        );
    }
}

#[test]
fn a_trigger_can_be_granted_signal_only_on_runs_of_one_workflow() {
    let authz = authorizer(&[(
        "gitlab-signal",
        r#"
        permit(principal is Service, action == Action::"workflow::signal",
               resource in Workflow::"cicada-intent")
        when { principal.sub like "trigger:ext.gitlab.*" };"#,
    )]);
    let allowed = |tenant, sub, action, name: &str| {
        let run = Resource::WorkflowRun {
            org: org("seven30"),
            project: project("cicada"),
            workflow: name.to_owned(),
            id: "run1".into(),
            owner: "user:alice".into(),
        };
        authz
            .evaluate(&request(service(tenant, sub), action, run))
            .allowed
    };
    let sub = "trigger:ext.gitlab.merge";
    assert!(allowed(
        "seven30",
        sub,
        Action::WorkflowSignal,
        "cicada-intent"
    ));
    assert!(!allowed(
        "seven30",
        sub,
        Action::WorkflowCancel,
        "cicada-intent"
    ));
    assert!(!allowed("seven30", sub, Action::WorkflowSignal, "nightly"));
    assert!(!allowed(
        "seven30",
        "trigger:other",
        Action::WorkflowSignal,
        "cicada-intent"
    ));
    assert!(!allowed(
        "other",
        sub,
        Action::WorkflowSignal,
        "cicada-intent"
    ));
}

#[test]
fn workflow_run_inherits_project_membership_in_cedar() {
    let authz = authorizer(&[(
        "project-runs",
        r#"
        permit(
            principal == Service::"svc:cicada",
            action in [Action::"workflow::read", Action::"workflow::signal", Action::"workflow::cancel"],
            resource is WorkflowRun
        )
        when {
            resource.org == "seven30" &&
            resource in Project::"cicada"
        };"#,
    )]);
    let in_project = Resource::WorkflowRun {
        org: org("seven30"),
        project: project("cicada"),
        workflow: "cicada-triage".into(),
        id: "run1".into(),
        owner: "user:alice".into(),
    };
    let other_project = Resource::WorkflowRun {
        org: org("seven30"),
        project: project("marrow"),
        workflow: "other".into(),
        id: "run2".into(),
        owner: "user:alice".into(),
    };
    assert!(
        authz
            .evaluate(&request(
                service("seven30", "svc:cicada"),
                Action::WorkflowRead,
                in_project
            ))
            .allowed
    );
    assert!(
        !authz
            .evaluate(&request(
                service("seven30", "svc:cicada"),
                Action::WorkflowRead,
                other_project
            ))
            .allowed
    );
}

#[test]
fn swarm_members_may_use_but_not_delete_a_sandbox_attached_to_their_swarm() {
    // Even an org that permits every sandbox delete cannot widen past the owner.
    let authz = authorizer(&[(
        "org-sandbox-delete",
        r#"permit(principal is Task, action == Action::"sandbox::delete", resource is Sandbox);"#,
    )]);
    let member = |alias: &str, swarm: &str| match task_principal("seven30") {
        Principal::Workload {
            trust,
            org,
            project,
            agent,
            workload,
            revision,
            act,
            ..
        } => Principal::Workload {
            trust,
            org,
            project,
            agent,
            workload,
            revision,
            act,
            swarm: Some(daimyo_types::swarm::SwarmIdentity {
                id: swarm.parse().expect("swarm id"),
                alias: alias.to_owned(),
            }),
        },
        _ => unreachable!(),
    };
    let shared = |members: &[&str]| Resource::Sandbox {
        org: org("seven30"),
        id: "sb-1".to_owned(),
        owner: "user:shdrch".to_owned(),
        class: "siege".to_owned(),
        swarm: Some("01J00000000000000000000SW1".to_owned()),
        swarm_members: members.iter().map(|m| (*m).to_owned()).collect(),
    };
    let swarm = "01J00000000000000000000SW1";
    let allowed =
        |p: Principal, action: Action, r: Resource| authz.evaluate(&request(p, action, r)).allowed;
    assert!(allowed(
        member("builder-1", swarm),
        Action::SandboxUse,
        shared(&["*"])
    ));
    assert!(allowed(
        member("builder-1", swarm),
        Action::SandboxUse,
        shared(&["builder-1"])
    ));
    assert!(!allowed(
        member("builder-2", swarm),
        Action::SandboxUse,
        shared(&["builder-1"])
    ));
    assert!(!allowed(
        member("builder-1", "01J00000000000000000000SW2"),
        Action::SandboxUse,
        shared(&["*"])
    ));
    assert!(!allowed(
        member("builder-1", swarm),
        Action::SandboxDelete,
        shared(&["*"])
    ));
    assert!(!allowed(
        task_principal("seven30"),
        Action::SandboxUse,
        shared(&["*"])
    ));
}

#[test]
fn data_stores_follow_attachments_for_tasks_and_refuse_external_tasks() {
    let authz = authorizer(&[]);
    let store = Resource::DataStore {
        org: org("seven30"),
        project: project("marrow"),
        name: "sourcing".to_owned(),
        kind: "state".to_owned(),
        owner: "user:shdrch".to_owned(),
        scope_kind: "project".to_owned(),
        scope_id: "marrow".to_owned(),
    };
    let decide = |p: Principal, action: Action, ctx: AuthzContext| {
        let mut req = request(p, action, store.clone());
        req.context = ctx;
        authz.evaluate(&req).allowed
    };
    assert!(decide(
        user("seven30", "shdrch", &[]),
        Action::StateUpdate,
        AuthzContext::default()
    ));
    // Unattached: nothing.
    assert!(!decide(
        task_principal("seven30"),
        Action::StateRead,
        AuthzContext::default()
    ));
    let read = AuthzContext {
        stores: vec!["sourcing".to_owned()],
        ..AuthzContext::default()
    };
    assert!(decide(
        task_principal("seven30"),
        Action::StateRead,
        read.clone()
    ));
    assert!(decide(
        task_principal("seven30"),
        Action::DocRead,
        read.clone()
    ));
    assert!(!decide(
        task_principal("seven30"),
        Action::StateUpdate,
        read.clone()
    ));
    assert!(!decide(
        task_principal("seven30"),
        Action::StoreAttach,
        read
    ));
    let write = AuthzContext {
        stores: vec!["sourcing".to_owned()],
        stores_write: vec!["sourcing".to_owned()],
        ..AuthzContext::default()
    };
    assert!(decide(
        task_principal("seven30"),
        Action::StateUpdate,
        write.clone()
    ));
    assert!(decide(
        task_principal("seven30"),
        Action::StoreAttach,
        write.clone()
    ));
    // Another org's user never reaches it.
    assert!(!decide(
        user("other", "eve", &[]),
        Action::StateRead,
        AuthzContext::default()
    ));
    // External tasks are refused even when attached.
    if let Principal::Workload {
        org,
        project,
        agent,
        workload,
        revision,
        act,
        swarm,
        ..
    } = task_principal("seven30")
    {
        let external = Principal::Workload {
            trust: daimyo_types::crd::AgentTrust::External,
            org,
            project,
            agent,
            workload,
            revision,
            act,
            swarm,
        };
        assert!(!decide(external, Action::StateRead, write));
    }
}

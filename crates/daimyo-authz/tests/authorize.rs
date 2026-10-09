//! Authorization behaviour required by spec §7.4 and plan Task 2.

use std::str::FromStr;

use daimyo_authz::{Action, Authorizer, AuthzContext, AuthzRequest, Resource};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, RunId, SessionId,
};
use daimyo_types::principal::Principal;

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

fn run_id() -> RunId {
    RunId::new("01J00000000000000000000000").expect("run id")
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

fn run_principal(org_name: &str) -> Principal {
    Principal::Run {
        org: org(org_name),
        project: project("marrow"),
        agent: agent("marrow"),
        run: run_id(),
        revision: RevisionId::from_str("r-1").expect("revision"),
        act: None,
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

fn run_resource(org_name: &str, owner: &str) -> Resource {
    Resource::Run {
        org: org(org_name),
        project: project("marrow"),
        agent: agent("marrow"),
        run: run_id(),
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

fn authorizer(policies: &[(&str, &str)]) -> Authorizer {
    let owned: Vec<(String, String)> = policies
        .iter()
        .map(|(id, text)| ((*id).to_owned(), (*text).to_owned()))
        .collect();
    Authorizer::new(&owned).expect("policies validate")
}

#[test]
fn cross_org_is_denied_even_when_an_org_policy_permits_it() {
    let authz = authorizer(&[("org-allow-all", r#"permit(principal, action, resource);"#)]);
    let decision = authz.authorize(&request(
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
fn run_principal_cannot_invoke_an_operation_outside_its_calls() {
    let authz = authorizer(&[]);
    let mut req = request(
        run_principal("seven30"),
        Action::AgentInvoke,
        operation_resource("seven30", "say"),
    );
    req.context.calls = vec!["marrow.shape".to_owned()];
    let decision = authz.authorize(&req);
    assert!(!decision.allowed);
    assert!(
        decision
            .policy_ids
            .iter()
            .any(|id| id == "baseline-run-calls")
    );

    req.context.calls = vec!["marrow.say".to_owned()];
    // A run still needs an org policy to permit the call; the baseline only
    // forbids calls outside the revision. Grant exactly that one action.
    let permitting = authorizer(&[(
        "org-run-invoke",
        r#"permit(principal is Run, action == Action::"agent::invoke", resource is Operation);"#,
    )]);
    let decision = permitting.authorize(&req);
    assert!(
        decision.allowed,
        "a listed call must be permitted, got {decision:?}"
    );
}

#[test]
fn org_forbid_overrides_the_default_permit() {
    let authz = authorizer(&[(
        "org-no-cancel",
        r#"forbid(principal, action == Action::"run::cancel", resource is Run);"#,
    )]);
    let decision = authz.authorize(&request(
        user("seven30", "shdrch", &[]),
        Action::RunCancel,
        run_resource("seven30", "user:shdrch"),
    ));
    assert!(!decision.allowed);
    assert!(
        decision.policy_ids.iter().any(|id| id == "org-no-cancel"),
        "the org forbid must be determining, got {:?}",
        decision.policy_ids
    );
}

#[test]
fn decision_names_the_determining_policies() {
    let authz = authorizer(&[]);
    let decision = authz.authorize(&request(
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
            Action::RunRead,
            run_resource("seven30", "user:shdrch"),
        ),
        (
            user("seven30", "shdrch", &[]),
            Action::RunCancel,
            run_resource("seven30", "user:shdrch"),
        ),
        (
            service("seven30", "ci:seven30/marrow"),
            Action::AgentInvoke,
            operation_resource("seven30", "say"),
        ),
        (
            service("seven30", "ci:seven30/marrow"),
            Action::RunCancel,
            run_resource("seven30", "ci:seven30/marrow"),
        ),
    ];
    for (principal, action, resource) in cases {
        let decision = authz.authorize(&request(principal.clone(), action, resource));
        assert!(
            decision.allowed,
            "{principal:?} {action} must be allowed, got {decision:?}"
        );
    }
}

#[test]
fn run_principals_are_not_covered_by_the_default_permits() {
    let authz = authorizer(&[]);
    let decision = authz.authorize(&request(
        run_principal("seven30"),
        Action::RunRead,
        run_resource(
            "seven30",
            "run:seven30/marrow/marrow/01J00000000000000000000000",
        ),
    ));
    assert!(!decision.allowed);
    assert!(
        decision.policy_ids.is_empty(),
        "no baseline permit applies to runs, got {decision:?}"
    );
}

#[test]
fn humantask_resolve_requires_an_assignee_match() {
    let authz = authorizer(&[(
        "org-resolve",
        r#"permit(principal, action == Action::"humantask::resolve", resource is HumanTask);"#,
    )]);
    let task = |assignees: &[&str]| Resource::HumanTask {
        org: org("seven30"),
        workflow_run: None,
        id: "task-1".to_owned(),
        assignees: assignees.iter().map(|id| (*id).to_owned()).collect(),
    };

    let by_user = authz.authorize(&request(
        user("seven30", "shdrch", &[]),
        Action::HumanTaskResolve,
        task(&["user:shdrch"]),
    ));
    assert!(
        by_user.allowed,
        "the assignee user must resolve, got {by_user:?}"
    );

    let by_group = authz.authorize(&request(
        user("seven30", "shdrch", &["reviewers"]),
        Action::HumanTaskResolve,
        task(&["reviewers"]),
    ));
    assert!(
        by_group.allowed,
        "a member of an assignee group must resolve, got {by_group:?}"
    );

    let stranger = authz.authorize(&request(
        user("seven30", "other", &["observers"]),
        Action::HumanTaskResolve,
        task(&["user:shdrch", "reviewers"]),
    ));
    assert!(!stranger.allowed);
    assert!(
        stranger
            .policy_ids
            .iter()
            .any(|id| id == "baseline-humantask-assignee")
    );

    let machine = authz.authorize(&request(
        service("seven30", "ci:seven30/marrow"),
        Action::HumanTaskResolve,
        task(&["ci:seven30/marrow"]),
    ));
    assert!(!machine.allowed, "rule 3 matches users, not services");
}

#[test]
fn run_principal_writes_artifacts_only_for_itself() {
    let authz = authorizer(&[(
        "org-artifact-write",
        r#"permit(principal is Run, action == Action::"artifact::write", resource is Artifact);"#,
    )]);
    let artifact = |run: &str| Resource::Artifact {
        org: org("seven30"),
        id: "log".to_owned(),
        run: RunId::new(run).expect("run id"),
    };
    let own = authz.authorize(&request(
        run_principal("seven30"),
        Action::ArtifactWrite,
        artifact("01J00000000000000000000000"),
    ));
    assert!(own.allowed, "a run may write its own artifact, got {own:?}");

    let other = authz.authorize(&request(
        run_principal("seven30"),
        Action::ArtifactWrite,
        artifact("01J00000000000000000000001"),
    ));
    assert!(!other.allowed);
    assert!(
        other
            .policy_ids
            .iter()
            .any(|id| id == "baseline-run-artifacts")
    );
}

#[test]
fn run_principal_sandbox_rules() {
    let authz = authorizer(&[
        (
            "org-sandbox-create",
            r#"permit(principal is Run, action == Action::"sandbox::create", resource is SandboxClass);"#,
        ),
        (
            "org-sandbox-use",
            r#"permit(principal is Run, action == Action::"sandbox::use", resource is Sandbox);"#,
        ),
    ]);
    let class = Resource::SandboxClass {
        org: org("seven30"),
        class: "siege".to_owned(),
    };
    let mut req = request(run_principal("seven30"), Action::SandboxCreate, class);
    req.context.sandboxes = vec!["build".to_owned()];
    let denied = authz.authorize(&req);
    assert!(!denied.allowed);
    assert!(
        denied
            .policy_ids
            .iter()
            .any(|id| id == "baseline-run-sandboxes")
    );

    req.context.sandboxes = vec!["siege".to_owned()];
    let allowed = authz.authorize(&req);
    assert!(
        allowed.allowed,
        "a listed sandbox class must be creatable, got {allowed:?}"
    );

    let sandbox = |owner: &str| Resource::Sandbox {
        org: org("seven30"),
        id: "sb-1".to_owned(),
        owner: owner.to_owned(),
        class: "siege".to_owned(),
    };
    let own = authz.authorize(&request(
        run_principal("seven30"),
        Action::SandboxUse,
        sandbox("run:seven30/marrow/marrow/01J00000000000000000000000"),
    ));
    assert!(own.allowed, "a run may use its own sandbox, got {own:?}");
    let foreign = authz.authorize(&request(
        run_principal("seven30"),
        Action::SandboxUse,
        sandbox("user:shdrch"),
    ));
    assert!(!foreign.allowed);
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
fn org_services_may_write_attestations_but_runs_may_not() {
    let authz = authorizer(&[]);
    let org_resource = Resource::Org {
        org: org("seven30"),
    };
    let user_decision = authz.authorize(&request(
        user("seven30", "shdrch", &[]),
        Action::AttestationWrite,
        org_resource.clone(),
    ));
    assert!(
        user_decision.allowed,
        "users may attest, got {user_decision:?}"
    );
    let service_decision = authz.authorize(&request(
        service("seven30", "ci:seven30/marrow"),
        Action::AttestationWrite,
        org_resource.clone(),
    ));
    assert!(
        service_decision.allowed,
        "services may attest, got {service_decision:?}"
    );
    let run_decision = authz.authorize(&request(
        run_principal("seven30"),
        Action::AttestationWrite,
        org_resource,
    ));
    assert!(
        !run_decision.allowed,
        "runs may not attest, got {run_decision:?}"
    );
    let cross_org = authz.authorize(&request(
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
    let user_create = authz.authorize(&request(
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

    let service_create = authz.authorize(&request(
        service("seven30", "ci:seven30/marrow"),
        Action::SessionCreate,
        operation_resource("seven30", "say"),
    ));
    assert!(
        service_create.allowed,
        "services may create sessions, got {service_create:?}"
    );

    let run_create = authz.authorize(&request(
        run_principal("seven30"),
        Action::SessionCreate,
        operation_resource("seven30", "say"),
    ));
    assert!(
        !run_create.allowed,
        "runs get no default create permit, got {run_create:?}"
    );

    let cross_org = authz.authorize(&request(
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
fn run_principal_creates_sessions_only_on_agents_in_calls() {
    let authz = authorizer(&[]);
    for op in ["say", "shape"] {
        let mut req = request(
            run_principal("seven30"),
            Action::SessionCreate,
            operation_resource("seven30", op),
        );
        req.context.calls = vec!["marrow.say".to_owned()];
        let decision = authz.authorize(&req);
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
                        .any(|id| id == "baseline-run-session-create")
                );
            }
        }
    }

    let permitting = authorizer(&[(
        "org-run-session-create",
        r#"permit(principal is Run, action == Action::"session::create", resource is Operation);"#,
    )]);
    let mut req = request(
        run_principal("seven30"),
        Action::SessionCreate,
        operation_resource("seven30", "say"),
    );
    req.context.calls = vec!["marrow.say".to_owned()];
    let decision = permitting.authorize(&req);
    assert!(
        decision.allowed,
        "a listed call must be creatable, got {decision:?}"
    );
}

#[test]
fn session_use_read_close_are_owner_only() {
    let authz = authorizer(&[(
        "org-widen-sessions",
        r#"permit(principal, action in [Action::"session::use", Action::"session::read", Action::"session::close"], resource is Session);"#,
    )]);
    let mine = || session_resource("seven30", "user:shdrch", "marrow.say");
    for action in [
        Action::SessionUse,
        Action::SessionRead,
        Action::SessionClose,
    ] {
        let owner =
            authorizer(&[]).authorize(&request(user("seven30", "shdrch", &[]), action, mine()));
        assert!(owner.allowed, "the owner may {action}, got {owner:?}");
        assert!(
            owner
                .policy_ids
                .iter()
                .any(|id| id == "baseline-default-session-owner")
        );

        let stranger =
            authorizer(&[]).authorize(&request(user("seven30", "other", &[]), action, mine()));
        assert!(
            !stranger.allowed,
            "a non-owner may not {action} by default, got {stranger:?}"
        );

        let widened = authz.authorize(&request(user("seven30", "other", &[]), action, mine()));
        assert!(
            widened.allowed,
            "an org policy may widen session access, got {widened:?}"
        );

        let cross_org = authorizer(&[]).authorize(&request(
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

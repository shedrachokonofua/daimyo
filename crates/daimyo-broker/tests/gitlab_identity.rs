//! Per-agent identities against a stateful fake GitLab and a fresh database.
//! Requires DAIMYO_TEST_DATABASE_URL (the same dev stack as mint.rs).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{Duration, Utc};
use daimyo_broker::MintContext;
use daimyo_broker::{Broker, BrokerConfig};
use daimyo_identity::{Signer, SignerError};
use daimyo_store::Store;
use daimyo_types::contract::TaskContext;
use daimyo_types::crd::{GitAccess, GrantSpec, SecretRef};
use daimyo_types::grants::IssuedGrant;
use daimyo_types::ids::{OrgName, TaskId};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use url::Url;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

struct StubSigner;

#[async_trait]
impl Signer for StubSigner {
    async fn kid(&self, _org: &OrgName) -> Result<String, SignerError> {
        Ok("test-kid".into())
    }

    async fn sign_es256(
        &self,
        _org: &OrgName,
        input: &[u8],
    ) -> Result<(String, Vec<u8>), SignerError> {
        Ok(("test-kid".into(), input.to_vec()))
    }

    async fn jwks(&self, _org: &OrgName) -> Result<Value, SignerError> {
        Ok(json!({"keys": []}))
    }
}

struct StaticSecrets;

#[async_trait]
impl daimyo_broker::SecretStore for StaticSecrets {
    async fn read(
        &self,
        path: &str,
        key: &str,
    ) -> daimyo_broker::Result<daimyo_broker::SecretString> {
        assert_eq!((path, key), ("kv/daimyo/gitlab-admin", "token"));
        Ok(daimyo_broker::SecretString::new("glpat-admin"))
    }
}

#[derive(Default)]
struct GitlabState {
    users: BTreeMap<String, (u64, String)>,
    next_user: u64,
    members: BTreeMap<(String, u64), u8>,
    pats: Vec<Value>,
    next_pat: u64,
    delete_status: u16,
    fail_project: bool,
    fail_project_member: bool,
}

#[derive(Clone, Default)]
struct FakeGitlab(Arc<Mutex<GitlabState>>);

impl Respond for FakeGitlab {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let mut state = self.0.lock().unwrap();
        let route = request.url.path().strip_prefix("/api/v4/").unwrap_or("");
        let method = request.method.as_str();
        let body = request.body_json::<Value>().unwrap_or(Value::Null);
        let parts: Vec<_> = route.split('/').collect();
        let username = request
            .url
            .query_pairs()
            .find(|(key, _)| key == "username")
            .map(|(_, value)| value.into_owned());
        match (method, parts.as_slice()) {
            ("GET", ["users"]) => {
                let users: Vec<_> = state
                    .users
                    .iter()
                    .filter(|(name, _)| username.as_ref().is_none_or(|wanted| *name == wanted))
                    .map(|(name, (id, _))| json!({"id": id, "username": name}))
                    .collect();
                ResponseTemplate::new(200).set_body_json(users)
            }
            ("GET", ["users", id]) => {
                let id: u64 = id.parse().unwrap();
                match state.users.iter().find(|(_, (user, _))| *user == id) {
                    Some((name, (_, email))) => ResponseTemplate::new(200)
                        .set_body_json(json!({"id": id, "username": name, "email": email})),
                    None => ResponseTemplate::new(404),
                }
            }
            ("POST", ["users"]) => {
                let name = body["username"].as_str().expect("username").to_owned();
                let email = body["email"].as_str().expect("email").to_owned();
                if state.users.contains_key(&name) {
                    return ResponseTemplate::new(409);
                }
                state.next_user += 1;
                let id = 42 + state.next_user - 1;
                state.users.insert(name, (id, email));
                ResponseTemplate::new(201).set_body_json(json!({"id": id}))
            }
            ("GET", [kind @ ("groups" | "projects"), _]) => {
                if *kind == "projects" && state.fail_project {
                    return ResponseTemplate::new(404);
                }
                let id = if *kind == "groups" { 100 } else { 200 };
                ResponseTemplate::new(200).set_body_json(json!({"id": id}))
            }
            ("GET", [kind, id, "members", user]) => {
                let key = ((*kind).to_owned(), id.parse().unwrap());
                match state.members.get(&key) {
                    Some(level) => ResponseTemplate::new(200).set_body_json(
                        json!({"id": user.parse::<u64>().unwrap(), "access_level": level}),
                    ),
                    None => ResponseTemplate::new(404),
                }
            }
            ("POST", [kind, id, "members"]) | ("PUT", [kind, id, "members", _]) => {
                if *kind == "projects" && state.fail_project_member {
                    return ResponseTemplate::new(500);
                }
                let level = body["access_level"].as_u64().expect("access level") as u8;
                state
                    .members
                    .insert(((*kind).to_owned(), id.parse().unwrap()), level);
                ResponseTemplate::new(200).set_body_json(json!({"access_level": level}))
            }
            ("DELETE", [kind, id, "members", _]) => {
                state
                    .members
                    .remove(&((*kind).to_owned(), id.parse().unwrap()));
                ResponseTemplate::new(204)
            }
            ("POST", ["users", user, "personal_access_tokens"]) => {
                state.next_pat += 1;
                let id = 900 + state.next_pat;
                let user: u64 = user.parse().unwrap();
                state.pats.push(json!({
                    "id": id, "name": body["name"], "user_id": user,
                    "active": true, "revoked": false,
                }));
                ResponseTemplate::new(201).set_body_json(json!({
                    "id": id, "token": format!("glpat-task-{id}"),
                }))
            }
            ("GET", ["personal_access_tokens"]) => {
                ResponseTemplate::new(200).set_body_json(&state.pats)
            }
            ("DELETE", ["personal_access_tokens", id]) => {
                let id: u64 = id.parse().unwrap();
                state.pats.retain(|pat| pat["id"] != id);
                ResponseTemplate::new(if state.delete_status == 0 {
                    204
                } else {
                    state.delete_status
                })
            }
            _ => ResponseTemplate::new(404),
        }
    }
}

struct Fixture {
    broker: Broker,
    gitlab: MockServer,
    fake: FakeGitlab,
    store: Store,
    conn: PgConnection,
    _db: daimyo_store::TestDatabase,
}

async fn fixture(admin_configured: bool) -> Fixture {
    let base = std::env::var("DAIMYO_TEST_DATABASE_URL")
        .expect("DAIMYO_TEST_DATABASE_URL; start the dev stack with `task dev:up`");
    let db = daimyo_store::TestDatabase::create(&base)
        .await
        .expect("test database");
    let store = Store::connect(&db.url, &db.url).await.expect("store");
    let mut conn = PgConnection::connect(&db.url).await.expect("connection");
    let gitlab = MockServer::start().await;
    let fake = FakeGitlab::default();
    Mock::given(wiremock::matchers::header("PRIVATE-TOKEN", "glpat-admin"))
        .respond_with(fake.clone())
        .mount(&gitlab)
        .await;
    daimyo_store::orgs::upsert(
        &mut conn,
        "seven30",
        &json!({"git": {"identity": "perAgent", "allowedRepos": []}}),
        1,
    )
    .await
    .expect("org");
    let upstream = Url::parse(&gitlab.uri()).unwrap();
    let mut cfg = BrokerConfig::new(upstream.clone(), upstream.clone(), upstream.clone());
    if admin_configured {
        cfg.git_admin_token_secret = Some(SecretRef {
            path: "kv/daimyo/gitlab-admin".into(),
            key: "token".into(),
        });
    }
    cfg.git_identity_email_domain = Some("agents.example.test".into());
    let broker = Broker::new(
        Arc::new(daimyo_broker::LiteLlm::new(
            upstream.clone(),
            daimyo_broker::SecretString::new("unused-model-token"),
        )),
        Arc::new(daimyo_identity::TaskTokenIssuer::new(
            upstream,
            Arc::new(StubSigner),
        )),
        cfg,
        Arc::new(StaticSecrets),
    );
    let db = db.with_pools(&store);
    Fixture {
        broker,
        gitlab,
        fake,
        store,
        conn,
        _db: db,
    }
}

fn context() -> TaskContext {
    TaskContext {
        id: TaskId::generate(),
        org: "seven30".parse().unwrap(),
        project: "marrow".parse().unwrap(),
        agent: "marrow".parse().unwrap(),
        revision: "r-1".parse().unwrap(),
        config_version: 7,
        deadline: Utc::now() + Duration::minutes(30),
        trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
        session: None,
        resume: None,
        model: None,
        reasoning_effort: None,
        attribution: std::collections::BTreeMap::new(),
    }
}
fn mint_context(task: &TaskContext) -> MintContext {
    MintContext {
        trust: Default::default(),
        workload: daimyo_types::workload::Workload::Task(task.id.clone()),
        org: task.org.clone(),
        project: task.project.clone(),
        agent: task.agent.clone(),
        revision: task.revision.clone(),
        deadline: task.deadline,
        trigger: task.trigger.clone(),
        session: None,
        effective_model: None,
        narrowed_models: None,
        model_fallbacks: Default::default(),
        swarm: None,
        model_budget_cap_usd: None,
        shared_user: None,
    }
}

fn git(name: &str, repo: &str, access: GitAccess) -> GrantSpec {
    serde_json::from_value(json!({"name": name, "git": {"repo": repo, "access": access}}))
        .expect("git grant")
}

async fn mint(
    fix: &Fixture,
    task: &TaskContext,
    grants: &[GrantSpec],
) -> daimyo_types::grants::GrantsFile {
    fix.broker
        .mint(
            &fix.store,
            &mint_context(task),
            None,
            grants,
            &"shape".parse().unwrap(),
            None,
        )
        .await
        .expect("per-agent mint")
}

async fn requests(fix: &Fixture, method: &str, suffix: &str) -> Vec<Request> {
    fix.gitlab
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| request.method.as_str() == method && request.url.path().ends_with(suffix))
        .collect()
}

async fn open_grants(fix: &mut Fixture, task: &TaskContext) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM grants_issued WHERE workload_id = $1 AND revoked_at IS NULL",
    )
    .bind(task.id.as_str())
    .fetch_one(&mut fix.conn)
    .await
    .unwrap()
}

#[tokio::test]
async fn multi_git_grants_share_one_pat_and_persist_one_identity_and_max_memberships() {
    let mut fix = fixture(true).await;
    let task = context();
    let file = mint(
        &fix,
        &task,
        &[
            git("group-read", "seven30/*", GitAccess::Read),
            git("group-write", "seven30/*", GitAccess::Write),
            git("project", "seven30/repo", GitAccess::Read),
        ],
    )
    .await;
    let tokens: Vec<_> = file
        .grants
        .iter()
        .filter_map(|grant| match grant {
            IssuedGrant::Git { token, .. } => Some(token.expose()),
            _ => None,
        })
        .collect();
    assert_eq!(tokens, vec!["glpat-task-901"; 3]);
    let created = requests(&fix, "POST", "/users").await;
    assert_eq!(created.len(), 1);
    let user: Value = created[0].body_json().unwrap();
    assert_eq!(user["username"], "daimyo_seven30_marrow");
    assert_eq!(user["email"], "marrow.seven30@agents.example.test");
    assert_eq!(user["skip_confirmation"], true);
    assert_eq!(user["force_random_password"], true);
    let pats = requests(&fix, "POST", "/users/42/personal_access_tokens").await;
    assert_eq!(pats.len(), 1);
    let pat: Value = pats[0].body_json().unwrap();
    assert_eq!(pat["name"], format!("daimyo:{}", task.id));
    assert!(
        pat["scopes"]
            .as_array()
            .unwrap()
            .contains(&json!("write_repository"))
    );
    assert_eq!(
        pat["expires_at"],
        json!(
            (task.deadline + Duration::minutes(5))
                .date_naive()
                .succ_opt()
                .unwrap()
                .max((Utc::now() + Duration::days(1)).date_naive())
                .to_string()
        )
    );
    let identities: Vec<(String, String, i64)> =
        sqlx::query_as("SELECT org_id, agent, gitlab_user_id FROM git_identities")
            .fetch_all(&mut fix.conn)
            .await
            .unwrap();
    assert_eq!(identities, vec![("seven30".into(), "marrow".into(), 42)]);
    let members: Vec<(String, String, i16)> =
        sqlx::query_as("SELECT kind, path, access_level FROM git_memberships ORDER BY kind, path")
            .fetch_all(&mut fix.conn)
            .await
            .unwrap();
    // seven30/repo at Reporter sits under seven30 at Developer, so GitLab
    // would refuse the direct membership; only the group is requested.
    assert_eq!(members, vec![("group".into(), "seven30".into(), 30)]);
    let refs: Vec<Option<String>> = sqlx::query_scalar(
        "SELECT external_ref FROM grants_issued WHERE workload_id = $1 AND kind = 'git'",
    )
    .bind(task.id.as_str())
    .fetch_all(&mut fix.conn)
    .await
    .unwrap();
    assert_eq!(refs, vec![Some("gitlab-pat:901".into()); 3]);
    assert_eq!(
        fix.fake
            .0
            .lock()
            .unwrap()
            .members
            .get(&("groups".into(), 100)),
        Some(&30)
    );
    assert_eq!(
        fix.fake
            .0
            .lock()
            .unwrap()
            .members
            .get(&("projects".into(), 200)),
        None,
        "the covered project membership is never requested"
    );
}

/// GitLab expires a PAT at 00:00 UTC on `expires_at`. A deadline at 23:50 UTC
/// therefore needs the UTC date after that deadline, not the date of the
/// deadline itself, or the token dies before the grant does.
#[tokio::test]
async fn pat_expires_the_utc_date_after_the_grant_deadline_even_at_2350() {
    let fix = fixture(true).await;
    let mut task = context();
    let tomorrow = (Utc::now() + Duration::days(1)).date_naive();
    task.deadline = tomorrow.and_hms_opt(23, 50, 0).unwrap().and_utc();
    mint(&fix, &task, &[git("source", "seven30/*", GitAccess::Write)]).await;
    let pats = requests(&fix, "POST", "/users/42/personal_access_tokens").await;
    assert_eq!(pats.len(), 1);
    let pat: Value = pats[0].body_json().unwrap();
    let expected = (task.deadline + Duration::minutes(5))
        .date_naive()
        .succ_opt()
        .unwrap();
    assert!(
        expected > tomorrow,
        "{expected} must outlive the deadline's own date"
    );
    assert_eq!(pat["expires_at"], json!(expected.to_string()));
}

#[tokio::test]
async fn per_agent_base_url_override_is_refused_before_the_admin_token_is_sent() {
    let mut fix = fixture(true).await;
    daimyo_store::orgs::upsert(
        &mut fix.conn,
        "seven30",
        &json!({"git": {"identity": "perAgent", "baseUrl": "https://other.test", "allowedRepos": []}}),
        2,
    )
    .await
    .expect("org override");
    let error = fix
        .broker
        .mint(
            &fix.store,
            &mint_context(&context()),
            None,
            &[git("source", "seven30/*", GitAccess::Read)],
            &"shape".parse().unwrap(),
            None,
        )
        .await
        .expect_err("admin host mismatch");
    assert!(error.to_string().contains("spec.git.baseUrl"), "{error}");
    assert!(fix.gitlab.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_failed_reconcile_undoes_memberships_it_just_added() {
    let mut fix = fixture(true).await;
    fix.fake.0.lock().unwrap().fail_project_member = true;
    let result = fix
        .broker
        .mint(
            &fix.store,
            &mint_context(&context()),
            None,
            &[
                git("group", "seven30/*", GitAccess::Write),
                git("project", "other/repo", GitAccess::Read),
            ],
            &"shape".parse().unwrap(),
            None,
        )
        .await;
    assert!(
        result.is_err(),
        "the failed project member add fails the mint"
    );
    assert_eq!(
        requests(&fix, "DELETE", "/groups/100/members/42")
            .await
            .len(),
        1
    );
    assert!(
        !fix.fake
            .0
            .lock()
            .unwrap()
            .members
            .contains_key(&("groups".into(), 100))
    );
    let tracked: i64 = sqlx::query_scalar("SELECT count(*) FROM git_memberships")
        .fetch_one(&mut fix.conn)
        .await
        .unwrap();
    assert_eq!(tracked, 0);
}

#[tokio::test]
async fn missing_desired_project_fails_before_adding_any_membership() {
    let mut fix = fixture(true).await;
    fix.fake.0.lock().unwrap().fail_project = true;
    let result = fix
        .broker
        .mint(
            &fix.store,
            &mint_context(&context()),
            None,
            &[
                git("group", "seven30/*", GitAccess::Write),
                git("project", "other/repo", GitAccess::Read),
            ],
            &"shape".parse().unwrap(),
            None,
        )
        .await;
    assert!(result.is_err(), "the missing project fails the mint");
    assert!(
        requests(&fix, "POST", "/groups/100/members")
            .await
            .is_empty(),
        "path resolution runs before any membership mutation"
    );
    assert!(
        !fix.fake
            .0
            .lock()
            .unwrap()
            .members
            .contains_key(&("groups".into(), 100))
    );
    let tracked: i64 = sqlx::query_scalar("SELECT count(*) FROM git_memberships")
        .fetch_one(&mut fix.conn)
        .await
        .unwrap();
    assert_eq!(tracked, 0);
}

#[tokio::test]
async fn one_gitlab_user_cannot_back_two_agents() {
    let mut fix = fixture(true).await;
    mint(
        &fix,
        &context(),
        &[git("source", "seven30/*", GitAccess::Read)],
    )
    .await;
    let error = sqlx::query(
        "INSERT INTO git_identities (org_id, agent, gitlab_user_id) VALUES ('other', 'agent', 42)",
    )
    .execute(&mut fix.conn)
    .await
    .expect_err("the GitLab user is already bound");
    assert!(error.to_string().contains("unique"), "{error}");
}

fn context_for(org: &str, agent: &str) -> TaskContext {
    let mut task = context();
    task.org = org.parse().unwrap();
    task.agent = agent.parse().unwrap();
    task
}

async fn upsert_org(fix: &mut Fixture, org: &str) {
    daimyo_store::orgs::upsert(
        &mut fix.conn,
        org,
        &json!({"git": {"identity": "perAgent", "allowedRepos": []}}),
        1,
    )
    .await
    .expect("org");
}

/// Hyphenated org and agent names used to share one GitLab username
/// (`ab-cd`/`ef` and `ab`/`cd-ef`). Underscores keep those accounts apart.
#[tokio::test]
async fn hyphenated_org_and_agent_names_do_not_share_a_gitlab_user() {
    let mut fix = fixture(true).await;
    upsert_org(&mut fix, "ab-cd").await;
    upsert_org(&mut fix, "ab").await;
    mint(
        &fix,
        &context_for("ab-cd", "ef"),
        &[git("source", "seven30/*", GitAccess::Read)],
    )
    .await;
    mint(
        &fix,
        &context_for("ab", "cd-ef"),
        &[git("source", "seven30/*", GitAccess::Read)],
    )
    .await;
    let identities: Vec<(String, String, i64)> =
        sqlx::query_as("SELECT org_id, agent, gitlab_user_id FROM git_identities ORDER BY org_id")
            .fetch_all(&mut fix.conn)
            .await
            .unwrap();
    assert_eq!(identities.len(), 2, "{identities:?}");
    assert_ne!(identities[0].2, identities[1].2);
    let names: Vec<_> = fix.fake.0.lock().unwrap().users.keys().cloned().collect();
    assert_eq!(
        names,
        vec!["daimyo_ab-cd_ef".to_owned(), "daimyo_ab_cd-ef".to_owned()]
    );
}

/// A project or subgroup grant at or below an enclosing group's access is
/// already covered, so only the group membership is reconciled.
#[tokio::test]
async fn a_nested_grant_below_its_group_adds_only_the_group_membership() {
    let mut fix = fixture(true).await;
    mint(
        &fix,
        &context(),
        &[
            git("group", "so/*", GitAccess::Write),
            git("project", "so/docs", GitAccess::Read),
            git("subgroup", "so/docs/*", GitAccess::Read),
        ],
    )
    .await;
    let members: Vec<(String, String, i16)> =
        sqlx::query_as("SELECT kind, path, access_level FROM git_memberships ORDER BY kind, path")
            .fetch_all(&mut fix.conn)
            .await
            .unwrap();
    assert_eq!(members, vec![("group".into(), "so".into(), 30)]);
    assert_eq!(requests(&fix, "GET", "/projects/").await.len(), 0);
}

/// An account someone else already owns under the derived username is not
/// adopted, and the mint names that username.
#[tokio::test]
async fn mint_refuses_to_adopt_a_gitlab_user_with_a_different_email() {
    let mut fix = fixture(true).await;
    fix.fake.0.lock().unwrap().users.insert(
        "daimyo_seven30_marrow".into(),
        (7, "someone-else@example.test".into()),
    );
    let error = fix
        .broker
        .mint(
            &fix.store,
            &mint_context(&context()),
            None,
            &[git("source", "seven30/*", GitAccess::Read)],
            &"shape".parse().unwrap(),
            None,
        )
        .await
        .expect_err("a foreign account is not adopted");
    let message = error.to_string();
    assert!(message.contains("daimyo_seven30_marrow"), "{message}");
    assert!(message.contains("email"), "{message}");
    assert!(!message.contains("someone-else"), "{message}");
    let identities: i64 = sqlx::query_scalar("SELECT count(*) FROM git_identities")
        .fetch_one(&mut fix.conn)
        .await
        .unwrap();
    assert_eq!(identities, 0);
}

#[tokio::test]
async fn readonly_pat_is_reporter_scoped_and_second_mint_reuses_the_user() {
    let mut fix = fixture(true).await;
    let grants = [git("source", "seven30/*", GitAccess::Read)];
    mint(&fix, &context(), &grants).await;
    assert_eq!(requests(&fix, "GET", "/groups/seven30").await.len(), 1);
    mint(&fix, &context(), &grants).await;
    assert_eq!(
        requests(&fix, "GET", "/groups/seven30").await.len(),
        1,
        "second mint reuses the stored gitlab_id instead of re-resolving the path"
    );
    assert_eq!(requests(&fix, "POST", "/users").await.len(), 1);
    let pats = requests(&fix, "POST", "/users/42/personal_access_tokens").await;
    assert_eq!(pats.len(), 2);
    for request in pats {
        let pat: Value = request.body_json().unwrap();
        assert_eq!(pat["scopes"], json!(["read_repository"]));
    }
    assert_eq!(
        fix.fake
            .0
            .lock()
            .unwrap()
            .members
            .get(&("groups".into(), 100)),
        Some(&20)
    );
    let identities: i64 = sqlx::query_scalar("SELECT count(*) FROM git_identities")
        .fetch_one(&mut fix.conn)
        .await
        .unwrap();
    assert_eq!(identities, 1);
}

#[tokio::test]
async fn dropping_a_group_removes_only_the_membership_daimyo_tracks() {
    let mut fix = fixture(true).await;
    fix.fake
        .0
        .lock()
        .unwrap()
        .members
        .insert(("groups".into(), 999), 40);
    mint(
        &fix,
        &context(),
        &[
            git("group", "seven30/*", GitAccess::Read),
            git("project", "seven30/repo", GitAccess::Write),
        ],
    )
    .await;
    let mut next = context();
    next.revision = "r-2".parse().unwrap();
    mint(
        &fix,
        &next,
        &[git("project", "seven30/repo", GitAccess::Read)],
    )
    .await;
    let deleted = requests(&fix, "DELETE", "/members/42").await;
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0].url.path(), "/api/v4/groups/100/members/42");
    {
        let state = fix.fake.0.lock().unwrap();
        assert!(!state.members.contains_key(&("groups".into(), 100)));
        assert_eq!(state.members.get(&("groups".into(), 999)), Some(&40));
        // r-2 grants the project read only: the tracked membership drops to Reporter.
        assert_eq!(state.members.get(&("projects".into(), 200)), Some(&20));
    }
    let rows: Vec<(String, String)> = sqlx::query_as("SELECT kind, path FROM git_memberships")
        .fetch_all(&mut fix.conn)
        .await
        .unwrap();
    assert_eq!(rows, vec![("project".into(), "seven30/repo".into())]);
}

#[tokio::test]
async fn revoke_deduplicates_shared_pat_and_treats_404_as_already_revoked() {
    for status in [204, 404] {
        let mut fix = fixture(true).await;
        fix.fake.0.lock().unwrap().delete_status = status;
        let task = context();
        mint(
            &fix,
            &task,
            &[
                git("group", "seven30/*", GitAccess::Write),
                git("project", "seven30/repo", GitAccess::Read),
            ],
        )
        .await;
        fix.broker
            .revoke(
                &mut fix.conn,
                &daimyo_types::workload::Workload::Task(task.id.clone()),
            )
            .await
            .expect("revoke");
        assert_eq!(open_grants(&mut fix, &task).await, 0);
        fix.broker
            .revoke(
                &mut fix.conn,
                &daimyo_types::workload::Workload::Task(task.id.clone()),
            )
            .await
            .expect("idempotent revoke");
        assert_eq!(
            requests(&fix, "DELETE", "/personal_access_tokens/901")
                .await
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn preexisting_desired_membership_is_not_adopted_or_removed() {
    let mut fix = fixture(true).await;
    fix.fake
        .0
        .lock()
        .unwrap()
        .members
        .insert(("groups".into(), 100), 40);
    mint(
        &fix,
        &context(),
        &[git("group", "seven30/*", GitAccess::Read)],
    )
    .await;
    let tracked: i64 = sqlx::query_scalar("SELECT count(*) FROM git_memberships")
        .fetch_one(&mut fix.conn)
        .await
        .unwrap();
    assert_eq!(
        tracked, 0,
        "a human-managed membership must not become broker-owned"
    );
    mint(
        &fix,
        &context(),
        &[git("project", "seven30/repo", GitAccess::Read)],
    )
    .await;
    assert!(
        requests(&fix, "DELETE", "/groups/100/members/42")
            .await
            .is_empty()
    );
    assert!(
        requests(&fix, "PUT", "/groups/100/members/42")
            .await
            .is_empty()
    );
    assert_eq!(
        fix.fake
            .0
            .lock()
            .unwrap()
            .members
            .get(&("groups".into(), 100)),
        Some(&40)
    );
}

#[tokio::test]
async fn per_agent_mint_names_the_missing_admin_token_setting() {
    let mut fix = fixture(false).await;
    let task = context();
    let error = fix
        .broker
        .mint(
            &fix.store,
            &mint_context(&task),
            None,
            &[git("source", "seven30/*", GitAccess::Read)],
            &"shape".parse().unwrap(),
            None,
        )
        .await
        .expect_err("missing admin configuration");
    assert!(
        error.to_string().contains("git.adminTokenSecret"),
        "{error}"
    );
    assert!(fix.gitlab.received_requests().await.unwrap().is_empty());
    assert_eq!(open_grants(&mut fix, &task).await, 0);
}

async fn insert_task(fix: &mut Fixture, task: &TaskContext, state: &str) {
    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, trigger, principal, deadline) \
         VALUES ($1, $2, $3, $4, 'shape', $5, $7, '{}'::jsonb, '{}'::jsonb, 'user:shdrch', $6)",
    ).bind(task.id.as_str()).bind(task.org.as_str()).bind(task.project.as_str())
        .bind(task.agent.as_str()).bind(task.revision.as_str()).bind(task.deadline)
        .bind(state)
        .execute(&mut fix.conn).await.expect("task row");
}

#[tokio::test]
async fn sweep_revokes_terminal_pat_and_unrecorded_leftover_but_not_live_or_foreign_pats() {
    let mut fix = fixture(true).await;
    let terminal = context();
    mint(
        &fix,
        &terminal,
        &[git("source", "seven30/*", GitAccess::Read)],
    )
    .await;
    insert_task(&mut fix, &terminal, "succeeded").await;
    let orphan = context();
    insert_task(&mut fix, &orphan, "succeeded").await;
    let live = context();
    insert_task(&mut fix, &live, "running").await;
    {
        let mut state = fix.fake.0.lock().unwrap();
        for (id, name) in [
            (902, format!("daimyo:{}", orphan.id)),
            (903, format!("daimyo:{}", live.id)),
            (904, "human-token".into()),
            (905, "daimyo:not-a-task-id".into()),
        ] {
            state.pats.push(
                json!({"id": id, "name": name, "user_id": 42, "active": true, "revoked": false}),
            );
        }
    }
    let finish: daimyo_broker::FinishTasks = Arc::new(|_| Box::pin(async {}));
    fix.broker.sweep(&fix.store, &finish).await.expect("sweep");
    assert_eq!(open_grants(&mut fix, &terminal).await, 0);
    assert_eq!(
        requests(&fix, "DELETE", "/personal_access_tokens/901")
            .await
            .len(),
        1
    );
    assert_eq!(
        requests(&fix, "DELETE", "/personal_access_tokens/902")
            .await
            .len(),
        1
    );
    for id in [903, 904, 905] {
        assert!(
            requests(&fix, "DELETE", &format!("/personal_access_tokens/{id}"))
                .await
                .is_empty()
        );
    }
    fix.broker
        .sweep(&fix.store, &finish)
        .await
        .expect("second sweep");
    assert_eq!(
        requests(&fix, "DELETE", "/personal_access_tokens/901")
            .await
            .len(),
        1
    );
    assert_eq!(
        requests(&fix, "DELETE", "/personal_access_tokens/902")
            .await
            .len(),
        1
    );
}

fn gitlab_api(name: &str, base: &str) -> GrantSpec {
    serde_json::from_value(json!({
        "name": name,
        "http": {"baseUrl": base, "pathPrefixes": ["/api/v4/"], "auth": {"gitlab": {}}},
    }))
    .expect("gitlab api grant")
}

async fn pat_scopes(fix: &Fixture) -> Vec<Value> {
    let pats = requests(fix, "POST", "/users/42/personal_access_tokens").await;
    assert_eq!(pats.len(), 1, "one PAT per task");
    let pat: Value = pats[0].body_json().unwrap();
    pat["scopes"].as_array().unwrap().clone()
}

/// The REST API grant rides the task's one PAT: `read_api` joins the git
/// scope, the sidecar sends it as a bearer token, and revoking the task
/// deletes the PAT once although two rows reference it.
#[tokio::test]
async fn gitlab_api_grant_shares_the_task_pat_with_read_api_added() {
    let mut fix = fixture(true).await;
    let task = context();
    let file = mint(
        &fix,
        &task,
        &[
            git("source", "seven30/*", GitAccess::Write),
            gitlab_api("gitlab", &fix.gitlab.uri()),
        ],
    )
    .await;
    assert_eq!(
        pat_scopes(&fix).await,
        vec![json!("write_repository"), json!("read_api")]
    );
    let credential = file
        .grants
        .iter()
        .find_map(|grant| match grant {
            IssuedGrant::Http { credential, .. } => credential.as_ref(),
            _ => None,
        })
        .expect("http credential");
    assert_eq!(credential.header, "Authorization");
    assert_eq!(credential.token.expose(), "Bearer glpat-task-901");
    let refs: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT kind, external_ref FROM grants_issued WHERE workload_id = $1 AND kind IN ('git', 'http') ORDER BY kind",
    )
    .bind(task.id.as_str())
    .fetch_all(&mut fix.conn)
    .await
    .unwrap();
    assert_eq!(
        refs,
        vec![
            ("git".into(), Some("gitlab-pat:901".into())),
            ("http".into(), Some("gitlab-pat:901".into())),
        ]
    );
    fix.broker
        .revoke(
            &mut fix.conn,
            &daimyo_types::workload::Workload::Task(task.id.clone()),
        )
        .await
        .expect("revoke");
    assert_eq!(open_grants(&mut fix, &task).await, 0);
    assert_eq!(
        requests(&fix, "DELETE", "/personal_access_tokens/901")
            .await
            .len(),
        1
    );
}

/// Without git grants the PAT carries `read_api` alone and the agent's user
/// gets no membership; its API reads see what any signed-in user sees.
#[tokio::test]
async fn gitlab_api_grant_alone_mints_a_read_api_only_pat() {
    let mut fix = fixture(true).await;
    mint(&fix, &context(), &[gitlab_api("gitlab", &fix.gitlab.uri())]).await;
    assert_eq!(pat_scopes(&fix).await, vec![json!("read_api")]);
    let tracked: i64 = sqlx::query_scalar("SELECT count(*) FROM git_memberships")
        .fetch_one(&mut fix.conn)
        .await
        .unwrap();
    assert_eq!(tracked, 0);
}

async fn refused(fix: &Fixture, grants: &[GrantSpec]) -> String {
    fix.broker
        .mint(
            &fix.store,
            &mint_context(&context()),
            None,
            grants,
            &"shape".parse().unwrap(),
            None,
        )
        .await
        .expect_err("refused")
        .to_string()
}

/// The PAT may only reach the server's GitLab, and an `orgToken` org has no
/// agent user to mint it for; both refuse before any GitLab call.
#[tokio::test]
async fn gitlab_api_grant_refuses_another_host_and_an_org_token_org() {
    let mut fix = fixture(true).await;
    let error = refused(&fix, &[gitlab_api("gitlab", "https://other.test")]).await;
    assert!(error.contains("git.defaultBaseUrl"), "{error}");
    assert!(fix.gitlab.received_requests().await.unwrap().is_empty());

    daimyo_store::orgs::upsert(
        &mut fix.conn,
        "seven30",
        &json!({"git": {"identity": "orgToken", "allowedRepos": []}}),
        2,
    )
    .await
    .expect("org token org");
    let error = refused(&fix, &[gitlab_api("gitlab", &fix.gitlab.uri())]).await;
    assert!(error.contains("perAgent"), "{error}");
    assert!(fix.gitlab.received_requests().await.unwrap().is_empty());
}

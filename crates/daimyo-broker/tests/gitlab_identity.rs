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
    user_exists: bool,
    members: BTreeMap<(String, u64), u8>,
    pats: Vec<Value>,
    next_pat: u64,
    delete_status: u16,
    fail_project: bool,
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
        match (method, parts.as_slice()) {
            ("GET", ["users"]) => {
                let users = if state.user_exists {
                    json!([{"id": 42, "username": "daimyo-seven30-marrow"}])
                } else {
                    json!([])
                };
                ResponseTemplate::new(200).set_body_json(users)
            }
            ("POST", ["users"]) => {
                state.user_exists = true;
                ResponseTemplate::new(201).set_body_json(json!({"id": 42}))
            }
            ("GET", [kind @ ("groups" | "projects"), _]) => {
                if *kind == "projects" && state.fail_project {
                    return ResponseTemplate::new(404);
                }
                let id = if *kind == "groups" { 100 } else { 200 };
                ResponseTemplate::new(200).set_body_json(json!({"id": id}))
            }
            ("GET", [kind, id, "members", "42"]) => {
                let key = ((*kind).to_owned(), id.parse().unwrap());
                match state.members.get(&key) {
                    Some(level) => ResponseTemplate::new(200)
                        .set_body_json(json!({"id": 42, "access_level": level})),
                    None => ResponseTemplate::new(404),
                }
            }
            ("POST", [kind, id, "members"]) | ("PUT", [kind, id, "members", "42"]) => {
                let level = body["access_level"].as_u64().expect("access level") as u8;
                state
                    .members
                    .insert(((*kind).to_owned(), id.parse().unwrap()), level);
                ResponseTemplate::new(200).set_body_json(json!({"id": 42, "access_level": level}))
            }
            ("DELETE", [kind, id, "members", "42"]) => {
                state
                    .members
                    .remove(&((*kind).to_owned(), id.parse().unwrap()));
                ResponseTemplate::new(204)
            }
            ("POST", ["users", "42", "personal_access_tokens"]) => {
                state.next_pat += 1;
                let id = 900 + state.next_pat;
                state.pats.push(json!({
                    "id": id, "name": body["name"], "user_id": 42,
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
    }
}
fn mint_context(task: &TaskContext) -> MintContext {
    MintContext {
        workload: daimyo_types::workload::Workload::Task(task.id.clone()),
        org: task.org.clone(),
        project: task.project.clone(),
        agent: task.agent.clone(),
        revision: task.revision.clone(),
        deadline: task.deadline,
        trigger: task.trigger.clone(),
        session: None,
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
    assert_eq!(user["username"], "daimyo-seven30-marrow");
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
        json!((Utc::now() + Duration::days(1)).date_naive().to_string())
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
    assert_eq!(
        members,
        vec![
            ("group".into(), "seven30".into(), 30),
            ("project".into(), "seven30/repo".into(), 20),
        ]
    );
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
        Some(&20)
    );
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
    fix.fake.0.lock().unwrap().fail_project = true;
    let result = fix
        .broker
        .mint(
            &fix.store,
            &mint_context(&context()),
            None,
            &[
                git("group", "seven30/*", GitAccess::Write),
                git("project", "seven30/repo", GitAccess::Read),
            ],
            &"shape".parse().unwrap(),
            None,
        )
        .await;
    assert!(result.is_err(), "the missing project fails the mint");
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

#[tokio::test]
async fn readonly_pat_is_reporter_scoped_and_second_mint_reuses_the_user() {
    let mut fix = fixture(true).await;
    let grants = [git("source", "seven30/*", GitAccess::Read)];
    mint(&fix, &context(), &grants).await;
    mint(&fix, &context(), &grants).await;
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
            git("group", "seven30/*", GitAccess::Write),
            git("project", "seven30/repo", GitAccess::Read),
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

//! A recovery consumer reads why a supervised machine dead-lettered and when
//! a member last finished a turn well. Neither may carry event contents.

use std::sync::Arc;

use daimyo_authz::Authorizer;
use daimyo_broker::{Broker, BrokerConfig, ModelKeyRequest, ModelKeys, StaticSecrets};
use daimyo_config::CompiledOperation;
use daimyo_engine::machine_host::{DeliverItem, tick};
use daimyo_engine::session::Sessions;
use daimyo_engine::swarm::{CreateSwarm, CreateSwarmMember, Swarms};
use daimyo_engine::{AuthzSource, EngineConfig, EngineDeps, Metrics};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::FakeBackend;
use daimyo_store::Store;
use daimyo_types::crd::{
    ConfigRef, GrantSpec, ModelGrant, OrgSpec, Quotas, Resources, SessionsSpec,
};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName};
use daimyo_types::principal::Principal;
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use url::Url;

const ORG: &str = "seven30";
const PROJECT: &str = "metatron";
const MARKER: &str = "hostile_marker_71c4";

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!("DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with `task dev:up`")
    })
}

fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("scheme");
    let (creds, tail) = rest.split_once('@').expect("credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

struct FakeModelKeys {
    spend: Arc<std::sync::Mutex<f64>>,
}

#[async_trait::async_trait]
impl ModelKeys for FakeModelKeys {
    async fn create(
        &self,
        _request: ModelKeyRequest,
    ) -> Result<(String, daimyo_types::grants::SecretString), daimyo_broker::BrokerError> {
        Ok((
            "key-1".into(),
            daimyo_types::grants::SecretString::new("sk-test"),
        ))
    }

    async fn spend(&self, _key_id: &str) -> Result<Option<f64>, daimyo_broker::BrokerError> {
        Ok(Some(*self.spend.lock().expect("spend lock")))
    }

    async fn user_spend(&self, _user_id: &str) -> Result<Option<f64>, daimyo_broker::BrokerError> {
        Ok(Some(*self.spend.lock().expect("spend lock")))
    }

    async fn delete(&self, _key_id: &str) -> Result<(), daimyo_broker::BrokerError> {
        Ok(())
    }
}

struct BaselineAuthz;

#[async_trait::async_trait]
impl AuthzSource for BaselineAuthz {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
        Ok(Arc::new(Authorizer::for_org(&[]).expect("baseline")))
    }
}

async fn seed_agent(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    name: &str,
    machine: Option<Value>,
) {
    let harness = daimyo_types::crd::HarnessKind::Molecule;
    let trust = daimyo_types::crd::AgentTrust::default();
    let compiled = daimyo_config::CompiledRevision {
        requirements: Vec::new(),
        // Members run the machine of their compiled revision.
        session_machine: machine.map(|m| serde_json::from_value(m).expect("machine def")),
        trust,
        image: "registry.example/agent@sha256:4f".to_owned(),
        harness: Some(harness),
        harness_image_custom: false,
        tool_policies: None,
        contract: "v1".to_owned(),
        operations: vec![CompiledOperation {
            name: OperationName::new("say").unwrap(),
            input_schema: json!({"type": "object"}),
            output_schema: json!({"type": "object"}),
            deadline: None,
        }],
        resources: Resources {
            cpu: "1".into(),
            memory: "2Gi".into(),
            workspace: "4Gi".into(),
            requests: None,
        },
        grants: vec![GrantSpec {
            name: "models".into(),
            model: Some(ModelGrant {
                models: vec!["claude-sonnet".into()],
                budget_usd: Some(5.0),
                gateway: false,
            }),
            git: None,
            http: None,
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        }, serde_json::from_value(
            json!({"name": "api", "http": {"baseUrl": "https://api.example", "pathPrefixes": ["/v1"]}}),
        )
        .unwrap()],
        sandboxes: Vec::new(),
        calls: Vec::new(),
        durability: None,
        config: Some(ConfigRef {
            bundle: name.into(),
            version: 1,
        }),
        config_contents: json!({}),
        content_hash: format!("hash-{name}"),
        memory: Vec::new(),
        mounts: Vec::new(),
        git_author: None,
    };
    daimyo_store::agents::upsert(
        conn,
        org.as_str(),
        project.as_str(),
        name,
        &serde_json::to_value(daimyo_types::crd::AgentSpec {
            requirements: Vec::new(),
            trust,
            project: project.clone(),
            description: None,
            contract: "v1".into(),
            image: Some(compiled.image.clone()),
            harness: None,
            resources: compiled.resources.clone(),
            operations: Vec::new(),
            config: compiled.config.clone(),
            grants: Vec::new(),
            sandboxes: Vec::new(),
            calls: Vec::new(),
            durability: None,
            triggers: Vec::new(),
            schedules: Vec::new(),
            endpoints: Default::default(),
            sessions: Some(SessionsSpec {
                enabled: true,
                idle_ttl: Some(daimyo_types::crd::Duration::parse("600s").unwrap()),
                max_lifetime: Some(daimyo_types::crd::Duration::parse("86400s").unwrap()),
                background_jobs: false,
                budget_usd: None,
                machine: None,
            }),
            memory: Vec::new(),
            mounts: Vec::new(),
            git: None,
        })
        .unwrap(),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .unwrap();
    daimyo_store::revisions::insert(
        conn,
        org.as_str(),
        name,
        "r-1",
        &compiled.content_hash,
        &serde_json::to_value(&compiled).unwrap(),
    )
    .await
    .unwrap();
    daimyo_store::revisions::set_ready(conn, org.as_str(), name, "r-1", true, &json!([]))
        .await
        .unwrap();
    daimyo_store::endpoints::upsert(conn, org.as_str(), name, "stable", "r-1", None, None)
        .await
        .unwrap();
}

struct Harness {
    _db: daimyo_store::TestDatabase,
    owner_url: String,
    deps: Arc<EngineDeps>,
    org: OrgName,
    project: ProjectName,
}

impl Harness {
    async fn new(machine: Value) -> Self {
        let db = daimyo_store::TestDatabase::create(&base_url())
            .await
            .expect("db");
        let owner_url = db.url.clone();
        let store = Store::connect(
            &url_for(
                &owner_url,
                "daimyo_api",
                owner_url.rsplit('/').next().unwrap(),
            ),
            &owner_url,
        )
        .await
        .expect("connect");
        let db = db.with_pools(&store);
        let org = OrgName::new(ORG).unwrap();
        let project = ProjectName::new(PROJECT).unwrap();

        let mut spec = serde_json::to_value(OrgSpec {
            external_agents: Default::default(),
            token_exchange: Vec::new(),
            litellm: None,
            lease_groups: Default::default(),
            issuers: Vec::new(),
            namespaces: daimyo_types::crd::Namespaces {
                config: "org-seven30".to_owned(),
                tasks: "seven30-tasks".to_owned(),
            },
            quotas: Quotas {
                concurrent_tasks: Some(10),
                concurrent_sandboxes: None,
                concurrent_sessions: Some(5),
            },
            budget: Default::default(),
            storage: daimyo_types::crd::Storage {
                bucket: "daimyo-seven30".to_owned(),
            },
            secrets: daimyo_types::crd::Secrets {
                openbao_path: "orgs/seven30".to_owned(),
            },
            webhooks: Vec::new(),
            git: None,
            tool_policies: Vec::new(),
            kubernetes: None,
        })
        .unwrap();
        if let Some(obj) = spec.as_object_mut() {
            obj.remove("git");
        }
        let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
        daimyo_store::orgs::upsert(&mut conn, ORG, &spec, 1)
            .await
            .expect("org");
        seed_agent(&mut conn, &org, &project, "auth", Some(machine)).await;
        conn.close().await.expect("close");

        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.example").unwrap(),
            signer,
        ));
        let broker = Arc::new(Broker::new(
            Arc::new(FakeModelKeys {
                spend: Default::default(),
            }),
            issuer,
            BrokerConfig::new(
                Url::parse("https://litellm.example").unwrap(),
                Url::parse("https://daimyo.example").unwrap(),
                Url::parse("https://git.example").unwrap(),
            ),
            Arc::new(StaticSecrets::new()),
        ));
        let cfg = EngineConfig::default();
        let search = daimyo_engine::postgres_search_backend(store.share(), broker.clone(), &cfg);
        let deps = Arc::new(EngineDeps {
            store,
            live: None,
            backend: Arc::new(FakeBackend::new()),
            broker,
            authz: Arc::new(BaselineAuthz),
            archive: None,
            sandbox: None,
            workflow: None,
            a2a_http: reqwest::Client::new(),
            metrics: Metrics::new(),
            cfg,
            search,
        });

        Self {
            _db: db,
            owner_url,
            deps,
            org,
            project,
        }
    }
}

/// A swarm with one supervised member machine under a supervised swarm
/// machine, after `event` has dead-lettered in the member.
struct Faulted {
    h: Harness,
    fault: Value,
    machine: String,
    event: String,
    view: daimyo_engine::swarm::machine::SwarmFlatView,
}

async fn fault_member(on_go: Value, event: Value) -> Faulted {
    let h = Harness::new(
        json!({"version": 2, "allowUntyped": true, "maxLifetime": "2h",
        "initial": "calling", "data": {"initial": {"kept": "1"}},
        "states": {
            "calling": {"capabilities": {"grants": ["api"]},
                        "timeout": {"after": "1h", "to": "done"}, "on": [on_go]},
            "done": {"terminal": true}}}),
    )
    .await;
    let swarms = Swarms::new(h.deps.clone());
    let owner = Principal::Service {
        org: h.org.clone(),
        id: "service:metatron".into(),
    };
    let swarm = swarms
        .create(
            &owner,
            &CreateSwarm {
                org: h.org.clone(),
                project: h.project.clone(),
                budget_usd: Some(5.0),
                member_turn_budget_usd: Some(1.0),
                members: vec![CreateSwarmMember {
                    agent: AgentName::new("auth").unwrap(),
                    operation: OperationName::new("say").unwrap(),
                    endpoint: None,
                    alias: None,
                    idle_ttl: None,
                    turn_budget_usd: None,
                    warm: false,
                    reply_to: None,
                    memory: Vec::new(),
                    declared_memory: Vec::new(),
                    idempotency_key: None,
                }],
                idempotency_key: "k-evidence".into(),
                on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let parent: daimyo_engine::swarm::machine::SwarmMachineSpec = serde_json::from_value(json!({
        "machine": {"version": 2, "allowUntyped": true, "maxLifetime": "2h", "initial": "watching",
            "states": {
                "watching": {"timeout": {"after": "1h", "to": "done"}, "on": []},
                "done": {"terminal": true}}}
    }))
    .unwrap();
    swarms
        .attach_machine(&owner, &swarm.id, &parent)
        .await
        .unwrap();
    let session = swarm.members[0].session_id.clone();
    let sessions = Sessions::new(h.deps.clone());
    tick(&h.deps).await.unwrap();
    let machine = sessions
        .machine(&owner, &session)
        .await
        .unwrap()
        .instance_id;

    // The ceiling the machine was admitted with loses `api` afterwards.
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let narrowed = sqlx::query(
        "UPDATE machine_instances SET ceiling = jsonb_set(ceiling, '{grants}', '[\"models\"]') \
         WHERE id = $1",
    )
    .bind(&machine)
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(narrowed.rows_affected(), 1);

    let delivered = sessions
        .deliver(
            &owner,
            &session,
            &DeliverItem {
                kind: "signal".into(),
                name: Some("go".into()),
                input: event,
                idempotency_key: "go".into(),
            },
        )
        .await
        .unwrap();
    for _ in 0..5 {
        tick(&h.deps).await.unwrap();
    }
    let after = sessions.machine(&owner, &session).await.unwrap();
    assert_eq!(after.status, "faulted", "{after:?}");
    assert_eq!(after.state, "calling");
    assert_eq!(after.data["kept"], 1, "the step rolled back");
    let view = swarms.flat_view(&owner, &swarm.id).await.unwrap();
    Faulted {
        fault: after.supervision["fault"].clone(),
        event: delivered.item.id,
        machine,
        view,
        h,
    }
}

/// Everything about the fault that leaves the database: the alerts, the
/// public events and what the parent machine hears.
async fn published(f: &Faulted) -> (Vec<(String, Value)>, String) {
    let mut conn = PgConnection::connect(&f.h.owner_url).await.unwrap();
    let alerts: Vec<(String, Value)> = sqlx::query_as(
        "SELECT reason, detail FROM machine_alerts WHERE instance_id = $1 AND published \
         ORDER BY reason",
    )
    .bind(&f.machine)
    .fetch_all(&mut conn)
    .await
    .unwrap();
    let notices: Vec<String> = sqlx::query_scalar(
        "SELECT to_jsonb(o)::text FROM outbox o \
         UNION ALL SELECT payload::text FROM machine_inbox WHERE kind = 'member'",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    let notices = notices.join("\n");
    assert!(notices.contains("daimyo.machine.alert.v1"), "{notices}");
    (alerts, notices)
}

async fn private_reason(f: &Faulted) -> String {
    let mut conn = PgConnection::connect(&f.h.owner_url).await.unwrap();
    sqlx::query_scalar("SELECT reason FROM machine_inbox WHERE id = $1 AND status = 'dead_letter'")
        .bind(&f.event)
        .fetch_one(&mut conn)
        .await
        .unwrap()
}

async fn assert_safe(f: &Faulted, expected: Value) {
    let mut fault = f.fault.clone();
    let object = fault.as_object_mut().expect("a fault");
    assert!(object.remove("at").is_some());
    assert!(object.remove("journal").is_some());
    assert_eq!(fault, expected);
    let (alerts, notices) = published(f).await;
    assert_eq!(
        alerts,
        [
            (
                "deadLetter".to_owned(),
                json!({"eventId": f.event, "kind": "signal"})
            ),
            ("faulted".to_owned(), f.fault.clone()),
        ]
    );
    assert!(!notices.contains(MARKER), "{notices}");
    assert!(!notices.contains("not within"), "{notices}");
}

#[tokio::test]
async fn a_refused_grant_is_named_and_nothing_else_leaves() {
    let f = fault_member(
        json!({"event": {"kind": "signal", "name": "go"}, "assign": {"kept": "2"},
               "actions": [{"call": {"name": "lookup", "grant": "api", "method": "GET",
                                     "path": "'/v1/' + event.payload.path"}}]}),
        json!({"path": MARKER}),
    )
    .await;
    assert_safe(
        &f,
        json!({"code": "deadLetter", "eventId": f.event, "state": "calling",
               "reasonCode": "grantRefused", "grant": "api"}),
    )
    .await;
    assert!(private_reason(&f).await.contains("grant `api`"));
    assert_eq!(f.view.members.len(), 1);
    assert_eq!(f.view.members[0].last_successful_turn_at, None);
}

#[tokio::test]
async fn an_error_quoting_the_event_is_only_classified() {
    let f = fault_member(
        json!({"event": {"kind": "signal", "name": "go"},
               "assign": {"kept": "data[event.payload.key]"}}),
        json!({ "key": MARKER }),
    )
    .await;
    let reason = private_reason(&f).await;
    assert!(
        reason.contains(MARKER),
        "the error quotes the event: {reason}"
    );
    assert_safe(
        &f,
        json!({"code": "deadLetter", "eventId": f.event, "state": "calling",
               "reasonCode": "evaluationFailed"}),
    )
    .await;
}

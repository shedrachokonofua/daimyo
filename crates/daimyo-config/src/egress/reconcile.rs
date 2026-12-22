//! Reconcile one namespaced policy. No database transaction spans Kubernetes I/O.
use super::*;
use crate::{CompiledRevision, ControllerConfig, ControllerError};
use daimyo_store::{Store, egress, mirror::MirroredKind};
use daimyo_types::{
    crd::{Agent, Condition, DurabilitySpec, HarnessKind, SandboxClass, tasks_namespace},
    ids::OrgName,
};
use kube::{
    Api, Client, ResourceExt,
    api::{DeleteParams, PostParams, Preconditions},
    core::{ApiResource, DynamicObject, GroupVersionKind},
};
use sqlx::PgConnection;

const OWNER: &str = "daimyo.shdr.ch/egress-controller";

fn resource() -> ApiResource {
    ApiResource::from_gvk_with_plural(
        &GroupVersionKind::gvk("cilium.io", "v2", "CiliumNetworkPolicy"),
        "ciliumnetworkpolicies",
    )
}

fn accepted(object: &DynamicObject) -> bool {
    let status = &object.data["status"];
    // A successful write only proves storage. Require a positive Cilium
    // observation as well as the installation's enforcement assertion.
    let valid = status["conditions"].as_array().is_some_and(|cs| {
        cs.iter().any(|c| {
            c["type"] == "Valid"
                && c["status"] == "True"
                && c["observedGeneration"]
                    .as_i64()
                    .is_none_or(|g| Some(g) == object.metadata.generation)
        })
    });
    let enforcing = status["nodes"].as_object().is_some_and(|ns| {
        !ns.is_empty()
            && ns
                .values()
                .all(|n| n["enforcing"] == true && n["ok"] == true)
    });
    (valid || enforcing)
        && object.metadata.deletion_timestamp.is_none()
        && !status["conditions"].as_array().is_some_and(|cs| {
            cs.iter().any(|c| {
                (c["type"] == "Valid" && c["status"] != "True")
                    || (c["type"] == "Error" && c["status"] == "True")
            })
        })
        && !status["nodes"].as_object().is_some_and(|nodes| {
            nodes.values().any(|n| {
                n["ok"] == false
                    || n["enforcing"] == false
                    || n["error"].as_str().is_some_and(|s| !s.is_empty())
            })
        })
}

// Use resourceVersion on replacement and UID preconditions on deletion.
// Cross-namespace ownerReferences are invalid. Never adopt a foreign CNP.
async fn sync(
    client: Client,
    org: &OrgName,
    instance: &str,
    name: &str,
    desired: Option<Vec<Value>>,
) -> Result<bool, String> {
    let resource = resource();
    let api: Api<DynamicObject> = Api::namespaced_with(client, &tasks_namespace(org), &resource);
    let existing = api.get_opt(name).await.map_err(|e| e.to_string())?;
    if let Some(current) = &existing
        && current.labels().get(OWNER).map(String::as_str) != Some(instance)
    {
        return Err("policy belongs to another controller".into());
    }
    let Some(specs) = desired else {
        if let Some(current) = existing {
            let params = DeleteParams {
                preconditions: Some(Preconditions {
                    uid: current.metadata.uid,
                    resource_version: current.metadata.resource_version,
                }),
                ..Default::default()
            };
            api.delete(name, &params).await.map_err(|e| e.to_string())?;
        }
        return Ok(false);
    };
    let matches =
        |o: &DynamicObject| o.data["spec"].is_null() && o.data["specs"].as_array() == Some(&specs);
    let mut policy = DynamicObject::new(name, &resource);
    policy.labels_mut().insert(OWNER.into(), instance.into());
    policy.data = json!({"specs":specs});
    let params = PostParams::default();
    let observed = match existing {
        Some(o) if matches(&o) => o,
        Some(o) => {
            policy.metadata.resource_version = o.metadata.resource_version;
            // A PUT may echo status from the previous policy generation.
            // Wait for a subsequent observation before issuing a receipt.
            api.replace(name, &params, &policy)
                .await
                .map_err(|e| e.to_string())?;
            return Ok(false);
        }
        None => api
            .create(&params, &policy)
            .await
            .map_err(|e| e.to_string())?,
    };
    Ok(matches(&observed) && accepted(&observed))
}

fn condition(on: bool, reason: &str, msg: &str) -> Condition {
    Condition::new(
        "EgressApplied",
        if on { "True" } else { "False" },
        reason,
        msg,
    )
}

async fn apply(
    client: Client,
    org: &OrgName,
    config: &ControllerConfig,
    name: &str,
    desired: Result<Option<Vec<Value>>, String>,
) -> Condition {
    let Some(cfg) = config.egress.as_ref().filter(|c| c.enabled) else {
        return condition(false, "Disabled", "Cilium policy management disabled");
    };
    let desired = match desired {
        Ok(x) => x,
        Err(e) => return condition(false, "InvalidDestination", &e),
    };
    let needed = desired.is_some();
    match tokio::time::timeout(
        std::time::Duration::from_secs(10),
        sync(client, org, &config.instance, name, desired),
    )
    .await
    {
        Ok(Ok(_)) if !needed => condition(false, "NoPod", "No active Kata revision"),
        Ok(Ok(true)) if cfg.enforcement_confirmed => condition(
            true,
            "Applied",
            "Cilium policy matches the compiled destinations",
        ),
        Ok(Ok(true)) => condition(
            false,
            "EnforcementUnconfirmed",
            "Policy installed, cluster enforcement has not been confirmed",
        ),
        Ok(Ok(false)) => condition(
            false,
            "NotEnforcing",
            "Cilium has not accepted the requested policy",
        ),
        Ok(Err(err)) => {
            tracing::warn!(%name,%err,"Cilium policy reconciliation failed");
            condition(
                false,
                "PolicyUnavailable",
                "Cannot reconcile Cilium policy. Check CRD availability and RBAC",
            )
        }
        Err(_) => condition(false, "PolicyTimeout", "Cilium policy request timed out"),
    }
}

pub(crate) async fn remove(
    client: Client,
    config: &ControllerConfig,
    kind: MirroredKind,
    org: &str,
    name: &str,
) -> bool {
    let prefix = match kind {
        MirroredKind::Agent => "agent",
        MirroredKind::SandboxClass => "sandbox",
        _ => return true,
    };
    let Ok(org) = OrgName::new(org) else {
        return true;
    };
    let status = apply(
        client,
        &org,
        config,
        &format!("daimyo-{prefix}-{name}"),
        Ok(None),
    )
    .await;
    matches!(status.reason.as_str(), "Disabled" | "NoPod")
}

pub(crate) async fn class(
    client: Client,
    config: &ControllerConfig,
    org: &OrgName,
    class: &SandboxClass,
) -> Condition {
    let name = class.name_any();
    let desired = sandbox(
        org.as_str(),
        &name,
        &class.spec,
        config.egress.as_ref().and_then(|c| c.git_proxy.as_ref()),
    );
    apply(
        client,
        org,
        config,
        &format!("daimyo-sandbox-{name}"),
        desired.map(Some),
    )
    .await
}

fn mediated(molecule: bool, applied: bool, auth: bool) -> bool {
    molecule || (applied && auth)
}

#[derive(serde::Deserialize)]
struct NetworkPin {
    grants: Vec<GrantSpec>,
    harness: Option<HarnessKind>,
    durability: Option<DurabilitySpec>,
}

pub(crate) async fn agent(
    store: &Store,
    client: Client,
    config: &ControllerConfig,
    org: &OrgName,
    agent: &Agent,
) -> Result<Vec<Condition>, ControllerError> {
    let name = agent.name_any();
    let generation = agent.metadata.generation.unwrap_or(1);
    let mut db = store.engine_conn().await?;
    let revisions = egress::active(&mut db, org.as_str(), &name).await?;
    let org_row = daimyo_store::orgs::get(&mut db, org.as_str()).await?;
    drop(db);
    let mut plan = Plan::default();
    let molecule = agent
        .spec
        .harness
        .as_ref()
        .is_some_and(|h| h.kind.is_molecule());
    let desired = (|| {
        let mut cfg = config.egress.clone();
        if let Some(cfg) = &mut cfg
            && let Some(git) = org_row
                .as_ref()
                .and_then(|o| o.spec.pointer("/git/baseUrl"))
                .and_then(Value::as_str)
        {
            cfg.git = Url::parse(git).map_err(|_| "invalid org Git URL")?;
        }
        for (id, fields, session) in revisions {
            let rev: NetworkPin =
                serde_json::from_value(fields).map_err(|_| "unreadable active revision")?;
            if rev.harness.is_some_and(|h| h.is_molecule()) {
                continue;
            }
            let journal = rev.durability.is_some_and(|d| d.resumes())
                || session
                || agent.spec.sessions.as_ref().is_some_and(|s| s.enabled);
            plan.include(cfg.as_ref(), &id, &rev.grants, journal)?;
        }
        Ok((!plan.revisions.is_empty()).then(|| {
            vec![policy(
                org.as_str(),
                "agent",
                &name,
                std::mem::take(&mut plan.rules),
            )]
        }))
    })();
    let applied = apply(
        client,
        org,
        config,
        &format!("daimyo-agent-{name}"),
        desired,
    )
    .await;
    if !molecule && plan.unauthenticated.is_empty() {
        plan.inspect_auth("current", &agent.spec.grants);
    }
    let auth = plan.unauthenticated.is_empty();
    let pod_guarantee = mediated(false, applied.status == "True", auth);
    let mut db = store.engine_conn().await?;
    let covered = if pod_guarantee {
        plan.revisions.into_iter().collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    egress::record(&mut db, org.as_str(), &name, generation, &covered).await?;
    let warning = if auth {
        Condition::new(
            "UnauthenticatedUpstream",
            "False",
            "NoBypass",
            "No unauthenticated HTTP or MCP grants",
        )
    } else {
        Condition::new(
            "UnauthenticatedUpstream",
            "True",
            "SidecarBypass",
            format!(
                "D-3: shared network permits direct access without tool policy: {}",
                plan.unauthenticated
                    .into_iter()
                    .take(16)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        )
    };
    let guarantee = if mediated(molecule, applied.status == "True", auth) {
        Condition::new(
            "MediatedEgress",
            "True",
            if molecule {
                "Molecule"
            } else {
                "Authenticated"
            },
            "mediated_egress",
        )
    } else {
        Condition::new("MediatedEgress", "False", "Unmediated", "unmediated_egress")
    };
    Ok(vec![applied, warning, guarantee])
}

/// Recheck placement at admission and dispatch. Never trust a CR status.
pub async fn check_placement(
    conn: &mut PgConnection,
    org: &str,
    agent: &str,
    revision: &str,
    compiled: &CompiledRevision,
) -> Result<(), String> {
    if compiled.requirements.is_empty() || compiled.harness.is_some_and(|h| h.is_molecule()) {
        return Ok(());
    }
    let verified = egress::verified(conn, org, agent, revision)
        .await
        .map_err(|_| "cannot verify mediated_egress")?;
    if verified {
        Ok(())
    } else {
        Err("placement requires mediated_egress: no verified authenticated policy for this revision".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{controller::tests::scripted, egress::tests::config};

    fn controller() -> ControllerConfig {
        ControllerConfig {
            egress: Some(config()),
            ..Default::default()
        }
    }

    fn missing() -> Value {
        json!({"kind":"Status","apiVersion":"v1","status":"Failure","code":404,"reason":"NotFound","message":"absent"})
    }

    fn observed(specs: Vec<Value>) -> Value {
        json!({"apiVersion":"cilium.io/v2","kind":"CiliumNetworkPolicy",
            "metadata":{"name":"daimyo-agent-echo","resourceVersion":"12","generation":2,"uid":"old","labels":{(OWNER):"daimyo"}},
            "specs":specs,"status":{"conditions":[{"type":"Valid","status":"True","observedGeneration":2}]}})
    }

    #[tokio::test]
    async fn class_reports_only_its_verified_network() {
        let org = OrgName::new("qa").unwrap();
        let shell = SandboxClass::new(
            "shell",
            serde_json::from_value(json!({
                "image":"example","resources":{"cpu":"1","memory":"1Gi","workspace":"1Gi"},
                "defaultTtl":"1h","maxTtl":"1h"
            }))
            .unwrap(),
        );
        let mut live = observed(vec![policy(
            "qa",
            "sandbox-class",
            "shell",
            Rules::default(),
        )]);
        live["metadata"]["name"] = json!("daimyo-sandbox-shell");
        let (client, mut requests) = scripted(vec![live.clone(), live]);
        let mut cfg = controller();
        assert_eq!(
            class(client.clone(), &cfg, &org, &shell).await.status,
            "True"
        );
        cfg.egress.as_mut().unwrap().enforcement_confirmed = false;
        assert_eq!(class(client, &cfg, &org, &shell).await.status, "False");
        for _ in 0..2 {
            assert!(
                requests
                    .try_recv()
                    .unwrap()
                    .contains("daimyo-sandbox-shell")
            );
        }
    }

    #[test]
    fn mediation_is_a_conjunction_for_pods() {
        for applied in [false, true] {
            for auth in [false, true] {
                assert_eq!(mediated(false, applied, auth), applied && auth);
                assert!(mediated(true, applied, auth));
            }
        }
    }

    #[tokio::test]
    async fn reconcile_creates_replaces_skips_unchanged_and_deletes_only_owned_policies() {
        let cfg = controller();
        let org = OrgName::new("qa").unwrap();
        let name = "daimyo-agent-echo";
        let specs = vec![policy("qa", "agent", "echo", Rules::default())];
        let live = observed(specs.clone());
        let mut foreign = live.clone();
        foreign["metadata"]["labels"][OWNER] = json!("foreign");
        let (client, mut requests) = scripted(vec![
            missing(),
            live.clone(),
            observed(vec![]),
            live.clone(),
            live.clone(),
            live.clone(),
            json!({"apiVersion":"v1","kind":"Status","status":"Success"}),
            foreign,
        ]);
        for expected in ["True", "False", "True"] {
            let c = apply(client.clone(), &org, &cfg, name, Ok(Some(specs.clone()))).await;
            assert_eq!(c.status, expected, "{c:?}");
        }
        assert!(remove(client.clone(), &cfg, MirroredKind::Agent, "qa", "echo").await);
        assert!(!remove(client, &cfg, MirroredKind::Agent, "qa", "echo").await);
        for verb in ["GET", "POST", "GET", "PUT", "GET", "GET", "DELETE", "GET"] {
            let sent = requests.try_recv().unwrap();
            assert!(
                sent.starts_with(&format!(
                    "{verb} /apis/cilium.io/v2/namespaces/qa-tasks/ciliumnetworkpolicies"
                )),
                "{sent}"
            );
            if verb == "PUT" || verb == "DELETE" {
                assert!(sent.contains("\"resourceVersion\":\"12\""), "{sent}");
            }
        }
        assert!(requests.try_recv().is_err());
    }

    #[tokio::test]
    async fn absent_crd_pending_stale_and_disabled_do_not_attest() {
        let org = OrgName::new("qa").unwrap();
        let specs = vec![policy("qa", "agent", "echo", Rules::default())];
        let mut pending = observed(specs.clone());
        pending["status"] = Value::Null;
        let mut stale = observed(specs.clone());
        stale["metadata"]["generation"] = json!(3);
        for responses in [vec![pending], vec![stale], vec![missing(), missing()]] {
            let (client, _) = scripted(responses);
            let condition = apply(
                client,
                &org,
                &controller(),
                "daimyo-agent-echo",
                Ok(Some(specs.clone())),
            )
            .await;
            assert_eq!(condition.status, "False");
        }
        let (client, mut calls) = scripted(vec![]);
        let c = apply(
            client,
            &org,
            &ControllerConfig::default(),
            "echo",
            Ok(Some(specs)),
        )
        .await;
        assert_eq!(c.reason, "Disabled");
        assert!(calls.try_recv().is_err());
    }

    #[tokio::test]
    async fn pg_revision_union_pruning_and_placement_expiry() {
        let owner =
            daimyo_store::create_test_database(&std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap())
                .await
                .unwrap();
        Store::migrate(&owner).await.unwrap();
        let store = Store::connect(&owner, &owner).await.unwrap();
        let mut db = store.engine_conn().await.unwrap();
        let org = OrgName::new("qa").unwrap();
        let a = Agent::new(
            "echo",
            serde_json::from_value(json!({"project":"demo","requirements":["mediated_egress"]}))
                .unwrap(),
        );
        daimyo_store::agents::upsert(
            &mut db,
            "qa",
            "demo",
            "echo",
            &json!({}),
            1,
            daimyo_store::mirror::Origin::Crd,
        )
        .await
        .unwrap();
        let mut plan = Plan::default();
        let cfg = config();
        let mut pins = Vec::new();
        for (id, host, auth) in [
            ("r-1", "old.example.org", false),
            ("r-2", "new.example.org", true),
            ("r-3", "molecule.example.org", false),
            ("r-4", "unattested.example.org", false),
        ] {
            let mut grant = json!({"name":"api","http":{"baseUrl":format!("https://{host}"),"pathPrefixes":["/"]}});
            if auth {
                grant["http"]["auth"] = json!({"taskToken":{"audience":"service"}});
            }
            let mut doc = json!({"image":"image","contract":"v1","grants":[grant],"resources":{"cpu":"1","memory":"1Gi","workspace":"1Gi"},
                "operations":[],"calls":[],"sandboxes":[],"configContents":{},"contentHash":id,"requirements":["mediated_egress"]});
            if id == "r-3" {
                doc["harness"] = json!("molecule");
            }
            let pin: CompiledRevision = serde_json::from_value(doc.clone()).unwrap();
            if matches!(id, "r-1" | "r-2") {
                plan.include(Some(&cfg), id, &pin.grants, false).unwrap();
            }
            daimyo_store::revisions::insert(&mut db, "qa", "echo", id, id, &doc)
                .await
                .unwrap();
            if id != "r-4" {
                daimyo_store::revisions::set_ready(&mut db, "qa", "echo", id, true, &json!([]))
                    .await
                    .unwrap();
            }
            pins.push(pin);
        }
        let union = observed(vec![policy("qa", "agent", "echo", plan.rules)]);
        let (client, _) = scripted(vec![union]);
        let status = agent(&store, client, &controller(), &org, &a)
            .await
            .unwrap();
        assert_eq!(status[0].status, "True");
        assert_eq!(status[1].status, "True");
        assert!(status[1].message.contains("r-1/api"));
        assert_eq!(status[2].status, "False");
        assert!(
            check_placement(&mut db, "qa", "echo", "r-2", &pins[1])
                .await
                .is_err()
        );
        check_placement(&mut db, "qa", "echo", "r-3", &pins[2])
            .await
            .unwrap();
        sqlx::query("UPDATE revisions SET retired_at=now() WHERE id='r-1'")
            .execute(&mut *db)
            .await
            .unwrap();
        let mut plan = Plan::default();
        plan.include(Some(&cfg), "r-2", &pins[1].grants, false)
            .unwrap();
        let current = observed(vec![policy("qa", "agent", "echo", plan.rules)]);
        let (client, _) = scripted(vec![current.clone(), current, missing(), missing()]);
        let status = agent(&store, client.clone(), &controller(), &org, &a)
            .await
            .unwrap();
        assert_eq!(status[2].status, "True");
        check_placement(&mut db, "qa", "echo", "r-2", &pins[1])
            .await
            .unwrap();
        assert!(
            check_placement(&mut db, "qa", "echo", "r-1", &pins[0])
                .await
                .is_err()
        );
        sqlx::query("UPDATE agent_egress SET expires_at=now()")
            .execute(&mut *db)
            .await
            .unwrap();
        assert!(
            check_placement(&mut db, "qa", "echo", "r-2", &pins[1])
                .await
                .is_err()
        );
        agent(&store, client.clone(), &controller(), &org, &a)
            .await
            .unwrap();
        check_placement(&mut db, "qa", "echo", "r-2", &pins[1])
            .await
            .unwrap();
        let status = agent(&store, client, &controller(), &org, &a)
            .await
            .unwrap();
        assert_eq!(status[0].status, "False");
        assert!(
            check_placement(&mut db, "qa", "echo", "r-2", &pins[1])
                .await
                .is_err()
        );
    }
}

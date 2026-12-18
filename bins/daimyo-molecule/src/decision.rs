//! LiteLLM decisions over the same trusted gateway as the model grant.
//! Only the compiler selects the grant. Resolve its live key on every call.
use anyhow::{Result, ensure};
use daimyo_types::grants::IssuedGrant;
use molecule_host::routing::{Candidate, DecisionProvider, Mode, Scores, SkillRouter};
use serde_json::{Value, json};
use std::sync::Arc;

use crate::{grants::GrantsCell, harness::HarnessDoc};

struct Decisions {
    client: molecule_reqwest::Client,
    grants: Arc<GrantsCell>,
    grant: String,
    model: String,
}

pub(crate) fn router(doc: &HarnessDoc, grants: &Arc<GrantsCell>) -> Option<SkillRouter> {
    let model = doc.models.decision.as_ref()?;
    let grant = doc.decision_grant.as_ref()?;
    let client = molecule_reqwest::Client::builder()
        .use_rustls_tls()
        .redirect(molecule_reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| tracing::warn!("could not initialize skill routing"))
        .ok()?;
    Some(SkillRouter::new(
        Arc::new(Decisions {
            client,
            grants: grants.clone(),
            grant: grant.clone(),
            model: model.clone(),
        }),
        Mode::Activate,
    ))
}

#[async_trait::async_trait]
impl DecisionProvider for Decisions {
    fn model(&self) -> &str {
        &self.model
    }

    async fn score(&self, context: &str, candidates: &[Candidate]) -> Result<Scores> {
        let current = self.grants.current();
        let (base, key) = current
            .file
            .grants
            .iter()
            .find_map(|g| match g {
                IssuedGrant::Model {
                    name,
                    upstream,
                    token,
                    ..
                } if name == &self.grant => Some((upstream, token)),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("decision grant unavailable"))?;
        let mut endpoint = base.clone();
        let prefix = base.path().trim_end_matches('/');
        let prefix = prefix.strip_suffix("/v1").unwrap_or(prefix);
        endpoint.set_path(&format!("{prefix}/v1/decisions"));
        endpoint.set_query(None);
        endpoint.set_fragment(None);
        let mut input = format!("Task: {context}\nSkills:\n");
        let questions: Vec<_> = candidates
            .iter()
            .enumerate()
            .map(|(i, skill)| {
                input.push_str(&format!("S{i} {}: {}\n", skill.name, skill.description));
                let instructions = format!(
                    "Would loading skill S{i} materially improve the next action for this task? \
                     Require a concrete use for its procedure, not just a topic match."
                );
                json!({"type":"predicate","name":format!("s{i}"),"instructions":instructions})
            })
            .collect();
        let payload = json!({"model":self.model(),"input":input,"questions":questions});
        let mut response = self
            .client
            .post(endpoint)
            .bearer_auth(key.expose())
            .header(molecule_reqwest::header::CONTENT_TYPE, "application/json")
            .body(payload.to_string())
            .send()
            .await?;
        ensure!(
            response.status().is_success(),
            "decision gateway rejected request"
        );
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            ensure!(
                bytes.len() + chunk.len() <= 65536,
                "oversized decision response"
            );
            bytes.extend_from_slice(&chunk);
        }
        parse_scores(serde_json::from_slice(&bytes)?, candidates.len())
    }
}

fn parse_scores(data: Value, n: usize) -> Result<Scores> {
    let answers = data["answers"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("missing answers"))?;
    ensure!(answers.len() == n, "incorrect answer count");
    let mut probabilities = Vec::with_capacity(n);
    for i in 0..n {
        let name = format!("s{i}");
        let probability = answers
            .iter()
            .find(|a| a["name"] == name && a["type"] == "predicate")
            .and_then(|a| a["probability"].as_f64())
            .ok_or_else(|| anyhow::anyhow!("missing predicate"))?;
        probabilities.push(probability);
    }
    Ok(Scores {
        probabilities,
        input_tokens: data["usage"]["input_tokens"].as_u64(),
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, http::HeaderMap, routing::post};
    use daimyo_types::{
        grants::{GrantsFile, SecretString},
        ids::SessionId,
        workload::Workload,
    };

    fn grants(base: &str, key: &str) -> GrantsFile {
        let grant = |name: &str, token: &str| IssuedGrant::Model {
            name: name.into(),
            token: SecretString::new(token),
            upstream: base.parse().unwrap(),
            fallbacks: Default::default(),
        };
        GrantsFile::new(
            Workload::Session(SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap()),
            vec![grant("primary", "unused"), grant("router", key)],
        )
    }

    async fn fixture() -> (
        String,
        Arc<GrantsCell>,
        SkillRouter,
        tokio::sync::mpsc::UnboundedReceiver<String>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let app = Router::new().route("/v1/decisions",post(move |headers:HeaderMap, Json(body):Json<Value>| async move {
            assert_eq!(body["model"],"decision-alias");
            assert_eq!(body["questions"][0]["name"],"s0");
            assert!(!body["input"].as_str().unwrap().contains("private procedure"));
            tx.send(headers["authorization"].to_str().unwrap().to_owned()).unwrap();
            Json(json!({"answers":[{"name":"s0","type":"predicate","probability":0.99}],"usage":{"input_tokens":23}}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let cell = Arc::new(GrantsCell::new(grants(&base, "first")));
        let mut doc =
            HarnessDoc::from_bundle(&json!({"harness":{"kind":"molecule","model":"main"}}))
                .unwrap();
        assert!(router(&doc, &cell).is_none());
        doc.models.decision = Some("decision-alias".into());
        doc.decision_grant = Some("router".into());
        let router = router(&doc, &cell).unwrap();
        assert!(router.mode == Mode::Activate);
        (base, cell, router, rx)
    }

    #[tokio::test]
    async fn decisions_follow_the_named_grant_through_rotation_and_revocation() {
        let (base, cell, router, mut rx) = fixture().await;
        let candidates = [Candidate {
            name: "debug".into(),
            description: "fix defects".into(),
        }];
        for key in ["first", "second"] {
            let result = router.provider.score("fix", &candidates).await.unwrap();
            assert_eq!(result.probabilities, [0.99]);
            assert_eq!(result.input_tokens, Some(23));
            assert_eq!(rx.try_recv().unwrap(), format!("Bearer {key}"));
            cell.replace(grants(&format!("{base}/v1/"), "second"));
        }
        let mut revoked = grants(&base, "gone");
        revoked.grants.pop();
        cell.replace(revoked);
        assert!(router.provider.score("fix", &candidates).await.is_err());
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn decision_loads_a_granted_skill_before_first_inference() -> Result<()> {
        use crate::bindings::{Policy, RunControl};
        use molecule_host::{
            hooks::{ActionSpace, AgentConfig, AgentLimits, HostConfig, RunRequest, Usage},
            registry::Registry,
            run::Host,
            testing::{self, ScriptedModel, ScriptedTurn},
            workspace::{Workspace, WorkspaceMode},
        };
        let Some(bytes) = testing::require_component("molecule-agent") else {
            return Ok(());
        };
        let (_, cell, router, mut rx) = fixture().await;
        let base = tempfile::tempdir()?;
        let skills = base.path().join("skills");
        std::fs::create_dir_all(skills.join("debug"))?;
        std::fs::write(
            skills.join("debug/SKILL.md"),
            "---\nname: debug\ndescription: >-\n  Diagnose\n  defects\n---\nprivate procedure",
        )?;
        let work = base.path().join("work");
        std::fs::create_dir(&work)?;
        let model = ScriptedModel::new(vec![ScriptedTurn {
            deltas: vec![],
            tool_calls: vec![],
            text: "done".into(),
            usage: Usage {
                input_tokens: 10,
                output_tokens: 1,
                cached_input_tokens: None,
            },
        }]);
        let config = HostConfig::new(Registry::load(&testing::components_dir().unwrap())?)
            .model_provider(Arc::new(model.clone()))
            .shell_enabled(false)
            .policy_hook(Arc::new(Policy::new(cell, RunControl::new())))
            .skill_router(router);
        let request = RunRequest {
            input: "diagnose a defect".into(),
            session: None,
            config: AgentConfig {
                system_prompt: "Fix bugs".into(),
                action_space: ActionSpace::Tools,
                shell_enabled: false,
                limits: AgentLimits {
                    max_turns: 3,
                    deadline_ms: 120000,
                    context_window: 100000,
                    spawn_depth_remaining: 0,
                    spawn_max_concurrency: 0,
                    child_max_turns: None,
                },
                answer_schema: None,
                plan: false,
                reasoning_effort: None,
                cache_key: None,
                answer_repair_attempts: None,
                max_identical_failures: None,
            },
        };
        let workspace =
            Workspace::new(work, WorkspaceMode::ReadWrite).with_skills_dir(Some(skills));
        Host::new(config)
            .run_agent(&bytes, workspace, request)
            .join()
            .await?;
        assert_eq!(rx.try_recv().unwrap(), "Bearer first");
        assert!(
            model.requests()[0]
                .messages
                .iter()
                .any(|msg| msg.content.contains("private procedure"))
        );
        Ok(())
    }
}

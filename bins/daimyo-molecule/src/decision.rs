//! LiteLLM decisions over the same trusted gateway as the model grant.
//! Only the compiler selects the grant. Resolve its live key on every call.
use crate::model::{ModelCooldowns, scope_hash};
use anyhow::{Result, ensure};
use std::time::Duration;
use tracing::Instrument;
const ROUTE_BUDGET: Duration = Duration::from_millis(500);
use molecule_host::routing::{Candidate, DecisionProvider, Mode, Scores, SkillRouter};
use serde_json::{Value, json};
use std::sync::Arc;

use crate::{grants::GrantsCell, harness::HarnessDoc};

struct Decisions {
    client: molecule_reqwest::Client,
    grants: Arc<GrantsCell>,
    grant: String,
    model: String,
    backups: Vec<String>,
    names: std::collections::BTreeMap<String, String>,
    cooldowns: Arc<ModelCooldowns>,
}

pub(crate) fn router(
    doc: &HarnessDoc,
    grants: &Arc<GrantsCell>,
    cooldowns: Arc<ModelCooldowns>,
) -> Option<SkillRouter> {
    let model = doc.models.decision.as_ref()?;
    let grant = doc.decision_grant.as_ref()?;
    let client = molecule_reqwest::Client::builder()
        .use_rustls_tls()
        .redirect(molecule_reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| tracing::warn!("could not initialize skill routing"))
        .ok()?;
    let mut router = SkillRouter::new(
        Arc::new(Decisions {
            client,
            grants: grants.clone(),
            grant: grant.clone(),
            model: model.model().into(),
            backups: doc
                .role_fallbacks
                .get("decision")
                .cloned()
                .unwrap_or_else(|| model.fallbacks().to_vec()),
            names: doc.model_grants.clone(),
            cooldowns,
        }),
        Mode::Activate,
    );
    router.timeout = ROUTE_BUDGET;
    Some(router)
}

#[async_trait::async_trait]
impl DecisionProvider for Decisions {
    fn model(&self) -> &str {
        &self.model
    }

    async fn score(&self, context: &str, candidates: &[Candidate]) -> Result<Scores> {
        let current = self.grants.current();
        let (base, key) = current
            .model_named(Some(&self.grant))
            .ok_or_else(|| anyhow::anyhow!("decision grant unavailable"))?;
        let scope = scope_hash("decision", key.expose());
        let chain =
            self.cooldowns
                .ordered_candidates(base.as_str(), &scope, &self.model, &self.backups);
        let deadline = tokio::time::Instant::now() + ROUTE_BUDGET;
        for (i, alias) in chain.iter().enumerate() {
            let grant = self.names.get(alias).unwrap_or(&self.grant);
            let (endpoint, token) = current
                .model_named(Some(grant))
                .ok_or_else(|| anyhow::anyhow!("decision grant unavailable"))?;
            let span = tracing::info_span!("molecule.decision.attempt", molecule.model.role="decision",
                gen_ai.request.model=%alias, was_fallback=alias != &self.model,
                molecule.outcome=tracing::field::Empty);
            // Leave time for backups within Molecule's single routing deadline.
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let budget = if i + 1 == chain.len() {
                remaining
            } else {
                remaining * 2 / 3
            };
            let result = tokio::time::timeout(
                budget,
                self.attempt(endpoint, token.expose(), alias, context, candidates),
            )
            .instrument(span.clone())
            .await;
            match result {
                Ok(Ok(scores)) => {
                    span.record("molecule.outcome", "ok");
                    tracing::info!(parent: &span, served_model=%alias, input_tokens=scores.input_tokens,"decision scored");
                    return Ok(scores);
                }
                Ok(Err(error)) if error.is::<Rejected>() => {
                    span.record("molecule.outcome", "rejected");
                    return Err(error);
                }
                _ => {
                    span.record("molecule.outcome", "failed");
                    if chain.len() > 1 {
                        self.cooldowns.cool_scoped(
                            base.as_str(),
                            alias,
                            &scope,
                            Duration::from_secs(15),
                        );
                    }
                }
            }
        }
        anyhow::bail!("decision chain exhausted")
    }
}

// A client-side refusal, including budget or authorization, stops the chain.
#[derive(Debug, thiserror::Error)]
#[error("decision request rejected")]
struct Rejected;

impl Decisions {
    async fn attempt(
        &self,
        base: &url::Url,
        key: &str,
        alias: &str,
        context: &str,
        candidates: &[Candidate],
    ) -> Result<Scores> {
        let rerank = matches!(
            alias,
            "local/skill-reranker" | "aether/qwen3-vl-reranker-8b"
        );
        let mut endpoint = base.clone();
        let prefix = base.path().trim_end_matches('/');
        let prefix = prefix.strip_suffix("/v1").unwrap_or(prefix);
        let method = if rerank { "rerank" } else { "decisions" };
        endpoint.set_path(&format!("{prefix}/v1/{method}"));
        endpoint.set_query(None);
        endpoint.set_fragment(None);
        let payload = if rerank {
            let documents: Vec<_> = candidates
                .iter()
                .map(|c| format!("{}: {}", c.name, c.description))
                .collect();
            json!({"model":alias,"query":context,"documents":documents})
        } else {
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
            json!({"model":alias,"input":input,"questions":questions})
        };
        let mut response = self
            .client
            .post(endpoint)
            .bearer_auth(key)
            .header(molecule_reqwest::header::CONTENT_TYPE, "application/json")
            .body(payload.to_string())
            .send()
            .await?;
        if response.status().is_client_error() && !matches!(response.status().as_u16(), 408 | 429) {
            return Err(Rejected.into());
        }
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
        let data: Value = serde_json::from_slice(&bytes)?;
        let scores = if rerank {
            parse_rankings(&data, candidates.len())?
        } else {
            parse_scores(data, candidates.len())?
        };
        ensure!(
            scores.probabilities.iter().all(|p| (0.0..=1.0).contains(p)),
            "invalid confidence"
        );
        Ok(scores)
    }
}

fn parse_rankings(data: &Value, n: usize) -> Result<Scores> {
    let rows = data["results"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("missing results"))?;
    ensure!(rows.len() == n, "incorrect result count");
    let mut probabilities = vec![None; n];
    for row in rows {
        let index = row["index"]
            .as_u64()
            .and_then(|i| usize::try_from(i).ok())
            .filter(|&i| i < n)
            .ok_or_else(|| anyhow::anyhow!("invalid index"))?;
        let score = row["relevance_score"]
            .as_f64()
            .ok_or_else(|| anyhow::anyhow!("missing score"))?;
        ensure!(
            probabilities[index].replace(score).is_none(),
            "duplicate index"
        );
    }
    Ok(Scores {
        probabilities: probabilities.into_iter().flatten().collect(),
        input_tokens: data["usage"]["input_tokens"]
            .as_u64()
            .or_else(|| data["usage"]["total_tokens"].as_u64()),
    })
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
        grants::{GrantsFile, IssuedGrant, SecretString},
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
        assert!(router(&doc, &cell, Arc::default()).is_none());
        doc.models.decision = Some("decision-alias".into());
        doc.decision_grant = Some("router".into());
        let router = router(&doc, &cell, Arc::default()).unwrap();
        assert!(router.mode == Mode::Activate);
        (base, cell, router, rx)
    }

    #[tokio::test]
    async fn decision_falls_back_to_rerank_on_failure_but_not_abstention_or_denial() {
        use axum::{http::StatusCode, response::IntoResponse};
        let app = Router::new().route("/v1/decisions", post(|Json(body):Json<Value>| async move {
            match body["model"].as_str().unwrap() {
                "abstain" => Json(json!({"answers":[{"name":"s0","type":"predicate","probability":0.3},{"name":"s1","type":"predicate","probability":0.2}]})).into_response(),
                "denied" => StatusCode::FORBIDDEN.into_response(),
                _ => StatusCode::SERVICE_UNAVAILABLE.into_response()
            }
        })).route("/v1/rerank",post(|h:HeaderMap, Json(body):Json<Value>| async move {
            assert_eq!(h["authorization"],"Bearer unused");
            assert_eq!(body["model"],"local/skill-reranker");
            assert_eq!(body["documents"],json!(["debug: fix","test: verify"]));
            Json(json!({"results":[{"index":1,"relevance_score":0.99},{"index":0,"relevance_score":0.1}]}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let cell = Arc::new(GrantsCell::new(grants(&base, "key")));
        let candidates = [
            Candidate {
                name: "debug".into(),
                description: "fix".into(),
            },
            Candidate {
                name: "test".into(),
                description: "verify".into(),
            },
        ];
        for (alias, expected) in [
            ("failing", Some(vec![0.1, 0.99])),
            ("abstain", Some(vec![0.3, 0.2])),
            ("denied", None),
        ] {
            let doc=HarnessDoc::from_bundle(&json!({"harness":{"kind":"molecule","model":"main","models":{"decision":alias},"decisionGrant":"router","roleFallbacks":{"decision":["local/skill-reranker"]},"modelGrants":{"local/skill-reranker":"primary"}}})).unwrap();
            let router = router(&doc, &cell, Arc::default()).unwrap();
            assert_eq!(
                router
                    .provider
                    .score("test", &candidates)
                    .await
                    .ok()
                    .map(|s| s.probabilities),
                expected
            );
        }
        server.abort();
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

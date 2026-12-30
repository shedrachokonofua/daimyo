//! LiteLLM decisions over the same trusted gateway as the model grant.
//! Only the compiler selects the grant. Resolve its live key on every call.
use crate::model::{ModelCooldowns, scope_hash};
use anyhow::{Result, ensure};
use std::time::Duration;
use tracing::Instrument;
/// Inner deadline shared across the decision fallback chain.
const ROUTE_BUDGET: Duration = Duration::from_millis(1500);
/// Headroom above `ROUTE_BUDGET` for the outer `SkillRouter::timeout` backstop
/// so the inner deadline fires first, records the attempt outcome, and cools
/// down slow candidates instead of being dropped mid-flight.
const ROUTE_TIMEOUT_HEADROOM: Duration = Duration::from_millis(100);
const OUTER_ROUTE_TIMEOUT: Duration = ROUTE_BUDGET.saturating_add(ROUTE_TIMEOUT_HEADROOM);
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
        .retry(molecule_reqwest::retry::never())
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
    router.timeout = OUTER_ROUTE_TIMEOUT;
    Some(router)
}

#[async_trait::async_trait]
impl DecisionProvider for Decisions {
    fn model(&self) -> &str {
        &self.model
    }

    async fn score(&self, context: &str, candidates: &[Candidate]) -> Result<Scores> {
        let current = self.grants.current();
        let primary_grant = current
            .model_grant_named(Some(self.names.get(&self.model).unwrap_or(&self.grant)))
            .ok_or_else(|| anyhow::anyhow!("decision grant unavailable"))?;
        anyhow::ensure!(
            primary_grant.allows_model(&self.model),
            "requested model {} is not permitted by this gateway grant",
            self.model
        );
        let base = primary_grant.upstream;
        let gateway = primary_grant.gateway;
        let scope = scope_hash("decision", primary_grant.token.expose());
        // A gateway grant owns retry, fallback, and cooldowns.
        let chain = if gateway {
            vec![self.model.clone()]
        } else {
            self.cooldowns
                .ordered_candidates(base.as_str(), &scope, &self.model, &self.backups)
        };
        let deadline = tokio::time::Instant::now() + ROUTE_BUDGET;
        let mut last_failure = RouteErrorKind::Failed;
        for (i, alias) in chain.iter().enumerate() {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                last_failure = RouteErrorKind::Timeout;
                break;
            }
            let grant_name = self.names.get(alias).unwrap_or(&self.grant);
            let resolved = current
                .model_grant_named(Some(grant_name))
                .ok_or_else(|| anyhow::anyhow!("decision grant unavailable"))?;
            anyhow::ensure!(
                resolved.allows_model(alias),
                "requested model {alias} is not permitted by this gateway grant"
            );
            let span = tracing::info_span!("molecule.decision.attempt", molecule.model.role="decision",
                gen_ai.request.model=%alias, was_fallback=alias != &self.model,
                molecule.outcome=tracing::field::Empty);
            // Leave time for backups within the inner deadline, which stays
            // strictly below `SkillRouter::timeout` so attempts finish recording.
            let budget = if i + 1 == chain.len() {
                remaining
            } else {
                remaining * 2 / 3
            };
            let result = tokio::time::timeout(
                budget,
                self.attempt(
                    resolved.upstream,
                    resolved.token.expose(),
                    resolved.gateway,
                    alias,
                    context,
                    candidates,
                ),
            )
            .instrument(span.clone())
            .await;
            let failure = match result {
                Ok(Ok(scores)) => {
                    span.record("molecule.outcome", "ok");
                    tracing::info!(parent: &span, served_model=%alias, input_tokens=scores.input_tokens,"decision scored");
                    return Ok(scores);
                }
                Ok(Err(error))
                    if error
                        .downcast_ref::<DecisionError>()
                        .is_some_and(|e| e.kind == RouteErrorKind::Rejected) =>
                {
                    span.record("molecule.outcome", RouteErrorKind::Rejected.as_outcome());
                    return Err(error);
                }
                Ok(Err(error)) if resolved.gateway => {
                    span.record("molecule.outcome", RouteErrorKind::Failed.as_outcome());
                    return Err(error);
                }
                Err(_) if resolved.gateway => {
                    span.record("molecule.outcome", RouteErrorKind::Timeout.as_outcome());
                    return Err(RouteErrorKind::Timeout.error().into());
                }
                Err(_) => RouteErrorKind::Timeout,
                Ok(Err(_)) => RouteErrorKind::Failed,
            };
            last_failure = failure;
            span.record("molecule.outcome", failure.as_outcome());
            if chain.len() > 1 {
                self.cooldowns
                    .cool_scoped(base.as_str(), alias, &scope, Duration::from_secs(15));
            }
        }
        Err(last_failure.error().into())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RouteErrorKind {
    // A client-side refusal, including budget or authorization, stops the chain.
    Rejected,
    Timeout,
    Failed,
}

impl RouteErrorKind {
    fn as_outcome(self) -> &'static str {
        match self {
            Self::Rejected => "rejected",
            Self::Timeout => "timeout",
            Self::Failed => "failed",
        }
    }

    fn error(self) -> DecisionError {
        DecisionError { kind: self }
    }
}

#[derive(Debug, thiserror::Error)]
struct DecisionError {
    kind: RouteErrorKind,
}

impl std::fmt::Display for DecisionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self.kind {
            RouteErrorKind::Rejected => "decision request rejected",
            RouteErrorKind::Timeout => "decision route timed out",
            RouteErrorKind::Failed => "decision chain exhausted",
        })
    }
}

// Typed non-2xx response returned unchanged by a gateway-mode decision grant.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub(crate) struct GatewayError {
    pub(crate) status: u16,
    pub(crate) body: String,
    pub(crate) retry_after: Option<String>,
    message: String,
}

impl GatewayError {
    fn from_response(status: u16, retry_after: Option<String>, body: String) -> Self {
        let message = match (&retry_after, body.is_empty()) {
            (Some(ra), false) => format!("gateway HTTP {status} (Retry-After: {ra}): {body}"),
            (Some(ra), true) => format!("gateway HTTP {status} (Retry-After: {ra})"),
            (None, false) => format!("gateway HTTP {status}: {body}"),
            (None, true) => format!("gateway HTTP {status}"),
        };
        Self {
            status,
            body,
            retry_after,
            message,
        }
    }
}

impl Decisions {
    async fn attempt(
        &self,
        base: &url::Url,
        key: &str,
        gateway: bool,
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
        if gateway && !response.status().is_success() {
            let status = response.status().as_u16();
            let retry_after = response
                .headers()
                .get(molecule_reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let mut bytes = Vec::new();
            while let Some(chunk) = response.chunk().await? {
                if bytes.len() + chunk.len() > 65536 {
                    let take = 65536 - bytes.len();
                    bytes.extend_from_slice(&chunk[..take]);
                    break;
                }
                bytes.extend_from_slice(&chunk);
            }
            let body = String::from_utf8_lossy(&bytes).into_owned();
            return Err(GatewayError::from_response(status, retry_after, body).into());
        }
        if response.status().is_client_error() && !matches!(response.status().as_u16(), 408 | 429) {
            return Err(RouteErrorKind::Rejected.error().into());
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
            gateway: false,
            models: Vec::new(),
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

    #[derive(Clone, Default)]
    struct AttemptOutcomeCapture(Arc<std::sync::Mutex<Vec<Option<String>>>>);

    impl AttemptOutcomeCapture {
        fn outcomes(&self) -> Vec<Option<String>> {
            self.0.lock().unwrap().clone()
        }
    }

    struct OutcomeVisitor(Option<String>);

    impl tracing::field::Visit for OutcomeVisitor {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            if field.name() == "molecule.outcome" {
                self.0 = Some(value.to_owned());
            }
        }

        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "molecule.outcome" {
                self.0 = Some(format!("{value:?}"));
            }
        }
    }

    impl tracing::Subscriber for AttemptOutcomeCapture {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.is_span() && metadata.name() == "molecule.decision.attempt"
        }

        fn new_span(&self, span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            if span.metadata().name() != "molecule.decision.attempt" {
                return tracing::span::Id::from_u64(u64::MAX);
            }
            let mut visitor = OutcomeVisitor(None);
            span.record(&mut visitor);
            let mut slots = self.0.lock().unwrap();
            slots.push(visitor.0);
            tracing::span::Id::from_u64(slots.len() as u64)
        }

        fn record(&self, span: &tracing::span::Id, values: &tracing::span::Record<'_>) {
            let idx = (span.into_u64() as usize).wrapping_sub(1);
            let mut visitor = OutcomeVisitor(None);
            values.record(&mut visitor);
            if let Some(outcome) = visitor.0
                && let Some(slot) = self.0.lock().unwrap().get_mut(idx)
            {
                *slot = Some(outcome);
            }
        }

        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
        fn event(&self, _event: &tracing::Event<'_>) {}
        fn enter(&self, _span: &tracing::span::Id) {}
        fn exit(&self, _span: &tracing::span::Id) {}
    }

    #[tokio::test]
    async fn inner_route_budget_fires_before_outer_timeout_and_classifies_timeout() {
        use axum::{http::StatusCode, response::IntoResponse};
        use tracing::instrument::WithSubscriber;

        let app = Router::new().route(
            "/v1/decisions",
            post(|Json(body): Json<Value>| async move {
                match body["model"].as_str().unwrap() {
                    "slow" => {
                        tokio::time::sleep(ROUTE_BUDGET + Duration::from_millis(250)).await;
                        Json(
                            json!({"answers":[{"name":"s0","type":"predicate","probability":0.9}]}),
                        )
                        .into_response()
                    }
                    "fast-backup" => Json(
                        json!({"answers":[{"name":"s0","type":"predicate","probability":0.9}]}),
                    )
                    .into_response(),
                    _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let cell = Arc::new(GrantsCell::new(grants(&base, "key")));
        let candidates = [Candidate {
            name: "debug".into(),
            description: "fix".into(),
        }];

        // Single slow model: inner budget fires strictly before outer router.timeout.
        let doc = HarnessDoc::from_bundle(&json!({
            "harness": {
                "kind": "molecule",
                "model": "main",
                "models": { "decision": "slow" },
                "decisionGrant": "router"
            }
        }))
        .unwrap();
        let r = router(&doc, &cell, Arc::default()).unwrap();
        assert_eq!(r.timeout, OUTER_ROUTE_TIMEOUT);
        assert!(r.timeout > ROUTE_BUDGET);

        // A parallel test can register the decision span first with no subscriber.
        // Keep that disabled case registered alongside the capture so tracing
        // checks the current dispatcher instead of caching a global "never".
        let _unobserved = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::new());
        let capture = AttemptOutcomeCapture::default();
        let outer = tokio::time::timeout(r.timeout, r.provider.score("test", &candidates))
            .with_subscriber(capture.clone())
            .await;
        let err = outer
            .expect("outer SkillRouter::timeout must not clip inner ROUTE_BUDGET")
            .err()
            .expect("slow model should time out");
        assert_eq!(
            err.downcast_ref::<DecisionError>().map(|e| e.kind),
            Some(RouteErrorKind::Timeout)
        );
        assert_eq!(capture.outcomes(), vec![Some("timeout".to_owned())]);

        // Multi-candidate chain: primary timeout records outcome, cools down primary,
        // and falls back cleanly within the remaining inner budget.
        let cooldowns = Arc::new(ModelCooldowns::default());
        let doc = HarnessDoc::from_bundle(&json!({
            "harness": {
                "kind": "molecule",
                "model": "main",
                "models": { "decision": "slow" },
                "decisionGrant": "router",
                "roleFallbacks": { "decision": ["fast-backup"] }
            }
        }))
        .unwrap();
        let r = router(&doc, &cell, cooldowns.clone()).unwrap();
        let capture = AttemptOutcomeCapture::default();
        let outer = tokio::time::timeout(r.timeout, r.provider.score("test", &candidates))
            .with_subscriber(capture.clone())
            .await;
        let scores = outer
            .expect("outer SkillRouter::timeout must not clip multi-candidate chain")
            .expect("backup should succeed within remaining inner budget");
        assert_eq!(scores.probabilities, vec![0.9]);
        assert_eq!(
            capture.outcomes(),
            vec![Some("timeout".to_owned()), Some("ok".to_owned())]
        );
        let scope = scope_hash("decision", "key");
        let ordered = cooldowns.ordered_candidates(&base, &scope, "slow", &["fast-backup".into()]);
        assert_eq!(ordered[0], "fast-backup");

        // Non-timeout gateway failure stays distinct from timeout.
        let doc = HarnessDoc::from_bundle(&json!({
            "harness": {
                "kind": "molecule",
                "model": "main",
                "models": { "decision": "failing" },
                "decisionGrant": "router"
            }
        }))
        .unwrap();
        let r = router(&doc, &cell, Arc::default()).unwrap();
        let capture = AttemptOutcomeCapture::default();
        let err = r
            .provider
            .score("test", &candidates)
            .with_subscriber(capture.clone())
            .await
            .err()
            .expect("503 response should fail");
        assert_eq!(
            err.downcast_ref::<DecisionError>().map(|e| e.kind),
            Some(RouteErrorKind::Failed)
        );
        assert_eq!(capture.outcomes(), vec![Some("failed".to_owned())]);

        server.abort();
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

    #[tokio::test]
    async fn gateway_decision_grant_sends_one_request_without_fallback_or_cooldown() {
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = requests.clone();
        let app = axum::Router::new().route(
            "/v1/decisions",
            axum::routing::post(move || {
                let seen = seen.clone();
                async move {
                    seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    axum::http::StatusCode::SERVICE_UNAVAILABLE
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let file = GrantsFile::new(
            Workload::Session(SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap()),
            vec![IssuedGrant::Model {
                name: "router".into(),
                token: SecretString::new("tok-gw"),
                upstream: base.parse().unwrap(),
                fallbacks: Default::default(),
                gateway: true,
                models: vec!["tier/decision".into()],
            }],
        );
        let cooldowns = Arc::new(ModelCooldowns::new());
        let decisions = Decisions {
            client: molecule_reqwest::Client::new(),
            grants: Arc::new(GrantsCell::new(file)),
            grant: "router".into(),
            model: "tier/decision".into(),
            backups: vec!["tier/backup".into()],
            names: Default::default(),
            cooldowns: cooldowns.clone(),
        };
        let err = match decisions.score("ctx", &[]).await {
            Ok(_) => panic!("gateway 503 must fail"),
            Err(err) => err,
        };
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            cooldowns.ordered_candidates(
                &base,
                &scope_hash("decision", "tok-gw"),
                "tier/decision",
                &["tier/backup".to_owned()],
            ),
            vec!["tier/decision".to_owned(), "tier/backup".to_owned()]
        );
        assert!(!err.to_string().contains("chain exhausted"), "{err}");
        server.abort();
    }

    #[tokio::test]
    async fn gateway_decision_preserves_typed_error_body_and_retry_after() {
        for (status, retry_after, code) in [
            (
                axum::http::StatusCode::PAYMENT_REQUIRED,
                None,
                "allowance_exceeded",
            ),
            (
                axum::http::StatusCode::TOO_MANY_REQUESTS,
                Some("17"),
                "rate_limited",
            ),
        ] {
            let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let seen = requests.clone();
            let body = json!({
                "error": {
                    "type": "gateway_error",
                    "code": code,
                    "message": format!("refused: {code}"),
                    "inference_id": "inf_dec_test"
                }
            })
            .to_string();
            let resp_body = body.clone();
            let app = axum::Router::new().route(
                "/v1/decisions",
                axum::routing::post(move || {
                    let seen = seen.clone();
                    let resp_body = resp_body.clone();
                    async move {
                        seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let mut builder = axum::response::Response::builder()
                            .status(status)
                            .header(axum::http::header::CONTENT_TYPE, "application/json");
                        if let Some(ra) = retry_after {
                            builder = builder.header(axum::http::header::RETRY_AFTER, ra);
                        }
                        builder.body(axum::body::Body::from(resp_body)).unwrap()
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}/v1", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            let file = GrantsFile::new(
                Workload::Session(SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap()),
                vec![IssuedGrant::Model {
                    name: "router".into(),
                    token: SecretString::new("tok-gw"),
                    upstream: base.parse().unwrap(),
                    fallbacks: Default::default(),
                    gateway: true,
                    models: vec!["tier/decision".into()],
                }],
            );
            let decisions = Decisions {
                client: molecule_reqwest::Client::builder()
                    .redirect(molecule_reqwest::redirect::Policy::none())
                    .retry(molecule_reqwest::retry::never())
                    .build()
                    .unwrap(),
                grants: Arc::new(GrantsCell::new(file)),
                grant: "router".into(),
                model: "tier/decision".into(),
                backups: vec!["tier/backup".into()],
                names: Default::default(),
                cooldowns: Arc::new(ModelCooldowns::new()),
            };
            let err = match decisions.score("ctx", &[]).await {
                Ok(_) => panic!("gateway {status} must fail"),
                Err(err) => err,
            };
            assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 1);
            let gw_err = err
                .downcast_ref::<GatewayError>()
                .expect("typed GatewayError preserved");
            assert_eq!(gw_err.status, status.as_u16());
            assert_eq!(gw_err.retry_after.as_deref(), retry_after);
            assert_eq!(gw_err.body, body);
            assert!(err.to_string().contains(code), "{err}");
            server.abort();
        }
    }

    #[tokio::test]
    async fn gateway_decision_rejects_model_outside_allowlist_without_upstream_call() {
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = requests.clone();
        let app = axum::Router::new().route(
            "/v1/decisions",
            axum::routing::post(move || {
                let seen = seen.clone();
                async move {
                    seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    axum::http::StatusCode::OK
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let file = GrantsFile::new(
            Workload::Session(SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap()),
            vec![IssuedGrant::Model {
                name: "router".into(),
                token: SecretString::new("tok-gw"),
                upstream: base.parse().unwrap(),
                fallbacks: Default::default(),
                gateway: true,
                models: vec!["tier/balanced".into()],
            }],
        );
        let decisions = Decisions {
            client: molecule_reqwest::Client::builder()
                .redirect(molecule_reqwest::redirect::Policy::none())
                .retry(molecule_reqwest::retry::never())
                .build()
                .unwrap(),
            grants: Arc::new(GrantsCell::new(file)),
            grant: "router".into(),
            model: "tier/decision".into(),
            backups: Vec::new(),
            names: Default::default(),
            cooldowns: Arc::new(ModelCooldowns::new()),
        };
        let err = match decisions.score("ctx", &[]).await {
            Ok(_) => panic!("disallowed decision model must fail"),
            Err(err) => err,
        };
        assert!(
            err.to_string()
                .contains("not permitted by this gateway grant"),
            "{err}"
        );
        assert_eq!(requests.load(std::sync::atomic::Ordering::SeqCst), 0);
        server.abort();
    }

    #[tokio::test]
    async fn gateway_backup_decision_stops_chain_without_cooldown_and_keeps_typed_error() {
        let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let recorded = seen.clone();
        let err_body =
            r#"{"error":{"type":"rate_limit_error","code":"rate_limited","message":"slow down"}}"#;
        let app = axum::Router::new().route(
            "/v1/decisions",
            axum::routing::post(move |axum::Json(payload): axum::Json<Value>| {
                let recorded = recorded.clone();
                async move {
                    let model = payload["model"].as_str().unwrap_or_default().to_owned();
                    recorded.lock().unwrap().push(model.clone());
                    match model.as_str() {
                        "tier/primary" => axum::response::Response::builder()
                            .status(axum::http::StatusCode::SERVICE_UNAVAILABLE)
                            .body(axum::body::Body::from("primary down"))
                            .unwrap(),
                        "tier/gateway-backup" => axum::response::Response::builder()
                            .status(axum::http::StatusCode::TOO_MANY_REQUESTS)
                            .header(axum::http::header::RETRY_AFTER, "9")
                            .body(axum::body::Body::from(err_body))
                            .unwrap(),
                        _ => axum::response::Response::builder()
                            .status(axum::http::StatusCode::OK)
                            .body(axum::body::Body::from("{}"))
                            .unwrap(),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let file = GrantsFile::new(
            Workload::Session(SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap()),
            vec![
                IssuedGrant::Model {
                    name: "primary".into(),
                    token: SecretString::new("tok-litellm"),
                    upstream: base.parse().unwrap(),
                    fallbacks: Default::default(),
                    gateway: false,
                    models: Vec::new(),
                },
                IssuedGrant::Model {
                    name: "backup-gw".into(),
                    token: SecretString::new("tok-gw-backup"),
                    upstream: base.parse().unwrap(),
                    fallbacks: Default::default(),
                    gateway: true,
                    models: vec!["tier/gateway-backup".into()],
                },
            ],
        );
        let cooldowns = Arc::new(ModelCooldowns::new());
        let mut names = std::collections::BTreeMap::new();
        names.insert("tier/primary".into(), "primary".into());
        names.insert("tier/gateway-backup".into(), "backup-gw".into());
        names.insert("tier/third".into(), "primary".into());
        let decisions = Decisions {
            client: molecule_reqwest::Client::builder()
                .redirect(molecule_reqwest::redirect::Policy::none())
                .retry(molecule_reqwest::retry::never())
                .build()
                .unwrap(),
            grants: Arc::new(GrantsCell::new(file)),
            grant: "primary".into(),
            model: "tier/primary".into(),
            backups: vec!["tier/gateway-backup".into(), "tier/third".into()],
            names,
            cooldowns: cooldowns.clone(),
        };
        let err = match decisions.score("ctx", &[]).await {
            Ok(_) => panic!("gateway backup 429 must stop the decision chain"),
            Err(err) => err,
        };
        let gw_err = err
            .downcast_ref::<GatewayError>()
            .expect("must preserve typed GatewayError from backup");
        assert_eq!(gw_err.status, 429);
        assert_eq!(gw_err.retry_after.as_deref(), Some("9"));
        assert_eq!(gw_err.body, err_body);
        let expected_calls = vec!["tier/primary".to_owned(), "tier/gateway-backup".to_owned()];
        assert_eq!(*seen.lock().unwrap(), expected_calls);
        let scope = scope_hash("decision", "tok-litellm");
        let next_order = cooldowns.ordered_candidates(
            &base,
            &scope,
            "tier/primary",
            &["tier/gateway-backup".into(), "tier/third".into()],
        );
        assert_eq!(
            next_order,
            vec![
                "tier/gateway-backup".to_owned(),
                "tier/third".to_owned(),
                "tier/primary".to_owned(),
            ],
            "gateway backup must not be placed on cooldown"
        );
        server.abort();
    }
}

//! Resolving an outcome request into what the engine stores (§6.4).
//!
//! The rubric's ConfigMap is read here, where the cluster client lives; the
//! engine only ever sees the resolved markdown and the named grader. Every
//! surface that takes `outcome` (task create, session create and send)
//! resolves through [`resolve_for`].

use daimyo_config::SchemaResolver;
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::outcome::{
    BUILTIN_GRADER_AGENT, BUILTIN_GRADER_OPERATION, BUILTIN_GRADER_PROJECT, GraderRef,
    MAX_ITERATIONS_CAP, MAX_ITERATIONS_DEFAULT, OutcomeRequest, RUBRIC_MAX_BYTES, ResolvedOutcome,
    RubricSource,
};
use daimyo_types::problem::{Problem, ProblemKind};
use kube::Client;

use crate::state::ApiState;

/// Resolves the caller's outcome against the org's config namespace (§6.4).
///
/// A rubric ConfigMap is read from `org-<org>`. The grader must have a ready
/// revision of `stable` that serves its operation; the built-in grader is
/// `grader/grader.grade` (§6.4.1).
pub(crate) async fn resolve_for(
    state: &ApiState,
    org: &OrgName,
    project: &ProjectName,
    request: Option<&OutcomeRequest>,
) -> Result<Option<ResolvedOutcome>, Problem> {
    let Some(request) = request else {
        return Ok(None);
    };
    // An inline rubric needs no cluster. A ConfigMap one does, and a cluster
    // that cannot be reached is `unavailable`, not a missing key (§16).
    let cluster = match &request.rubric {
        RubricSource::Inline(_) => None,
        RubricSource::ConfigMap { .. } => {
            let client = Client::try_default().await.map_err(|err| {
                Problem::new(ProblemKind::Unavailable)
                    .with_detail(format!("no cluster for rubric config maps: {err}"))
            })?;
            Some(daimyo_config::KubeConfigMapSchemas::new(
                client,
                &daimyo_types::crd::config_namespace(org),
            ))
        }
    };
    let empty = daimyo_config::InMemorySchemas::new();
    let schemas: &dyn SchemaResolver = match &cluster {
        Some(schemas) => schemas,
        None => &empty,
    };
    let pending = resolve(request, project, schemas).await?;
    match grader_ready(state, org, &pending.grader).await {
        Ok(true) => Ok(Some(pending.resolved())),
        Ok(false) => Err(pending.not_ready()),
        Err(err) => Err(Problem::new(ProblemKind::Unavailable).with_detail(err)),
    }
}

/// Whether `grader`'s `stable` endpoint serves its operation on a ready
/// revision (§6.4).
async fn grader_ready(state: &ApiState, org: &OrgName, grader: &GraderRef) -> Result<bool, String> {
    let mut tx = state
        .store()
        .org_tx(org)
        .await
        .map_err(|err| err.to_string())?;
    let endpoint =
        daimyo_store::endpoints::get(&mut tx, org.as_str(), grader.agent.as_str(), "stable")
            .await
            .map_err(|err| err.to_string())?;
    let Some(endpoint) = endpoint else {
        tx.commit().await.ok();
        return Ok(false);
    };
    let revision = daimyo_store::revisions::get(
        &mut tx,
        org.as_str(),
        grader.agent.as_str(),
        &endpoint.revision,
    )
    .await
    .map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    let Some(revision) = revision.filter(|revision| revision.ready) else {
        return Ok(false);
    };
    let compiled: daimyo_config::CompiledRevision =
        serde_json::from_value(revision.compiled).map_err(|err| err.to_string())?;
    Ok(compiled
        .operations
        .iter()
        .any(|operation| operation.name == grader.operation))
}

/// Resolves `request` against the org's config namespace (§6.4).
///
/// `PendingOutcome` is what the caller checks for readiness before it becomes
/// the stored [`ResolvedOutcome`].
pub async fn resolve(
    request: &OutcomeRequest,
    project: &ProjectName,
    schemas: &dyn SchemaResolver,
) -> Result<PendingOutcome, Problem> {
    let rubric = rubric_text(&request.rubric, schemas).await?;
    if rubric.trim().is_empty() {
        return Err(invalid("the rubric is empty"));
    }
    if rubric.len() > RUBRIC_MAX_BYTES {
        return Err(invalid(format!(
            "the rubric is {} bytes, over the {RUBRIC_MAX_BYTES} byte limit",
            rubric.len()
        )));
    }
    let max_iterations = request.max_iterations.unwrap_or(MAX_ITERATIONS_DEFAULT);
    if !(1..=MAX_ITERATIONS_CAP).contains(&max_iterations) {
        return Err(invalid(format!(
            "maxIterations must be between 1 and {MAX_ITERATIONS_CAP}"
        )));
    }
    let grader = match &request.grader {
        Some(text) => GraderRef::parse(text, project).map_err(invalid)?,
        None => builtin_grader()?,
    };
    Ok(PendingOutcome {
        rubric,
        grader,
        max_iterations,
    })
}

/// An outcome whose grader has not been checked for readiness yet (§6.4).
#[derive(Debug)]
pub struct PendingOutcome {
    /// The rubric markdown.
    pub rubric: String,
    /// The grader the caller named.
    pub grader: GraderRef,
    /// Attempts allowed in total.
    pub max_iterations: u32,
}

impl PendingOutcome {
    /// The stored outcome, once the caller has checked the grader is ready.
    pub fn resolved(self) -> ResolvedOutcome {
        ResolvedOutcome {
            rubric: self.rubric,
            grader: self.grader,
            max_iterations: self.max_iterations,
            iteration: 0,
            caller: None,
            progress_before: 0,
        }
    }

    /// The `invalid-input` a grader that is not ready produces (§6.4).
    pub fn not_ready(&self) -> Problem {
        invalid(format!(
            "grader {}/{} has no ready revision serving {}",
            self.grader.project, self.grader.agent, self.grader.operation
        ))
    }
}

async fn rubric_text(
    source: &RubricSource,
    schemas: &dyn SchemaResolver,
) -> Result<String, Problem> {
    match source {
        RubricSource::Inline(text) => Ok(text.clone()),
        RubricSource::ConfigMap { config_map, key } => {
            match schemas.resolve_text(config_map, key).await {
                Ok(Some(text)) => Ok(text),
                Ok(None) => Err(invalid(format!(
                    "configmap {config_map}/{key} does not exist"
                ))),
                Err(err) => {
                    Err(Problem::new(ProblemKind::Unavailable).with_detail(err.to_string()))
                }
            }
        }
    }
}

fn builtin_grader() -> Result<GraderRef, Problem> {
    Ok(GraderRef {
        project: BUILTIN_GRADER_PROJECT
            .parse()
            .map_err(|err: daimyo_types::ids::IdError| invalid(err.to_string()))?,
        agent: BUILTIN_GRADER_AGENT
            .parse()
            .map_err(|err: daimyo_types::ids::IdError| invalid(err.to_string()))?,
        operation: BUILTIN_GRADER_OPERATION
            .parse()
            .map_err(|err: daimyo_types::ids::IdError| invalid(err.to_string()))?,
    })
}

fn invalid(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

#[cfg(test)]
mod tests {
    use daimyo_config::InMemorySchemas;

    use super::*;

    fn request(rubric: &str, iterations: Option<u32>) -> OutcomeRequest {
        OutcomeRequest {
            rubric: RubricSource::Inline(rubric.to_owned()),
            grader: Some("checker.grade".to_owned()),
            max_iterations: iterations,
        }
    }

    #[tokio::test]
    async fn an_inline_rubric_resolves_with_the_defaults() {
        let schemas = InMemorySchemas::new();
        let pending = resolve(
            &request("cite sources", None),
            &ProjectName::new("marrow").unwrap(),
            &schemas,
        )
        .await
        .unwrap();
        assert_eq!(pending.rubric, "cite sources");
        assert_eq!(pending.max_iterations, 3);
        assert_eq!(pending.grader.agent.as_str(), "checker");
        let resolved = pending.resolved();
        assert_eq!(resolved.iteration, 0);
        assert!(resolved.caller.is_none());
    }

    #[tokio::test]
    async fn a_config_map_rubric_is_read_and_a_missing_one_is_invalid() {
        let mut schemas = InMemorySchemas::new();
        schemas.insert_text("rubrics", "cite.md", "cite sources");
        let request = OutcomeRequest {
            rubric: RubricSource::ConfigMap {
                config_map: "rubrics".to_owned(),
                key: "cite.md".to_owned(),
            },
            grader: None,
            max_iterations: Some(2),
        };
        let pending = resolve(&request, &ProjectName::new("marrow").unwrap(), &schemas)
            .await
            .unwrap();
        assert_eq!(pending.rubric, "cite sources");
        assert_eq!(pending.grader.project.as_str(), "grader");
        let missing = OutcomeRequest {
            rubric: RubricSource::ConfigMap {
                config_map: "rubrics".to_owned(),
                key: "gone.md".to_owned(),
            },
            ..request
        };
        let err = resolve(&missing, &ProjectName::new("marrow").unwrap(), &schemas)
            .await
            .unwrap_err();
        assert_eq!(err.kind, ProblemKind::InvalidInput);
    }

    #[tokio::test]
    async fn bad_iterations_and_an_empty_rubric_are_invalid() {
        let schemas = InMemorySchemas::new();
        let project = ProjectName::new("marrow").unwrap();
        for (request, detail) in [
            (request("", None), "empty"),
            (request("ok", Some(0)), "between 1 and"),
            (request("ok", Some(11)), "between 1 and"),
        ] {
            let err = resolve(&request, &project, &schemas).await.unwrap_err();
            assert!(err.detail.unwrap_or_default().contains(detail), "{detail}");
        }
    }

    #[tokio::test]
    async fn a_whitespace_only_rubric_is_an_empty_rubric() {
        let schemas = InMemorySchemas::new();
        let project = ProjectName::new("marrow").unwrap();
        let err = resolve(&request("   \n  ", None), &project, &schemas)
            .await
            .unwrap_err();
        assert_eq!(err.kind, ProblemKind::InvalidInput);
        assert!(
            err.detail
                .unwrap_or_default()
                .contains("the rubric is empty")
        );
    }

    #[test]
    fn an_unready_grader_is_named_in_the_problem() {
        let pending = PendingOutcome {
            rubric: "ok".to_owned(),
            grader: GraderRef::parse("checker.grade", &ProjectName::new("marrow").unwrap())
                .unwrap(),
            max_iterations: 3,
        };
        let problem = pending.not_ready();
        assert_eq!(problem.kind, ProblemKind::InvalidInput);
        assert!(
            problem
                .detail
                .unwrap_or_default()
                .contains("no ready revision")
        );
    }
}

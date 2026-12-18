//! Cedar entities, baseline policies and audited authorization (spec §7.4).
//!
//! [`Authorizer`] shares the embedded schema and strictly validated baseline
//! policies across loads, then strictly validates each fresh org policy set
//! against that schema. [`Authorizer::authorize`]
//! evaluates one request, reports the policy ids that determined it, and
//! appends the decision to the audit chain. It is the only way to evaluate a
//! request, so no decision, allow or deny, escapes the audit (§15.2).

#![warn(missing_docs)]

mod action;
mod entities;
mod error;
mod resource;
#[cfg(test)]
mod tests;

pub use action::Action;
pub use entities::{AuthzContext, AuthzRequest};
pub use error::AuthzError;
pub use resource::Resource;

use cedar_policy::{
    Authorizer as CedarAuthorizer, Decision as CedarDecision, Policy, PolicyId, PolicySet, Schema,
    Validator,
};
use daimyo_store::audit::{self, AuditRecord};
use daimyo_store::{Store, StoreError};
use daimyo_types::ids::OrgName;
use daimyo_types::principal::{Actor, Principal};
use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

/// The Cedar schema covering every §7.4 entity and action.
const SCHEMA: &str = include_str!("../schema.cedarschema");
/// The baseline policies implementing §7.4 rules 1–3 and the default permits.
const BASELINE: &str = include_str!("../baseline.cedar");
/// The holder [`PolicyConflict`] names for a baseline policy id.
const BASELINE_HOLDER: &str = "baseline";
/// Minimum stack budget for entity construction and policy evaluation.
const EVAL_STACK: usize = 4 * 1024 * 1024;

struct Baseline {
    schema: Arc<Schema>,
    policies: Arc<PolicySet>,
    claims: HashMap<String, String>,
}

// Fallible initialization preserves the constructor's owned AuthzError result.
/// The baseline policy text and the Cedar schema, as compiled in: the
/// sources a database-side policy bundle (pg_cedar) is built from.
pub fn sources() -> (&'static str, &'static str) {
    (BASELINE, SCHEMA)
}

static VALIDATED_BASELINE: OnceLock<Baseline> = OnceLock::new();
static BASELINE_INIT: Mutex<()> = Mutex::new(());

fn validated_baseline() -> Result<&'static Baseline, AuthzError> {
    if let Some(baseline) = VALIDATED_BASELINE.get() {
        return Ok(baseline);
    }
    // Serialize the first strict validation, including concurrent org loads.
    let _initializing = BASELINE_INIT.lock().expect("baseline initialization lock");
    if let Some(baseline) = VALIDATED_BASELINE.get() {
        return Ok(baseline);
    }
    let (schema, _) = Schema::from_cedarschema_str(SCHEMA).map_err(Box::new)?;
    let mut policies = PolicySet::default();
    let mut claims = HashMap::new();
    for policy in baseline_policies() {
        claims.insert(policy.id().to_string(), BASELINE_HOLDER.to_owned());
        policies
            .add(policy)
            .expect("baseline policies have unique ids and parse");
    }
    validate(&schema, &policies)?;
    let _ = VALIDATED_BASELINE.set(Baseline {
        schema: Arc::new(schema),
        policies: Arc::new(policies),
        claims,
    });
    Ok(VALIDATED_BASELINE.get().expect("baseline initialized"))
}

static POLICY_ERRORS: std::sync::LazyLock<prometheus::IntCounterVec> =
    std::sync::LazyLock::new(|| {
        prometheus::IntCounterVec::new(
            prometheus::Opts::new(
                "daimyo_authz_policy_errors_total",
                "Cedar policy evaluation errors",
            ),
            &["policy"],
        )
        .expect("policy error metric is valid")
    });

/// Registers authorization policy evaluation errors with the process registry.
pub fn register_metrics(registry: &prometheus::Registry) -> Result<(), prometheus::Error> {
    registry.register(Box::new(POLICY_ERRORS.clone()))
}

/// The outcome of one authorization request.
///
/// `policy_ids` includes Cedar's determining policies and every erroring policy
/// that forced a fail-closed denial. It is empty when nothing applied and
/// Cedar's default deny stood.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decision {
    /// Whether the request is permitted.
    pub allowed: bool,
    /// Cedar's determining ids followed by any additional erroring policy ids.
    pub policy_ids: Vec<String>,
}

/// Evaluates Cedar policies for one organization.
///
/// Constructed once per org from that org's `Policy` resources. The immutable
/// baseline and schema are parsed and strictly validated once per process;
/// fresh org policies are always strictly validated and cannot replace them.
pub struct Authorizer {
    schema: Arc<Schema>,
    policies: Arc<PolicySet>,
    cedar: CedarAuthorizer,
}

impl Authorizer {
    /// Builds an authorizer from one policy set, strictly: a policy id
    /// claimed twice anywhere in the set is an error. Org loads use
    /// [`Authorizer::for_org`]; this validates one `Policy` CR on its own.
    ///
    /// Each pair is the `Policy` resource's name and its Cedar text. The text
    /// is parsed as a Cedar policy *set*: it may hold several `permit` /
    /// `forbid` statements and may carry annotations.
    ///
    /// Every statement becomes one Cedar policy with a stable id. A statement
    /// annotated `@id("...")` keeps that id; any other statement is named
    /// `<name>#<n>`, where `<name>` is the `Policy` resource's name and `<n>`
    /// is the statement's 0-based index in the text. Those ids surface in
    /// [`Decision::policy_ids`], so an annotation doubles as the audit label.
    /// The loaded policies are validated against the schema in
    /// [`ValidationMode::Strict`](cedar_policy::ValidationMode); a policy
    /// that does not type-check is rejected rather than loaded.
    ///
    /// # Errors
    ///
    /// Returns [`AuthzError`] when a policy fails to parse, collides with a
    /// baseline or another org policy id, or fails schema validation.
    pub fn new(org_policies: &[(String, String)]) -> Result<Self, AuthzError> {
        Self::load(org_policies, Collisions::Reject)
    }

    /// Builds an org's authorizer from its `Policy` resources, in order.
    ///
    /// The pairs are the CRs' names and Cedar texts, ordered by creation time
    /// then by name: the order the store and the controller both use. A CR
    /// whose policy id is already claimed by a baseline policy or by an
    /// earlier CR is left out and the rest of the org loads, so one colliding
    /// CR cannot fail every request of its org. [`policy_conflicts`] names the
    /// CRs left out. Parse and schema errors still fail the load.
    ///
    /// # Errors
    ///
    /// Returns [`AuthzError`] when a policy fails to parse, repeats an id
    /// within itself, or fails schema validation.
    pub fn for_org(org_policies: &[(String, String)]) -> Result<Self, AuthzError> {
        Self::load(org_policies, Collisions::LeaveOut)
    }

    fn load(org_policies: &[(String, String)], collisions: Collisions) -> Result<Self, AuthzError> {
        let baseline = validated_baseline()?;
        if org_policies.is_empty() {
            return Ok(Self {
                schema: baseline.schema.clone(),
                policies: baseline.policies.clone(),
                cedar: CedarAuthorizer::new(),
            });
        }
        let mut policies = baseline.policies.as_ref().clone();
        let mut claims = baseline.claims.clone();
        let mut dynamic = PolicySet::default();
        for (name, text) in org_policies {
            let statements = parse_org_policy(name, text)?;
            if collisions == Collisions::LeaveOut && first_claim(&statements, &claims).is_some() {
                continue;
            }
            for policy in statements {
                let statement_id = policy.id().to_string();
                dynamic
                    .add(policy.clone())
                    .map_err(|source| AuthzError::PolicySet {
                        id: statement_id.clone(),
                        source: Box::new(source),
                    })?;
                policies
                    .add(policy)
                    .map_err(|source| AuthzError::PolicySet {
                        id: statement_id.clone(),
                        source: Box::new(source),
                    })?;
                claims.insert(statement_id, name.clone());
            }
        }
        // Cedar type checking is per policy: the baseline already passed the
        // same strict schema validation, so only fresh org policies need it.
        validate(&baseline.schema, &dynamic)?;
        Ok(Self {
            schema: baseline.schema.clone(),
            policies: Arc::new(policies),
            cedar: CedarAuthorizer::new(),
        })
    }

    /// Authorizes one request and appends the decision to the audit chain.
    ///
    /// The record lands on the principal's org chain with the principal, its
    /// `act` chain, the action, the resource and the determining policy ids.
    /// It commits on its own (see [`Store::append_audit`]), so a denial is
    /// recorded even though the refused request rolls its work back.
    ///
    /// # Errors
    ///
    /// Returns the [`StoreError`] when the audit record cannot be written. The
    /// decision is withheld then: callers must fail closed rather than act on
    /// an unaudited decision.
    pub async fn authorize(
        &self,
        store: &Store,
        req: &AuthzRequest,
        request_id: Option<&str>,
    ) -> Result<Decision, StoreError> {
        self.authorize_with_detail(store, req, request_id, json!({}))
            .await
    }

    /// Authorizes and audits a request with caller-supplied context.
    ///
    /// Like [`Self::authorize`], the audit commits even if the caller rolls back.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] if the audit cannot be written; no decision is released.
    pub async fn authorize_with_detail(
        &self,
        store: &Store,
        req: &AuthzRequest,
        request_id: Option<&str>,
        detail: Value,
    ) -> Result<Decision, StoreError> {
        let decision = self.evaluate(req);
        store
            .append_audit(&AuditRecord {
                org: req.principal.org().clone(),
                principal: req.principal.sub(),
                act: act_chain(&req.principal),
                action: req.action.cedar_id().to_owned(),
                resource: req.resource.to_string(),
                decision: if decision.allowed {
                    audit::Decision::Allow
                } else {
                    audit::Decision::Deny
                },
                policy_ids: decision.policy_ids.clone(),
                request_id: request_id.map(str::to_owned),
                detail,
            })
            .await?;
        Ok(decision)
    }

    /// Evaluates one request against the baseline and the org's policies,
    /// without writing an audit row.
    ///
    /// Only a list's row filter calls this: the list is one admission decision,
    /// audited once by [`audit_list`], and each row it withholds is judged here.
    /// Every other caller goes through [`Authorizer::authorize`].
    ///
    /// A request that cannot be expressed against the schema — an action that
    /// does not apply to the resource's type — is denied with no determining
    /// policy, since no policy could permit it.
    pub fn evaluate(&self, req: &AuthzRequest) -> Decision {
        // A small red zone leaves Cedar in-place with an insufficient budget
        // just above it. Require the full segment, including entity evaluation.
        stacker::maybe_grow(EVAL_STACK, EVAL_STACK, || self.evaluate_on_stack(req))
    }

    fn evaluate_on_stack(&self, req: &AuthzRequest) -> Decision {
        let compiled = match entities::compile(&self.schema, req) {
            Ok(compiled) => compiled,
            Err(_) => {
                return Decision {
                    allowed: false,
                    policy_ids: Vec::new(),
                };
            }
        };
        let response =
            self.cedar
                .is_authorized(&compiled.request, &self.policies, &compiled.entities);
        // Cedar skips policies that error. Neither a broken forbid nor a broken
        // permit may release a request; audit every erroring policy id (§7.4).
        let mut policy_ids: Vec<String> = response
            .diagnostics()
            .reason()
            .map(ToString::to_string)
            .collect();
        let mut policy_errored = false;
        for error in response.diagnostics().errors() {
            let cedar_policy::AuthorizationError::PolicyEvaluationError(error) = error;
            let policy = error.policy_id().to_string();
            tracing::error!(policy = %policy, error = %error, "Cedar policy evaluation failed");
            POLICY_ERRORS.with_label_values(&[policy.as_str()]).inc();
            if !policy_ids.contains(&policy) {
                policy_ids.push(policy);
            }
            policy_errored = true;
        }
        Decision {
            allowed: response.decision() == CedarDecision::Allow && !policy_errored,
            policy_ids,
        }
    }

    /// The schema the authorizer validates and evaluates against.
    pub fn schema(&self) -> &Schema {
        &self.schema
    }
}

/// A `Policy` CR that [`Authorizer::for_org`] leaves out of its org's set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyConflict {
    /// The CR left out.
    pub name: String,
    /// The policy id the CR claims that is already taken.
    pub policy_id: String,
    /// The CR holding the id, or `baseline` for a baseline policy.
    pub holder: String,
}

/// Lists the CRs of an org that [`Authorizer::for_org`] leaves out.
///
/// Takes the same ordered pairs as [`Authorizer::for_org`]. A CR that fails to
/// parse or does not validate on its own is not part of the set, so it claims
/// no ids and is not listed here: its own validation reports it instead.
///
/// # Errors
///
/// Returns [`AuthzError::Schema`] when the embedded schema fails to parse.
pub fn policy_conflicts(
    org_policies: &[(String, String)],
) -> Result<Vec<PolicyConflict>, AuthzError> {
    let baseline = validated_baseline()?;
    let mut claims = baseline.claims.clone();
    let mut conflicts = Vec::new();
    for (name, text) in org_policies {
        let Ok(statements) = parse_org_policy(name, text) else {
            continue;
        };
        if let Some((policy_id, holder)) = first_claim(&statements, &claims) {
            conflicts.push(PolicyConflict {
                name: name.clone(),
                policy_id,
                holder,
            });
            continue;
        }
        if !valid_alone(&baseline.schema, &statements) {
            continue;
        }
        for policy in &statements {
            claims.insert(policy.id().to_string(), name.clone());
        }
    }
    Ok(conflicts)
}

/// One collection read: a list request and what it returned (§7.4).
#[derive(Clone, Copy, Debug)]
pub struct ListDecision<'a> {
    /// The read the list performs, e.g. `schedule::read`.
    pub action: Action,
    /// The collection the request addressed, e.g. `orgs/qa/schedules`.
    pub collection: &'a str,
    /// Rows the list returned.
    pub shown: usize,
    /// Rows the list withheld by policy.
    pub withheld: usize,
}

/// Appends the audit row of one collection read (§7.4).
///
/// A list is one admission decision, so it gets one row whatever its page
/// holds: an allowed read that matches nothing is audited too. Its rows are
/// filtered with [`Authorizer::evaluate`], which writes nothing, so a list of
/// a hundred items writes one row, not a hundred.
///
/// # Errors
///
/// Returns the [`StoreError`] when the row cannot be written; the caller must
/// then fail the list rather than answer it unaudited.
pub async fn audit_list(
    store: &Store,
    principal: &Principal,
    list: &ListDecision<'_>,
    request_id: Option<&str>,
) -> Result<(), StoreError> {
    store
        .append_audit(&AuditRecord {
            org: principal.org().clone(),
            principal: principal.sub(),
            act: act_chain(principal),
            action: list.action.cedar_id().to_owned(),
            resource: list.collection.to_owned(),
            decision: audit::Decision::Allow,
            policy_ids: Vec::new(),
            request_id: request_id.map(str::to_owned),
            detail: json!({ "shown": list.shown, "withheld": list.withheld }),
        })
        .await
        .map(|_row| ())
}

/// Admits a collection read of `org`'s rows by `principal` (§7.4 rule 1).
///
/// A list is one admission decision, made before any row is read. A principal
/// of another org is refused here by the org boundary, which Cedar decides:
/// the refusal is audited as a deny naming the policy that refused it, and the
/// list must not run. A principal of `org` is admitted without a Cedar check,
/// since each row a list returns is judged on its own.
///
/// `authorizer` is the one the list would judge its rows with.
///
/// # Errors
///
/// Returns `policy-denied` for a principal of another org, and `unavailable`
/// when the refusal cannot be audited.
pub async fn admit_list(
    authorizer: &Authorizer,
    store: &Store,
    principal: &Principal,
    action: Action,
    org: &OrgName,
) -> Result<(), Problem> {
    if principal.org() == org && !principal.is_external() {
        return Ok(());
    }
    let decision = authorizer
        .authorize(
            store,
            &AuthzRequest {
                principal: principal.clone(),
                action,
                resource: Resource::Org { org: org.clone() },
                context: AuthzContext::default(),
            },
            None,
        )
        .await
        .map_err(|err| {
            Problem::new(ProblemKind::Unavailable).with_detail(format!("database error: {err}"))
        })?;
    // Rule 1 is a forbid, so the decision is a deny; the refusal holds either way.
    Err(Problem::new(ProblemKind::PolicyDenied)
        .with_detail(if principal.is_external() {
            "external agents may access only their own task".to_owned()
        } else {
            foreign_org_detail(principal)
        })
        .with_extra("policies", json!(decision.policy_ids)))
}

/// The refusal detail for a request naming an org `principal` is not in. It
/// names the caller's own org: a token is verified against exactly one, and a
/// client (often a model) that guessed wrong learns the one it can use.
#[must_use]
pub fn foreign_org_detail(principal: &Principal) -> String {
    format!(
        "the request names an organization the caller is not in; the caller is in `{}`",
        principal.org()
    )
}

/// The `act` chain recorded for `principal`, on its audit records and on the
/// tasks it creates.
///
/// A task acts for whoever started it, so its chain names the task first and
/// then the chain the task's token carries (RFC 8693). Users and services act
/// for themselves and carry no chain.
pub fn act_chain(principal: &Principal) -> Option<Value> {
    match principal {
        Principal::Workload { act, .. } => {
            let actor = Actor::new(principal.sub(), act.clone());
            Some(serde_json::to_value(&actor).expect("actor serializes"))
        }
        _ => None,
    }
}

/// Parses one `Policy` resource's text as a Cedar policy set.
///
/// `PolicySet::from_str` numbers the statements itself and ignores `@id`, so
/// each statement is renamed afterwards: the `@id("...")` annotation wins
/// when present, otherwise the statement takes `<name>#<n>` with the 0-based
/// statement index `n`. `PolicySet` preserves insertion order, so `n` follows
/// the statements' order in the text.
///
/// Templates with slots cannot be authorized (nothing links them), so a
/// statement with slots is rejected rather than silently dropped. A bare
/// `@id` carries no name, so the statement takes its `<name>#<n>` id.
fn parse_org_policy(name: &str, text: &str) -> Result<Vec<Policy>, AuthzError> {
    let set = text
        .parse::<PolicySet>()
        .map_err(|source| AuthzError::Parse {
            id: name.to_owned(),
            source: Box::new(source),
        })?;
    if let Some(template) = set.templates().next() {
        return Err(AuthzError::Template {
            id: name.to_owned(),
            template_id: template.id().to_string(),
        });
    }
    Ok(set
        .policies()
        .enumerate()
        .map(|(n, policy)| match policy.annotation("id") {
            Some(id) if !id.is_empty() => policy.new_id(PolicyId::new(id)),
            _ => policy.new_id(PolicyId::new(format!("{name}#{n}"))),
        })
        .collect())
}

fn baseline_policies() -> Vec<Policy> {
    // `PolicySet::from_str` numbers the statements itself and ignores `@id`,
    // so each statement is renamed with the id its annotation names. Every
    // baseline statement carries one; the expect would fire only if a new
    // statement forgot its annotation.
    let set: PolicySet = BASELINE
        .parse()
        .expect("baseline policies parse as a policy set");
    set.policies()
        .map(|policy| {
            let id = policy
                .annotation("id")
                .expect("every baseline statement carries an @id annotation");
            policy.new_id(PolicyId::new(id))
        })
        .collect()
}

/// The first policy id of `statements` already in `claims`, with its holder.
fn first_claim(
    statements: &[Policy],
    claims: &HashMap<String, String>,
) -> Option<(String, String)> {
    statements.iter().find_map(|policy| {
        let id = policy.id().to_string();
        let holder = claims.get(&id)?.clone();
        Some((id, holder))
    })
}

/// Validates `policies` against `schema` in strict mode.
fn validate(schema: &Schema, policies: &PolicySet) -> Result<(), AuthzError> {
    let result =
        Validator::new(schema.clone()).validate(policies, cedar_policy::ValidationMode::Strict);
    match result.validation_errors().next() {
        Some(error) => Err(AuthzError::invalid(error)),
        None => Ok(()),
    }
}

/// Whether fresh `statements` validate against the already-validated schema.
fn valid_alone(schema: &Schema, statements: &[Policy]) -> bool {
    let mut set = PolicySet::default();
    for policy in statements.iter().cloned() {
        if set.add(policy).is_err() {
            return false;
        }
    }
    validate(schema, &set).is_ok()
}

/// What [`Authorizer::load`] does with a policy id that is already claimed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Collisions {
    /// Any collision is an error.
    Reject,
    /// The CR holding the colliding statement is left out.
    LeaveOut,
}

impl std::fmt::Debug for Authorizer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Authorizer")
            .field("policies", &self.policies)
            .finish_non_exhaustive()
    }
}

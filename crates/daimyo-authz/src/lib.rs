//! Cedar entities, baseline policies and authorization evaluation (spec §7.4).
//!
//! [`Authorizer`] loads the embedded schema and the baseline policies, then
//! validates any org policies against that schema. [`Authorizer::authorize`]
//! evaluates one request and reports the policy ids that determined it.

#![warn(missing_docs)]

mod action;
mod entities;
mod error;
mod resource;

pub use action::Action;
pub use entities::{AuthzContext, AuthzRequest};
pub use error::AuthzError;
pub use resource::Resource;

use cedar_policy::{
    Authorizer as CedarAuthorizer, Decision as CedarDecision, Policy, PolicyId, PolicySet, Schema,
    Validator,
};

/// The Cedar schema covering every §7.4 entity and action.
const SCHEMA: &str = include_str!("../schema.cedarschema");
/// The baseline policies implementing §7.4 rules 1–3 and the default permits.
const BASELINE: &str = include_str!("../baseline.cedar");

/// The outcome of one authorization request.
///
/// `policy_ids` names the policies that determined the decision: the forbids
/// that denied it, or the permits that allowed it. It is empty when nothing
/// applied and Cedar's default deny stood.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Decision {
    /// Whether the request is permitted.
    pub allowed: bool,
    /// The ids of the policies that determined `allowed`, in Cedar's order.
    pub policy_ids: Vec<String>,
}

/// Evaluates Cedar policies for one organization.
///
/// Constructed once per org from that org's `Policy` resources. The baseline
/// policies are always loaded and cannot be replaced.
pub struct Authorizer {
    schema: Schema,
    policies: PolicySet,
    cedar: CedarAuthorizer,
}

impl Authorizer {
    /// Builds an authorizer from an org's policies.
    ///
    /// Each pair is a stable policy id and its Cedar text. The text is parsed
    /// and validated against the schema in [`ValidationMode::Strict`](cedar_policy::ValidationMode);
    /// a policy that does not type-check is rejected rather than loaded.
    ///
    /// # Errors
    ///
    /// Returns [`AuthzError`] when a policy fails to parse, collides with a
    /// baseline or another org policy id, or fails schema validation.
    pub fn new(org_policies: &[(String, String)]) -> Result<Self, AuthzError> {
        let (schema, _) = Schema::from_cedarschema_str(SCHEMA).map_err(Box::new)?;
        let mut policies = PolicySet::default();
        for policy in baseline_policies() {
            policies
                .add(policy)
                .expect("baseline policies have unique ids and parse");
        }
        for (id, text) in org_policies {
            let policy = Policy::parse(Some(PolicyId::new(id)), text).map_err(|source| {
                AuthzError::Parse {
                    id: id.clone(),
                    source: Box::new(source),
                }
            })?;
            policies
                .add(policy)
                .map_err(|source| AuthzError::PolicySet {
                    id: id.clone(),
                    source: Box::new(source),
                })?;
        }
        let result = Validator::new(schema.clone())
            .validate(&policies, cedar_policy::ValidationMode::Strict);
        if let Some(error) = result.validation_errors().next() {
            return Err(AuthzError::invalid(error));
        }
        Ok(Self {
            schema,
            policies,
            cedar: CedarAuthorizer::new(),
        })
    }

    /// Authorizes one request against the baseline and the org's policies.
    ///
    /// A request that cannot be expressed against the schema — an action that
    /// does not apply to the resource's type — is denied with no determining
    /// policy, since no policy could permit it.
    pub fn authorize(&self, req: &AuthzRequest) -> Decision {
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
        Decision {
            allowed: response.decision() == CedarDecision::Allow,
            policy_ids: response
                .diagnostics()
                .reason()
                .map(ToString::to_string)
                .collect(),
        }
    }

    /// The schema the authorizer validates and evaluates against.
    pub fn schema(&self) -> &Schema {
        &self.schema
    }
}

fn baseline_policies() -> Vec<Policy> {
    // `PolicySet::from_str` numbers policies itself and ignores `@id`, so each
    // baseline policy is parsed on its own with the id the annotation names.
    // Splitting on `@id("` keeps the file's leading comment out of the first
    // policy, since that comment mentions "permit" without being one.
    BASELINE
        .split("@id(\"")
        .skip(1)
        .map(|block| {
            let id = policy_id(block);
            let text = block
                .split_once('\n')
                .unwrap_or_else(|| panic!("baseline policy {id} has no body"))
                .1;
            Policy::parse(Some(PolicyId::new(id)), text)
                .unwrap_or_else(|err| panic!("baseline policy {id} failed to parse: {err}"))
        })
        .collect()
}

fn policy_id(block: &str) -> &str {
    block
        .split_once('"')
        .unwrap_or_else(|| panic!("baseline policy @id is not closed:\n{block}"))
        .0
}

impl std::fmt::Debug for Authorizer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Authorizer")
            .field("policies", &self.policies)
            .finish_non_exhaustive()
    }
}

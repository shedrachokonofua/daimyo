//! The grants one run holds, swappable while it runs (X5).
//!
//! The engine replaces a session's grants when they near expiry and when the
//! org's tool policies change. The hooks read the current set at every call,
//! so a renewal takes effect on the next model, tool or git call, as it does
//! when the sidecar re-reads its grants file. The policy engine is compiled
//! once per set, not once per call.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use daimyo_sidecar::policy::PolicyState;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};

/// One grants set and its compiled policy engine.
pub struct Current {
    /// Monotonic generation bumped on every [`GrantsCell::replace`], allowing
    /// per-generation caching of derived policies (e.g. HTTP egress rules).
    pub generation: u64,
    /// The grants file as the engine minted it.
    pub file: GrantsFile,
    /// The policy engine and approval client; `None` when the file carries
    /// no policy block, and every tool call is allowed (as in the sidecar).
    pub policy: Option<Arc<PolicyState>>,
}

/// Resolved model grant endpoint, credential, gateway mode, and allowlist.
pub struct ModelGrantRef<'a> {
    /// Upstream base URL of the model grant.
    pub upstream: &'a url::Url,
    /// Credential sent to that upstream.
    pub token: &'a SecretString,
    /// Whether this grant targets a model gateway.
    pub gateway: bool,
    /// Effective model allowlist enforced for gateway grants.
    pub models: &'a [String],
}

impl<'a> ModelGrantRef<'a> {
    /// Whether this grant permits calling `alias`.
    ///
    /// Gateway grants fail closed against `self.models`. Legacy LiteLLM grants
    /// are enforced upstream by the virtual key.
    pub fn allows_model(&self, alias: &str) -> bool {
        !self.gateway || self.models.iter().any(|allowed| allowed == alias)
    }
}

impl Current {
    /// The first model grant's upstream and key.
    pub fn model(&self) -> Option<(&url::Url, &SecretString)> {
        self.model_named(None)
    }

    /// Resolve a model grant's upstream, credential, and gateway mode together.
    pub fn model_grant_named(&self, grant_name: Option<&str>) -> Option<ModelGrantRef<'_>> {
        self.file.grants.iter().find_map(|grant| match grant {
            IssuedGrant::Model {
                name,
                upstream,
                token,
                gateway,
                models,
                ..
            } if grant_name.is_none_or(|n| n == name) => Some(ModelGrantRef {
                upstream,
                token,
                gateway: *gateway,
                models,
            }),
            _ => None,
        })
    }

    /// Select the grant pinned by the compiler, using the first only for single-key and legacy bundles.
    pub fn model_named(&self, grant_name: Option<&str>) -> Option<(&url::Url, &SecretString)> {
        self.model_grant_named(grant_name)
            .map(|grant| (grant.upstream, grant.token))
    }

    /// Whether the selected model grant targets a model gateway.
    ///
    /// Missing grants and older grants files without the field are not gateway
    /// grants, preserving existing runner resilience behavior.
    pub fn model_gateway(&self, grant_name: Option<&str>) -> bool {
        self.model_grant_named(grant_name)
            .is_some_and(|grant| grant.gateway)
    }

    /// Fallback model aliases declared on the first model grant.
    pub fn model_fallbacks(&self) -> std::collections::BTreeMap<String, Vec<String>> {
        self.file
            .grants
            .iter()
            .find_map(|grant| match grant {
                IssuedGrant::Model { fallbacks, .. } => Some(fallbacks.clone()),
                _ => None,
            })
            .unwrap_or_default()
    }

    /// The Daimyo API grant upstream and task/session token (rotated live via `replace`).
    pub fn daimyo_api(&self) -> Option<(&url::Url, &SecretString)> {
        self.file.grants.iter().find_map(|grant| match grant {
            IssuedGrant::DaimyoApi {
                upstream, token, ..
            } => Some((upstream, token)),
            _ => None,
        })
    }
}

/// The grants of one run.
pub struct GrantsCell {
    generation: AtomicU64,
    current: RwLock<Arc<Current>>,
}

impl GrantsCell {
    /// Holds `file`.
    pub fn new(file: GrantsFile) -> Self {
        Self {
            generation: AtomicU64::new(1),
            current: RwLock::new(Arc::new(compile(1, file))),
        }
    }

    /// The set in force now.
    pub fn current(&self) -> Arc<Current> {
        self.current
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Replaces the set; calls already in flight finish on the old one.
    pub fn replace(&self, file: GrantsFile) {
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        *self
            .current
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            Arc::new(compile(generation, file));
    }
}

fn compile(generation: u64, file: GrantsFile) -> Current {
    Current {
        generation,
        policy: PolicyState::from_grants(&file),
        file,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::ids::TaskId;
    use daimyo_types::workload::Workload;

    #[test]
    fn model_grant_named_resolves_endpoint_token_and_mode_together() {
        let litellm = IssuedGrant::Model {
            name: "litellm".into(),
            upstream: "http://litellm.test/v1".parse().unwrap(),
            token: SecretString::new("sk-litellm"),
            fallbacks: Default::default(),
            gateway: false,
            models: Vec::new(),
        };
        let gateway = IssuedGrant::Model {
            name: "gw".into(),
            upstream: "http://gateway.test/v1".parse().unwrap(),
            token: SecretString::new("tok-gw"),
            fallbacks: Default::default(),
            gateway: true,
            models: vec!["tier/strong".into()],
        };
        for grants in [
            vec![litellm.clone(), gateway.clone()],
            vec![gateway, litellm],
        ] {
            let cell = GrantsCell::new(GrantsFile::new(Workload::Task(TaskId::generate()), grants));
            let current = cell.current();
            let l = current.model_grant_named(Some("litellm")).unwrap();
            assert_eq!(l.upstream.as_str(), "http://litellm.test/v1");
            assert_eq!(l.token.expose(), "sk-litellm");
            assert!(!l.gateway);
            let g = current.model_grant_named(Some("gw")).unwrap();
            assert_eq!(g.upstream.as_str(), "http://gateway.test/v1");
            assert_eq!(g.token.expose(), "tok-gw");
            assert!(g.gateway);
            assert!(current.model_grant_named(Some("missing")).is_none());
        }
    }
}

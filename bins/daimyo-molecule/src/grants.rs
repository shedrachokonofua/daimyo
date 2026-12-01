//! The grants one run holds, swappable while it runs (X5).
//!
//! The engine replaces a session's grants when they near expiry and when the
//! org's tool policies change. The hooks read the current set at every call,
//! so a renewal takes effect on the next model, tool or git call, as it does
//! when the sidecar re-reads its grants file. The policy engine is compiled
//! once per set, not once per call.

use std::sync::{Arc, RwLock};

use daimyo_sidecar::policy::PolicyState;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};

/// One grants set and its compiled policy engine.
pub struct Current {
    /// The grants file as the engine minted it.
    pub file: GrantsFile,
    /// The policy engine and approval client; `None` when the file carries
    /// no policy block, and every tool call is allowed (as in the sidecar).
    pub policy: Option<Arc<PolicyState>>,
}

impl Current {
    /// The first model grant's upstream and key.
    pub fn model(&self) -> Option<(&url::Url, &SecretString)> {
        self.file.grants.iter().find_map(|grant| match grant {
            IssuedGrant::Model {
                upstream, token, ..
            } => Some((upstream, token)),
            _ => None,
        })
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
    current: RwLock<Arc<Current>>,
}

impl GrantsCell {
    /// Holds `file`.
    pub fn new(file: GrantsFile) -> Self {
        Self {
            current: RwLock::new(Arc::new(compile(file))),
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
        *self
            .current
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(compile(file));
    }
}

fn compile(file: GrantsFile) -> Current {
    Current {
        policy: PolicyState::from_grants(&file),
        file,
    }
}

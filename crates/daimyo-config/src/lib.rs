//! CRD controller, revision compiler and endpoint resolution.
//!
//! [`compile_revision`] is pure: given an `Agent`, the contents of the bundle
//! version it pins and a [`SchemaResolver`], it either returns a
//! [`CompiledRevision`] or the conditions that keep it from becoming `Ready`
//! (§6.2). [`reconcile_agent`] is the same decision against the store, so the
//! controller loop is testable without a cluster; [`Controller`] is only the
//! kube watch plumbing around it.
#![warn(missing_docs)]

mod cel;
mod compile;
mod controller;
mod forms;
mod resolve;
pub use cel::{CEL_INVALID, cel_invalid, validate_agent_cel, validate_policy, validate_workflow};
pub use compile::{
    CompiledOperation, CompiledRevision, ConditionReason, InMemorySchemas, KubeConfigMapSchemas,
    SchemaResolver, compile_revision, content_hash, reason,
};
pub use controller::{
    Controller, ControllerConfig, ControllerError, ReconcileOutcome, image_digest,
    recheck_all_attestations, recheck_attestations, reconcile_agent,
};
pub use forms::resolve_workflow_forms;
pub use resolve::{ResolveError, resolve_endpoint};

pub use daimyo_types::crd::{ConfigRef, GrantSpec, Resources};

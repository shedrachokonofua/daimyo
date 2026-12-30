//! CRD controller, revision compiler and endpoint resolution.
//!
//! [`compile_revision`] is pure: given an `Agent`, the contents of the bundle
//! version it pins and a [`SchemaResolver`], it either returns a
//! [`CompiledRevision`] or the conditions that keep it from becoming `Ready`
//! (§6.2). [`reconcile_agent`] is the same decision against the store, so the
//! controller loop is testable without a cluster; [`Controller`] is only the
//! kube watch plumbing around it. Declarative harness agents (§6.3) compile
//! onto a harness image — the server's [`HarnessImages`], or the agent's
//! `harness.image` — with their rendered harness config as the revision's
//! bundle.
#![warn(missing_docs)]

mod bundles;
mod cel;
mod compile;
mod controller;
pub mod egress;
mod forms;
mod harness;
mod platform;
mod resolve;
mod schedule_resource;
mod schedules;
mod watched;
pub use bundles::{
    BUNDLE_STORAGE_PREFIX, bundle_storage_key, bundle_version_hash, bundle_version_skills,
    extract_bundle_skills, is_valid_sha256, read_bundle_from_storage, validate_bundle_storage_ref,
    write_bundle_to_storage,
};
pub use cel::{CEL_INVALID, cel_invalid, validate_agent_cel, validate_policy, validate_workflow};
pub use compile::{
    CompiledOperation, CompiledRevision, ConditionReason, InMemorySchemas, KubeConfigMapSchemas,
    SchemaResolveError, SchemaResolver, compile_revision, content_hash, reason,
    validate_file_rules, validate_git_grants, validate_grant_names, validate_grant_secrets,
    validate_kubernetes_grants, validate_mounts, validate_tunnel_grants,
};
pub use controller::{
    Controller, ControllerConfig, ControllerError, DEFAULT_INSTANCE, DEPENDENCY_REASONS,
    INSTANCE_LABEL, Mirrored, ObjectKey, OrgCleanupHook, ReconcileOutcome, Settled, apply_agent,
    apply_org, apply_schedule, ensure_checker, ensure_dreamer, ensure_observer, ensure_runner,
    image_digest, instance_selector, recheck_all_attestations, recheck_attestations,
    reconcile_agent, refresh_agent_schedules, remove_deleted, remove_deleted_with_uid,
    resync_deleted, waits_on_dependency, watcher_config,
};
pub use controller::{MoleculeGitSupport, NoMoleculeRunners};
pub use forms::resolve_workflow_forms;
pub use harness::{BUNDLE_FILES_KEY, HarnessImages, render_harness_offline};
pub use platform::{
    CHECKER_AGENT, CHECKER_OPERATION, COMMAND_RUNNER_AGENT, COMMAND_RUNNER_OPERATION,
    COMMAND_RUNNER_REVISION, DREAMER_AGENT, DREAMER_OPERATION, OBSERVER_AGENT, OBSERVER_OPERATION,
    RUNNER_AGENT, is_memory_agent, is_platform_agent,
};
pub use resolve::{NotReadyReason, ResolveError, resolve_endpoint, resolve_endpoint_candidates};
pub use schedule_resource::{
    SCHEDULE_CONFLICT, SCHEDULE_READY, TARGET_NOT_FOUND, TARGET_NOT_READY, reconcile_schedule,
};
pub use schedules::validate_schedule_resource;
pub use schedules::{SCHEDULE_INVALID, conditions as validate_agent_schedules};

pub use daimyo_types::crd::{ConfigRef, GrantSpec, Resources};

//! Timing, caps and defaults the engine runs with (§8.5, §17).

use std::time::Duration;

/// Output caps of one task (§8.5, §17).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Caps {
    /// Largest serialized event the engine relays, in bytes.
    pub max_event_bytes: usize,
    /// Largest serialized result the engine accepts, in bytes.
    pub max_result_bytes: usize,
    /// Most events one task may emit.
    pub max_events: u64,
}

impl Default for Caps {
    fn default() -> Self {
        Self {
            max_event_bytes: 64 * 1024,
            max_result_bytes: 1024 * 1024,
            max_events: 50_000,
        }
    }
}

/// How one engine replica behaves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineConfig {
    /// Lease owner written into `tasks.lease_owner`.
    pub replica_id: String,
    /// How long a lease stays valid without renewal (§8.5).
    pub lease_ttl: Duration,
    /// How often a supervising replica renews its leases (§8.5).
    pub lease_renew: Duration,
    /// How long a cancellation waits for the agent's terminal event (§8.5).
    pub cancel_grace: Duration,
    /// Deadline of a task that names none, and whose operation names none (§17).
    pub deadline_default: Duration,
    /// The longest deadline a task may have (§17).
    pub deadline_max: Duration,
    /// Output caps (§8.5).
    pub caps: Caps,
    /// How often the claim loop looks for admitted tasks.
    pub poll_interval: Duration,
    /// How often the adoption loop looks for expired leases.
    pub adoption_interval: Duration,
    /// Concurrent tasks assumed when the org row carries no quota (§17).
    pub quota_default_concurrent_tasks: u32,
    /// Image of the `daimyo-sidecar` injected into every task pod (§8.3).
    pub sidecar_image: String,
    /// The longest a session workspace snapshot may run in the sidecar
    /// before it is abandoned and the pod torn down anyway (§11a.2).
    pub snapshot_timeout: Duration,
    /// How long a renewed session grants file is given to reach the
    /// running pod (the kubelet's Secret sync) before the set it replaced
    /// is revoked (X5).
    pub grant_handoff: Duration,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            replica_id: default_replica_id(),
            lease_ttl: Duration::from_secs(30),
            lease_renew: Duration::from_secs(10),
            cancel_grace: Duration::from_secs(60),
            deadline_default: Duration::from_secs(60 * 60),
            deadline_max: Duration::from_secs(8 * 60 * 60),
            caps: Caps::default(),
            poll_interval: Duration::from_millis(250),
            adoption_interval: Duration::from_secs(1),
            quota_default_concurrent_tasks: 10,
            sidecar_image: String::new(),
            snapshot_timeout: Duration::from_secs(120),
            grant_handoff: Duration::from_secs(3 * 60),
        }
    }
}

/// A replica id from the hostname and process id, stable for the process.
fn default_replica_id() -> String {
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "daimyo".to_owned());
    format!("{host}-{}", std::process::id())
}

//! Per-run attachment-resolved memory mounts, org-scoped read-only PVC mount
//! resolution (`spec.mounts`), and Molecule adapters over
//! [`daimyo_workload::memory`].
//!
//! **No owner-derived scoping (`scope: perUser` / `<owner>` prefix expansion)**
//! lives here: attached memory stores come purely from the run's live
//! attachments (`GrantsFile.memory` + `LaunchSpec.memory_fetch`).

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use daimyo_types::grants::GrantsFile;
use daimyo_types::memory::{MemoryAccess, PodMount, mount_dir, validate_store};
use daimyo_types::mounts::AgentMount;
use daimyo_workload::api::ApiEndpoint;
use daimyo_workload::memory::{
    BriefMount, DirectS3Store, MemorySyncer, RecallListParams, RecallSearchParams, list_recall,
    memory_search_tool, query_recall, read_recall, recall_list_tool, recall_query_tool,
    recall_read_tool, recall_search_tool, search_memory, search_recall, sync_client,
};
use molecule_host::hooks::{ToolOutput, ToolSpec};
use molecule_host::workspace::{ExtraMount, WorkspaceMode};
use serde_json::Value;

use crate::config::RunnerMount;
use crate::grants::GrantsCell;

pub use daimyo_workload::memory::{IndexShown, SyncResult};

/// Built-in MCP tool name for searching attached memory stores + past conversations.
pub const MEMORY_SEARCH_TOOL: &str = "mcp__daimyo__memory_search";

/// Built-in MCP tool name for searching past conversations alone.
pub const RECALL_SEARCH_TOOL: &str = "mcp__daimyo__recall_search";

/// Built-in MCP tool name for listing past conversations or grouped counts.
pub const RECALL_LIST_TOOL: &str = "mcp__daimyo__recall_list";

/// Built-in MCP tool name for reading verbatim turns of one conversation.
pub const RECALL_READ_TOOL: &str = "mcp__daimyo__recall_read";

/// Built-in MCP tool name for running a read-only Postgres SQL query over recall.
pub const RECALL_QUERY_TOOL: &str = "mcp__daimyo__recall_query";

// ---------------------------------------------------------------------------
// Org-scoped Read-Only PVC Mount Resolution (`spec.mounts`)
// ---------------------------------------------------------------------------

/// One resolved read-only PVC mount backed by an org-scoped [`RunnerMount`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedPvcMount {
    /// Mount name (`/mnt/<name>`).
    pub name: String,
    /// Validated host directory inside the runner container.
    pub host_dir: PathBuf,
}

impl ResolvedPvcMount {
    /// Converts into a read-only molecule [`ExtraMount`] at `/mnt/<name>`.
    pub fn to_extra_mount(&self) -> anyhow::Result<ExtraMount> {
        ExtraMount::new(
            format!("/mnt/{}", self.name),
            self.host_dir.clone(),
            WorkspaceMode::ReadOnly,
        )
    }

    /// Converts into a read-only sidecar [`MountRoot`] for `$file`/`$out`.
    pub fn to_file_root(&self) -> daimyo_sidecar::files::MountRoot {
        daimyo_sidecar::files::MountRoot {
            name: self.name.clone(),
            dir: self.host_dir.clone(),
            read_only: true,
        }
    }
}

/// Validates and resolves `spec_mounts` against the runner's org-scoped
/// `allowlist`. Strictly fail-closed:
///
/// - Any read-write mount (`!mount.read_only`) is rejected.
/// - Only an entry in `allowlist` matching BOTH `org` AND `mount.claim` with
///   `read_only == true` is accepted.
/// - Optional `sub_path` is checked to stay strictly inside the allowed host
///   directory after canonicalization (no `..` or escaping symlink).
pub fn resolve_pvc_mounts(
    org: &str,
    spec_mounts: &[AgentMount],
    allowlist: &[RunnerMount],
) -> Result<Vec<ResolvedPvcMount>, String> {
    daimyo_types::mounts::validate_mounts(spec_mounts)?;
    let mut resolved = Vec::with_capacity(spec_mounts.len());
    for mount in spec_mounts {
        if !mount.read_only {
            return Err(format!(
                "mount {:?} is read-write; molecule only supports read-only PVC mounts",
                mount.name
            ));
        }
        let Some(allowed) = allowlist
            .iter()
            .find(|entry| entry.org == org && entry.claim == mount.claim && entry.read_only)
        else {
            return Err(format!(
                "mount {:?} (claim {:?}) is not allowed for org {org:?} on this runner",
                mount.name, mount.claim
            ));
        };
        let base = std::fs::canonicalize(&allowed.path).map_err(|err| {
            format!(
                "mount {:?} host path {} is unavailable: {err}",
                mount.name,
                allowed.path.display()
            )
        })?;
        if !base.is_dir() {
            return Err(format!(
                "mount {:?} host path {} is not a directory",
                mount.name,
                allowed.path.display()
            ));
        }
        let host_dir = if let Some(sub) = &mount.sub_path {
            let mut candidate = base.clone();
            for comp in Path::new(sub).components() {
                match comp {
                    Component::Normal(part) => candidate.push(part),
                    Component::CurDir => {}
                    _ => {
                        return Err(format!(
                            "mount {:?} subPath {sub:?} escapes its claim",
                            mount.name
                        ));
                    }
                }
            }
            let real = std::fs::canonicalize(&candidate).map_err(|err| {
                format!(
                    "mount {:?} subPath {sub:?} is unavailable: {err}",
                    mount.name
                )
            })?;
            if !real.starts_with(&base) || !real.is_dir() {
                return Err(format!(
                    "mount {:?} subPath {sub:?} leaves its claim or is not a directory",
                    mount.name
                ));
            }
            real
        } else {
            base
        };
        resolved.push(ResolvedPvcMount {
            name: mount.name.clone(),
            host_dir,
        });
    }
    Ok(resolved)
}

// ---------------------------------------------------------------------------
// Per-Run Memory Mount Resolution & `memoryBrief`
// ---------------------------------------------------------------------------

/// One attached memory store resolved for a turn on disk under
/// `<run.dirs.root>/memory/<store>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedMemoryMount {
    /// Attached store id.
    pub store: String,
    /// Guest path `/memory/<store>`.
    pub guest_path: String,
    /// Host path `<run.dirs.root>/memory/<store>`.
    pub host_dir: PathBuf,
    /// Access level (`read` or `write`).
    pub access: MemoryAccess,
}

impl ResolvedMemoryMount {
    /// Converts into a molecule [`ExtraMount`] with RO/RW matching `access`.
    pub fn to_extra_mount(&self) -> anyhow::Result<ExtraMount> {
        let mode = match self.access {
            MemoryAccess::Read => WorkspaceMode::ReadOnly,
            MemoryAccess::Write => WorkspaceMode::ReadWrite,
        };
        ExtraMount::new(self.guest_path.clone(), self.host_dir.clone(), mode)
    }
}

/// Resolves the active memory store mounts from `grants` for this run/turn,
/// ensuring each attached store directory exists under `memory_root`.
pub fn resolve_memory_mounts(
    memory_root: &Path,
    grants: &GrantsFile,
) -> anyhow::Result<Vec<ResolvedMemoryMount>> {
    let Some(memory) = &grants.memory else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(memory.mounts.len());
    for mount in &memory.mounts {
        let store = validate_store(&mount.store).map_err(|e| anyhow::anyhow!("{e}"))?;
        let host_dir = memory_root.join(&store);
        std::fs::create_dir_all(&host_dir)?;
        out.push(ResolvedMemoryMount {
            guest_path: mount_dir(&store),
            store,
            host_dir,
            access: mount.access,
        });
    }
    Ok(out)
}

/// Builds the `DAIMYO_MEMORY` environment variable for `mounts`, if non-empty.
pub fn memory_env_var(mounts: &[ResolvedMemoryMount]) -> Option<(String, String)> {
    if mounts.is_empty() {
        return None;
    }
    let pod_mounts: Vec<PodMount> = mounts
        .iter()
        .map(|m| PodMount {
            store: m.store.clone(),
            path: m.guest_path.clone(),
            access: m.access,
            scope: "shared".to_owned(),
            description: None,
            instructions: None,
        })
        .collect();
    daimyo_types::memory::pod_mounts_json(&pod_mounts)
        .map(|json| (daimyo_types::contract::env::MEMORY.to_owned(), json))
}

/// Renders the `[Your memory: ...]` block prepended to a turn prompt when one
/// or more memory stores are attached.
pub fn render_memory_brief(
    mounts: &[ResolvedMemoryMount],
    shown: &mut IndexShown,
) -> Option<String> {
    let brief_mounts: Vec<BriefMount> = mounts
        .iter()
        .map(|m| BriefMount {
            guest_path: m.guest_path.clone(),
            host_dir: m.host_dir.clone(),
            access: m.access,
        })
        .collect();
    daimyo_workload::memory::render_memory_brief(&brief_mounts, shown)
}

// ---------------------------------------------------------------------------
// Direct S3 + Daimyo API Memory Syncer
// ---------------------------------------------------------------------------

/// Per-run memory syncer backed by [`MemorySyncer`] and [`DirectS3Store`].
pub struct MoleculeMemorySyncer {
    memory_root: PathBuf,
    grants: Arc<GrantsCell>,
    inner: MemorySyncer,
}

impl MoleculeMemorySyncer {
    /// Creates a new syncer rooted at `<run.dirs.root>/memory`.
    pub fn new(memory_root: PathBuf, grants: Arc<GrantsCell>) -> Self {
        Self {
            memory_root,
            grants,
            inner: MemorySyncer::new(true),
        }
    }

    /// Configured periodic sync interval from live grants (default 60s, min 1s).
    pub fn interval(&self) -> Duration {
        MemorySyncer::interval_for(self.grants.current().file.memory.as_ref())
    }

    /// Syncs every attached `write` store once.
    pub async fn sync_once(&mut self) -> SyncResult {
        let current = self.grants.current();
        let Some(memory) = current.file.memory.as_ref() else {
            return SyncResult::default();
        };
        let Some((api_url, api_token)) = current.daimyo_api() else {
            return SyncResult::default();
        };
        let endpoint = ApiEndpoint::direct(api_url.clone(), api_token.expose());
        let objects = DirectS3Store::new(memory.storage.as_ref());
        let root = &self.memory_root;
        self.inner
            .sync_once(memory, &endpoint, &objects, |mount| {
                let store = validate_store(&mount.store).map_err(|e| e.to_string())?;
                Ok(root.join(store))
            })
            .await
    }
}

// ---------------------------------------------------------------------------
// Built-in `mcp__daimyo__memory_search` & `mcp__daimyo__recall_search`
// ---------------------------------------------------------------------------

fn spec_from_mcp_tool(name: &str, title: &str, raw: Value) -> ToolSpec {
    ToolSpec {
        name: name.to_owned(),
        title: Some(title.to_owned()),
        description: raw["description"].as_str().unwrap_or_default().to_owned(),
        parameters_json: raw["inputSchema"].to_string(),
        output_schema_json: None,
        annotations_json: raw.get("annotations").map(Value::to_string),
    }
}

/// Tool spec for `mcp__daimyo__memory_search`.
pub fn memory_search_spec() -> ToolSpec {
    spec_from_mcp_tool(MEMORY_SEARCH_TOOL, "Search Memory", memory_search_tool())
}

/// Tool spec for `mcp__daimyo__recall_search`.
pub fn recall_search_spec() -> ToolSpec {
    spec_from_mcp_tool(
        RECALL_SEARCH_TOOL,
        "Search Past Conversations",
        recall_search_tool(),
    )
}

/// Tool spec for `mcp__daimyo__recall_list`.
pub fn recall_list_spec() -> ToolSpec {
    spec_from_mcp_tool(
        RECALL_LIST_TOOL,
        "List Past Conversations",
        recall_list_tool(),
    )
}

/// Tool spec for `mcp__daimyo__recall_read`.
pub fn recall_read_spec() -> ToolSpec {
    spec_from_mcp_tool(
        RECALL_READ_TOOL,
        "Read Past Conversation",
        recall_read_tool(),
    )
}

/// Tool spec for `mcp__daimyo__recall_query`.
pub fn recall_query_spec() -> ToolSpec {
    spec_from_mcp_tool(
        RECALL_QUERY_TOOL,
        "Query Past Conversations (SQL)",
        recall_query_tool(),
    )
}

/// Executes `mcp__daimyo__memory_search` against the run's live attached stores
/// and Daimyo API token.
pub async fn exec_memory_search(
    grants: &GrantsCell,
    args_json: &str,
) -> anyhow::Result<ToolOutput> {
    let args: Value = serde_json::from_str(args_json)?;
    let query = args
        .get("query")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("memory_search requires a string 'query'"))?;
    let limit = args.get("limit").and_then(Value::as_u64);
    let current = grants.current();
    let (api_url, api_token) = current
        .daimyo_api()
        .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
    let attached: Vec<String> = daimyo_workload::memory::stores(current.file.memory.as_ref())
        .into_iter()
        .map(str::to_owned)
        .collect();
    let targets: Vec<String> = match args.get("store").and_then(Value::as_str) {
        Some(store) => vec![validate_store(store).map_err(|e| anyhow::anyhow!("{e}"))?],
        None if attached.is_empty() => anyhow::bail!("this run attaches no memory store"),
        None => attached,
    };
    let endpoint = ApiEndpoint::direct(api_url.clone(), api_token.expose());
    let text = search_memory(&sync_client(), &endpoint, &targets, query, limit)
        .await
        .map_err(|err| anyhow::anyhow!("{err}"))?;
    Ok(ToolOutput {
        text,
        blocks: Vec::new(),
        structured_json: None,
        meta_json: None,
        is_error: false,
    })
}

/// Executes `mcp__daimyo__recall_search` against Daimyo API `/v1/recall:search`.
pub async fn exec_recall_search(
    grants: &GrantsCell,
    args_json: &str,
) -> anyhow::Result<ToolOutput> {
    let args: Value = serde_json::from_str(args_json)?;
    let query = args
        .get("query")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("recall_search requires a string 'query'"))?;
    let params = RecallSearchParams {
        limit: args.get("limit").and_then(Value::as_u64),
        since: args.get("since").and_then(Value::as_str),
        until: args.get("until").and_then(Value::as_str),
        agent: args.get("agent").and_then(Value::as_str),
        conversation: args.get("conversation").and_then(Value::as_str),
        tool: args.get("tool").and_then(Value::as_str),
    };
    let current = grants.current();
    let (api_url, api_token) = current
        .daimyo_api()
        .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
    let endpoint = ApiEndpoint::direct(api_url.clone(), api_token.expose());
    let text = search_recall(&sync_client(), &endpoint, query, params)
        .await
        .map_err(|err| anyhow::anyhow!("{err}"))?;
    Ok(ToolOutput {
        text,
        blocks: Vec::new(),
        structured_json: None,
        meta_json: None,
        is_error: false,
    })
}

/// Executes `mcp__daimyo__recall_list` against Daimyo API `/v1/recall:list`.
pub async fn exec_recall_list(grants: &GrantsCell, args_json: &str) -> anyhow::Result<ToolOutput> {
    let args: Value = if args_json.trim().is_empty() {
        serde_json::json!({})
    } else {
        serde_json::from_str(args_json)?
    };
    let params = RecallListParams {
        since: args.get("since").and_then(Value::as_str),
        until: args.get("until").and_then(Value::as_str),
        agent: args.get("agent").and_then(Value::as_str),
        tool: args.get("tool").and_then(Value::as_str),
        status: args.get("status").and_then(Value::as_str),
        limit: args.get("limit").and_then(Value::as_u64),
        group_by: args.get("groupBy").and_then(Value::as_str),
    };
    let current = grants.current();
    let (api_url, api_token) = current
        .daimyo_api()
        .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
    let endpoint = ApiEndpoint::direct(api_url.clone(), api_token.expose());
    let text = list_recall(&sync_client(), &endpoint, params)
        .await
        .map_err(|err| anyhow::anyhow!("{err}"))?;
    Ok(ToolOutput {
        text,
        blocks: Vec::new(),
        structured_json: None,
        meta_json: None,
        is_error: false,
    })
}

/// Executes `mcp__daimyo__recall_read` against Daimyo API `/v1/recall:read`.
pub async fn exec_recall_read(grants: &GrantsCell, args_json: &str) -> anyhow::Result<ToolOutput> {
    let args: Value = serde_json::from_str(args_json)?;
    let conversation = args
        .get("conversation")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("recall_read requires a string 'conversation'"))?;
    let from_turn = args.get("fromTurn").and_then(Value::as_u64);
    let to_turn = args.get("toTurn").and_then(Value::as_u64);
    let include_tools = args.get("includeTools").and_then(Value::as_bool);
    let current = grants.current();
    let (api_url, api_token) = current
        .daimyo_api()
        .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
    let endpoint = ApiEndpoint::direct(api_url.clone(), api_token.expose());
    let text = read_recall(
        &sync_client(),
        &endpoint,
        conversation,
        from_turn,
        to_turn,
        include_tools,
    )
    .await
    .map_err(|err| anyhow::anyhow!("{err}"))?;
    Ok(ToolOutput {
        text,
        blocks: Vec::new(),
        structured_json: None,
        meta_json: None,
        is_error: false,
    })
}

/// Executes `mcp__daimyo__recall_query` against Daimyo API `/v1/recall:query`.
pub async fn exec_recall_query(grants: &GrantsCell, args_json: &str) -> anyhow::Result<ToolOutput> {
    let args: Value = serde_json::from_str(args_json)?;
    let sql = args
        .get("sql")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("recall_query requires a string 'sql'"))?;
    let since = args.get("since").and_then(Value::as_str);
    let until = args.get("until").and_then(Value::as_str);
    let current = grants.current();
    let (api_url, api_token) = current
        .daimyo_api()
        .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
    let endpoint = ApiEndpoint::direct(api_url.clone(), api_token.expose());
    let text = query_recall(&sync_client(), &endpoint, sql, since, until)
        .await
        .map_err(|err| anyhow::anyhow!("{err}"))?;
    Ok(ToolOutput {
        text,
        blocks: Vec::new(),
        structured_json: None,
        meta_json: None,
        is_error: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::grants::{IssuedGrant, SecretString};
    use daimyo_types::ids::SessionId;
    use daimyo_types::memory::{MemoryStorage, MemorySync, SyncMount, SyncRequest};
    use daimyo_types::workload::Workload;
    use serde_json::json;

    #[test]
    fn pvc_mount_resolution_is_org_scoped_and_fail_closed() {
        let dir = std::env::temp_dir().join(format!("pvc-test-{}", ulid::Ulid::generate()));
        let annas = dir.join("annas");
        std::fs::create_dir_all(annas.join("books")).unwrap();

        let allowlist = vec![RunnerMount {
            org: "personal".to_owned(),
            claim: "annas-downloads".to_owned(),
            path: annas.clone(),
            read_only: true,
        }];
        let ro = AgentMount {
            name: "annas".to_owned(),
            claim: "annas-downloads".to_owned(),
            read_only: true,
            sub_path: Some("books".to_owned()),
        };
        let ok = resolve_pvc_mounts("personal", std::slice::from_ref(&ro), &allowlist).unwrap();
        assert_eq!(ok.len(), 1);
        assert_eq!(ok[0].name, "annas");
        assert!(ok[0].host_dir.ends_with("books"));

        assert!(resolve_pvc_mounts("other-org", std::slice::from_ref(&ro), &allowlist).is_err());

        let mut rw = ro.clone();
        rw.read_only = false;
        assert!(resolve_pvc_mounts("personal", &[rw], &allowlist).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn memory_brief_shows_index_and_three_newest_journals_with_30_turn_dedup() {
        let dir = std::env::temp_dir().join(format!("mem-brief-{}", ulid::Ulid::generate()));
        let store_dir = dir.join("personal");
        std::fs::create_dir_all(store_dir.join("journal")).unwrap();
        std::fs::write(
            store_dir.join("MEMORY.md"),
            "# Index\nPrefers concise replies.\n",
        )
        .unwrap();
        for day in [
            "2026-11-24.md",
            "2026-11-25.md",
            "2026-11-26.md",
            "2026-11-27.md",
        ] {
            std::fs::write(
                store_dir.join("journal").join(day),
                format!("Notes for {day}\n"),
            )
            .unwrap();
        }
        let mounts = vec![ResolvedMemoryMount {
            store: "personal".to_owned(),
            guest_path: "/memory/personal".to_owned(),
            host_dir: store_dir.clone(),
            access: MemoryAccess::Write,
        }];
        let mut shown = IndexShown::default();
        let first = render_memory_brief(&mounts, &mut shown).unwrap();
        assert!(first.contains("[Your memory:"));
        assert!(first.contains("Prefers concise replies."));
        assert!(first.contains("Notes for 2026-11-27.md"));
        assert!(first.contains("Notes for 2026-11-25.md"));
        assert!(!first.contains("Notes for 2026-11-24.md"));

        let second = render_memory_brief(&mounts, &mut shown).unwrap();
        assert!(!second.contains("Prefers concise replies."));

        let mut reshown = false;
        for _ in 0..30 {
            let b = render_memory_brief(&mounts, &mut shown).unwrap();
            if b.contains("Prefers concise replies.") {
                reshown = true;
                break;
            }
        }
        assert!(reshown);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn direct_s3_and_api_memory_syncer_uploads_and_reconciles() {
        let uploaded = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let uploaded_c = uploaded.clone();
        let reported = Arc::new(std::sync::Mutex::new(Vec::<SyncRequest>::new()));
        let reported_c = reported.clone();

        let app = axum::Router::new()
            .route(
                "/bucket/{*key}",
                axum::routing::put(
                    move |axum::extract::Path(key): axum::extract::Path<String>,
                          headers: axum::http::HeaderMap,
                          body: bytes::Bytes| {
                        let uploaded = uploaded_c.clone();
                        async move {
                            assert!(
                                headers
                                    .get("authorization")
                                    .unwrap()
                                    .to_str()
                                    .unwrap()
                                    .starts_with("AWS4-HMAC-SHA256")
                            );
                            uploaded
                                .lock()
                                .unwrap()
                                .push((key, String::from_utf8_lossy(&body).into_owned()));
                            ([(axum::http::header::ETAG, "\"test-etag\"")], axum::http::StatusCode::OK)
                        }
                    },
                )
                .delete(|| async { axum::http::StatusCode::NO_CONTENT }),
            )
            .route(
                "/v1/memory-stores/{action}",
                axum::routing::post(
                    move |axum::extract::Path(action): axum::extract::Path<String>,
                          axum::Json(body): axum::Json<Value>| {
                        let reported = reported_c.clone();
                        async move {
                            if action.ends_with(":sync") {
                                let req: SyncRequest = serde_json::from_value(body).unwrap();
                                reported.lock().unwrap().push(req);
                                axum::Json(
                                    json!({"versions": 1, "unchanged": 0, "refused": 0, "merged": 0}),
                                )
                            } else if action.ends_with(":search") {
                                axum::Json(
                                    json!({"items": [{"path": "MEMORY.md", "score": 0.9}]}),
                                )
                            } else {
                                panic!("unexpected route: {action}");
                            }
                        }
                    },
                ),
            )
            .route(
                "/v1/recall:search",
                axum::routing::post(|axum::Json(body): axum::Json<Value>| async move {
                    axum::Json(json!({"items": [{"text": "earlier chat", "filter": body}]}))
                }),
            )
            .route(
                "/v1/recall:list",
                axum::routing::post(|axum::Json(body): axum::Json<Value>| async move {
                    axum::Json(json!({"items": [{"conversation": "s1"}], "echo": body}))
                }),
            )
            .route(
                "/v1/recall:read",
                axum::routing::post(|axum::Json(body): axum::Json<Value>| async move {
                    axum::Json(json!({"conversation": body["conversation"], "text": "user: hi"}))
                }),
            )
            .route(
                "/v1/recall:query",
                axum::routing::post(|axum::Json(body): axum::Json<Value>| async move {
                    axum::Json(json!({"columns": ["n"], "rows": [[1]], "sql": body["sql"]}))
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });

        let dir = std::env::temp_dir().join(format!("mem-sync-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(dir.join("personal")).unwrap();
        std::fs::write(
            dir.join("personal/MEMORY.md"),
            "# Fact\nLives in Toronto.\n",
        )
        .unwrap();

        let session = SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap();
        let file = GrantsFile::new(
            Workload::Session(session),
            vec![IssuedGrant::DaimyoApi {
                name: "api".to_owned(),
                upstream: format!("http://{addr}/").parse().unwrap(),
                token: SecretString::new("api-tok"),
            }],
        )
        .with_memory(MemorySync {
            bucket: "bucket".to_owned(),
            token: SecretString::new("internal-tok"),
            interval_secs: 60,
            mounts: vec![SyncMount {
                store: "personal".to_owned(),
                dir: "/memory/personal".to_owned(),
                access: MemoryAccess::Write,
                prefix: "memory/personal/".to_owned(),
                baseline: Vec::new(),
            }],
            storage: Some(MemoryStorage {
                endpoint: format!("http://{addr}").parse().unwrap(),
                region: "us-east-1".to_owned(),
                access_key_id: "AKIAEXAMPLE".to_owned(),
                secret_access_key: SecretString::new("SECRETKEY"),
            }),
        });
        let cell = Arc::new(GrantsCell::new(file));
        let mut syncer = MoleculeMemorySyncer::new(dir.clone(), cell.clone());
        let res = syncer.sync_once().await;
        assert_eq!(res.mounts, 1);
        assert_eq!(res.uploaded, 1);
        assert_eq!(res.versions, 1);
        assert_eq!(res.failed, 0);
        assert_eq!(uploaded.lock().unwrap()[0].0, "memory/personal/MEMORY.md");
        assert_eq!(reported.lock().unwrap().len(), 1);

        let search_out = exec_memory_search(&cell, r#"{"query":"Toronto"}"#)
            .await
            .unwrap();
        assert!(search_out.text.contains("MEMORY.md"));
        assert!(search_out.text.contains("earlier chat"));
        let recall_out = exec_recall_search(
            &cell,
            r#"{"query":"Toronto","limit":5,"agent":"planner","tool":"maps"}"#,
        )
        .await
        .unwrap();
        assert!(recall_out.text.contains("earlier chat"));
        assert!(recall_out.text.contains("\"agent\":\"planner\""));
        assert!(recall_out.text.contains("\"tool\":\"maps\""));

        let list_out = exec_recall_list(&cell, r#"{"groupBy":"agent","status":"ok"}"#)
            .await
            .unwrap();
        assert!(list_out.text.contains("\"groupBy\":\"agent\""));

        let read_out = exec_recall_read(
            &cell,
            r#"{"conversation":"s1","fromTurn":1,"toTurn":3,"includeTools":true}"#,
        )
        .await
        .unwrap();
        assert!(read_out.text.contains("\"conversation\":\"s1\""));

        let query_out = exec_recall_query(&cell, r#"{"sql":"SELECT COUNT(*) AS n FROM turns"}"#)
            .await
            .unwrap();
        assert!(query_out.text.contains("SELECT COUNT(*)"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}

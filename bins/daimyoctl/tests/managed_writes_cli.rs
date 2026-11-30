//! Managed Workflow and ConfigBundle CLI writes use the authenticated org/project routes.

use std::path::PathBuf;
use std::sync::Arc;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use clap::Parser;
use daimyoctl::client::{Client, ClientConfig};
use daimyoctl::output::Format;
use daimyoctl::{BundlesAction, Cli, Command, WorkflowsAction};
use serde_json::{Value, json};

struct Mock {
    status: StatusCode,
    calls: parking_lot::Mutex<Vec<(Method, String, Value)>>,
}

async fn serve(
    State(mock): State<Arc<Mock>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    assert_eq!(headers.get("authorization").unwrap(), "Bearer token");
    let body = if body.is_empty() {
        Value::Null
    } else {
        assert_eq!(headers.get("content-type").unwrap(), "application/json");
        serde_json::from_slice(&body).unwrap()
    };
    let path = uri.path().to_owned();
    let response = if path.contains("/bundles/") {
        if method == Method::DELETE {
            json!({"deleted": true, "name": path.rsplit('/').next().unwrap_or("")})
        } else {
            json!({
                "name": path.rsplit('/').next().unwrap_or(""),
                "version": 1,
                "unchanged": false,
            })
        }
    } else if method == Method::DELETE {
        json!({
            "deleted": true,
            "name": path.rsplit('/').next().unwrap_or(""),
            "project": "demo",
        })
    } else {
        json!({
            "name": path.rsplit('/').next().unwrap_or(""),
            "project": body.get("project").cloned().unwrap_or_else(|| json!("demo")),
            "mode": "script",
            "labels": {"daimyo.shdr.ch/managed-by": "api"},
        })
    };
    mock.calls.lock().push((method, path, body));
    (mock.status, Json(response)).into_response()
}

async fn mock_api(status: StatusCode) -> (Client, Arc<Mock>) {
    let mock = Arc::new(Mock {
        status,
        calls: parking_lot::Mutex::new(Vec::new()),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().fallback(serve).with_state(Arc::clone(&mock));
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    let client = Client::new(ClientConfig {
        server,
        token: Some("token".to_owned()),
        config_dir: None,
    })
    .unwrap();
    (client, mock)
}

struct TempFile(PathBuf);

impl TempFile {
    fn new(contents: &str) -> Self {
        let path = std::env::temp_dir().join(format!("daimyoctl-test-{}", ulid::Ulid::generate()));
        std::fs::write(&path, contents).unwrap();
        Self(path)
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("daimyoctl-dir-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn write(&self, rel: &str, contents: &str) {
        let full = self.0.join(rel);
        if let Some(parent) = full.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(full, contents).unwrap();
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn workflow_and_bundle_write_commands_parse_correctly() {
    for args in [
        vec![
            "daimyoctl",
            "workflows",
            "apply",
            "--org",
            "seven30",
            "-f",
            "workflow.yaml",
        ],
        vec![
            "daimyoctl",
            "workflows",
            "apply",
            "foundry-opportunity",
            "--org",
            "seven30",
            "--project",
            "foundry",
            "-f",
            "spec.json",
        ],
        vec![
            "daimyoctl",
            "workflows",
            "delete",
            "foundry-opportunity",
            "--org",
            "seven30",
            "--project",
            "foundry",
        ],
        vec![
            "daimyoctl",
            "bundles",
            "apply",
            "--org",
            "seven30",
            "-f",
            "bundle.yaml",
        ],
        vec![
            "daimyoctl",
            "bundles",
            "publish",
            "--org",
            "seven30",
            "--name",
            "foundry-skills",
            "--prefix",
            "skills",
            "--from-dir",
            "daimyo/skills",
        ],
        vec![
            "daimyoctl",
            "bundles",
            "delete",
            "foundry-skills",
            "--org",
            "seven30",
        ],
    ] {
        let cli = Cli::try_parse_from(args).unwrap();
        assert!(matches!(
            cli.command,
            Command::Workflows { .. } | Command::Bundles { .. }
        ));
    }
    assert!(Cli::try_parse_from(["daimyoctl", "workflows", "apply"]).is_err());
    assert!(Cli::try_parse_from(["daimyoctl", "workflows", "delete", "wf"]).is_err());
    assert!(Cli::try_parse_from(["daimyoctl", "bundles", "apply"]).is_err());
    assert!(Cli::try_parse_from(["daimyoctl", "bundles", "publish", "--name", "b"]).is_err());
}

#[tokio::test]
async fn workflows_apply_manifest_and_bare_spec_and_delete() {
    let (client, mock) = mock_api(StatusCode::ACCEPTED).await;

    let manifest = TempFile::new(
        "apiVersion: daimyo.shdr.ch/v1alpha1\nkind: Workflow\nmetadata:\n  name: foundry-opportunity\n  namespace: ignored\nspec:\n  project: foundry\n  script:\n    language: typescript\n    source:\n      code: 'export default async () => ({ ok: true });'\n",
    );
    daimyoctl::commands::workflows(
        &client,
        WorkflowsAction::Apply {
            org: None,
            workflow: None,
            project: None,
            file: manifest.0.clone(),
        },
        Some("seven30"),
        Format::Json,
    )
    .await
    .unwrap();

    let bare = TempFile::new(
        r#"{"script":{"language":"typescript","source":{"code":"export default async () => ({});"}}}"#,
    );
    daimyoctl::commands::workflows(
        &client,
        WorkflowsAction::Apply {
            org: Some("seven30".to_owned()),
            workflow: Some("foundry-review".to_owned()),
            project: Some("foundry".to_owned()),
            file: bare.0.clone(),
        },
        None,
        Format::Json,
    )
    .await
    .unwrap();

    daimyoctl::commands::workflows(
        &client,
        WorkflowsAction::Delete {
            org: Some("seven30".to_owned()),
            workflow: "foundry-review".to_owned(),
            project: "foundry".to_owned(),
        },
        None,
        Format::Json,
    )
    .await
    .unwrap();

    assert_eq!(
        *mock.calls.lock(),
        vec![
            (
                Method::PUT,
                "/v1/orgs/seven30/projects/foundry/workflows/foundry-opportunity".to_owned(),
                json!({
                    "project": "foundry",
                    "script": {
                        "language": "typescript",
                        "source": {"code": "export default async () => ({ ok: true });"}
                    }
                }),
            ),
            (
                Method::PUT,
                "/v1/orgs/seven30/projects/foundry/workflows/foundry-review".to_owned(),
                json!({
                    "project": "foundry",
                    "script": {
                        "language": "typescript",
                        "source": {"code": "export default async () => ({});"}
                    }
                }),
            ),
            (
                Method::DELETE,
                "/v1/orgs/seven30/projects/foundry/workflows/foundry-review".to_owned(),
                Value::Null,
            ),
        ]
    );
}

#[tokio::test]
async fn bundles_publish_walks_directory_with_prefix_and_apply_delete_work() {
    let (client, mock) = mock_api(StatusCode::ACCEPTED).await;

    let dir = TempDir::new();
    dir.write("studio-namer/SKILL.md", "# Studio Namer\n");
    dir.write("judgment/SKILL.md", "# Judgment\n");
    dir.write("judgment/refs/rubric.md", "# Rubric\n");

    daimyoctl::commands::bundles(
        &client,
        BundlesAction::Publish {
            org: Some("seven30".to_owned()),
            name: "foundry-skills".to_owned(),
            from_dir: dir.0.clone(),
            prefix: Some("skills".to_owned()),
        },
        None,
        Format::Json,
    )
    .await
    .unwrap();

    let manifest = TempFile::new(
        "apiVersion: daimyo.shdr.ch/v1alpha1\nkind: ConfigBundle\nmetadata:\n  name: foundry-skills\nspec:\n  versions:\n    - version: 1\n      contents:\n        files:\n          skills/judgment/SKILL.md: '# Judgment'\n",
    );
    daimyoctl::commands::bundles(
        &client,
        BundlesAction::Apply {
            org: None,
            bundle: None,
            file: manifest.0.clone(),
        },
        Some("seven30"),
        Format::Json,
    )
    .await
    .unwrap();

    daimyoctl::commands::bundles(
        &client,
        BundlesAction::Delete {
            org: None,
            bundle: "foundry-skills".to_owned(),
        },
        Some("seven30"),
        Format::Json,
    )
    .await
    .unwrap();

    assert_eq!(
        *mock.calls.lock(),
        vec![
            (
                Method::PUT,
                "/v1/orgs/seven30/bundles/foundry-skills".to_owned(),
                json!({
                    "contents": {
                        "files": {
                            "skills/judgment/SKILL.md": "# Judgment\n",
                            "skills/judgment/refs/rubric.md": "# Rubric\n",
                            "skills/studio-namer/SKILL.md": "# Studio Namer\n",
                        }
                    }
                }),
            ),
            (
                Method::PUT,
                "/v1/orgs/seven30/bundles/foundry-skills".to_owned(),
                json!({
                    "versions": [{
                        "version": 1,
                        "contents": {
                            "files": {
                                "skills/judgment/SKILL.md": "# Judgment"
                            }
                        }
                    }]
                }),
            ),
            (
                Method::DELETE,
                "/v1/orgs/seven30/bundles/foundry-skills".to_owned(),
                Value::Null,
            ),
        ]
    );
}

#[tokio::test]
async fn invalid_workflow_and_bundle_inputs_fail_before_http() {
    let (client, mock) = mock_api(StatusCode::ACCEPTED).await;

    // Conflicting workflow name or wrong kind fails before HTTP.
    let bad_wf = TempFile::new(
        "apiVersion: daimyo.shdr.ch/v1alpha1\nkind: Agent\nmetadata:\n  name: wrong\nspec:\n  project: demo\n",
    );
    assert!(
        daimyoctl::commands::workflows(
            &client,
            WorkflowsAction::Apply {
                org: Some("seven30".to_owned()),
                workflow: None,
                project: None,
                file: bad_wf.0.clone(),
            },
            None,
            Format::Json,
        )
        .await
        .is_err()
    );

    // Conflicting bundle name fails before HTTP.
    let bundle = TempFile::new(
        "apiVersion: daimyo.shdr.ch/v1alpha1\nkind: ConfigBundle\nmetadata:\n  name: other\nspec:\n  versions: []\n",
    );
    assert!(
        daimyoctl::commands::bundles(
            &client,
            BundlesAction::Apply {
                org: Some("seven30".to_owned()),
                bundle: Some("expected".to_owned()),
                file: bundle.0.clone(),
            },
            None,
            Format::Json,
        )
        .await
        .is_err()
    );

    // Empty directory fails before HTTP.
    let empty_dir = TempDir::new();
    assert!(
        daimyoctl::commands::bundles(
            &client,
            BundlesAction::Publish {
                org: Some("seven30".to_owned()),
                name: "empty".to_owned(),
                from_dir: empty_dir.0.clone(),
                prefix: Some("skills".to_owned()),
            },
            None,
            Format::Json,
        )
        .await
        .is_err()
    );

    assert!(mock.calls.lock().is_empty());
}

#[tokio::test]
async fn conflict_responses_surface_as_errors() {
    let (client, _) = mock_api(StatusCode::CONFLICT).await;
    let dir = TempDir::new();
    dir.write("a/SKILL.md", "# A\n");
    let err = daimyoctl::commands::bundles(
        &client,
        BundlesAction::Publish {
            org: Some("seven30".to_owned()),
            name: "gitops".to_owned(),
            from_dir: dir.0.clone(),
            prefix: Some("skills".to_owned()),
        },
        None,
        Format::Json,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("409"));
}

//! Managed Agent and Project CLI writes use the authenticated project routes.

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
use daimyoctl::{AgentsAction, Cli, Command, ProjectsAction};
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
    let response = if uri.path().ends_with("/projects") {
        json!({"name": body["name"], "description": body.get("description").cloned().unwrap_or(Value::Null)})
    } else {
        agent_view()
    };
    mock.calls
        .lock()
        .push((method, uri.path().to_owned(), body));
    (mock.status, Json(response)).into_response()
}

fn agent_view() -> Value {
    json!({
        "name": "echo", "project": "demo", "description": "Echo agent",
        "revisions": [{"id": "rev-1", "ready": false, "contentHash": "fingerprint"}],
        "endpoints": [{"name": "stable", "revision": "rev-1"}],
        "operations": [{"name": "echo", "inputSchema": {}, "outputSchema": {}}],
    })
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

struct AgentFile(PathBuf);

impl AgentFile {
    fn new(contents: &str) -> Self {
        let path = std::env::temp_dir().join(format!("daimyoctl-agent-{}", ulid::Ulid::generate()));
        std::fs::write(&path, contents).unwrap();
        Self(path)
    }
}

impl Drop for AgentFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn apply(file: &AgentFile, agent: Option<&str>, project: Option<&str>) -> AgentsAction {
    AgentsAction::Apply {
        file: file.0.clone(),
        agent: agent.map(str::to_owned),
        project: project.map(str::to_owned),
        org: None,
    }
}

#[test]
fn write_commands_parse_with_explicit_and_manifest_targets() {
    for args in [
        vec![
            "daimyoctl",
            "--org",
            "qa",
            "agents",
            "apply",
            "-f",
            "agent.yaml",
        ],
        vec![
            "daimyoctl",
            "agents",
            "apply",
            "echo",
            "--project",
            "demo",
            "-f",
            "spec.json",
        ],
        vec![
            "daimyoctl",
            "agents",
            "delete",
            "echo",
            "--project",
            "demo",
            "--org",
            "qa",
        ],
        vec![
            "daimyoctl",
            "projects",
            "create",
            "demo",
            "--description",
            "Demo project",
            "--org",
            "qa",
        ],
    ] {
        let cli = Cli::try_parse_from(args).unwrap();
        assert!(matches!(
            cli.command,
            Command::Agents { .. } | Command::Projects { .. }
        ));
    }
    assert!(Cli::try_parse_from(["daimyoctl", "agents", "apply"]).is_err());
    assert!(Cli::try_parse_from(["daimyoctl", "agents", "delete", "echo"]).is_err());
}

#[tokio::test]
async fn apply_yaml_manifest_sends_only_spec_and_derives_identity() {
    let (client, mock) = mock_api(StatusCode::ACCEPTED).await;
    let file = AgentFile::new(
        "apiVersion: daimyo.shdr.ch/v1alpha1\nkind: Agent\nmetadata:\n  name: echo\n  namespace: ignored\n  labels:\n    arbitrary: ignored\nspec:\n  project: demo\n  image: registry/echo:latest\n  configBundle:\n    key: value\n",
    );
    daimyoctl::commands::agents(&client, apply(&file, None, None), Some("qa"), Format::Json)
        .await
        .unwrap();
    assert_eq!(
        *mock.calls.lock(),
        vec![(
            Method::PUT,
            "/v1/orgs/qa/projects/demo/agents/echo".to_owned(),
            json!({"project": "demo", "image": "registry/echo:latest", "configBundle": {"key": "value"}})
        )]
    );
}

#[tokio::test]
async fn apply_json_spec_and_explicit_fallbacks_preserve_camel_case_fields() {
    let (client, mock) = mock_api(StatusCode::ACCEPTED).await;
    for contents in [
        r#"{"image":"registry/echo:latest","configBundle":{"key":"value"}}"#,
        r#"{"apiVersion":"daimyo.shdr.ch/v1alpha1","kind":"Agent","metadata":{"name":"echo"},"spec":{"project":"demo","image":"registry/echo:latest","configBundle":{"key":"value"}}}"#,
    ] {
        let file = AgentFile::new(contents);
        daimyoctl::commands::agents(
            &client,
            apply(&file, Some("echo"), Some("demo")),
            Some("qa"),
            Format::Json,
        )
        .await
        .unwrap();
    }
    let calls = mock.calls.lock();
    assert_eq!(calls.len(), 2);
    for (method, path, body) in calls.iter() {
        assert_eq!(*method, Method::PUT);
        assert_eq!(path, "/v1/orgs/qa/projects/demo/agents/echo");
        assert_eq!(
            body,
            &json!({"project":"demo","image":"registry/echo:latest","configBundle":{"key":"value"}})
        );
    }
}

#[tokio::test]
async fn write_transport_preserves_native_agent_view_fields() {
    let (client, _) = mock_api(StatusCode::ACCEPTED).await;
    let path = "/v1/orgs/qa/projects/demo/agents/echo";
    let applied: Value = client.put(path, &json!({"project": "demo"})).await.unwrap();
    let deleted: Value = client.delete_json(path).await.unwrap();
    assert_eq!(applied, agent_view());
    assert_eq!(deleted, agent_view());
}

#[tokio::test]
async fn invalid_apply_inputs_fail_before_http() {
    let (client, mock) = mock_api(StatusCode::ACCEPTED).await;
    for (contents, agent, project) in [
        ("[]", Some("echo"), Some("demo")),
        ("{", Some("echo"), Some("demo")),
        ("kind: Project\nspec: {}", Some("echo"), Some("demo")),
        (
            "apiVersion: daimyo.shdr.ch/v1alpha1\nkind: Agent\nmetadata: {name: echo}\nspec: []",
            None,
            Some("demo"),
        ),
        ("image: registry/echo:latest\nproject: demo", None, None),
        (
            "apiVersion: daimyo.shdr.ch/v1alpha1\nkind: Agent\nmetadata: {name: echo}\nspec: {}",
            None,
            None,
        ),
        (
            "apiVersion: other/v1\nkind: Agent\nmetadata: {name: echo}\nspec: {project: demo}",
            None,
            None,
        ),
        (
            "kind: Agent\nmetadata: {name: echo}\nspec: {project: demo}",
            None,
            None,
        ),
        (
            "apiVersion: daimyo.shdr.ch/v1alpha1\nkind: Agent\nmetadata: {name: old}\nspec: {project: demo}",
            Some("echo"),
            Some("demo"),
        ),
        (
            "apiVersion: daimyo.shdr.ch/v1alpha1\nkind: Agent\nmetadata: {name: echo}\nspec: {project: old}",
            Some("echo"),
            Some("demo"),
        ),
        (
            "project: old\nimage: registry/echo:latest",
            Some("echo"),
            Some("demo"),
        ),
        (
            "project: 12\nimage: registry/echo:latest",
            Some("echo"),
            Some("demo"),
        ),
    ] {
        let file = AgentFile::new(contents);
        assert!(
            daimyoctl::commands::agents(
                &client,
                apply(&file, agent, project),
                Some("qa"),
                Format::Json
            )
            .await
            .is_err()
        );
    }
    let file = AgentFile::new("project: demo");
    assert!(
        daimyoctl::commands::agents(
            &client,
            apply(&file, Some("echo"), None),
            None,
            Format::Json
        )
        .await
        .is_err()
    );
    assert!(mock.calls.lock().is_empty());
}

#[tokio::test]
async fn project_create_and_agent_delete_decode_native_202_responses() {
    let (client, mock) = mock_api(StatusCode::ACCEPTED).await;
    for description in [Some("Demo project".to_owned()), None] {
        daimyoctl::commands::projects(
            &client,
            ProjectsAction::Create {
                name: "demo".to_owned(),
                description,
                org: Some("qa".to_owned()),
            },
            Some("ignored"),
            Format::Json,
        )
        .await
        .unwrap();
    }
    daimyoctl::commands::agents(
        &client,
        AgentsAction::Delete {
            agent: "echo".to_owned(),
            project: "demo".to_owned(),
            org: Some("qa".to_owned()),
        },
        Some("ignored"),
        Format::Json,
    )
    .await
    .unwrap();
    assert_eq!(
        *mock.calls.lock(),
        vec![
            (
                Method::POST,
                "/v1/orgs/qa/projects".to_owned(),
                json!({"name":"demo","description":"Demo project"})
            ),
            (
                Method::POST,
                "/v1/orgs/qa/projects".to_owned(),
                json!({"name":"demo"})
            ),
            (
                Method::DELETE,
                "/v1/orgs/qa/projects/demo/agents/echo".to_owned(),
                Value::Null
            ),
        ]
    );
}

#[tokio::test]
async fn write_failures_are_not_reported_as_acceptance() {
    let (client, _) = mock_api(StatusCode::CONFLICT).await;
    let file = AgentFile::new("project: demo\nimage: registry/echo:latest");
    let error = daimyoctl::commands::agents(
        &client,
        apply(&file, Some("echo"), None),
        Some("qa"),
        Format::Json,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("409"));
    assert!(
        daimyoctl::commands::agents(
            &client,
            AgentsAction::Delete {
                agent: "echo".to_owned(),
                project: "demo".to_owned(),
                org: None,
            },
            Some("qa"),
            Format::Json
        )
        .await
        .is_err()
    );
    assert!(
        daimyoctl::commands::projects(
            &client,
            ProjectsAction::Create {
                name: "demo".to_owned(),
                description: None,
                org: None,
            },
            Some("qa"),
            Format::Json
        )
        .await
        .is_err()
    );
}

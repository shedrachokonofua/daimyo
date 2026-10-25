//! `daimyoctl audit verify`: argument parsing and the exit code against a
//! mock of `GET /v1/orgs/{org}/audit:verify`.

use std::net::SocketAddr;

use axum::extract::Path;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use clap::Parser;
use serde_json::json;

use daimyoctl::client::{Client, ClientConfig};
use daimyoctl::output::Format;
use daimyoctl::{AuditAction, Cli, Command};

#[test]
fn audit_verify_takes_the_org_positionally_or_from_the_global_flag() {
    let cli = Cli::try_parse_from(["daimyoctl", "audit", "verify", "seven30"]).expect("parses");
    let Command::Audit {
        action: AuditAction::Verify { org },
    } = cli.command
    else {
        panic!("audit verify");
    };
    assert_eq!(org.as_deref(), Some("seven30"));

    let cli = Cli::try_parse_from(["daimyoctl", "--org", "qa", "audit", "verify"]).expect("parses");
    let Command::Audit {
        action: AuditAction::Verify { org },
    } = cli.command
    else {
        panic!("audit verify");
    };
    assert_eq!(
        daimyoctl::resolve_org(org, cli.org.as_deref()).unwrap(),
        "qa"
    );
}

/// Serves `audit:verify`: `seven30` verifies, `tampered` breaks at index 2.
async fn mock_api() -> String {
    let app = Router::new().route(
        "/v1/orgs/{org}/audit:verify",
        get(|Path(org): Path<String>| async move {
            if let Ok(status) = org.parse::<u16>() {
                return (
                    StatusCode::from_u16(status).unwrap(),
                    [("content-type", "application/problem+json")],
                    json!({
                        "title": "policy-denied",
                        "detail": "audit::verify is not permitted",
                        "status": status,
                        "type": "urn:daimyo:problem:policy-denied",
                    })
                    .to_string(),
                )
                    .into_response();
            }
            if org == "tampered" {
                Json(json!({
                    "ok": false,
                    "records": 3,
                    "broken": {"index": 2, "id": 7, "reason": "hash does not match the record"},
                }))
            } else {
                Json(json!({"ok": true, "records": 5}))
            }
            .into_response()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the mock binds");
    let address: SocketAddr = listener.local_addr().expect("local address");
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://{address}")
}

#[tokio::test]
async fn audit_verify_exits_non_zero_on_a_broken_chain() {
    let client = Client::new(ClientConfig {
        server: mock_api().await,
        token: Some("token".to_owned()),
        config_dir: None,
    })
    .expect("client builds");

    let ok = daimyoctl::commands::audit(
        &client,
        AuditAction::Verify {
            org: Some("seven30".to_owned()),
        },
        None,
        Format::Table,
    )
    .await
    .expect("verify succeeds");
    assert_eq!(ok, std::process::ExitCode::SUCCESS);

    let broken = daimyoctl::commands::audit(
        &client,
        AuditAction::Verify {
            org: Some("tampered".to_owned()),
        },
        None,
        Format::Json,
    )
    .await
    .expect("verify answers");
    assert_eq!(broken, std::process::ExitCode::FAILURE);
}

#[tokio::test]
async fn audit_verify_preserves_problem_status_title_and_detail() {
    let client = Client::new(ClientConfig {
        server: mock_api().await,
        token: Some("token".to_owned()),
        config_dir: None,
    })
    .expect("client builds");

    for status in [400, 403, 500] {
        let error = daimyoctl::commands::audit(
            &client,
            AuditAction::Verify {
                org: Some(status.to_string()),
            },
            None,
            Format::Table,
        )
        .await
        .expect_err("a problem response fails verification")
        .to_string();
        assert!(error.contains(&status.to_string()), "{error}");
        assert!(error.contains("policy-denied"), "{error}");
        assert!(error.contains("audit::verify is not permitted"), "{error}");
    }
}

//! Wakes over NATS: what one replica commits reaches every replica's fan-out.
//!
//! Its own test binary: the wake hub is process-global, and
//! `work_wake_test` asserts process-wide listener counts.
use std::time::Duration;

use daimyo_store::log_wake::{self, LogWake};
use daimyo_store::{Store, create_test_database};
use futures::StreamExt;
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_millis(100);

#[tokio::test]
async fn committed_wakes_cross_nats_and_rolled_back_ones_do_not() {
    let base = std::env::var("DAIMYO_TEST_DATABASE_URL")
        .expect("DAIMYO_TEST_DATABASE_URL must name the dev PostgreSQL database");
    let nats_url =
        std::env::var("DAIMYO_TEST_NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".into());
    let url = create_test_database(&base).await.expect("test database");
    Store::migrate(&url).await.expect("migrate");
    let store = Store::connect(&url, &url).await.expect("store");
    let client = {
        let mut options = async_nats::ConnectOptions::new();
        let env_path = |name: &str| {
            std::env::var(name)
                .ok()
                .filter(|v| !v.is_empty())
                .map(std::path::PathBuf::from)
        };
        let ca = env_path("DAIMYO_TEST_NATS_CA_FILE");
        let cert = env_path("DAIMYO_TEST_NATS_CLIENT_CERT_FILE");
        let key = env_path("DAIMYO_TEST_NATS_CLIENT_KEY_FILE");
        if nats_url.starts_with("tls://") || ca.is_some() || cert.is_some() || key.is_some() {
            let _ = async_nats::rustls::crypto::aws_lc_rs::default_provider().install_default();
            options = options.require_tls(true);
        }
        if let Some(ca) = ca {
            options = options.add_root_certificates(ca);
        }
        if let (Some(cert), Some(key)) = (cert, key) {
            options = options.add_client_certificate(cert, key);
        }
        options.connect(&nats_url).await.expect("nats connects")
    };
    store.wake_over_nats(client.clone());

    // Another replica sees the wire: one message per release, payloads
    // space-separated, on this database's subject only.
    let mut wire = client.subscribe("daimyo.wake.>").await.expect("subscribe");
    client.flush().await.expect("flush");
    let mut tasks = LogWake::work(&store, "tasks");
    timeout(WAIT, log_wake::listener_attached_for(&store))
        .await
        .expect("listener attached");
    // The listener's SUB must reach the server before the publish below.
    client.flush().await.expect("flush");

    let mut tx = store.engine_tx().await.expect("transaction");
    log_wake::notify_work(&mut tx, "tasks")
        .await
        .expect("mark tasks");
    log_wake::notify_session(&mut tx, "s1")
        .await
        .expect("mark session");
    tx.commit().await.expect("commit");
    timeout(WAIT, tasks.changed())
        .await
        .expect("the commit wakes through NATS");
    let message = timeout(WAIT, wire.next())
        .await
        .expect("wire message")
        .expect("subscription open");
    assert!(message.subject.starts_with("daimyo.wake."));
    assert_eq!(
        std::str::from_utf8(&message.payload).unwrap(),
        "w:tasks s:s1"
    );

    let mut tx = store.engine_tx().await.expect("transaction");
    log_wake::notify_work(&mut tx, "tasks")
        .await
        .expect("mark tasks");
    tx.rollback().await.expect("rollback");
    assert!(
        timeout(QUIET, tasks.changed()).await.is_err(),
        "a rolled-back mark publishes nothing"
    );
    assert!(
        timeout(QUIET, wire.next()).await.is_err(),
        "nothing on the wire for a rollback"
    );
}

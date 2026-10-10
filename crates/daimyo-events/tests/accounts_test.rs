//! Per-org NATS accounts (§7.5, §12.2): [`NatsRouter`] logs each org into its
//! own account, and a client without credentials is refused.
//!
//! Each test starts its own `nats-server` with an accounts config (the shared
//! dev NATS runs single-account), so these need the `nats-server` binary: the
//! dev shell and the CI image carry it; `DAIMYO_TEST_NATS_SERVER` overrides
//! the path.

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use daimyo_events::{Error, NatsAuth, NatsConfig, NatsConn, NatsRouter, ensure_streams};
use daimyo_types::ids::OrgName;

/// The orgs with their own account; `DAIMYO` (user `daimyo`) is the default.
const ORGS: [&str; 2] = ["alpha", "beta"];

/// A `nats-server` with one account per org, killed and cleaned up on drop.
struct AccountsServer {
    child: Child,
    dir: PathBuf,
    url: String,
}

impl AccountsServer {
    async fn start() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "daimyo-nats-accounts-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(dir.join("js")).expect("temp dir");
        let mut accounts = account("DAIMYO", "daimyo");
        for org in ORGS {
            accounts.push_str(&account(org, &format!("org-{org}")));
        }
        let conf = dir.join("nats.conf");
        std::fs::write(
            &conf,
            format!(
                "listen: \"127.0.0.1:-1\"\nports_file_dir: {:?}\n\
                 jetstream {{ store_dir: {:?} }}\naccounts {{\n{accounts}}}\n",
                dir,
                dir.join("js"),
            ),
        )
        .expect("write nats.conf");
        let binary =
            std::env::var("DAIMYO_TEST_NATS_SERVER").unwrap_or_else(|_| "nats-server".to_owned());
        let child = Command::new(&binary)
            .arg("-c")
            .arg(&conf)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|err| {
                panic!(
                    "cannot start `{binary}` ({err}); install nats-server (the dev shell \
                     carries it) or set DAIMYO_TEST_NATS_SERVER"
                )
            });
        // nats-server writes its bound ports to `<dir>/nats-server_<pid>.ports`.
        let ports = dir.join(format!("nats-server_{}.ports", child.id()));
        let mut server = Self {
            child,
            dir,
            url: String::new(),
        };
        let deadline = Instant::now() + Duration::from_secs(15);
        server.url = loop {
            if let Ok(text) = std::fs::read_to_string(&ports)
                && let Ok(json) = serde_json::from_str::<serde_json::Value>(&text)
                && let Some(url) = json["nats"][0].as_str()
            {
                break url.to_owned();
            }
            assert!(Instant::now() < deadline, "nats-server did not start");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        // JetStream comes up after the client port: wait until an account
        // answers `$JS.API.INFO`.
        loop {
            if let Ok(router) = NatsRouter::connect(&server.config()).await
                && router.default_context().query_account().await.is_ok()
            {
                break;
            }
            assert!(Instant::now() < deadline, "jetstream did not start");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        server
    }

    /// A connection as `user`, whose password file ends in a newline the way
    /// a mounted Secret written by hand often does.
    fn conn(&self, user: &str) -> NatsConn {
        let password_file = self.dir.join(format!("{user}.password"));
        std::fs::write(&password_file, format!("{}\n", password(user))).expect("password file");
        NatsConn {
            url: self.url.clone(),
            auth: NatsAuth::UserPassword {
                user: user.to_owned(),
                password_file,
            },
        }
    }

    /// The server config the chart renders: `daimyo` by default, `org-<org>`
    /// for every org.
    fn config(&self) -> NatsConfig {
        NatsConfig {
            default: self.conn("daimyo"),
            orgs: ORGS
                .iter()
                .map(|org| {
                    (
                        OrgName::new(*org).expect("org"),
                        self.conn(&format!("org-{org}")),
                    )
                })
                .collect(),
        }
    }
}

impl Drop for AccountsServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn password(user: &str) -> String {
    format!("pw-{user}")
}

/// One account block of the NATS config, JetStream on, one password user.
fn account(name: &str, user: &str) -> String {
    format!(
        "  \"{name}\": {{\n    jetstream: enabled\n    users: [{{user: \"{user}\", password: \"{}\"}}]\n  }}\n",
        password(user)
    )
}

fn org(name: &str) -> OrgName {
    OrgName::new(name).expect("org")
}

#[tokio::test]
async fn router_logs_each_org_into_its_own_account() {
    let server = AccountsServer::start().await;
    let router = NatsRouter::connect(&server.config())
        .await
        .expect("connect with per-org credentials");
    let (alpha, beta) = (org("alpha"), org("beta"));
    for org in [&alpha, &beta] {
        ensure_streams(router.for_org(org), org)
            .await
            .expect("streams");
    }
    router
        .for_org(&alpha)
        .publish("daimyo.alpha.ext.ping", "a".into())
        .await
        .expect("publish")
        .await
        .expect("ack");

    let triggers = router
        .for_org(&alpha)
        .get_stream("TRIGGERS-alpha")
        .await
        .expect("alpha's stream lives in alpha's account");
    assert_eq!(triggers.get_info().await.expect("info").state.messages, 1);
    assert!(
        router
            .for_org(&beta)
            .get_stream("TRIGGERS-alpha")
            .await
            .is_err(),
        "beta's account must not see alpha's streams"
    );
    assert!(
        router
            .for_org(&alpha)
            .get_stream("TRIGGERS-beta")
            .await
            .is_err(),
        "alpha's account must not see beta's streams"
    );
    assert!(
        router
            .default_context()
            .get_stream("TRIGGERS-alpha")
            .await
            .is_err(),
        "the default account must not see alpha's streams"
    );

    // Beta publishing on alpha's ext subject reaches no stream: subjects are
    // per account, so it cannot start alpha's tasks.
    let cross = match router
        .for_org(&beta)
        .publish("daimyo.alpha.ext.ping", "b".into())
        .await
    {
        Ok(ack) => ack.await.is_err(),
        Err(_) => true,
    };
    assert!(cross, "beta's publish to alpha's subject must not be acked");
    assert_eq!(triggers.get_info().await.expect("info").state.messages, 1);
}

#[tokio::test]
async fn connections_without_valid_credentials_are_refused() {
    let server = AccountsServer::start().await;

    let anonymous = async_nats::connect(&server.url).await;
    let err = anonymous.expect_err("an anonymous client must be refused");
    assert!(
        err.to_string().to_lowercase().contains("authorization"),
        "{err}"
    );
    let anonymous_router = NatsRouter::connect(&NatsConfig {
        default: NatsConn {
            url: server.url.clone(),
            auth: NatsAuth::None,
        },
        orgs: HashMap::new(),
    })
    .await;
    assert!(
        anonymous_router.is_err(),
        "the router needs credentials too"
    );

    let wrong = server.conn("org-alpha");
    let NatsAuth::UserPassword { password_file, .. } = &wrong.auth else {
        unreachable!("conn() builds a password user")
    };
    std::fs::write(password_file, "not-the-password").expect("password file");
    let wrong_router = NatsRouter::connect(&NatsConfig {
        default: wrong,
        orgs: HashMap::new(),
    })
    .await;
    assert!(wrong_router.is_err(), "a wrong password must be refused");
}

#[tokio::test]
async fn a_missing_password_file_names_the_file() {
    let missing = std::env::temp_dir().join("daimyo-nats-no-such-password");
    let err = NatsRouter::connect(&NatsConfig {
        default: NatsConn {
            url: "nats://127.0.0.1:1".to_owned(),
            auth: NatsAuth::UserPassword {
                user: "daimyo".to_owned(),
                password_file: missing.clone(),
            },
        },
        orgs: HashMap::new(),
    })
    .await
    .err()
    .expect("a missing password file fails the connect");
    assert!(
        matches!(&err, Error::PasswordFile { path, .. } if *path == missing),
        "{err}"
    );
}

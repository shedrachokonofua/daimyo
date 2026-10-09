//! Builds the services the roles need and runs them until shutdown.

use std::sync::Arc;
use std::time::Duration;

use daimyo_api::{ApiState, BaselineAuthz};
use daimyo_broker::{Broker, BrokerConfig, LiteLlm, OpenBaoKv, SecretStore, StaticSecrets};
use daimyo_config::Controller;
use daimyo_engine::{AuthzSource, Engine, EngineConfig, EngineDeps};
use daimyo_events::{NatsConfig, NatsConn, NatsRouter, OutboxPublisher, ensure_streams};
use daimyo_identity::{LocalSigner, RunTokenIssuer, Signer, TransitSigner};
use daimyo_launcher::{Backend, FakeBackend, KataConfig, KataPodBackend};
use daimyo_store::{Store, orgs};
use daimyo_types::crd::{
    Agent, ConfigBundle, Org, Policy, Project, SandboxClass, Workflow, config_namespace,
    runs_namespace,
};
use daimyo_types::ids::OrgName;

use kube::CustomResourceExt;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::Error;
use crate::config::{Config, LauncherKind, Roles, SecretsKind, SignerKind};

/// Starts every selected role and returns when they have all stopped.
pub async fn serve(config: Config, roles: Roles, shutdown: CancellationToken) -> Result<(), Error> {
    let store = Store::connect(&config.database.api_url, &config.database.engine_url).await?;
    let nats = NatsRouter::connect(&nats_config(&config))
        .await
        .map_err(|err| Error::Messaging(err.to_string()))?;
    ensure_streams_for_known_orgs(&store, &nats).await;

    let signer = signer(&config, &store).await?;
    let issuer = Arc::new(RunTokenIssuer::new(
        config.public_base_url.clone(),
        signer.clone(),
    ));
    let backend = backend(&config).await?;
    let broker = Arc::new(Broker::new(
        Arc::new(LiteLlm::new(
            config.litellm.upstream.clone(),
            daimyo_types::grants::SecretString::new(read_secret(&config.litellm.admin_key_file)?),
        )),
        issuer.clone(),
        BrokerConfig::new(
            config.litellm.upstream.clone(),
            config.api_upstream.clone(),
            config.git.default_base_url.clone(),
        ),
        secrets(&config)?,
    ));

    let engine_cfg = EngineConfig {
        sidecar_image: config.launcher.sidecar_image.clone(),
        ..EngineConfig::default()
    };
    let deps = Arc::new(EngineDeps {
        store: store.share(),
        backend,
        broker,
        a2a_http: reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|err| {
                Error::Messaging(format!("the http client could not be built: {err}"))
            })?,
        authz: authz_source(),
        cfg: engine_cfg,
    });

    let mut tasks = tokio::task::JoinSet::new();

    if roles.api {
        let api_state = ApiState::new(
            deps.clone(),
            signer.clone(),
            nats.clone(),
            config.public_base_url.clone(),
        )
        .await
        .map_err(|err| Error::Messaging(format!("the api state could not be built: {err:?}")))?;
        let router = daimyo_api::router_with_logging(api_state);
        let listener = tokio::net::TcpListener::bind(&config.listen)
            .await
            .map_err(|source| Error::Listen {
                addr: config.listen.clone(),
                source,
            })?;
        tracing::info!(addr = %config.listen, "api listening");
        let api_shutdown = shutdown.clone();
        tasks.spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async move { api_shutdown.cancelled().await })
                .await
                .map_err(|err| Error::Listen {
                    addr: String::new(),
                    source: std::io::Error::other(err),
                })
        });
    }

    if roles.engine {
        let engine = Engine::new(deps.clone());
        let engine_shutdown = shutdown.clone();
        tasks.spawn(async move {
            engine.run(engine_shutdown).await;
            Ok(())
        });
    }

    if roles.controller {
        match kube::Client::try_default().await {
            Ok(client) => {
                let controller = Controller::new(client, store.share());
                let controller_shutdown = shutdown.clone();
                tasks.spawn(async move {
                    controller
                        .run(controller_shutdown)
                        .await
                        .map_err(Error::from)
                });
            }
            Err(err) => {
                tracing::warn!(error = %err, "no kubernetes cluster reachable; the controller role is idle");
            }
        }
    }

    if roles.outbox {
        let publisher = OutboxPublisher::new(store.share(), nats.clone());
        let outbox_shutdown = shutdown.clone();
        tasks.spawn(async move {
            publisher.run(outbox_shutdown).await;
            Ok(())
        });
    }

    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                tracing::error!(error = %err, "role failed");
                shutdown.cancel();
            }
            Err(err) => {
                tracing::error!(error = %err, "role panicked");
                shutdown.cancel();
            }
        }
    }
    Ok(())
}

/// Every CRD as one YAML document, for `daimyo-server crds`.
pub fn crds_yaml() -> Result<String, Error> {
    let mut out = String::new();
    for crd in [
        Org::crd(),
        Project::crd(),
        Agent::crd(),
        ConfigBundle::crd(),
        SandboxClass::crd(),
        Workflow::crd(),
        Policy::crd(),
    ] {
        out.push_str(&serde_yaml::to_string(&crd).map_err(Error::Yaml)?);
        out.push_str("---\n");
    }
    Ok(out)
}

/// The per-org NATS map of the config (P7).
fn nats_config(config: &Config) -> NatsConfig {
    NatsConfig {
        default: NatsConn {
            url: config.nats.default.url.clone(),
            creds_file: config.nats.default.creds_file.clone(),
        },
        orgs: config
            .nats
            .orgs
            .iter()
            .map(|(org, conn)| {
                (
                    OrgName::new(org.clone()).expect("config org names are validated"),
                    NatsConn {
                        url: conn.url.clone(),
                        creds_file: conn.creds_file.clone(),
                    },
                )
            })
            .collect(),
    }
}

/// The signer the config selects (P4).
///
/// A `local` signer either loads `<org>.pem` files from `pem_dir` or generates
/// one in-memory key per org; the latter is what the dev config uses, and the
/// orgs come from the store when the config names none.
async fn signer(config: &Config, store: &Store) -> Result<Arc<dyn Signer>, Error> {
    match config.signer.kind {
        SignerKind::Local => match &config.signer.pem_dir {
            Some(dir) => Ok(Arc::new(LocalSigner::from_pem_dir(dir)?)),
            None => {
                let orgs = if config.signer.orgs.is_empty() {
                    let mut tx = store
                        .engine_tx()
                        .await
                        .map_err(|err| Error::Messaging(err.to_string()))?;
                    orgs::list(&mut tx)
                        .await
                        .map_err(|err| Error::Messaging(err.to_string()))?
                        .into_iter()
                        .filter_map(|row| OrgName::new(row.org_id).ok())
                        .collect::<Vec<_>>()
                } else {
                    config
                        .signer
                        .orgs
                        .iter()
                        .map(|org| OrgName::new(org.clone()))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|err| Error::Usage(err.to_string()))?
                };
                Ok(Arc::new(LocalSigner::generate(orgs)))
            }
        },
        SignerKind::Transit => {
            let address = config.signer.address.clone().ok_or_else(|| {
                Error::Usage("signer.kind = transit requires signer.address".to_owned())
            })?;
            let token_file = config.signer.token_file.clone().ok_or_else(|| {
                Error::Usage("signer.kind = transit requires signer.token_file".to_owned())
            })?;
            Ok(Arc::new(TransitSigner::new(
                reqwest::Client::new(),
                address,
                secrecy::SecretString::from(read_secret(&token_file)?),
            )))
        }
    }
}

/// The launch backend the config selects.
async fn backend(config: &Config) -> Result<Arc<dyn Backend>, Error> {
    match config.launcher.kind {
        LauncherKind::Fake => Ok(Arc::new(FakeBackend::new())),
        LauncherKind::Kata => {
            let cfg = KataConfig {
                runtime_class: config.launcher.runtime_class.clone(),
                sidecar_image: config.launcher.sidecar_image.clone(),
                ..KataConfig::default()
            };
            Ok(Arc::new(KataPodBackend::new(
                kube::Client::try_default().await.map_err(|err| {
                    Error::Usage(format!("launcher.kind = kata needs a cluster: {err}"))
                })?,
                cfg,
            )))
        }
    }
}

/// The baseline-only authorizer; M1 stores no `Policy` resources.
fn authz_source() -> Arc<dyn AuthzSource> {
    Arc::new(BaselineAuthz)
}

/// The secret store the broker mints git and http grants from (§9.1).
fn secrets(config: &Config) -> Result<Arc<dyn SecretStore>, Error> {
    match config.secrets.kind {
        SecretsKind::Openbao => {
            let address = config.secrets.address.clone().ok_or_else(|| {
                Error::Usage("secrets.kind = openbao needs secrets.address".to_owned())
            })?;
            let token_file = config.secrets.token_file.clone().ok_or_else(|| {
                Error::Usage("secrets.kind = openbao needs secrets.tokenFile".to_owned())
            })?;
            Ok(Arc::new(OpenBaoKv::new(
                address,
                config.secrets.mount.clone(),
                token_file,
            )))
        }
        SecretsKind::Static => {
            let mut store = StaticSecrets::new();
            for (path, keys) in &config.secrets.values {
                for (key, value) in keys {
                    store = store.insert(path.clone(), key.clone(), value.clone());
                }
            }
            Ok(Arc::new(store))
        }
    }
}

/// Creates the JetStream streams of every org the store knows (§12.2).
async fn ensure_streams_for_known_orgs(store: &Store, nats: &NatsRouter) {
    let mut tx = match store.engine_tx().await {
        Ok(tx) => tx,
        Err(err) => {
            tracing::warn!(error = %err, "could not list orgs to ensure streams");
            return;
        }
    };
    match orgs::list(&mut tx).await {
        Ok(rows) => {
            for row in rows {
                if let Ok(org) = OrgName::new(row.org_id)
                    && let Err(err) = ensure_streams(nats.for_org(&org), &org).await
                {
                    tracing::warn!(%org, error = %err, "could not ensure streams");
                }
            }
        }
        Err(err) => tracing::warn!(error = %err, "could not list orgs to ensure streams"),
    }
}

/// Reads a secret file, trimming the trailing newline.
fn read_secret(path: &std::path::Path) -> Result<String, Error> {
    let text = std::fs::read_to_string(path).map_err(|source| Error::Listen {
        addr: path.display().to_string(),
        source,
    })?;
    Ok(text.trim().to_owned())
}

/// The namespaces a CRD lives in, kept for the `crds` subcommand's callers.
#[allow(dead_code)]
fn crd_namespaces(org: &OrgName) -> (String, String) {
    (config_namespace(org), runs_namespace(org))
}

/// The URL the API grant points agents at.
#[allow(dead_code)]
fn api_upstream(config: &Config) -> &Url {
    &config.api_upstream
}

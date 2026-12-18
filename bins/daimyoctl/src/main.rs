//! Daimyo command line client (M1 subset, M5 full §14.4 + eval).
//!
//! `daimyoctl` talks to the Daimyo API over HTTP: it authenticates with an
//! OIDC device flow (refreshing the cached access token when it nears expiry),
//! lists agents, starts tasks and follows their events.
#![warn(missing_docs)]

use clap::Parser;

use daimyoctl::client::{Client, ClientConfig};
use daimyoctl::{Cli, Command, output};

#[tokio::main]
async fn main() -> std::process::ExitCode {
    install_crypto_provider();
    match run().await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

/// Installs the workspace-wide rustls crypto provider (aws-lc-rs) before any
/// TLS client is built (reqwest).
///
/// Every TLS dependency unifies on aws-lc-rs via the workspace `Cargo.toml`,
/// but Cargo feature unification is global and fragile: if a future
/// dependency reintroduced a second provider, rustls would panic at the first
/// TLS handshake instead of reporting an error. Installing the default
/// explicitly pins the choice for this process; an `Err` only means another
/// early initializer already installed it.
fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// Runs the selected subcommand.
async fn run() -> anyhow::Result<std::process::ExitCode> {
    let cli = Cli::parse();
    let format = match cli.output.as_str() {
        "json" => output::Format::Json,
        "table" => output::Format::Table,
        other => anyhow::bail!("unknown output format {other:?}; use table or json"),
    };
    // Only an explicit token goes in the config; the client reads the cache
    // itself, so an expired access token is refreshed before the request.
    let client = Client::new(ClientConfig {
        server: cli.server.clone(),
        token: cli.token.clone(),
        config_dir: None,
    })?;
    let org = cli.org.as_deref();

    match cli.command {
        Command::Login { issuer, client_id } => {
            daimyoctl::commands::login(&issuer, &client_id).await?;
            Ok(std::process::ExitCode::SUCCESS)
        }
        Command::Agents { action } => {
            daimyoctl::commands::agents(&client, action, org, format).await
        }
        Command::Projects { action } => {
            daimyoctl::commands::projects(&client, action, org, format).await
        }
        Command::Run {
            target,
            file,
            follow,
            endpoint,
            idempotency_key,
            rubric,
            grader,
            max_iterations,
        } => {
            let outcome = rubric.map(|rubric| daimyoctl::commands::RunOutcome {
                rubric,
                grader,
                max_iterations,
            });
            daimyoctl::commands::run(
                &client,
                &target,
                &file,
                follow,
                endpoint,
                idempotency_key,
                outcome,
                format,
            )
            .await
        }
        Command::Chat {
            target,
            session,
            idle_ttl,
            max_lifetime,
            field,
            key,
            on_closed,
        } => {
            daimyoctl::commands::chat_with_key(
                &client,
                &target,
                session,
                idle_ttl,
                max_lifetime,
                field,
                key,
                on_closed,
                format,
            )
            .await
        }
        Command::Sessions { action } => {
            daimyoctl::commands::sessions(&client, action, org, format).await
        }
        Command::Swarms { action } => {
            daimyoctl::commands::swarms(&client, action, org, format).await
        }
        Command::Tasks { action } => daimyoctl::commands::tasks(&client, action, org, format).await,
        Command::Sandbox { action } => {
            daimyoctl::commands::sandbox(&client, action, org, format).await
        }
        Command::Workflows { action } => {
            daimyoctl::commands::workflows(&client, action, org, format).await
        }
        Command::Bundles { action } => {
            daimyoctl::commands::bundles(&client, action, org, format).await
        }
        Command::Schedules { action } => {
            daimyoctl::commands::schedules(&client, action, org, format).await
        }
        Command::Approvals { action } => {
            daimyoctl::commands::approvals(&client, action, org, format).await
        }
        Command::Files { action } => daimyoctl::commands::files(&client, action, org, format).await,
        Command::Memory { action } => {
            daimyoctl::commands::memory(&client, action, org, format).await
        }
        Command::Stores { action } => {
            daimyoctl::commands::stores(&client, action, org, format).await
        }
        Command::Eval { action } => daimyoctl::eval::eval(&client, action, format).await,
        Command::Audit { action } => daimyoctl::commands::audit(&client, action, org, format).await,
        Command::Attestations { action } => {
            daimyoctl::commands::attestations(&client, action, org, format).await
        }
        Command::Conformance {
            image,
            agent,
            sample_input,
            cancel_input,
            call_result,
            runtime,
            url,
            namespace,
            runtime_class,
            pull_secret,
            sidecar_image,
            attest,
            org: action_org,
        } => {
            daimyoctl::conformance::conformance(
                &client,
                &image,
                daimyoctl::conformance::SpecSource {
                    agent,
                    sample_input,
                    cancel_input,
                    call_result,
                },
                runtime,
                url,
                daimyoctl::conformance::KubeOptions {
                    namespace,
                    runtime_class,
                    pull_secret,
                    sidecar_image,
                },
                format,
                attest,
                &cli.server,
                action_org.or(cli.org),
            )
            .await
        }
    }
}

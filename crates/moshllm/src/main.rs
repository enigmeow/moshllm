use clap::{Parser, Subcommand};
use moshllm::{auth, config, gateway, relay};

#[derive(Parser)]
#[command(name = "moshllm", about = "Resumable proxy for Claude over unstable networks")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the local gateway Claude Code connects to.
    Local {
        /// Print this device's client id and public key, then exit. Paste the
        /// public key into the relay's MOSHLLM_AUTHORIZED_KEYS.
        #[arg(long)]
        show_device_id: bool,
    },
    /// Run the cloud relay that holds the Anthropic connection.
    Relay,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "moshllm=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let cfg = config::Config::from_env()?;
    cfg.ensure_state_dir()?;

    match cli.command {
        Command::Local { show_device_id } => {
            let key = std::sync::Arc::new(auth::device::DeviceKey::load_or_create(
                &cfg.device_key_path,
            )?);
            if show_device_id {
                println!("client_id:  {}", key.client_id());
                println!("public_key: {}", key.public_key_b64());
                println!("fingerprint: {}", key.fingerprint());
                return Ok(());
            }
            tracing::info!(
                client_id = %key.client_id(),
                public_key = %key.public_key_b64(),
                "device identity"
            );
            let journal = std::sync::Arc::new(
                gateway::journal::Journal::open(&cfg.journal_path).await?,
            );
            gateway::retention::spawn(journal.clone(), cfg.retention);
            let streams = gateway::router::Router::new();
            let (inbound_tx, inbound_rx) = tokio::sync::mpsc::channel(4096);
            let (connected_tx, connected_rx) = tokio::sync::watch::channel(false);
            let link = gateway::link::LinkHandle::spawn(
                cfg.clone(),
                key,
                inbound_tx,
                connected_tx,
            );
            gateway::inbound::spawn(
                cfg.clone(),
                journal.clone(),
                streams.clone(),
                link.clone(),
                inbound_rx,
                connected_rx,
            );
            gateway::http::serve(gateway::http::GatewayState {
                cfg,
                journal,
                streams,
                link,
            })
            .await
        }
        Command::Relay => {
            let log = std::sync::Arc::new(relay::eventlog::EventLog::open(&cfg.eventlog_path).await?);
            let devices = std::sync::Arc::new(relay::devices::DeviceRegistry::from_env()?);
            relay::retention::spawn(log.clone(), cfg.retention);
            relay::ws::serve(cfg, log, devices).await
        }
    }
}

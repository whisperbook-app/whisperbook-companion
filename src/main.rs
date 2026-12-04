use clap::{Parser, Subcommand};
use whisperbook_companion::{Config, Host};

#[derive(Parser)]
#[command(version, about = "Whisperbook Companion v2.0.0 HTTPS execution host")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Serve durable Contracts v2.0 jobs over HTTPS (TLS mandatory except explicit loopback tests).
    Serve {
        #[arg(long)]
        config: std::path::PathBuf,
        #[arg(long)]
        http_loopback: bool,
        /// Enable the opt-in blind E2EE sync plane (`/v2/sync/{vault_id}`).
        #[arg(long)]
        enable_sync: bool,
        /// Enable optional LAN mDNS advertisement (`_whisperbook._tcp.local.`).
        #[arg(long)]
        enable_mdns: bool,
    },
    /// Create a one-time pairing invite (with SPKI fingerprint, optional pairing URI and QR code).
    Invite {
        #[arg(long)]
        config: std::path::PathBuf,
        #[arg(long)]
        client: String,
        /// Public HTTPS endpoint URL (e.g. `https://192.168.1.40:9443`) to build a `whisperbook://pair?...` URI.
        #[arg(long)]
        endpoint: Option<String>,
        /// Render a scannable UTF-8 QR code alongside the JSON output (and print to stderr).
        #[arg(long)]
        qr: bool,
    },
    /// Revoke a paired client: drop its bearer token, sync vaults, and delete its created books.
    Revoke {
        #[arg(long)]
        config: std::path::PathBuf,
        #[arg(long)]
        client: String,
    },
    /// Run a warm processor C library worker over stdin/stdout via `libloading`.
    Worker {
        #[arg(long)]
        library: std::path::PathBuf,
        /// Symbol prefix matching `^wb_[a-z]+$`.
        #[arg(long)]
        prefix: String,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    match Cli::parse().command {
        Command::Serve {
            config,
            http_loopback,
            enable_sync,
            enable_mdns,
        } => {
            let mut config: Config = serde_json::from_slice(&std::fs::read(config)?)?;
            if enable_sync {
                config.sync.enabled = true;
            }
            if enable_mdns {
                config.discovery.enabled = true;
            }
            let host = Host::open(config)?;
            host.serve(http_loopback).await?;
        }
        Command::Invite {
            config,
            client,
            endpoint,
            qr,
        } => {
            let config: Config = serde_json::from_slice(&std::fs::read(config)?)?;
            let invite =
                whisperbook_companion::create_invite(&config, &client, endpoint.as_deref(), qr)?;
            if qr && let Some(ascii) = invite["qr_ascii"].as_str() {
                eprintln!("{ascii}");
            }
            println!("{}", serde_json::to_string(&invite)?);
        }
        Command::Revoke { config, client } => {
            let config: Config = serde_json::from_slice(&std::fs::read(config)?)?;
            println!(
                "{}",
                serde_json::to_string(&whisperbook_companion::revoke_client(&config, &client)?)?
            );
        }
        Command::Worker { library, prefix } => {
            whisperbook_companion::worker::run(&library, &prefix)?;
        }
    }
    Ok(())
}

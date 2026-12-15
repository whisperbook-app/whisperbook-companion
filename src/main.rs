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
    /// Manage pinned model packs in this Companion host's CAS (ADR 0030).
    Pack {
        #[command(subcommand)]
        action: PackCommand,
    },
}

#[derive(Subcommand)]
enum PackCommand {
    /// List all catalog packs and whether each is installed on this Companion host.
    List {
        #[arg(long)]
        config: std::path::PathBuf,
    },
    /// Download and verify a pinned `direct_url` pack from the host's catalog into CAS.
    Install {
        #[arg(long)]
        config: std::path::PathBuf,
        pack_id: String,
        /// Explicitly accept non-permissive or gated pack licenses when required.
        #[arg(long)]
        accept_license: bool,
    },
    /// Import a catalog pack from a local directory (and optional voices directory) into CAS.
    Import {
        #[arg(long)]
        config: std::path::PathBuf,
        pack_id: String,
        path: std::path::PathBuf,
        #[arg(long)]
        voices: Option<std::path::PathBuf>,
        /// Explicitly accept non-permissive or gated pack licenses when required.
        #[arg(long)]
        accept_license: bool,
    },
    /// Remove an installed pack (refuses if referenced by active executions).
    Remove {
        #[arg(long)]
        config: std::path::PathBuf,
        pack_id: String,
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
        Command::Pack { action } => match action {
            PackCommand::List { config } => {
                let cfg: Config = serde_json::from_slice(&std::fs::read(config)?)?;
                let view = whisperbook_companion::packs::list_packs(&cfg)?;
                println!("{}", serde_json::to_string_pretty(&view)?);
            }
            PackCommand::Install {
                config,
                pack_id,
                accept_license,
            } => {
                let cfg: Config = serde_json::from_slice(&std::fs::read(config)?)?;
                let receipt = whisperbook_companion::packs::install_pack(
                    &cfg,
                    &pack_id,
                    accept_license,
                    true,
                )
                .await?;
                println!("{}", serde_json::to_string_pretty(&receipt)?);
            }
            PackCommand::Import {
                config,
                pack_id,
                path,
                voices,
                accept_license,
            } => {
                let cfg: Config = serde_json::from_slice(&std::fs::read(config)?)?;
                let receipt = whisperbook_companion::packs::import_pack(
                    &cfg,
                    &pack_id,
                    &path,
                    voices.as_deref(),
                    accept_license,
                )?;
                println!("{}", serde_json::to_string_pretty(&receipt)?);
            }
            PackCommand::Remove { config, pack_id } => {
                let cfg: Config = serde_json::from_slice(&std::fs::read(config)?)?;
                let res = whisperbook_companion::packs::remove_pack_cli(&cfg, &pack_id)?;
                println!("{}", serde_json::to_string_pretty(&res)?);
            }
        },
    }
    Ok(())
}

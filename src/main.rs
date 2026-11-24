use clap::{Parser, Subcommand};
use whisperbook_companion::{Config, Host};

#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Serve durable jobs; TLS is mandatory except explicit loopback tests.
    Serve {
        #[arg(long)]
        config: std::path::PathBuf,
        #[arg(long)]
        http_loopback: bool,
    },
    /// Create a one-time pairing invite for one phone; works while `serve` runs.
    Invite {
        #[arg(long)]
        config: std::path::PathBuf,
        #[arg(long)]
        client: String,
    },
    /// Revoke a paired phone: drop its token and delete the books it created;
    /// works while `serve` runs.
    Revoke {
        #[arg(long)]
        config: std::path::PathBuf,
        #[arg(long)]
        client: String,
    },
    /// Serve a processor's C library over stdin/stdout, loaded once.
    Worker {
        #[arg(long)]
        library: std::path::PathBuf,
        /// Symbol prefix, matching ^wb_[a-z]+$.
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
        } => {
            let config: Config = serde_json::from_slice(&std::fs::read(config)?)?;
            let host = Host::open(config)?;
            host.serve(http_loopback).await?;
        }
        Command::Invite { config, client } => {
            let config: Config = serde_json::from_slice(&std::fs::read(config)?)?;
            println!(
                "{}",
                serde_json::to_string(&whisperbook_companion::create_invite(&config, &client)?)?
            );
        }
        Command::Revoke { config, client } => {
            let config: Config = serde_json::from_slice(&std::fs::read(config)?)?;
            println!(
                "{}",
                serde_json::to_string(&whisperbook_companion::revoke_client(&config, &client)?)?
            );
        }
        Command::Worker { library, prefix } => {
            whisperbook_companion::worker::run(&library, &prefix)?
        }
    }
    Ok(())
}

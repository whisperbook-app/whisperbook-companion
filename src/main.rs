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
    }
    Ok(())
}

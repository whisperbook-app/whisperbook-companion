//! Host configuration and validation for Whisperbook Companion v2.0.0 (ADR 0028).

use crate::telemetry::TelemetryConfig;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use whisperbook_wire::ArtifactRef;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_bind")]
    pub bind: SocketAddr,
    pub data_dir: PathBuf,
    #[serde(default)]
    pub tls_cert: Option<PathBuf>,
    #[serde(default)]
    pub tls_key: Option<PathBuf>,
    #[serde(default)]
    pub clients: Vec<Client>,
    #[serde(default)]
    pub pairing_token: Option<String>,
    #[serde(default)]
    pub pairing_book_ids: Vec<String>,
    #[serde(default)]
    pub modules: Vec<Module>,
    #[serde(default = "default_workers")]
    pub workers: usize,
    #[serde(default = "default_lease")]
    pub lease_seconds: u64,
    #[serde(default = "default_attempts")]
    pub max_attempts: u32,
    #[serde(default = "default_bytes")]
    pub max_artifact_bytes: usize,
    #[serde(default = "default_events")]
    pub retained_events: usize,
    /// Executable run as `worker` for `library` modules; defaults to `current_exe()`.
    #[serde(default)]
    pub worker_binary: Option<PathBuf>,
    /// Idle timeout (seconds) after which warm `library` workers are reaped to free model RAM.
    #[serde(default = "default_idle_timeout")]
    pub idle_timeout_seconds: u64,
    /// Optional URL base path prefix for reverse proxies (e.g. `"/whisperbook"`).
    #[serde(default)]
    pub base_path: Option<String>,
    /// Whether paired clients may create and delete their own books.
    #[serde(default)]
    pub client_books: bool,
    #[serde(default = "default_max_books")]
    pub max_books_per_client: usize,
    #[serde(default = "default_max_client_bytes")]
    pub max_bytes_per_client: u64,
    /// Extra DNS names and IP addresses for the self-signed development certificate.
    #[serde(default)]
    pub dev_cert_names: Vec<String>,
    /// Seconds a finished job and its files are kept if never collected.
    #[serde(default = "default_job_retention")]
    pub job_retention_seconds: u64,
    /// Seconds an unreferenced upload survives before GC.
    #[serde(default = "default_upload_grace")]
    pub upload_grace_seconds: u64,
    /// Opt-in blind E2EE multi-device sync plane (OFF by default per ADR 0028).
    #[serde(default)]
    pub sync: SyncConfig,
    /// Opt-in LAN mDNS / DNS-SD advertisement (`_whisperbook._tcp.local.`).
    #[serde(default)]
    pub discovery: DiscoveryConfig,
    /// Content-free logs and metrics to an OTLP/HTTP(S) collector; off when absent.
    #[serde(default)]
    pub telemetry: Option<TelemetryConfig>,
    /// Pinned catalog Model Library & opt-in remote management settings (ADR 0030).
    #[serde(default)]
    pub packs: PacksConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PacksConfig {
    /// Allow paired clients to trigger catalog-ID-only `POST /v2/packs/{id}/install` and `DELETE /v2/packs/{id}` (OFF by default per ADR 0030).
    #[serde(default)]
    pub allow_remote_management: bool,
    /// Hard disk cap (bytes) across all unique pack objects stored under `data_dir/packs/objects/`.
    #[serde(default = "default_max_pack_bytes")]
    pub max_disk_bytes: u64,
    /// Optional directory containing additional or override pinned pack catalog `*.json` manifests.
    #[serde(default)]
    pub catalog_dir: Option<PathBuf>,
}

impl Default for PacksConfig {
    fn default() -> Self {
        Self {
            allow_remote_management: false,
            max_disk_bytes: default_max_pack_bytes(),
            catalog_dir: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_max_vaults")]
    pub max_vaults_per_client: usize,
    #[serde(default = "default_max_delta_bytes")]
    pub max_delta_bytes: usize,
    #[serde(default = "default_max_vault_bytes")]
    pub max_vault_bytes: u64,
    #[serde(default = "default_max_deltas_per_vault")]
    pub max_deltas_per_vault: usize,
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_vaults_per_client: default_max_vaults(),
            max_delta_bytes: default_max_delta_bytes(),
            max_vault_bytes: default_max_vault_bytes(),
            max_deltas_per_vault: default_max_deltas_per_vault(),
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub instance_name: Option<String>,
}

fn default_bind() -> SocketAddr {
    "127.0.0.1:9443".parse().unwrap()
}
fn default_workers() -> usize {
    4
}
fn default_lease() -> u64 {
    30
}
fn default_attempts() -> u32 {
    3
}
fn default_bytes() -> usize {
    64 * 1024 * 1024
}
fn default_events() -> usize {
    1000
}
fn default_idle_timeout() -> u64 {
    600
}
fn default_max_books() -> usize {
    64
}
fn default_max_client_bytes() -> u64 {
    4 * 1024 * 1024 * 1024
}
fn default_job_retention() -> u64 {
    24 * 60 * 60
}
fn default_upload_grace() -> u64 {
    10 * 60
}
fn default_max_vaults() -> usize {
    16
}
fn default_max_delta_bytes() -> usize {
    512 * 1024
}
fn default_max_vault_bytes() -> u64 {
    64 * 1024 * 1024
}
fn default_max_deltas_per_vault() -> usize {
    100_000
}
fn default_max_pack_bytes() -> u64 {
    4 * 1024 * 1024 * 1024
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Client {
    pub client_id: String,
    pub token: String,
    pub book_ids: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Module {
    pub adapter_id: String,
    #[serde(default = "default_version")]
    pub adapter_version: String,
    pub binary: PathBuf,
    #[serde(default)]
    pub args: Vec<String>,
    pub operations: Vec<String>,
    #[serde(default)]
    pub kind: ModuleKind,
    #[serde(default)]
    pub library: Option<PathBuf>,
    #[serde(default)]
    pub symbol_prefix: Option<String>,
    #[serde(default)]
    pub store: Option<PathBuf>,
    #[serde(default = "default_max_workers")]
    pub max_workers: usize,
    #[serde(default)]
    pub resident_assets: Vec<ArtifactRef>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModuleKind {
    #[default]
    Command,
    Library,
}

impl ModuleKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            ModuleKind::Command => "command",
            ModuleKind::Library => "library",
        }
    }
}

fn default_version() -> String {
    env!("CARGO_PKG_VERSION").into()
}
fn default_max_workers() -> usize {
    1
}

pub(crate) fn valid_client_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
}

pub(crate) fn valid_book_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

pub(crate) fn valid_vault_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub(crate) fn normalized_base_path(raw: Option<&str>) -> Result<Option<String>, String> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() || trimmed == "/" {
        return Ok(None);
    }
    if !trimmed.starts_with('/') || trimmed.contains("..") || trimmed.contains(' ') {
        return Err("base_path must start with '/' and contain no '..' or spaces".into());
    }
    Ok(Some(trimmed.to_owned()))
}

pub(crate) fn validate_config(config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    if config.workers == 0
        || config.workers > 64
        || config.lease_seconds < 2
        || config.max_attempts == 0
        || config.retained_events == 0
        || config.max_artifact_bytes == 0
    {
        return Err("invalid host limits".into());
    }
    if config.packs.max_disk_bytes == 0 {
        return Err("packs.max_disk_bytes must be greater than 0".into());
    }
    if let Some(dir) = &config.packs.catalog_dir
        && !dir.is_dir()
    {
        return Err(format!(
            "packs.catalog_dir {} must be an existing directory",
            dir.display()
        )
        .into());
    }
    let _ = normalized_base_path(config.base_path.as_deref())?;
    let mut ids = HashSet::new();
    let mut tokens = HashSet::new();
    for c in &config.clients {
        if !valid_client_id(&c.client_id)
            || c.token.len() < 16
            || !ids.insert(c.client_id.clone())
            || !tokens.insert(c.token.clone())
        {
            return Err(
                "clients need unique IDs of 1..64 characters from [A-Za-z0-9._-] and tokens of at least 16 characters".into(),
            );
        }
    }
    if config.pairing_token.as_ref().is_some_and(|v| v.len() < 16) {
        return Err("pairing token must be at least 16 characters".into());
    }
    let mut adapters = HashSet::new();
    for m in &config.modules {
        if !m.binary.is_absolute() || !m.binary.is_file() || !adapters.insert(m.adapter_id.clone())
        {
            return Err(
                "module binaries must be existing absolute paths with unique adapter IDs".into(),
            );
        }
        if !(1..=8).contains(&m.max_workers) {
            return Err("module max_workers must be between 1 and 8".into());
        }
        match m.kind {
            ModuleKind::Command => {
                if m.library.is_some() || m.symbol_prefix.is_some() || !m.resident_assets.is_empty()
                {
                    return Err(
                        "library, symbol_prefix, and resident_assets require module kind \"library\"".into(),
                    );
                }
            }
            ModuleKind::Library => {
                if !m
                    .library
                    .as_ref()
                    .is_some_and(|l| l.is_absolute() && l.is_file())
                    || !m
                        .symbol_prefix
                        .as_deref()
                        .is_some_and(crate::worker::valid_prefix)
                    || !m.store.as_ref().is_some_and(|s| s.is_dir())
                {
                    return Err(
                        "library modules need an absolute existing library file, symbol_prefix ^wb_[a-z]+$, and existing store directory".into(),
                    );
                }
                if !valid_client_id(&m.adapter_id) {
                    return Err(
                        "library module adapter_id must be 1..64 characters from [A-Za-z0-9._-]"
                            .into(),
                    );
                }
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileIdentity {
    pub len: u64,
    pub mtime_ns: i128,
    #[cfg(unix)]
    pub dev: u64,
    #[cfg(unix)]
    pub ino: u64,
}

pub(crate) fn file_identity(path: &Path) -> std::io::Result<FileIdentity> {
    let meta = fs::metadata(path)?;
    let mtime_ns = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos() as i128);
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(FileIdentity {
            len: meta.len(),
            mtime_ns,
            dev: meta.dev(),
            ino: meta.ino(),
        })
    }
    #[cfg(not(unix))]
    {
        Ok(FileIdentity {
            len: meta.len(),
            mtime_ns,
        })
    }
}

pub(crate) fn module_files(m: &Module) -> Vec<PathBuf> {
    match (m.kind, &m.library) {
        (ModuleKind::Library, Some(library)) => vec![library.clone()],
        _ => std::iter::once(m.binary.clone())
            .chain(m.args.iter().map(PathBuf::from).filter(|p| p.is_file()))
            .collect(),
    }
}

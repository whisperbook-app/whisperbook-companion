//! Pinned catalog Model Library & opt-in remote pack management for Whisperbook Companion (ADR 0030).
//!
//! Security & integrity invariants:
//! - Clients pass ONLY a `pack_id` from the host's pinned catalog — NEVER arbitrary URLs (zero SSRF).
//! - Remote mutation (`POST /v2/packs/{id}/install`, `DELETE /v2/packs/{id}`) is OFF by default
//!   (`config.packs.allow_remote_management = false`).
//! - Every downloaded or imported file streams directly to disk while computing SHA-256 and
//!   enforcing exact `byte_length`, commits atomically as read-only (`0o400`) under
//!   `data_dir/packs/objects/{sha256}` (isolated from execution GC, on the same filesystem as
//!   `data_dir/attempts/` for O(1) hard-linking), and respects `config.packs.max_disk_bytes`.
//! - Removal refuses packs referenced by active (non-terminal) executions and reference-counts
//!   shared blobs across installed packs.

use crate::Host;
use crate::config::{Config, PacksConfig};
use crate::db::{FINISHED_SQL, ensure_private_dir, now_secs, open_ledger};
use crate::error::{ApiError, bad, conflict, internal, not_found};
use crate::store::atomic_file;
use axum::{
    Extension, Json,
    body::Bytes,
    extract::{Path as AxumPath, State},
    http::StatusCode,
};
use http_body_util::{BodyExt, Empty};
use hyper::header::{AUTHORIZATION, HOST, LOCATION, USER_AGENT};
use hyper::{Method, Request as HyperRequest};
use hyper_util::rt::TokioIo;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use whisperbook_wire::ArtifactRef;

const EMBEDDED_MANIFESTS: &[&str] = &[
    include_str!("../packs/supertonic3-int8-2026-05-11.json"),
    include_str!("../packs/phonon-31m-en-q8-2026-10-20.json"),
    include_str!("../packs/phonon-40m-fr-q8-2026-10-20.json"),
];

const MAX_REDIRECTS: usize = 5;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const READ_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PackDistribution {
    DirectUrl,
    LocalImport,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PackFile {
    pub role: String,
    pub filename: String,
    #[serde(default)]
    pub source_filename: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    pub artifact: ArtifactRef,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PackManifest {
    pub pack_id: String,
    #[serde(default = "default_adapter_id")]
    pub adapter_id: String,
    #[serde(default)]
    pub module: String,
    pub engine_id: String,
    pub profile_id: String,
    #[serde(default)]
    pub runtime: String,
    #[serde(default)]
    pub runtime_version: String,
    pub title: String,
    #[serde(default)]
    pub description: String,
    pub license: String,
    #[serde(default)]
    pub license_url: Option<String>,
    #[serde(default)]
    pub requires_acceptance: bool,
    #[serde(default = "default_true")]
    pub commercial_use: bool,
    #[serde(default = "default_distribution")]
    pub distribution: PackDistribution,
    #[serde(default)]
    pub sample_rate: Option<u32>,
    #[serde(default)]
    pub languages: Vec<String>,
    #[serde(default)]
    pub preset_ids: Vec<String>,
    pub files: Vec<PackFile>,
    /// True only when loaded from the host-configured `packs.catalog_dir` (permits loopback HTTP test fixtures).
    #[serde(skip)]
    from_catalog_dir: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct InstalledReceipt {
    pub pack_id: String,
    pub adapter_id: String,
    pub profile_id: String,
    pub installed_at: u64,
    pub source: String,
    pub total_bytes: u64,
    pub assets: Vec<ArtifactRef>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PackStatus {
    pub pack_id: String,
    pub adapter_id: String,
    pub engine_id: String,
    pub profile_id: String,
    pub title: String,
    pub description: String,
    pub languages: Vec<String>,
    pub license: String,
    pub license_url: Option<String>,
    pub requires_acceptance: bool,
    pub commercial_use: bool,
    pub distribution: PackDistribution,
    pub total_bytes: u64,
    pub assets_count: usize,
    pub installed: bool,
    pub installed_at: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PackCatalogView {
    pub remote_management_enabled: bool,
    pub used_bytes: u64,
    pub max_disk_bytes: u64,
    pub packs: Vec<PackStatus>,
}

fn default_adapter_id() -> String {
    "whisperbook-voice".to_owned()
}
fn default_true() -> bool {
    true
}
fn default_distribution() -> PackDistribution {
    PackDistribution::DirectUrl
}

pub(crate) fn valid_pack_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && !id.contains("..")
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub(crate) fn packs_root(data_dir: &Path) -> PathBuf {
    data_dir.join("packs")
}

pub(crate) fn packs_objects_dir(data_dir: &Path) -> PathBuf {
    packs_root(data_dir).join("objects")
}

fn packs_installed_dir(data_dir: &Path) -> PathBuf {
    packs_root(data_dir).join("installed")
}

fn receipt_path(data_dir: &Path, pack_id: &str) -> PathBuf {
    packs_installed_dir(data_dir).join(format!("{pack_id}.json"))
}

fn ensure_pack_dirs(data_dir: &Path) -> Result<(), ApiError> {
    ensure_private_dir(data_dir).map_err(internal)?;
    ensure_private_dir(&packs_root(data_dir)).map_err(internal)?;
    ensure_private_dir(&packs_objects_dir(data_dir)).map_err(internal)?;
    ensure_private_dir(&packs_installed_dir(data_dir)).map_err(internal)?;
    Ok(())
}

impl PackManifest {
    pub fn total_bytes(&self) -> u64 {
        self.files
            .iter()
            .fold(0u64, |acc, f| acc.saturating_add(f.artifact.byte_length))
    }

    pub fn artifacts(&self) -> Vec<ArtifactRef> {
        self.files.iter().map(|f| f.artifact.clone()).collect()
    }

    fn validate(&self) -> Result<(), ApiError> {
        if !valid_pack_id(&self.pack_id) {
            return Err(bad(
                "invalid_pack_manifest",
                format!("Invalid pack_id '{}'", self.pack_id),
            ));
        }
        if self.files.is_empty() {
            return Err(bad(
                "invalid_pack_manifest",
                format!("Pack '{}' must declare at least one file", self.pack_id),
            ));
        }
        let mut seen = HashSet::new();
        for f in &self.files {
            f.artifact.validate_format().map_err(|e| {
                bad(
                    "invalid_pack_manifest",
                    format!("Pack '{}' file '{}': {e}", self.pack_id, f.filename),
                )
            })?;
            if !seen.insert(f.artifact.sha256.clone()) {
                return Err(bad(
                    "invalid_pack_manifest",
                    format!(
                        "Pack '{}' has duplicate sha256 {}",
                        self.pack_id, f.artifact.sha256
                    ),
                ));
            }
            if self.distribution == PackDistribution::DirectUrl {
                let url = f.url.as_deref().ok_or_else(|| {
                    bad(
                        "invalid_pack_manifest",
                        format!(
                            "Direct-URL pack '{}' file '{}' is missing url",
                            self.pack_id, f.filename
                        ),
                    )
                })?;
                let parsed = ParsedUrl::parse(url, self.from_catalog_dir)?;
                if !parsed.https && !self.from_catalog_dir {
                    return Err(bad(
                        "invalid_pack_manifest",
                        format!("Pack '{}' URL must use https://", self.pack_id),
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Load the pinned pack catalog (embedded defaults + optional `packs.catalog_dir` overrides).
pub fn load_catalog(packs_cfg: &PacksConfig) -> Result<BTreeMap<String, PackManifest>, ApiError> {
    let mut map = BTreeMap::new();
    for raw in EMBEDDED_MANIFESTS {
        let mut manifest: PackManifest = serde_json::from_str(raw)
            .map_err(|e| internal(format!("Invalid embedded pack manifest: {e}")))?;
        manifest.from_catalog_dir = false;
        manifest.validate()?;
        map.insert(manifest.pack_id.clone(), manifest);
    }
    if let Some(dir) = &packs_cfg.catalog_dir {
        let mut paths = Vec::new();
        for entry in fs::read_dir(dir).map_err(internal)? {
            let path = entry.map_err(internal)?.path();
            if path.extension().and_then(|s| s.to_str()) == Some("json") && path.is_file() {
                paths.push(path);
            }
        }
        paths.sort();
        for path in paths {
            let bytes = fs::read(&path).map_err(internal)?;
            let mut manifest: PackManifest = serde_json::from_slice(&bytes).map_err(|e| {
                bad(
                    "invalid_pack_manifest",
                    format!("Invalid pack manifest {}: {e}", path.display()),
                )
            })?;
            manifest.from_catalog_dir = true;
            manifest.validate()?;
            map.insert(manifest.pack_id.clone(), manifest);
        }
    }
    Ok(map)
}

fn read_verified_receipt(data_dir: &Path, pack_id: &str) -> Option<InstalledReceipt> {
    let path = receipt_path(data_dir, pack_id);
    let bytes = fs::read(path).ok()?;
    let receipt: InstalledReceipt = serde_json::from_slice(&bytes).ok()?;
    if receipt.pack_id != pack_id || receipt.assets.is_empty() {
        return None;
    }
    let objects_dir = packs_objects_dir(data_dir);
    for asset in &receipt.assets {
        let meta = fs::symlink_metadata(objects_dir.join(&asset.sha256)).ok()?;
        if !meta.file_type().is_file() || meta.len() != asset.byte_length {
            return None;
        }
    }
    Some(receipt)
}

fn all_installed_receipts(data_dir: &Path) -> Vec<InstalledReceipt> {
    let dir = packs_installed_dir(data_dir);
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut receipts = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        if let Some(receipt) = read_verified_receipt(data_dir, stem) {
            receipts.push(receipt);
        }
    }
    receipts.sort_by(|a, b| a.pack_id.cmp(&b.pack_id));
    receipts
}

/// Unique bytes currently held in `data_dir/packs/objects/`.
pub fn used_pack_bytes(data_dir: &Path) -> u64 {
    let dir = packs_objects_dir(data_dir);
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let path = entry.path();
        if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.len() == 64 && n.bytes().all(|b| b.is_ascii_hexdigit()))
            && let Ok(meta) = fs::symlink_metadata(&path)
            && meta.file_type().is_file()
        {
            total = total.saturating_add(meta.len());
        }
    }
    total
}

/// Return all installed pack assets grouped by `adapter_id`.
pub(crate) fn installed_assets_by_adapter(data_dir: &Path) -> HashMap<String, Vec<ArtifactRef>> {
    let mut by_adapter: HashMap<String, Vec<ArtifactRef>> = HashMap::new();
    let mut seen: HashMap<String, HashSet<String>> = HashMap::new();
    for receipt in all_installed_receipts(data_dir) {
        let entry = by_adapter.entry(receipt.adapter_id.clone()).or_default();
        let hashes = seen.entry(receipt.adapter_id).or_default();
        for asset in receipt.assets {
            if hashes.insert(asset.sha256.clone()) {
                entry.push(asset);
            }
        }
    }
    by_adapter
}

fn check_disk_budget(config: &Config, manifest: &PackManifest) -> Result<(), ApiError> {
    let objects_dir = packs_objects_dir(&config.data_dir);
    let current = used_pack_bytes(&config.data_dir);
    let mut additional = 0u64;
    for f in &manifest.files {
        let obj = objects_dir.join(&f.artifact.sha256);
        let present = fs::symlink_metadata(&obj)
            .ok()
            .is_some_and(|m| m.file_type().is_file() && m.len() == f.artifact.byte_length);
        if !present {
            additional = additional.saturating_add(f.artifact.byte_length);
        }
    }
    let projected = current.saturating_add(additional);
    if projected > config.packs.max_disk_bytes {
        return Err(ApiError {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            code: "resource_exhausted",
            message: format!(
                "Installing '{}' requires {} bytes total (cap: {} bytes)",
                manifest.pack_id, projected, config.packs.max_disk_bytes
            ),
            retryable: false,
        });
    }
    Ok(())
}

/// List all catalog packs and their installation status on this Companion host.
pub fn list_packs(config: &Config) -> Result<PackCatalogView, ApiError> {
    let catalog = load_catalog(&config.packs)?;
    let mut packs = Vec::with_capacity(catalog.len());
    for manifest in catalog.values() {
        let receipt = read_verified_receipt(&config.data_dir, &manifest.pack_id);
        packs.push(PackStatus {
            pack_id: manifest.pack_id.clone(),
            adapter_id: manifest.adapter_id.clone(),
            engine_id: manifest.engine_id.clone(),
            profile_id: manifest.profile_id.clone(),
            title: manifest.title.clone(),
            description: manifest.description.clone(),
            languages: manifest.languages.clone(),
            license: manifest.license.clone(),
            license_url: manifest.license_url.clone(),
            requires_acceptance: manifest.requires_acceptance,
            commercial_use: manifest.commercial_use,
            distribution: manifest.distribution,
            total_bytes: manifest.total_bytes(),
            assets_count: manifest.files.len(),
            installed: receipt.is_some(),
            installed_at: receipt.map(|r| r.installed_at),
        });
    }
    Ok(PackCatalogView {
        remote_management_enabled: config.packs.allow_remote_management,
        used_bytes: used_pack_bytes(&config.data_dir),
        max_disk_bytes: config.packs.max_disk_bytes,
        packs,
    })
}

fn verify_existing_object(path: &Path, expected: &ArtifactRef) -> bool {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    if !meta.file_type().is_file() || meta.len() != expected.byte_length {
        return false;
    }
    crate::store::hash_file(path)
        .ok()
        .is_some_and(|(len, sha)| len == expected.byte_length && sha == expected.sha256)
}

fn finalize_object(tmp: &Path, dest: &Path) -> Result<(), ApiError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(tmp, fs::Permissions::from_mode(0o400)).map_err(internal)?;
    }
    if let Err(e) = fs::rename(tmp, dest) {
        let _ = fs::remove_file(tmp);
        return Err(internal(e));
    }
    if let Some(parent) = dest.parent() {
        let _ = fs::File::open(parent).and_then(|f| f.sync_all());
    }
    Ok(())
}

fn write_receipt(
    data_dir: &Path,
    manifest: &PackManifest,
    source: &str,
) -> Result<InstalledReceipt, ApiError> {
    let receipt = InstalledReceipt {
        pack_id: manifest.pack_id.clone(),
        adapter_id: manifest.adapter_id.clone(),
        profile_id: manifest.profile_id.clone(),
        installed_at: now_secs(),
        source: source.to_owned(),
        total_bytes: manifest.total_bytes(),
        assets: manifest.artifacts(),
    };
    let bytes = serde_json::to_vec_pretty(&receipt).map_err(internal)?;
    atomic_file(&receipt_path(data_dir, &manifest.pack_id), &bytes)?;
    Ok(receipt)
}

/// Import a catalog pack from a local directory (and optional secondary voices directory) into CAS.
/// Verifies every file against its exact pinned SHA-256 and `byte_length`. Never makes network calls.
pub fn import_pack(
    config: &Config,
    pack_id: &str,
    source_dir: &Path,
    voices_dir: Option<&Path>,
    accept_license: bool,
) -> Result<InstalledReceipt, ApiError> {
    let catalog = load_catalog(&config.packs)?;
    let manifest = catalog
        .get(pack_id)
        .ok_or_else(|| not_found("pack_not_found", format!("Unknown pack '{pack_id}'")))?;
    if manifest.requires_acceptance && !accept_license {
        return Err(bad(
            "license_acceptance_required",
            format!(
                "Pack '{}' requires explicit acceptance of {} (pass --accept-license)",
                manifest.pack_id, manifest.license
            ),
        ));
    }
    ensure_pack_dirs(&config.data_dir)?;
    check_disk_budget(config, manifest)?;

    let objects_dir = packs_objects_dir(&config.data_dir);
    for file in &manifest.files {
        let dest = objects_dir.join(&file.artifact.sha256);
        if verify_existing_object(&dest, &file.artifact) {
            continue;
        }
        let candidates: Vec<PathBuf> = [
            Some(source_dir.join(&file.filename)),
            file.source_filename.as_ref().map(|sf| source_dir.join(sf)),
            voices_dir.map(|vd| vd.join(&file.filename)),
            voices_dir.and_then(|vd| file.source_filename.as_ref().map(|sf| vd.join(sf))),
        ]
        .into_iter()
        .flatten()
        .collect();
        let src = candidates
            .into_iter()
            .find(|p| p.is_file())
            .ok_or_else(|| {
                bad(
                    "missing_pack_file",
                    format!(
                        "Missing file '{}' for pack '{}' in {}",
                        file.filename,
                        manifest.pack_id,
                        source_dir.display()
                    ),
                )
            })?;
        let resolved = fs::canonicalize(&src).map_err(internal)?;
        let tmp = objects_dir.join(format!(
            "{}.tmp-{}",
            file.artifact.sha256,
            uuid::Uuid::new_v4()
        ));
        let copy_result = (|| -> Result<(u64, String), ApiError> {
            let mut input = fs::File::open(&resolved).map_err(internal)?;
            let mut output = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp)
                .map_err(internal)?;
            let mut hasher = Sha256::new();
            let mut buf = [0u8; 64 * 1024];
            let mut total = 0u64;
            loop {
                let n = input.read(&mut buf).map_err(internal)?;
                if n == 0 {
                    break;
                }
                total = total.saturating_add(n as u64);
                if total > file.artifact.byte_length {
                    return Err(bad(
                        "artifact_integrity",
                        format!(
                            "File '{}' exceeds expected {} bytes",
                            file.filename, file.artifact.byte_length
                        ),
                    ));
                }
                hasher.update(&buf[..n]);
                output.write_all(&buf[..n]).map_err(internal)?;
            }
            output.sync_all().map_err(internal)?;
            Ok((total, hex::encode(hasher.finalize())))
        })();
        let (len, sha) = match copy_result {
            Ok(pair) => pair,
            Err(e) => {
                let _ = fs::remove_file(&tmp);
                return Err(e);
            }
        };
        if len != file.artifact.byte_length || sha != file.artifact.sha256 {
            let _ = fs::remove_file(&tmp);
            return Err(bad(
                "artifact_integrity",
                format!(
                    "Pack '{}' file '{}' failed SHA-256 or length verification (expected {} bytes / {}, got {} bytes / {})",
                    manifest.pack_id,
                    file.filename,
                    file.artifact.byte_length,
                    file.artifact.sha256,
                    len,
                    sha
                ),
            ));
        }
        finalize_object(&tmp, &dest)?;
    }
    write_receipt(&config.data_dir, manifest, "local_import")
}

/// Download & install a pinned `direct_url` catalog pack into Companion's CAS.
/// Never accepts client-supplied URLs; downloads ONLY from the host's pinned manifest URLs.
pub async fn install_pack(
    config: &Config,
    pack_id: &str,
    accept_license: bool,
    allow_hf_token_env: bool,
) -> Result<InstalledReceipt, ApiError> {
    let catalog = load_catalog(&config.packs)?;
    let manifest = catalog
        .get(pack_id)
        .ok_or_else(|| not_found("pack_not_found", format!("Unknown pack '{pack_id}'")))?
        .clone();
    if manifest.distribution != PackDistribution::DirectUrl {
        return Err(bad(
            "local_import_required",
            format!(
                "Pack '{}' requires local_import (gated or non-commercial weights); use `whisperbook-companion pack import {} <dir>`",
                manifest.pack_id, manifest.pack_id
            ),
        ));
    }
    if manifest.requires_acceptance && !accept_license {
        return Err(bad(
            "license_acceptance_required",
            format!(
                "Pack '{}' requires explicit acceptance of {}",
                manifest.pack_id, manifest.license
            ),
        ));
    }
    ensure_pack_dirs(&config.data_dir)?;
    check_disk_budget(config, &manifest)?;

    let hf_token = if allow_hf_token_env {
        std::env::var("HF_TOKEN").ok().filter(|v| !v.is_empty())
    } else {
        None
    };

    let objects_dir = packs_objects_dir(&config.data_dir);
    for file in &manifest.files {
        let dest = objects_dir.join(&file.artifact.sha256);
        let dest_check = dest.clone();
        let expected_check = file.artifact.clone();
        let already_valid = tokio::task::spawn_blocking(move || {
            verify_existing_object(&dest_check, &expected_check)
        })
        .await
        .map_err(internal)?;
        if already_valid {
            continue;
        }
        let url = file.url.as_deref().ok_or_else(|| {
            bad(
                "invalid_pack_manifest",
                format!(
                    "Pack '{}' file '{}' missing url",
                    manifest.pack_id, file.filename
                ),
            )
        })?;
        download_verified_object(
            url,
            &dest,
            &file.artifact,
            manifest.from_catalog_dir,
            hf_token.as_deref(),
        )
        .await?;
    }

    write_receipt(&config.data_dir, &manifest, "direct_url")
}

/// Check if any non-terminal execution in SQLite references any asset or profile of `receipt`.
pub(crate) fn pack_has_active_executions(
    db: &Connection,
    receipt: &InstalledReceipt,
) -> Result<bool, ApiError> {
    let pack_hashes: HashSet<&str> = receipt.assets.iter().map(|a| a.sha256.as_str()).collect();
    let sql = format!("SELECT request FROM executions WHERE status NOT IN {FINISHED_SQL}");
    let mut stmt = db.prepare(&sql).map_err(internal)?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(internal)?;
    for row in rows {
        let raw = row.map_err(internal)?;
        let Ok(req) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        if req["execution_profile"]["profile_id"].as_str() == Some(receipt.profile_id.as_str()) {
            return Ok(true);
        }
        if let Some(assets) = req["execution_profile"]["model_assets"].as_array()
            && assets.iter().any(|a| {
                a["sha256"]
                    .as_str()
                    .is_some_and(|h| pack_hashes.contains(h))
            })
        {
            return Ok(true);
        }
        if let Some(inputs) = req["input_artifacts"].as_array()
            && inputs.iter().any(|a| {
                a["sha256"]
                    .as_str()
                    .is_some_and(|h| pack_hashes.contains(h))
            })
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn gc_unreferenced_pack_objects(data_dir: &Path) {
    let mut referenced = HashSet::new();
    for receipt in all_installed_receipts(data_dir) {
        for asset in receipt.assets {
            referenced.insert(asset.sha256);
        }
    }
    let dir = packs_objects_dir(data_dir);
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.len() == 64
            && name.bytes().all(|b| b.is_ascii_hexdigit())
            && !referenced.contains(name)
        {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
            }
            let _ = fs::remove_file(&path);
        }
    }
}

/// Remove an installed pack if no active executions reference it, and GC unshared blobs.
pub fn remove_pack_with_db(
    config: &Config,
    pack_id: &str,
    db: Option<&Connection>,
) -> Result<Value, ApiError> {
    if !valid_pack_id(pack_id) {
        return Err(bad(
            "invalid_pack_id",
            format!("Invalid pack_id '{pack_id}'"),
        ));
    }
    let receipt = read_verified_receipt(&config.data_dir, pack_id).ok_or_else(|| {
        not_found(
            "pack_not_installed",
            format!("Pack '{pack_id}' is not installed"),
        )
    })?;
    if let Some(conn) = db
        && pack_has_active_executions(conn, &receipt)?
    {
        return Err(conflict(
            "pack_in_use",
            format!("Pack '{pack_id}' is referenced by active executions"),
        ));
    }
    let rpath = receipt_path(&config.data_dir, pack_id);
    if rpath.exists() {
        fs::remove_file(&rpath).map_err(internal)?;
    }
    gc_unreferenced_pack_objects(&config.data_dir);
    Ok(json!({
        "removed": true,
        "pack_id": pack_id,
        "used_bytes": used_pack_bytes(&config.data_dir),
    }))
}

/// Standalone CLI removal: opens `data_dir/ledger.sqlite3` if present to check active executions.
pub fn remove_pack_cli(config: &Config, pack_id: &str) -> Result<Value, ApiError> {
    let ledger = config.data_dir.join("ledger.sqlite3");
    if ledger.is_file() {
        let conn = open_ledger(&ledger).map_err(internal)?;
        remove_pack_with_db(config, pack_id, Some(&conn))
    } else {
        remove_pack_with_db(config, pack_id, None)
    }
}

// ---------------------------------------------------------------------------
// Streaming HTTPS / loopback-HTTP fetcher (reuses hyper + tokio-rustls + webpki-roots)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ParsedUrl {
    https: bool,
    host: String,
    port: u16,
    authority: String,
    path_and_query: String,
}

impl ParsedUrl {
    fn parse(url: &str, allow_loopback_http: bool) -> Result<Self, ApiError> {
        let (https, rest) = if let Some(r) = url.strip_prefix("https://") {
            (true, r)
        } else if let Some(r) = url.strip_prefix("http://") {
            (false, r)
        } else {
            return Err(bad(
                "invalid_pack_url",
                format!("Unsupported URL scheme in pack manifest: {url}"),
            ));
        };
        let (authority_raw, path_raw) = match rest.find('/') {
            Some(idx) => (&rest[..idx], &rest[idx..]),
            None => (rest, "/"),
        };
        if authority_raw.is_empty() || authority_raw.contains('@') {
            return Err(bad("invalid_pack_url", "Invalid authority in pack URL"));
        }
        let default_port = if https { 443 } else { 80 };
        let (host, port) = if let Some(stripped) = authority_raw.strip_prefix('[') {
            let (h, tail) = stripped
                .split_once(']')
                .ok_or_else(|| bad("invalid_pack_url", "Unclosed IPv6 host"))?;
            let p = if let Some(p_str) = tail.strip_prefix(':') {
                p_str
                    .parse::<u16>()
                    .map_err(|_| bad("invalid_pack_url", "Invalid port"))?
            } else if tail.is_empty() {
                default_port
            } else {
                return Err(bad("invalid_pack_url", "Invalid IPv6 authority"));
            };
            (h.to_owned(), p)
        } else if let Some((h, p_str)) = authority_raw.rsplit_once(':') {
            let p = p_str
                .parse::<u16>()
                .map_err(|_| bad("invalid_pack_url", "Invalid port"))?;
            (h.to_owned(), p)
        } else {
            (authority_raw.to_owned(), default_port)
        };
        if host.is_empty() {
            return Err(bad("invalid_pack_url", "Empty host in pack URL"));
        }
        if !https {
            let loopback = host == "127.0.0.1" || host == "::1" || host == "localhost";
            if !allow_loopback_http || !loopback {
                return Err(bad(
                    "invalid_pack_url",
                    "Plain HTTP is forbidden for pack downloads (https:// required)",
                ));
            }
        }
        let authority = if port == default_port {
            if host.contains(':') {
                format!("[{host}]")
            } else {
                host.clone()
            }
        } else if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        Ok(Self {
            https,
            host,
            port,
            authority,
            path_and_query: path_raw.to_owned(),
        })
    }

    fn resolve_redirect(
        &self,
        location: &str,
        allow_loopback_http: bool,
    ) -> Result<Self, ApiError> {
        if location.starts_with("https://") || location.starts_with("http://") {
            let next = Self::parse(location, allow_loopback_http)?;
            if self.https && !next.https {
                return Err(bad(
                    "invalid_pack_url",
                    "Refusing redirect downgrade from https:// to http://",
                ));
            }
            return Ok(next);
        }
        if location.starts_with('/') {
            let mut next = self.clone();
            next.path_and_query = location.to_owned();
            return Ok(next);
        }
        Err(bad(
            "invalid_pack_url",
            format!("Unsupported relative redirect location '{location}'"),
        ))
    }
}

fn tls_client_config() -> Arc<rustls::ClientConfig> {
    static CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let _ = rustls::crypto::ring::default_provider().install_default();
            let mut roots = rustls::RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            Arc::new(
                rustls::ClientConfig::builder()
                    .with_root_certificates(roots)
                    .with_no_client_auth(),
            )
        })
        .clone()
}

async fn download_verified_object(
    initial_url: &str,
    dest: &Path,
    expected: &ArtifactRef,
    allow_loopback_http: bool,
    hf_token: Option<&str>,
) -> Result<(), ApiError> {
    let mut current = ParsedUrl::parse(initial_url, allow_loopback_http)?;
    let mut redirects = 0usize;

    loop {
        let tcp = tokio::time::timeout(
            CONNECT_TIMEOUT,
            tokio::net::TcpStream::connect((current.host.as_str(), current.port)),
        )
        .await
        .map_err(|_| {
            bad(
                "download_failed",
                format!("Timed out connecting to {}", current.host),
            )
        })?
        .map_err(|e| {
            bad(
                "download_failed",
                format!("Connect {} failed: {e}", current.host),
            )
        })?;

        let mut req_builder = HyperRequest::builder()
            .method(Method::GET)
            .uri(&current.path_and_query)
            .header(HOST, &current.authority)
            .header(
                USER_AGENT,
                concat!("whisperbook-companion/", env!("CARGO_PKG_VERSION")),
            );
        if current.https
            && current.host.eq_ignore_ascii_case("huggingface.co")
            && let Some(token) = hf_token
        {
            req_builder = req_builder.header(AUTHORIZATION, format!("Bearer {token}"));
        }
        let req = req_builder.body(Empty::<Bytes>::new()).map_err(internal)?;

        let mut resp = if current.https {
            let connector = tokio_rustls::TlsConnector::from(tls_client_config());
            let server_name = rustls::pki_types::ServerName::try_from(current.host.clone())
                .map_err(|_| bad("invalid_pack_url", "Invalid TLS server name"))?;
            let tls = tokio::time::timeout(CONNECT_TIMEOUT, connector.connect(server_name, tcp))
                .await
                .map_err(|_| bad("download_failed", "TLS handshake timed out"))?
                .map_err(|e| bad("download_failed", format!("TLS handshake failed: {e}")))?;
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
                .await
                .map_err(|e| bad("download_failed", format!("HTTP handshake failed: {e}")))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            tokio::time::timeout(READ_TIMEOUT, sender.send_request(req))
                .await
                .map_err(|_| bad("download_failed", "HTTP response header timed out"))?
                .map_err(|e| bad("download_failed", format!("HTTP request failed: {e}")))?
        } else {
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
                .await
                .map_err(|e| bad("download_failed", format!("HTTP handshake failed: {e}")))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            tokio::time::timeout(READ_TIMEOUT, sender.send_request(req))
                .await
                .map_err(|_| bad("download_failed", "HTTP response header timed out"))?
                .map_err(|e| bad("download_failed", format!("HTTP request failed: {e}")))?
        };

        let status = resp.status();
        if matches!(
            status,
            StatusCode::MOVED_PERMANENTLY
                | StatusCode::FOUND
                | StatusCode::SEE_OTHER
                | StatusCode::TEMPORARY_REDIRECT
                | StatusCode::PERMANENT_REDIRECT
        ) {
            if redirects >= MAX_REDIRECTS {
                return Err(bad("download_failed", "Too many HTTP redirects"));
            }
            let location = resp
                .headers()
                .get(LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| bad("download_failed", "Redirect missing Location header"))?;
            current = current.resolve_redirect(location, allow_loopback_http)?;
            redirects += 1;
            continue;
        }
        if !status.is_success() {
            return Err(bad(
                "download_failed",
                format!(
                    "Upstream returned HTTP {} for {}",
                    status.as_u16(),
                    current.path_and_query
                ),
            ));
        }

        let tmp = dest.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
        let mut out = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .await
            .map_err(internal)?;
        let mut hasher = Sha256::new();
        let mut written = 0u64;
        let body = resp.body_mut();

        while let Some(frame_res) = tokio::time::timeout(READ_TIMEOUT, body.frame())
            .await
            .map_err(|_| {
                let _ = fs::remove_file(&tmp);
                bad("download_failed", "Timed out reading download stream")
            })?
        {
            let frame = match frame_res {
                Ok(f) => f,
                Err(e) => {
                    let _ = fs::remove_file(&tmp);
                    return Err(bad(
                        "download_failed",
                        format!("Download stream error: {e}"),
                    ));
                }
            };
            if let Some(chunk) = frame.data_ref() {
                written = written.saturating_add(chunk.len() as u64);
                if written > expected.byte_length {
                    drop(out);
                    let _ = fs::remove_file(&tmp);
                    return Err(bad(
                        "artifact_integrity",
                        format!(
                            "Downloaded object exceeds pinned byte_length {}",
                            expected.byte_length
                        ),
                    ));
                }
                hasher.update(chunk);
                if let Err(e) = out.write_all(chunk).await {
                    drop(out);
                    let _ = fs::remove_file(&tmp);
                    return Err(internal(e));
                }
            }
        }
        if let Err(e) = out.sync_all().await {
            drop(out);
            let _ = fs::remove_file(&tmp);
            return Err(internal(e));
        }
        drop(out);

        let actual_sha = hex::encode(hasher.finalize());
        if written != expected.byte_length || actual_sha != expected.sha256 {
            let _ = fs::remove_file(&tmp);
            return Err(bad(
                "artifact_integrity",
                format!(
                    "Downloaded object digest/length mismatch (expected {} bytes / {}, got {} bytes / {})",
                    expected.byte_length, expected.sha256, written, actual_sha
                ),
            ));
        }

        let tmp_fin = tmp.clone();
        let dest_fin = dest.to_path_buf();
        tokio::task::spawn_blocking(move || finalize_object(&tmp_fin, &dest_fin))
            .await
            .map_err(internal)??;
        return Ok(());
    }
}

// ---------------------------------------------------------------------------
// Authenticated `/v2/packs` HTTP handlers (remote mutations OFF by default)
// ---------------------------------------------------------------------------

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteInstallRequest {
    #[serde(default)]
    accept_license: bool,
}

fn remote_management_denied() -> ApiError {
    ApiError {
        status: StatusCode::FORBIDDEN,
        code: "remote_management_disabled",
        message: "Remote pack management is disabled on this Companion host (set packs.allow_remote_management = true to enable)".into(),
        retryable: false,
    }
}

/// `GET /v2/packs` — always readable by authenticated clients so Android can inspect Companion's library.
pub(crate) async fn http_list_packs(
    State(host): State<Host>,
    Extension(_client): Extension<crate::config::Client>,
) -> Result<Json<PackCatalogView>, ApiError> {
    let config = host.inner.config.clone();
    let view = tokio::task::spawn_blocking(move || list_packs(&config))
        .await
        .map_err(internal)??;
    Ok(Json(view))
}

/// `POST /v2/packs/{pack_id}/install` — opt-in catalog-ID-only download/install (zero URLs accepted).
pub(crate) async fn http_install_pack(
    State(host): State<Host>,
    AxumPath(pack_id): AxumPath<String>,
    Extension(_client): Extension<crate::config::Client>,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    if !host.inner.config.packs.allow_remote_management {
        return Err(remote_management_denied());
    }
    if !valid_pack_id(&pack_id) {
        return Err(bad(
            "invalid_pack_id",
            format!("Invalid pack_id '{pack_id}'"),
        ));
    }
    let req: RemoteInstallRequest = if body.is_empty() {
        RemoteInstallRequest::default()
    } else {
        whisperbook_wire::from_slice_strict(&body)
            .map_err(|e| bad("invalid_input", e.to_string()))?
    };

    let _guard = host.inner.pack_op.lock().await;
    // Never forward host HF_TOKEN on remote client requests.
    let receipt = install_pack(&host.inner.config, &pack_id, req.accept_license, false).await?;
    host.refresh_pack_assets();
    Ok(Json(json!({
        "installed": true,
        "receipt": receipt,
        "used_bytes": used_pack_bytes(&host.inner.config.data_dir),
    })))
}

/// `DELETE /v2/packs/{pack_id}` — opt-in pack removal (refuses active executions, ref-counts shared blobs).
pub(crate) async fn http_remove_pack(
    State(host): State<Host>,
    AxumPath(pack_id): AxumPath<String>,
    Extension(_client): Extension<crate::config::Client>,
) -> Result<Json<Value>, ApiError> {
    if !host.inner.config.packs.allow_remote_management {
        return Err(remote_management_denied());
    }
    let _guard = host.inner.pack_op.lock().await;
    let config = host.inner.config.clone();
    let pid = pack_id.clone();
    let result = host
        .with_db_async(move |db| remove_pack_with_db(&config, &pid, Some(db)))
        .await?;
    host.refresh_pack_assets();
    Ok(Json(result))
}

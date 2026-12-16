//! Whisperbook Companion v2.0.0 — High-Throughput HTTPS Execution Host & Opt-In Blind E2EE Sync (ADR 0028).
//!
//! Pure-protocol host boundary (ADR 0023): depends ONLY on `whisperbook-wire` and hosts arbitrary
//! Contracts v2.0 processors via CLI (`command`) or warm cross-platform `libloading` workers (`library`).

mod auth;
mod config;
mod db;
mod discovery;
mod error;
pub mod packs;
mod pool;
mod qr;
mod routes;
mod scheduler;
mod store;
mod sync;
mod telemetry;
mod tls;
pub mod worker;

pub use auth::{create_invite, revoke_client};
pub use config::{Client, Config, DiscoveryConfig, Module, ModuleKind, PacksConfig, SyncConfig};
pub use error::ApiError;
pub use telemetry::TelemetryConfig;
pub use whisperbook_wire::ArtifactRef;

use crate::auth::PairThrottle;
use crate::config::{FileIdentity, file_identity, module_files, validate_config};
use crate::db::{ensure_private_dir, now_secs, open_ledger};
use crate::discovery::DiscoveryHandle;
use crate::error::{bad, internal};
use crate::pool::WorkerPool;
use crate::scheduler::WALL_LIMIT;
use crate::store::hash_file;
use crate::telemetry::Telemetry;
use crate::tls::{ensure_tls_files, spawn_cert_reloader};
use fs2::FileExt;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::process::Command;
use tokio::sync::{Notify, broadcast};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct Host {
    pub(crate) inner: Arc<Inner>,
}

pub(crate) struct Inner {
    pub(crate) config: Config,
    pub(crate) db: Mutex<Connection>,
    pub(crate) capabilities: Mutex<Vec<Value>>,
    pub(crate) pack_assets: Mutex<HashMap<String, Vec<ArtifactRef>>>,
    pub(crate) pack_op: tokio::sync::Mutex<()>,
    pub(crate) pools: HashMap<String, WorkerPool>,
    pub(crate) wall_limit: Mutex<Duration>,
    pub(crate) idle_timeout: Mutex<Duration>,
    pub(crate) module_files: HashMap<String, Vec<(PathBuf, FileIdentity)>>,
    pub(crate) telemetry: Option<Telemetry>,
    pub(crate) pair_throttle: Mutex<PairThrottle>,
    pub(crate) work_notify: Arc<Notify>,
    pub(crate) gc_notify: Arc<Notify>,
    pub(crate) event_bus: Mutex<HashMap<String, broadcast::Sender<u64>>>,
    pub(crate) active_cancels: Mutex<HashMap<String, CancellationToken>>,
    // Declared last so SQLite closes before host.lock is released.
    _lock: HostLock,
}

struct HostLock(fs::File);

impl Drop for HostLock {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.0);
    }
}

#[cfg(unix)]
fn nearest_device(path: &Path) -> std::io::Result<u64> {
    use std::os::unix::fs::MetadataExt;
    let mut path = if path.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        path.to_path_buf()
    };
    loop {
        match path.metadata() {
            Ok(meta) => return Ok(meta.dev()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && path.pop() => {
                if path.as_os_str().is_empty() {
                    path = PathBuf::from(".");
                }
            }
            Err(e) => return Err(e),
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

impl Host {
    /// Open or initialize a Whisperbook Companion v2.0.0 host directory, verify resident assets,
    /// initialize the normalized SQLite ledger, and recover any in-flight attempts from prior runs.
    pub fn open(config: Config) -> Result<Self, Box<dyn std::error::Error>> {
        validate_config(&config)?;

        #[cfg(unix)]
        let data_device = if config.modules.iter().any(|m| m.kind == ModuleKind::Library) {
            Some(nearest_device(&config.data_dir)?)
        } else {
            None
        };

        for m in &config.modules {
            if m.kind != ModuleKind::Library {
                continue;
            }
            let store = m.store.as_ref().unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if Some(store.metadata()?.dev()) != data_device {
                    return Err(format!(
                        "{}: store must be on the same filesystem as data_dir so model assets can be hard-linked",
                        m.adapter_id
                    )
                    .into());
                }
            }
            let mut seen = HashSet::new();
            for asset in &m.resident_assets {
                asset.validate_format()?;
                if !seen.insert(asset.sha256.clone()) {
                    return Err(format!("{}: duplicate resident asset", m.adapter_id).into());
                }
                let path = store.join("objects").join(&asset.sha256);
                let meta = fs::symlink_metadata(&path).ok();
                #[cfg(unix)]
                if let Some(meta) = &meta {
                    use std::os::unix::fs::MetadataExt;
                    if meta.file_type().is_file() && meta.mode() & 0o222 != 0 {
                        return Err(format!(
                            "{}: resident asset {} is writable; run chmod a-w {}",
                            m.adapter_id,
                            asset.sha256,
                            path.display()
                        )
                        .into());
                    }
                    if meta.dev() != data_device.unwrap_or(meta.dev()) {
                        return Err(format!(
                            "{}: resident asset {} is not on the filesystem of data_dir",
                            m.adapter_id, asset.sha256
                        )
                        .into());
                    }
                }
                let verified = meta
                    .filter(|meta| meta.file_type().is_file() && meta.len() == asset.byte_length)
                    .and_then(|_| hash_file(&path).ok())
                    .is_some_and(|(length, sha)| {
                        length == asset.byte_length && sha == asset.sha256
                    });
                if !verified {
                    return Err(format!(
                        "{}: resident asset {} is missing or does not match its length and digest",
                        m.adapter_id, asset.sha256
                    )
                    .into());
                }
            }
        }

        let work_notify = Arc::new(Notify::new());
        let mut pools = HashMap::new();
        if config.modules.iter().any(|m| m.kind == ModuleKind::Library) {
            let binary = match &config.worker_binary {
                Some(binary) => binary.clone(),
                None => std::env::current_exe()?,
            };
            if !binary.is_absolute() || !binary.is_file() {
                return Err("worker_binary must be an existing absolute path".into());
            }
            for m in &config.modules {
                if let (ModuleKind::Library, Some(library), Some(prefix)) =
                    (m.kind, &m.library, &m.symbol_prefix)
                {
                    pools.insert(
                        m.adapter_id.clone(),
                        WorkerPool::new(
                            m,
                            binary.clone(),
                            library.clone(),
                            prefix.clone(),
                            &config.data_dir.join("attempts"),
                            packs::packs_objects_dir(&config.data_dir),
                            work_notify.clone(),
                        ),
                    );
                }
            }
        }

        ensure_private_dir(&config.data_dir)?;
        let lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(config.data_dir.join("host.lock"))?;
        lock.try_lock_exclusive()
            .map_err(|_| "another host owns this data directory")?;
        let lock = HostLock(lock);

        for m in config
            .modules
            .iter()
            .filter(|m| m.kind == ModuleKind::Library)
        {
            let (Some(store), Some(asset)) = (&m.store, m.resident_assets.first()) else {
                continue;
            };
            let probe = config.data_dir.join("host.linkcheck");
            let _ = fs::remove_file(&probe);
            let linked = fs::hard_link(store.join("objects").join(&asset.sha256), &probe);
            let _ = fs::remove_file(&probe);
            if let Err(e) = linked {
                return Err(format!(
                    "{}: cannot hard-link from store into data_dir ({e})",
                    m.adapter_id
                )
                .into());
            }
        }

        fs::create_dir_all(config.data_dir.join("objects"))?;
        fs::create_dir_all(config.data_dir.join("attempts"))?;

        let worker_stores: Vec<String> = config
            .modules
            .iter()
            .filter(|m| m.kind == ModuleKind::Library)
            .map(|m| format!("{}-worker-", m.adapter_id))
            .collect();
        if !worker_stores.is_empty() {
            for entry in fs::read_dir(config.data_dir.join("attempts"))?.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if worker_stores.iter().any(|p| name.starts_with(p.as_str())) {
                    let _ = fs::remove_dir_all(entry.path());
                }
            }
        }

        let db = open_ledger(&config.data_dir.join("ledger.sqlite3"))?;
        let mut files = HashMap::new();
        for m in &config.modules {
            let identities = module_files(m)
                .into_iter()
                .map(|path| file_identity(&path).map(|id| (path, id)))
                .collect::<Result<Vec<_>, _>>()?;
            files.insert(m.adapter_id.clone(), identities);
        }

        let telemetry = match &config.telemetry {
            Some(t) => Some(Telemetry::open(t, &config.data_dir)?),
            None => None,
        };
        let idle_timeout = Duration::from_secs(config.idle_timeout_seconds);
        let initial_pack_assets = packs::installed_assets_by_adapter(&config.data_dir);

        let host = Self {
            inner: Arc::new(Inner {
                config,
                db: Mutex::new(db),
                capabilities: Mutex::new(Vec::new()),
                pack_assets: Mutex::new(initial_pack_assets),
                pack_op: tokio::sync::Mutex::new(()),
                pools,
                wall_limit: Mutex::new(WALL_LIMIT),
                idle_timeout: Mutex::new(idle_timeout),
                module_files: files,
                telemetry,
                pair_throttle: Mutex::new(PairThrottle::default()),
                work_notify,
                gc_notify: Arc::new(Notify::new()),
                event_bus: Mutex::new(HashMap::new()),
                active_cancels: Mutex::new(HashMap::new()),
                _lock: lock,
            }),
        };
        host.recover()?;
        Ok(host)
    }

    pub(crate) fn with_db<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, ApiError>,
    ) -> Result<T, ApiError> {
        let mut guard = self.inner.db.lock().unwrap();
        f(&mut guard)
    }

    /// Execute a SQLite transaction on Tokio's blocking pool so async worker threads never stall.
    pub(crate) async fn with_db_async<T, F>(&self, f: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T, ApiError> + Send + 'static,
    {
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = inner.db.lock().unwrap();
            f(&mut guard)
        })
        .await
        .map_err(internal)?
    }

    /// Probe every configured module's `describe` command and verify Contracts v2.0 identity & operations.
    pub async fn load_capabilities(&self) -> Result<(), ApiError> {
        let mut values = Vec::new();
        for m in &self.inner.config.modules {
            let output = tokio::time::timeout(
                Duration::from_secs(10),
                Command::new(&m.binary)
                    .args(&m.args)
                    .arg("describe")
                    .output(),
            )
            .await
            .map_err(|_| bad("module_timeout", "Module describe timed out"))?
            .map_err(internal)?;

            if !output.status.success() {
                return Err(bad(
                    "module_unavailable",
                    format!("{} describe failed", m.adapter_id),
                ));
            }
            let description: Value =
                whisperbook_wire::from_slice_strict(&output.stdout).map_err(|_| {
                    bad(
                        "module_protocol",
                        "describe must return one strict JSON capability document",
                    )
                })?;

            if description["adapter_id"] != m.adapter_id
                || description["adapter_version"] != m.adapter_version
                || !description["wire_version"]
                    .as_str()
                    .is_some_and(whisperbook_wire::is_compatible_wire_version)
            {
                return Err(bad(
                    "module_protocol",
                    format!(
                        "{}: describe identity/wire_version must match Contracts v2.0 startup config",
                        m.adapter_id
                    ),
                ));
            }
            let operations = description["operations"].as_array().ok_or_else(|| {
                bad(
                    "module_protocol",
                    "Module describe operations must be an array",
                )
            })?;
            for allowed in &m.operations {
                if !operations.iter().any(|op| {
                    op["operation_id"] == *allowed
                        && op["operation_versions"].as_array().is_some_and(|v| {
                            v.contains(&json!(whisperbook_wire::OPERATION_VERSION))
                        })
                }) {
                    return Err(bad(
                        "unsupported",
                        format!(
                            "Configured v2 operation {allowed} is not advertised by {}",
                            m.adapter_id
                        ),
                    ));
                }
            }
            values.push(json!({
                "adapter_id": m.adapter_id,
                "adapter_version": m.adapter_version,
                "allowed_operations": m.operations,
                "kind": m.kind.as_str(),
                "resident_model_assets": m.resident_assets,
                "description": description,
            }));
        }
        *self.inner.capabilities.lock().unwrap() = values;
        self.refresh_pack_assets();
        Ok(())
    }

    /// Re-scan installed packs under `data_dir/packs/` and refresh cached resident assets.
    pub(crate) fn refresh_pack_assets(&self) {
        let updated = packs::installed_assets_by_adapter(&self.inner.config.data_dir);
        *self.inner.pack_assets.lock().unwrap() = updated;
    }

    /// Combined static `module.resident_assets` + dynamically installed pack assets for `adapter_id`.
    pub(crate) fn effective_resident_assets(&self, adapter_id: &str) -> Vec<ArtifactRef> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        if let Some(m) = self
            .inner
            .config
            .modules
            .iter()
            .find(|m| m.adapter_id == adapter_id)
        {
            for asset in &m.resident_assets {
                if seen.insert(asset.sha256.clone()) {
                    out.push(asset.clone());
                }
            }
        }
        if let Some(pack_list) = self.inner.pack_assets.lock().unwrap().get(adapter_id) {
            for asset in pack_list {
                if seen.insert(asset.sha256.clone()) {
                    out.push(asset.clone());
                }
            }
        }
        out
    }

    /// Resolve the on-disk path of a resident model asset (static module store or Companion pack CAS).
    pub(crate) fn resident_object_path(&self, module: &Module, sha256: &str) -> Option<PathBuf> {
        if module.resident_assets.iter().any(|a| a.sha256 == sha256)
            && let Some(store) = &module.store
        {
            return Some(store.join("objects").join(sha256));
        }
        let pack_obj = packs::packs_objects_dir(&self.inner.config.data_dir).join(sha256);
        pack_obj.is_file().then_some(pack_obj)
    }

    /// Serve HTTPS (or loopback HTTP for tests), graceful `SIGTERM`+`SIGINT`, TLS cert hot-reload,
    /// optional LAN mDNS discovery, and event-driven background workers.
    pub async fn serve(self, http_loopback: bool) -> Result<(), Box<dyn std::error::Error>> {
        if http_loopback && !self.inner.config.bind.ip().is_loopback() {
            return Err("unencrypted HTTP is restricted to explicit loopback testing".into());
        }
        self.load_capabilities().await?;
        let _ = self.run_gc_sweep(now_secs()).await;
        let workers = self.start_workers();
        let bind = self.inner.config.bind;

        let mut reloader: Option<tokio::task::JoinHandle<()>> = None;
        let discovery: Option<DiscoveryHandle>;

        if http_loopback {
            discovery = if self.inner.config.discovery.enabled {
                Some(DiscoveryHandle::start(&self.inner.config, None)?)
            } else {
                None
            };
            eprintln!("TEST HTTP listening on {bind}");
            let listener = tokio::net::TcpListener::bind(bind).await?;
            axum::serve(
                listener,
                self.router()
                    .into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(shutdown_signal())
            .await?;
        } else {
            let _ = rustls::crypto::ring::default_provider().install_default();
            let (cert, key, fps) = ensure_tls_files(&self.inner.config)?;
            let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(&cert, &key).await?;
            reloader = Some(spawn_cert_reloader(
                tls.clone(),
                cert,
                key,
                Duration::from_secs(30),
            ));
            discovery = if self.inner.config.discovery.enabled {
                Some(DiscoveryHandle::start(
                    &self.inner.config,
                    Some(&fps.spki_sha256),
                )?)
            } else {
                None
            };
            eprintln!("HTTPS listening on {bind}");
            let handle = axum_server::Handle::new();
            let stop = handle.clone();
            tokio::spawn(async move {
                shutdown_signal().await;
                stop.graceful_shutdown(Some(Duration::from_secs(3)));
            });
            axum_server::bind_rustls(bind, tls)
                .handle(handle)
                .serve(
                    self.router()
                        .into_make_service_with_connect_info::<SocketAddr>(),
                )
                .await?;
        }

        if let Some(d) = discovery {
            d.shutdown();
        }
        if let Some(r) = reloader {
            r.abort();
            let _ = r.await;
        }
        for worker in workers {
            worker.abort();
            let _ = worker.await;
        }
        Ok(())
    }
}

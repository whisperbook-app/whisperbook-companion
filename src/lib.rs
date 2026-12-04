mod pool;
mod strict_json;
mod telemetry;
pub mod worker;
use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{ConnectInfo, FromRequestParts, Path, Query, State},
    http::{HeaderMap, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use fs2::FileExt;
use pool::WorkerPool;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs,
    io::Write,
    net::{IpAddr, SocketAddr},
    os::unix::fs::MetadataExt,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
pub use telemetry::TelemetryConfig;
use telemetry::{
    Attributes, Component, ErrorCode, Host as TelemetryHost, Name, OperationId, Record, Severity,
    Telemetry, Version,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::Command,
};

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
    /// The executable run as `worker` for `library` modules; defaults to this one.
    #[serde(default)]
    pub worker_binary: Option<PathBuf>,
    /// Whether paired clients may create and delete their own books.
    #[serde(default)]
    pub client_books: bool,
    #[serde(default = "default_max_books")]
    pub max_books_per_client: usize,
    #[serde(default = "default_max_client_bytes")]
    pub max_bytes_per_client: u64,
    /// Extra DNS names and IP addresses for the self-signed development
    /// certificate, so a phone can reach this host by its LAN name or address.
    #[serde(default)]
    pub dev_cert_names: Vec<String>,
    /// Seconds a finished job and its files are kept when the phone never
    /// collects it (`DELETE /v1/executions/ID`).
    #[serde(default = "default_job_retention")]
    pub job_retention_seconds: u64,
    /// Seconds an upload that no job uses yet is kept, so it survives until
    /// the job that needs it is submitted.
    #[serde(default = "default_upload_grace")]
    pub upload_grace_seconds: u64,
    /// Content-free logs and metrics to an OTLP/HTTP collector; off when absent.
    #[serde(default)]
    pub telemetry: Option<TelemetryConfig>,
}
fn default_job_retention() -> u64 {
    24 * 60 * 60
}
fn default_upload_grace() -> u64 {
    10 * 60
}
fn default_max_books() -> usize {
    64
}
fn default_max_client_bytes() -> u64 {
    4 * 1024 * 1024 * 1024
}
fn default_bind() -> SocketAddr {
    "127.0.0.1:9443".parse().unwrap()
}
fn default_workers() -> usize {
    2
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
    /// `library` only: the processor's C library, loaded by worker processes.
    #[serde(default)]
    pub library: Option<PathBuf>,
    /// `library` only: the C symbol prefix, `^wb_[a-z]+$`.
    #[serde(default)]
    pub symbol_prefix: Option<String>,
    /// `library`: the module's host store directory.
    #[serde(default)]
    pub store: Option<PathBuf>,
    /// `library`: how many worker processes may run at once, 1 to 8.
    #[serde(default = "default_max_workers")]
    pub max_workers: usize,
    /// `library`: model files the module keeps in `<store>/objects/<sha256>`.
    /// Jobs may name them in `model_assets` without a client grant; each is
    /// hard-linked into the attempt and never copied, imported or granted.
    #[serde(default)]
    pub resident_assets: Vec<ArtifactRef>,
}
/// How the host runs a module's jobs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModuleKind {
    /// One `binary execute --store ATTEMPT` process per job.
    #[default]
    Command,
    /// Jobs share warm `worker` processes that keep `library` loaded.
    Library,
}
impl ModuleKind {
    fn as_str(self) -> &'static str {
        match self {
            ModuleKind::Command => "command",
            ModuleKind::Library => "library",
        }
    }
}
fn default_version() -> String {
    "0.1.0".into()
}
fn default_max_workers() -> usize {
    1
}
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, Hash)]
#[serde(deny_unknown_fields)]
pub struct ArtifactRef {
    pub schema_id: String,
    pub schema_version: u32,
    pub sha256: String,
    pub media_type: String,
    pub byte_length: u64,
}
impl ArtifactRef {
    fn validate(&self) -> Result<(), ApiError> {
        if !self
            .schema_id
            .strip_prefix("whisperbook.")
            .is_some_and(|s| {
                !s.is_empty()
                    && s.as_bytes()[0].is_ascii_lowercase()
                    && s.bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            })
            // Any integer version from 1 up: Companion does not interpret schemas.
            || self.schema_version == 0
            || self.media_type.is_empty()
            || !valid_hash(&self.sha256)
        {
            return Err(bad(
                "invalid_artifact_ref",
                "Invalid full artifact reference",
            ));
        }
        Ok(())
    }
}
fn valid_hash(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
#[derive(Clone)]
pub struct Host {
    inner: Arc<Inner>,
}
struct Inner {
    config: Config,
    db: Mutex<Connection>,
    capabilities: Mutex<Vec<Value>>,
    /// One worker pool per `library` module, by adapter ID. Each pool seat owns
    /// one attempt store, reused for every job it runs.
    pools: HashMap<String, WorkerPool>,
    /// The processor wall limit, `WALL_LIMIT` unless a test overrides it.
    wall_limit: Mutex<Duration>,
    /// Each module's processor files as they were at startup, by adapter ID.
    module_files: HashMap<String, Vec<(PathBuf, FileIdentity)>>,
    /// Present when `telemetry` is configured.
    telemetry: Option<Telemetry>,
    /// Bounded sliding-window failure throttle for unauthenticated `POST /v1/pair`.
    pair_throttle: Mutex<PairThrottle>,
    // Declared last so SQLite is closed before the directory lock is released.
    _lock: HostLock,
}
struct HostLock(fs::File);
/// What tells a file's bytes apart without reading them: replacing or
/// rewriting the file changes at least one field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    dev: u64,
    ino: u64,
    len: u64,
    mtime_ns: i128,
}
fn file_identity(path: &std::path::Path) -> std::io::Result<FileIdentity> {
    let meta = fs::metadata(path)?;
    Ok(FileIdentity {
        dev: meta.dev(),
        ino: meta.ino(),
        len: meta.len(),
        mtime_ns: meta.mtime() as i128 * 1_000_000_000 + meta.mtime_nsec() as i128,
    })
}
/// The files whose code a module's jobs run: a library module's library; a
/// command module's binary and every argument that names a file (a script).
fn module_files(m: &Module) -> Vec<PathBuf> {
    match (m.kind, &m.library) {
        (ModuleKind::Library, Some(library)) => vec![library.clone()],
        _ => std::iter::once(m.binary.clone())
            .chain(m.args.iter().map(PathBuf::from).filter(|p| p.is_file()))
            .collect(),
    }
}
impl Drop for HostLock {
    fn drop(&mut self) {
        // Closing alone leaves flock held while a concurrently forked child retains the
        // open file description before exec. Explicit unlock ends this host's ownership.
        let _ = FileExt::unlock(&self.0);
    }
}
#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}
impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for ApiError {}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(json!({"error":{"code":self.code,"message":self.message,"retryable":false}})),
        )
            .into_response()
    }
}
fn bad(code: &'static str, msg: impl Into<String>) -> ApiError {
    ApiError {
        status: StatusCode::BAD_REQUEST,
        code,
        message: msg.into(),
    }
}
fn conflict(code: &'static str, msg: impl Into<String>) -> ApiError {
    ApiError {
        status: StatusCode::CONFLICT,
        code,
        message: msg.into(),
    }
}
fn internal(e: impl std::fmt::Display) -> ApiError {
    ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        code: "internal",
        message: e.to_string(),
    }
}
/// A failure of the host itself (its disk, its links, its processes) on the job
/// path: the attempt fails `unavailable`, retryable, never `integrity_failure`,
/// which is kept for what the processor causes.
fn host_io(what: &str, e: impl std::fmt::Display) -> ApiError {
    ApiError {
        status: StatusCode::SERVICE_UNAVAILABLE,
        code: "unavailable",
        message: format!("{what}: {e}"),
    }
}
fn forbidden() -> ApiError {
    ApiError {
        status: StatusCode::FORBIDDEN,
        code: "forbidden",
        message: "Scope does not grant this resource".into(),
    }
}
fn rate_limited() -> ApiError {
    ApiError {
        status: StatusCode::TOO_MANY_REQUESTS,
        code: "rate_limited",
        message: "Too many failed pairing attempts; try again later".into(),
    }
}
const MAX_JSON_BODY_BYTES: usize = 1024 * 1024;
const PAIR_WINDOW: Duration = Duration::from_secs(60);
const PAIR_MAX_FAILURES_PER_IP: usize = 5;
const PAIR_MAX_FAILURES_GLOBAL: usize = 20;
const MAX_PAIR_TRACKED_IPS: usize = 1024;

#[derive(Default)]
struct PairThrottle {
    by_ip: HashMap<Option<IpAddr>, VecDeque<Instant>>,
    global: VecDeque<Instant>,
}

impl PairThrottle {
    fn prune_queue(q: &mut VecDeque<Instant>, cutoff: Instant) {
        while q.front().is_some_and(|&t| t <= cutoff) {
            q.pop_front();
        }
    }

    fn check_at(&mut self, ip: Option<IpAddr>, now: Instant) -> Result<(), ApiError> {
        let cutoff = now.checked_sub(PAIR_WINDOW);
        if let Some(cutoff) = cutoff {
            Self::prune_queue(&mut self.global, cutoff);
        }
        if self.global.len() >= PAIR_MAX_FAILURES_GLOBAL {
            return Err(rate_limited());
        }
        if let Some(entries) = self.by_ip.get_mut(&ip) {
            if let Some(cutoff) = cutoff {
                Self::prune_queue(entries, cutoff);
            }
            if entries.len() >= PAIR_MAX_FAILURES_PER_IP {
                return Err(rate_limited());
            }
            if entries.is_empty() {
                self.by_ip.remove(&ip);
            }
        }
        Ok(())
    }

    fn record_failure_at(&mut self, ip: Option<IpAddr>, now: Instant) {
        let cutoff = now.checked_sub(PAIR_WINDOW);
        if let Some(cutoff) = cutoff {
            Self::prune_queue(&mut self.global, cutoff);
        }
        self.global.push_back(now);

        if !self.by_ip.contains_key(&ip) && self.by_ip.len() >= MAX_PAIR_TRACKED_IPS {
            if let Some(cutoff) = cutoff {
                self.by_ip.retain(|_, q| {
                    Self::prune_queue(q, cutoff);
                    !q.is_empty()
                });
            }
            if self.by_ip.len() >= MAX_PAIR_TRACKED_IPS
                && let Some(oldest_key) = self
                    .by_ip
                    .iter()
                    .min_by_key(|(_, q)| q.back().copied())
                    .map(|(k, _)| *k)
            {
                self.by_ip.remove(&oldest_key);
            }
        }
        let entries = self.by_ip.entry(ip).or_default();
        if let Some(cutoff) = cutoff {
            Self::prune_queue(entries, cutoff);
        }
        entries.push_back(now);
    }
}

struct PeerIp(Option<IpAddr>);

impl<S> FromRequestParts<S> for PeerIp
where
    S: Send + Sync,
{
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Self(
            parts
                .extensions
                .get::<ConnectInfo<SocketAddr>>()
                .map(|ci| ci.0.ip()),
        ))
    }
}
fn book_deleting() -> ApiError {
    conflict("book_deleting", "The book is being deleted")
}
fn book_state(db: &Connection, client: &str, book: &str) -> Result<Option<String>, ApiError> {
    db.query_row(
        "SELECT state FROM client_books WHERE client=? AND book=?",
        params![client, book],
        |r| r.get(0),
    )
    .optional()
    .map_err(internal)
}
/// One-time rewrite of execution IDs to `"{client}/{id}"` in every table that
/// is keyed by execution, and of the attempt stores named after them.
fn migrate_execution_keys(db: &mut Connection, data_dir: &std::path::Path) -> Result<(), ApiError> {
    let done: Option<String> = db
        .query_row(
            "SELECT value FROM metadata WHERE key='execution_keys'",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?;
    if done.is_some() {
        return Ok(());
    }
    let tx = db.transaction().map_err(internal)?;
    // Longest first: a new key is longer than its old ID, so it can only equal
    // an old ID that has already been rewritten.
    let rows = {
        let mut stmt = tx
            .prepare("SELECT id,client,fence FROM executions ORDER BY length(id) DESC, id")
            .map_err(internal)?;
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, u64>(2)?,
            ))
        })
        .map_err(internal)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(internal)?
    };
    let mut seen: HashMap<String, &str> = HashMap::new();
    for (old, client, _) in &rows {
        if let Some(other) = seen.insert(exec_key(client, old), client) {
            return Err(internal(format!(
                "cannot namespace execution IDs: clients '{other}' and '{client}' would share the key '{}'; re-pair or rename one of them",
                exec_key(client, old)
            )));
        }
    }
    let mut renames = vec![];
    for (old, client, _) in &rows {
        let new = exec_key(client, old);
        for sql in [
            "UPDATE events SET execution=?1 WHERE execution=?2",
            "UPDATE commands SET execution=?1 WHERE execution=?2",
            "UPDATE executions SET id=?1 WHERE id=?2",
        ] {
            tx.execute(sql, params![new, old]).map_err(internal)?;
        }
        renames.push((old.clone(), new));
    }
    tx.execute(
        "INSERT OR REPLACE INTO metadata VALUES('execution_keys','1')",
        [],
    )
    .map_err(internal)?;
    tx.commit().map_err(internal)?;
    let attempts = data_dir.join("attempts");
    for ((old, new), (_, _, fence)) in renames.iter().zip(&rows) {
        let from = attempts.join(format!("{}-{fence}", digest(old.as_bytes())));
        if from.exists() {
            let _ = fs::rename(
                from,
                attempts.join(format!("{}-{fence}", digest(new.as_bytes()))),
            );
        }
    }
    Ok(())
}
/// Adds each grant's origin, `uploaded` (1 when a `PUT /v1/artifacts` created
/// it), to a ledger made before 0.2.5. Grants that existed before are marked
/// 0: the ledger cannot tell which were uploaded (events are trimmed and nested
/// outputs never appear in results), and counting outputs is what the storage
/// limit must not do. Idempotent; one transaction.
fn migrate_grant_origin(db: &mut Connection) -> Result<(), ApiError> {
    let tx = db.transaction().map_err(internal)?;
    let has_origin = {
        let mut stmt = tx.prepare("PRAGMA table_info(grants)").map_err(internal)?;
        let names = stmt
            .query_map([], |r| r.get::<_, String>(1))
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?;
        names.iter().any(|n| n == "uploaded")
    };
    if !has_origin {
        tx.execute_batch("ALTER TABLE grants ADD COLUMN uploaded INTEGER NOT NULL DEFAULT 0;")
            .map_err(internal)?;
    }
    tx.commit().map_err(internal)
}
/// Statuses after which a job holds its files only until it is collected or
/// its retention ends.
const FINISHED: &str = "('completed','failed','cancelled','worker_lost')";
/// Adds what retention needs to a ledger made before 0.3.0: each grant's
/// `granted` time, each execution's `finished` time, and `execution_artifacts`,
/// the files each execution uses. Every clock starts at the upgrade, so
/// nothing goes earlier than a fresh ledger would let it. The trigger keeps
/// `finished` with every status change, wherever it is made. Idempotent.
fn migrate_retention(db: &mut Connection) -> Result<(), ApiError> {
    let tx = db.transaction().map_err(internal)?;
    let columns = |table: &str| -> Result<Vec<String>, ApiError> {
        let mut stmt = tx
            .prepare(&format!("PRAGMA table_info({table})"))
            .map_err(internal)?;
        stmt.query_map([], |r| r.get::<_, String>(1))
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)
    };
    let at = now() as i64;
    if !columns("grants")?.iter().any(|c| c == "granted") {
        tx.execute_batch("ALTER TABLE grants ADD COLUMN granted INTEGER NOT NULL DEFAULT 0;")
            .map_err(internal)?;
        tx.execute("UPDATE grants SET granted=?", [at])
            .map_err(internal)?;
    }
    if !columns("executions")?.iter().any(|c| c == "finished") {
        tx.execute_batch("ALTER TABLE executions ADD COLUMN finished INTEGER;")
            .map_err(internal)?;
        tx.execute(
            &format!("UPDATE executions SET finished=? WHERE status IN {FINISHED}"),
            [at],
        )
        .map_err(internal)?;
        let rows: Vec<(String, String, Option<String>)> = {
            let mut stmt = tx
                .prepare("SELECT id,request,result FROM executions")
                .map_err(internal)?;
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .map_err(internal)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(internal)?
        };
        for (id, request, result) in rows {
            let mut hashes = HashSet::new();
            for text in std::iter::once(request).chain(result) {
                if let Ok(v) = serde_json::from_str::<Value>(&text) {
                    referenced_hashes(&v, &mut hashes);
                }
            }
            let events: Vec<String> = {
                let mut stmt = tx
                    .prepare("SELECT event FROM events WHERE execution=?")
                    .map_err(internal)?;
                stmt.query_map([&id], |r| r.get(0))
                    .map_err(internal)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(internal)?
            };
            for event in events {
                if let Ok(v) = serde_json::from_str::<Value>(&event) {
                    referenced_hashes(&v, &mut hashes);
                }
            }
            // Outputs whose events were trimmed are still granted to the job's book.
            for hash in hashes {
                tx.execute(
                    "INSERT OR IGNORE INTO execution_artifacts VALUES(?,?)",
                    params![id, hash],
                )
                .map_err(internal)?;
            }
        }
    }
    tx.execute_batch(&format!(
        "CREATE TRIGGER IF NOT EXISTS execution_finished AFTER UPDATE OF status ON executions \
         WHEN NEW.status IS NOT OLD.status BEGIN \
         UPDATE executions SET finished=CASE WHEN NEW.status IN {FINISHED} \
         THEN CAST(strftime('%s','now') AS INTEGER) ELSE NULL END WHERE id=NEW.id; END;"
    ))
    .map_err(internal)?;
    tx.commit().map_err(internal)
}
/// Migrates `paired_clients` from plaintext `token` storage to SHA-256 hashes
/// (`token_sha256`), preserving all paired clients seamlessly. Idempotent.
fn migrate_paired_tokens(db: &mut Connection) -> Result<(), ApiError> {
    let columns: Vec<String> = {
        let mut stmt = db
            .prepare("PRAGMA table_info(paired_clients)")
            .map_err(internal)?;
        stmt.query_map([], |r| r.get::<_, String>(1))
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?
    };
    if !columns.iter().any(|c| c == "token") {
        return Ok(());
    }
    let tx = db.transaction().map_err(internal)?;
    let rows: Vec<(String, Option<String>, Option<String>)> = {
        let mut stmt = tx
            .prepare("SELECT client,token,books FROM paired_clients")
            .map_err(internal)?;
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?
    };
    tx.execute_batch(
        "CREATE TABLE paired_clients_v2 (client TEXT PRIMARY KEY, token_sha256 TEXT UNIQUE, books TEXT);",
    )
    .map_err(internal)?;
    for (client, token, books) in rows {
        let token_sha256 = token.map(|t| digest(t.as_bytes()));
        tx.execute(
            "INSERT INTO paired_clients_v2(client,token_sha256,books) VALUES(?,?,?)",
            params![client, token_sha256, books],
        )
        .map_err(internal)?;
    }
    tx.execute_batch(
        "DROP TABLE paired_clients; ALTER TABLE paired_clients_v2 RENAME TO paired_clients;",
    )
    .map_err(internal)?;
    tx.commit().map_err(internal)?;
    // Scrub freed pages and truncate WAL so migrated plaintext tokens do not linger while running.
    db.execute_batch("VACUUM; PRAGMA wal_checkpoint(TRUNCATE);")
        .map_err(internal)?;
    Ok(())
}
/// Creates `dir` with `0o700` on Unix (ensuring `0o700` if it already exists).
fn ensure_private_dir(dir: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(dir)?;
    }
    Ok(())
}
/// Opens `ledger.sqlite3`, pre-creating it with `0o600` at open time on Unix so
/// it is never briefly visible with default umask permissions.
fn open_ledger(path: &std::path::Path) -> Result<Connection, Box<dyn std::error::Error>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
        {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(Connection::open(path)?)
}
/// Deletes the executions `keys` with their events, commands and file records.
fn forget_executions(tx: &Connection, keys: &[String]) -> Result<(), ApiError> {
    for key in keys {
        for sql in [
            "DELETE FROM events WHERE execution=?",
            "DELETE FROM commands WHERE execution=?",
            "DELETE FROM execution_artifacts WHERE execution=?",
            "DELETE FROM executions WHERE id=?",
        ] {
            tx.execute(sql, [key]).map_err(internal)?;
        }
    }
    Ok(())
}
/// Releases every grant granted at or before `cutoff` that no remaining job of
/// its client and book uses, then every artifact record nothing grants.
fn release_unused(tx: &Connection, cutoff: u64) -> Result<(), ApiError> {
    tx.execute(
        "DELETE FROM grants WHERE granted<=? AND NOT EXISTS (SELECT 1 FROM execution_artifacts a JOIN executions e ON e.id=a.execution WHERE e.client=grants.client AND e.book=grants.book AND a.hash=grants.hash)",
        [cutoff as i64],
    )
    .map_err(internal)?;
    tx.execute(
        "DELETE FROM artifacts WHERE hash NOT IN (SELECT hash FROM grants)",
        [],
    )
    .map_err(internal)?;
    Ok(())
}
/// Every `sha256` of an artifact reference anywhere in `value`.
fn referenced_hashes(value: &Value, out: &mut HashSet<String>) {
    match value {
        Value::Object(map) => {
            if let Some(Value::String(hash)) = map.get("sha256")
                && map.contains_key("schema_id")
                && valid_hash(hash)
            {
                out.insert(hash.clone());
            }
            map.values().for_each(|v| referenced_hashes(v, out));
        }
        Value::Array(items) => items.iter().for_each(|v| referenced_hashes(v, out)),
        _ => {}
    }
}
fn missing() -> ApiError {
    ApiError {
        status: StatusCode::NOT_FOUND,
        code: "not_found",
        message: "Resource unavailable".into(),
    }
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}
fn canonical(v: &Value) -> Result<Vec<u8>, ApiError> {
    strict_json::safe_numbers(v).map_err(|e| bad("invalid_input", e))?;
    serde_jcs::to_vec(v).map_err(internal)
}
fn decode_json<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ApiError> {
    let value = strict_json::parse(bytes).map_err(|e| bad("invalid_input", e))?;
    serde_json::from_value(value).map_err(|e| bad("invalid_input", e.to_string()))
}
/// The certificate's names: the loopback defaults plus the configured ones, deduplicated.
fn dev_cert_name_list(extra: &[String]) -> Vec<String> {
    let mut names: Vec<String> = vec!["localhost".into(), "127.0.0.1".into()];
    // Sorted, so reordering the configured names never replaces the certificate.
    let mut more: Vec<String> = extra
        .iter()
        .filter(|n| !names.contains(n))
        .cloned()
        .collect();
    more.sort();
    more.dedup();
    names.extend(more);
    names
}
/// Which certificate `serve` presents, shared with `invite`.
struct CertPlan {
    cert: PathBuf,
    key: PathBuf,
    /// Development certificate only: the names file and the wanted/recorded names.
    dev: Option<(PathBuf, String, String)>,
}
impl CertPlan {
    fn of(config: &Config) -> Result<Self, Box<dyn std::error::Error>> {
        match (&config.tls_cert, &config.tls_key) {
            (Some(c), Some(k)) => Ok(Self {
                cert: c.clone(),
                key: k.clone(),
                dev: None,
            }),
            (None, None) => {
                let names_file = config.data_dir.join("dev-cert-names.txt");
                let wanted = dev_cert_name_list(&config.dev_cert_names).join("\n");
                // A certificate made before names were recorded had the two defaults.
                let recorded = fs::read_to_string(&names_file)
                    .unwrap_or_else(|_| "localhost\n127.0.0.1".into());
                Ok(Self {
                    cert: config.data_dir.join("dev-cert.pem"),
                    key: config.data_dir.join("dev-key.pem"),
                    dev: Some((names_file, wanted, recorded)),
                })
            }
            _ => Err("tls_cert and tls_key must be configured together".into()),
        }
    }
}
fn dev_certificate(extra: &[String]) -> Result<rcgen::CertifiedKey, Box<dyn std::error::Error>> {
    let mut sans = Vec::new();
    for name in dev_cert_name_list(extra) {
        sans.push(match name.parse::<std::net::IpAddr>() {
            Ok(ip) => rcgen::SanType::IpAddress(ip),
            Err(_) => rcgen::SanType::DnsName(name.clone().try_into().map_err(|_| {
                format!("dev_cert_names: {name:?} is not a DNS name or IP address")
            })?),
        });
    }
    let key_pair = rcgen::KeyPair::generate()?;
    let mut params = rcgen::CertificateParams::default();
    params.subject_alt_names = sans;
    let cert = params.self_signed(&key_pair)?;
    Ok(rcgen::CertifiedKey { cert, key_pair })
}
/// DER SHA-256 of the first certificate in a PEM file.
fn pem_fingerprint(path: &std::path::Path) -> Result<String, Box<dyn std::error::Error>> {
    let pem = fs::read(path)?;
    let der = rustls_pemfile::certs(&mut std::io::BufReader::new(pem.as_slice()))
        .next()
        .ok_or("certificate PEM contains no certificate")??;
    Ok(digest(der.as_ref()))
}
/// Create a one-time invite for `client` in a running (or stopped) host's ledger.
/// For a client that is already paired, pairing with the invite replaces its
/// bearer token and keeps its books, grants and executions.
///
/// Opens the ledger directly, without `Host::open`, so it works while `serve`
/// holds the data-directory lock. Only `sha256(token)` is stored.
pub fn create_invite(config: &Config, client: &str) -> Result<Value, Box<dyn std::error::Error>> {
    if !valid_client_id(client) {
        return Err("client must be 1..64 characters from [A-Za-z0-9._-]".into());
    }
    if config.clients.iter().any(|c| c.client_id == client) {
        return Err("client is already configured".into());
    }
    ensure_private_dir(&config.data_dir)?;
    let db = open_ledger(&config.data_dir.join("ledger.sqlite3"))?;
    db.busy_timeout(Duration::from_secs(5))?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS invites (token_sha256 TEXT PRIMARY KEY, client TEXT NOT NULL UNIQUE, created INTEGER NOT NULL, consumed INTEGER);")?;
    // Decide the certificate first: a failure must not replace an earlier invite.
    let plan = CertPlan::of(config)?;
    let mut fingerprint = Value::Null;
    let mut note = None;
    match &plan.dev {
        None => fingerprint = json!(pem_fingerprint(&plan.cert)?),
        Some((_, wanted, recorded)) => {
            if !plan.cert.exists() || !plan.key.exists() {
                note = Some(
                    "no certificate exists yet; the server creates one at first start and prints its fingerprint",
                );
            } else if wanted != recorded {
                note = Some(
                    "dev_cert_names changed; restart serve (it regenerates the certificate), then run invite again",
                );
            } else {
                fingerprint = json!(pem_fingerprint(&plan.cert)?);
            }
        }
    }
    let token = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    // A client has at most one invite: a new one replaces it, used or not.
    db.execute(
        "INSERT INTO invites(token_sha256,client,created,consumed) VALUES(?,?,?,NULL)
         ON CONFLICT(client) DO UPDATE SET token_sha256=excluded.token_sha256, created=excluded.created, consumed=NULL",
        params![digest(token.as_bytes()), client, now],
    )?;
    let mut out =
        json!({"client_id":client,"pairing_token":token,"certificate_sha256":fingerprint});
    if let Some(note) = note {
        out["certificate_note"] = json!(note);
    }
    Ok(out)
}
/// Revoke a paired client in a running (or stopped) host's ledger: drop its
/// bearer token (every request is 401 from then on) and any unused invite, and
/// begin deleting every book it created, as `DELETE /v1/books` does (queued
/// jobs are cancelled; the host's sweep removes the data once no job of the
/// book runs). Idempotent. Opens the ledger directly, as `create_invite` does.
pub fn revoke_client(config: &Config, client: &str) -> Result<Value, Box<dyn std::error::Error>> {
    if !valid_client_id(client) {
        return Err("client must be 1..64 characters from [A-Za-z0-9._-]".into());
    }
    if config.clients.iter().any(|c| c.client_id == client) {
        return Err(
            "client is configured; remove it from the configuration file to revoke it".into(),
        );
    }
    let ledger = config.data_dir.join("ledger.sqlite3");
    if !ledger.is_file() {
        return Err(format!("no ledger at {}", ledger.display()).into());
    }
    let mut db = Connection::open(&ledger)?;
    db.busy_timeout(Duration::from_secs(5))?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let token_dropped = tx.execute("DELETE FROM paired_clients WHERE client=?", [client])? > 0;
    let invite_cancelled = tx.execute(
        "DELETE FROM invites WHERE client=? AND consumed IS NULL",
        [client],
    )? > 0;
    tx.execute("DELETE FROM invites WHERE client=?", [client])?;
    let books = {
        let mut stmt = tx.prepare("SELECT book FROM client_books WHERE client=?")?;
        stmt.query_map([client], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for book in &books {
        begin_deleting(&tx, client, book, config.retained_events)?;
    }
    tx.commit()?;
    Ok(json!({
        "client_id": client,
        "token_dropped": token_dropped,
        "invite_cancelled": invite_cancelled,
        "books_deleting": books.len(),
    }))
}
/// Marks a client's created book `deleting` and cancels its queued jobs with a
/// terminal event. Running jobs finish; the sweep then removes the book's data.
fn begin_deleting(
    db: &Connection,
    client: &str,
    book: &str,
    retained: usize,
) -> Result<(), ApiError> {
    db.execute(
        "UPDATE client_books SET state='deleting' WHERE client=? AND book=?",
        params![client, book],
    )
    .map_err(internal)?;
    let error = json!({"code":"cancelled","message":"The book is being deleted","retryable":false});
    let queued = {
        let mut stmt = db
            .prepare(
                "SELECT id,attempt FROM executions WHERE client=? AND book=? AND status='queued'",
            )
            .map_err(internal)?;
        stmt.query_map(params![client, book], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, u32>(1)?))
        })
        .map_err(internal)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(internal)?
    };
    for (id, attempt) in queued {
        let public = public_id(client, &id).to_string();
        db.execute(
            "UPDATE executions SET status='cancelled',revision=revision+1,fence=fence+1,lease=0,error=? WHERE id=?",
            params![error.to_string(), id],
        )
        .map_err(internal)?;
        append_event(
            db,
            &id,
            json!({"execution_id":public,"attempt_id":format!("{public}-attempt-{}",attempt.max(1)),"type":"cancelled","error":error}),
            retained,
        )?;
    }
    Ok(())
}
fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
/// Length and SHA-256 of a file, streamed through a 1 MiB buffer
/// (`io::copy` retries interrupted reads).
fn hash_file(path: &std::path::Path) -> std::io::Result<(u64, String)> {
    let mut file = std::io::BufReader::with_capacity(1 << 20, fs::File::open(path)?);
    let mut hasher = Sha256::new();
    let length = std::io::copy(&mut file, &mut hasher)?;
    Ok((length, hex::encode(hasher.finalize())))
}
/// The device of `path`, or of its nearest existing ancestor.
/// A client ID is a path-free, URL-safe token: it prefixes every execution key.
fn valid_client_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
}
fn valid_book_id(id: &str) -> bool {
    (1..=128).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}
/// The ledger key of a client's execution; two clients never share one.
fn exec_key(client: &str, execution_id: &str) -> String {
    format!("{client}/{execution_id}")
}
/// The execution ID the client chose, from its ledger key: the key minus the
/// owner's `{client}/` prefix (legacy paired client IDs may themselves hold `/`).
fn public_id<'a>(client: &str, key: &'a str) -> &'a str {
    key.strip_prefix(client)
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or(key)
}
fn nearest_device(path: &std::path::Path) -> std::io::Result<u64> {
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
/// Hard-links `from` at `to`; when the two are on different filesystems (or
/// the filesystem cannot link) it copies the bytes instead.
fn link_or_copy(from: &std::path::Path, to: &std::path::Path) -> Result<(), ApiError> {
    match link_strict(from, to) {
        Err(e) if matches!(e.code, "link_crosses_devices") => {
            let bytes = fs::read(from).map_err(|e| host_io("Could not read an input", e))?;
            atomic_file(to, &bytes).map_err(|e| host_io("Could not copy an input", e.message))
        }
        other => other,
    }
}
/// Hard-links `from` at `to`, replacing a stale `to`. Never copies: a link
/// failure is `unavailable` (retryable), except a cross-device or unsupported
/// link, which reports `link_crosses_devices` so ordinary inputs can copy.
fn link_strict(from: &std::path::Path, to: &std::path::Path) -> Result<(), ApiError> {
    match fs::remove_file(to) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            return Err(host_io("Could not replace a stale link", e));
        }
        _ => {}
    }
    fs::hard_link(from, to).map_err(|e| {
        if matches!(
            e.kind(),
            std::io::ErrorKind::CrossesDevices | std::io::ErrorKind::Unsupported
        ) {
            bad("link_crosses_devices", e.to_string())
        } else {
            bad(
                "unavailable",
                format!("Could not link {}: {e}", from.display()),
            )
        }
    })
}
fn dbjson(s: String) -> Value {
    serde_json::from_str(&s).unwrap_or(Value::Null)
}

impl Host {
    pub fn open(config: Config) -> Result<Self, Box<dyn std::error::Error>> {
        if config.workers == 0
            || config.workers > 64
            || config.lease_seconds < 2
            || config.max_attempts == 0
            || config.retained_events == 0
            || config.max_artifact_bytes == 0
        {
            return Err("invalid host limits".into());
        }
        let mut ids = HashSet::new();
        let mut tokens = HashSet::new();
        for c in &config.clients {
            if !valid_client_id(&c.client_id)
                || c.token.len() < 16
                || !ids.insert(c.client_id.clone())
                || !tokens.insert(c.token.clone())
            {
                return Err("clients need unique IDs of 1..64 characters from [A-Za-z0-9._-] and tokens of at least 16 characters".into());
            }
        }
        if config.pairing_token.as_ref().is_some_and(|v| v.len() < 16) {
            return Err("pairing token must be at least 16 characters".into());
        }
        let mut adapters = HashSet::new();
        for m in &config.modules {
            if !m.binary.is_absolute()
                || !m.binary.is_file()
                || !adapters.insert(m.adapter_id.clone())
            {
                return Err(
                    "module binaries must be existing absolute paths with unique adapter IDs"
                        .into(),
                );
            }
            if !(1..=8).contains(&m.max_workers) {
                return Err("module max_workers must be between 1 and 8".into());
            }
            match m.kind {
                ModuleKind::Command if m.library.is_some() || m.symbol_prefix.is_some() => {
                    return Err(
                        "library and symbol_prefix need a module of kind \"library\"".into(),
                    );
                }
                ModuleKind::Command => {}
                ModuleKind::Library => {
                    if !m
                        .library
                        .as_ref()
                        .is_some_and(|l| l.is_absolute() && l.is_file())
                        || !m.symbol_prefix.as_deref().is_some_and(worker::valid_prefix)
                        || !m.store.as_ref().is_some_and(|s| s.is_dir())
                    {
                        return Err("library modules need an absolute existing library file, a symbol_prefix matching ^wb_[a-z]+$ and an existing store directory".into());
                    }
                    // It names the module's worker stores, so it must be path-free.
                    if !valid_client_id(&m.adapter_id) {
                        return Err("library module adapter_id must be 1..64 characters from [A-Za-z0-9._-]".into());
                    }
                }
            }
        }
        let data_device = if config.modules.iter().any(|m| m.kind == ModuleKind::Library) {
            Some(nearest_device(&config.data_dir)?)
        } else {
            None
        };
        for m in &config.modules {
            if m.kind == ModuleKind::Command && !m.resident_assets.is_empty() {
                return Err("resident_assets need a module of kind \"library\"".into());
            }
            if m.kind != ModuleKind::Library {
                continue;
            }
            let store = m.store.as_ref().unwrap();
            if Some(store.metadata()?.dev()) != data_device {
                return Err(format!(
                    "{}: the store must be on the same filesystem as data_dir, so model assets can be linked",
                    m.adapter_id
                )
                .into());
            }
            let mut seen = HashSet::new();
            for asset in &m.resident_assets {
                asset.validate()?;
                if !seen.insert(asset.sha256.clone()) {
                    return Err(format!("{}: duplicate resident asset", m.adapter_id).into());
                }
                let path = store.join("objects").join(&asset.sha256);
                let meta = fs::symlink_metadata(&path).ok();
                if let Some(meta) = &meta {
                    if meta.file_type().is_file() && meta.mode() & 0o222 != 0 {
                        return Err(format!(
                            "{}: resident asset {} is writable; a processor could change it in place. Run: chmod a-w {}",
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
        // Prove that model assets can be linked into the data directory: one
        // real hard link from each library module's store, removed at once.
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
                    "{}: cannot hard-link from the store into data_dir ({e}); the store must be on the same filesystem",
                    m.adapter_id
                )
                .into());
            }
        }
        fs::create_dir_all(config.data_dir.join("objects"))?;
        fs::create_dir_all(config.data_dir.join("attempts"))?;
        // A worker store holds a job's files only while the job runs; clear
        // any a previous host left behind (the data-directory lock is held).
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
        let mut db = open_ledger(&config.data_dir.join("ledger.sqlite3"))?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.pragma_update(None, "synchronous", "FULL")?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS artifacts (hash TEXT PRIMARY KEY, reference TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS grants (client TEXT, book TEXT, hash TEXT, uploaded INTEGER NOT NULL DEFAULT 0, granted INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(client,book,hash));
        CREATE TABLE IF NOT EXISTS executions (id TEXT PRIMARY KEY, client TEXT NOT NULL, book TEXT NOT NULL, request TEXT NOT NULL, status TEXT NOT NULL, revision INTEGER NOT NULL DEFAULT 0, attempt INTEGER NOT NULL DEFAULT 0, fence INTEGER NOT NULL DEFAULT 0, lease INTEGER NOT NULL DEFAULT 0, next_sequence INTEGER NOT NULL DEFAULT 0, attempt_next_sequence INTEGER NOT NULL DEFAULT 0, result TEXT, error TEXT, finished INTEGER);
        CREATE TABLE IF NOT EXISTS execution_artifacts (execution TEXT, hash TEXT, PRIMARY KEY(execution,hash));
        CREATE TABLE IF NOT EXISTS events (execution TEXT, sequence INTEGER, event TEXT NOT NULL, PRIMARY KEY(execution,sequence));
        CREATE TABLE IF NOT EXISTS commands (execution TEXT, command_id TEXT, request TEXT NOT NULL, response TEXT NOT NULL, PRIMARY KEY(execution,command_id));
        CREATE TABLE IF NOT EXISTS paired_clients (client TEXT PRIMARY KEY, token_sha256 TEXT UNIQUE, books TEXT);
        CREATE TABLE IF NOT EXISTS client_books (client TEXT, book TEXT, state TEXT NOT NULL, created INTEGER NOT NULL, PRIMARY KEY(client,book));
        CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE IF NOT EXISTS invites (token_sha256 TEXT PRIMARY KEY, client TEXT NOT NULL UNIQUE, created INTEGER NOT NULL, consumed INTEGER);")?;
        let has_attempt_sequence = {
            let mut stmt = db.prepare("PRAGMA table_info(executions)")?;
            let names = stmt
                .query_map([], |r| r.get::<_, String>(1))?
                .collect::<Result<Vec<_>, _>>()?;
            names.iter().any(|n| n == "attempt_next_sequence")
        };
        if !has_attempt_sequence {
            db.execute_batch("ALTER TABLE executions ADD COLUMN attempt_next_sequence INTEGER NOT NULL DEFAULT 0; UPDATE executions SET attempt_next_sequence=COALESCE((SELECT MAX(CAST(json_extract(event,'$.sequence') AS INTEGER))+1 FROM events WHERE execution=executions.id AND json_extract(event,'$.attempt_id')=executions.id||'-attempt-'||MAX(executions.attempt,1)),0);")?;
        }
        migrate_execution_keys(&mut db, &config.data_dir)?;
        migrate_grant_origin(&mut db)?;
        migrate_retention(&mut db)?;
        migrate_paired_tokens(&mut db)?;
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
        let host = Self {
            inner: Arc::new(Inner {
                module_files: files,
                telemetry,
                pair_throttle: Mutex::new(PairThrottle::default()),
                config,
                db: Mutex::new(db),
                capabilities: Mutex::new(vec![]),
                pools,
                wall_limit: Mutex::new(WALL_LIMIT),
                _lock: lock,
            }),
        };
        host.recover()?;
        host.settle_deleting();
        Ok(host)
    }
    /// Finishes every `deleting` book whose executions have all stopped running:
    /// removes its grants, events, executions and attempt stores, then every
    /// host object no grant references. Failures are logged and retried at the
    /// next trigger; callers never see them.
    fn settle_deleting(&self) {
        if let Err(e) = self.try_settle_deleting() {
            eprintln!("book deletion sweep failed: {e}");
        }
    }
    fn try_settle_deleting(&self) -> Result<(), ApiError> {
        let mut db = self.inner.db.lock().unwrap();
        let ready: Vec<(String, String)> = {
            let mut stmt = db
                .prepare("SELECT client,book FROM client_books WHERE state='deleting' AND NOT EXISTS (SELECT 1 FROM executions e WHERE e.client=client_books.client AND e.book=client_books.book AND e.status='running')")
                .map_err(internal)?;
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .map_err(internal)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(internal)?
        };
        if ready.is_empty() {
            return Ok(());
        }
        let tx = db.transaction().map_err(internal)?;
        let mut keys = vec![];
        for (client, book) in &ready {
            let ids = {
                let mut stmt = tx
                    .prepare("SELECT id FROM executions WHERE client=? AND book=?")
                    .map_err(internal)?;
                stmt.query_map(params![client, book], |r| r.get::<_, String>(0))
                    .map_err(internal)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(internal)?
            };
            forget_executions(&tx, &ids)?;
            keys.extend(ids);
            tx.execute(
                "DELETE FROM grants WHERE client=? AND book=?",
                params![client, book],
            )
            .map_err(internal)?;
            tx.execute(
                "DELETE FROM client_books WHERE client=? AND book=?",
                params![client, book],
            )
            .map_err(internal)?;
        }
        tx.execute(
            "DELETE FROM artifacts WHERE hash NOT IN (SELECT hash FROM grants)",
            [],
        )
        .map_err(internal)?;
        tx.commit().map_err(internal)?;
        self.remove_unreferenced(&db, &keys)
    }
    /// Removes the attempt stores of the forgotten executions `keys` and every
    /// object file the ledger no longer knows. Called with the db lock held,
    /// so no upload or import is mid-write.
    fn remove_unreferenced(&self, db: &Connection, keys: &[String]) -> Result<(), ApiError> {
        let attempts = self.inner.config.data_dir.join("attempts");
        for key in keys {
            let prefix = format!("{}-", digest(key.as_bytes()));
            if let Ok(entries) = fs::read_dir(&attempts) {
                for entry in entries.flatten() {
                    if entry.file_name().to_string_lossy().starts_with(&prefix) {
                        let _ = fs::remove_dir_all(entry.path());
                    }
                }
            }
        }
        let known: HashSet<String> = {
            let mut stmt = db.prepare("SELECT hash FROM artifacts").map_err(internal)?;
            stmt.query_map([], |r| r.get::<_, String>(0))
                .map_err(internal)?
                .collect::<Result<HashSet<_>, _>>()
                .map_err(internal)?
        };
        if let Ok(entries) = fs::read_dir(self.inner.config.data_dir.join("objects")) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if valid_hash(&name) && !known.contains(&name) {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
        Ok(())
    }
    /// Runs the retention sweep as of `at` (seconds since the epoch): forgets
    /// finished jobs older than `job_retention_seconds`, then releases every
    /// grant no remaining job of its client and book uses and older than
    /// `upload_grace_seconds`, then the files nothing grants. Failures are
    /// logged and retried at the next sweep.
    #[doc(hidden)]
    pub fn settle_retention_at(&self, at: u64) {
        if let Err(e) = self.try_settle_retention(at) {
            eprintln!("retention sweep failed: {e}");
        }
    }
    fn try_settle_retention(&self, at: u64) -> Result<(), ApiError> {
        let config = &self.inner.config;
        let mut db = self.inner.db.lock().unwrap();
        let tx = db.transaction().map_err(internal)?;
        let expired: Vec<String> = {
            let mut stmt = tx
                .prepare(&format!(
                    "SELECT id FROM executions WHERE status IN {FINISHED} AND finished IS NOT NULL AND finished<=?"
                ))
                .map_err(internal)?;
            stmt.query_map(
                [at.saturating_sub(config.job_retention_seconds) as i64],
                |r| r.get(0),
            )
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?
        };
        forget_executions(&tx, &expired)?;
        release_unused(&tx, at.saturating_sub(config.upload_grace_seconds))?;
        tx.commit().map_err(internal)?;
        self.remove_unreferenced(&db, &expired)
    }
    /// Forgets the client's finished execution `id` and releases the files no
    /// other job of its book uses. The phone calls it once it has stored the
    /// outputs; a queued or running job must be cancelled first.
    fn delete_execution_for(&self, client: &Client, id: &str) -> Result<Value, ApiError> {
        let mut db = self.inner.db.lock().unwrap();
        let key = assert_owner(&db, client, id)?;
        let finished: bool = db
            .query_row(
                &format!("SELECT status IN {FINISHED} FROM executions WHERE id=?"),
                [&key],
                |r| r.get(0),
            )
            .map_err(internal)?;
        if !finished {
            return Err(conflict(
                "execution_active",
                "A queued or running execution cannot be deleted; cancel it first",
            ));
        }
        let tx = db.transaction().map_err(internal)?;
        let keys = vec![key];
        forget_executions(&tx, &keys)?;
        release_unused(
            &tx,
            now().saturating_sub(self.inner.config.upload_grace_seconds),
        )?;
        tx.commit().map_err(internal)?;
        self.remove_unreferenced(&db, &keys)?;
        Ok(json!({"execution_id": id, "state": "deleted"}))
    }
    fn recover(&self) -> Result<(), ApiError> {
        let mut db = self.inner.db.lock().unwrap();
        let tx = db.transaction().map_err(internal)?;
        let ids = {
            let mut stmt = tx
                .prepare("SELECT id,attempt,client FROM executions WHERE status='running'")
                .map_err(internal)?;
            stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, u32>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?
        };
        for (id, attempt, owner) in ids {
            let public = public_id(&owner, &id).to_string();
            let error = json!({"code":"unavailable","message":"Worker lost: host restarted while attempt was running; explicit retry required","retryable":true});
            tx.execute("UPDATE executions SET status='worker_lost',revision=revision+1,fence=fence+1,lease=0,error=? WHERE id=?",params![error.to_string(),id]).map_err(internal)?;
            append_event(
                &tx,
                &id,
                json!({"execution_id":public,"attempt_id":format!("{public}-attempt-{attempt}"),"type":"failed","error":error}),
                self.inner.config.retained_events,
            )?;
        }
        tx.commit().map_err(internal)
    }
    /// Overrides the processor wall limit (`WALL_LIMIT`) for this host's jobs.
    /// For tests only.
    #[doc(hidden)]
    pub fn set_wall_limit(&self, limit: Duration) {
        *self.inner.wall_limit.lock().unwrap() = limit;
    }
    fn wall_limit(&self) -> Duration {
        *self.inner.wall_limit.lock().unwrap()
    }
    pub fn router(&self) -> Router {
        let protected = Router::new()
            .route("/v1/capabilities", get(capabilities))
            .route(
                "/v1/artifacts/{hash}",
                axum::routing::put(put_artifact)
                    .layer(axum::extract::DefaultBodyLimit::max(
                        self.inner.config.max_artifact_bytes,
                    ))
                    .get(get_artifact),
            )
            .route("/v1/books", post(create_book))
            .route("/v1/books/{id}", axum::routing::delete(delete_book))
            .route("/v1/executions", post(submit))
            .route(
                "/v1/executions/{id}",
                get(snapshot).delete(delete_execution),
            )
            .route("/v1/executions/{id}/events", get(observe))
            .route("/v1/executions/{id}/control", post(control))
            .route("/v1/telemetry", post(relay_telemetry))
            .route_layer(axum::middleware::from_fn_with_state(
                self.clone(),
                authorize,
            ));
        Router::new()
            .merge(protected)
            .route("/v1/pair", post(pair))
            .layer(axum::extract::DefaultBodyLimit::max(MAX_JSON_BODY_BYTES))
            .with_state(self.clone())
    }
    pub async fn serve(self, http_loopback: bool) -> Result<(), Box<dyn std::error::Error>> {
        if http_loopback && !self.inner.config.bind.ip().is_loopback() {
            return Err("unencrypted HTTP is restricted to explicit loopback testing".into());
        }
        self.load_capabilities().await?;
        let workers = self.start_workers();
        let bind = self.inner.config.bind;
        if http_loopback {
            eprintln!("TEST HTTP listening on {bind}");
            let listener = tokio::net::TcpListener::bind(bind).await?;
            axum::serve(
                listener,
                self.router()
                    .into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await?;
        } else {
            let (cert, key) = self.tls_files()?;
            let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key).await?;
            eprintln!("HTTPS listening on {bind}");
            let handle = axum_server::Handle::new();
            let stop = handle.clone();
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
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
        for worker in workers {
            worker.abort();
            let _ = worker.await;
        }
        Ok(())
    }
    fn tls_files(&self) -> Result<(PathBuf, PathBuf), Box<dyn std::error::Error>> {
        let plan = CertPlan::of(&self.inner.config)?;
        let (cert, key) = (plan.cert.clone(), plan.key.clone());
        if let Some((names_file, wanted, recorded)) = &plan.dev
            && (!cert.exists() || !key.exists() || recorded != wanted)
        {
            if cert.exists() {
                eprintln!("dev certificate regenerated; previously pinned phones must pair again");
            }
            let generated = dev_certificate(&self.inner.config.dev_cert_names)?;
            atomic_file(&key, generated.key_pair.serialize_pem().as_bytes())?;
            atomic_file(&cert, generated.cert.pem().as_bytes())?;
            atomic_file(names_file, wanted.as_bytes())?;
        }
        let pem = fs::read(&cert)?;
        let der = rustls_pemfile::certs(&mut std::io::BufReader::new(pem.as_slice()))
            .next()
            .ok_or("certificate PEM contains no certificate")??;
        eprintln!(
            "TLS certificate DER SHA-256: {} ({})",
            digest(der.as_ref()),
            cert.display()
        );
        Ok((cert, key))
    }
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
            let description: Value = strict_json::parse(&output.stdout).map_err(|_| {
                bad(
                    "module_protocol",
                    "describe must return one JSON capability document",
                )
            })?;
            if description["adapter_id"] != m.adapter_id
                || description["adapter_version"] != m.adapter_version
                || !description["wire_version"]
                    .as_str()
                    .is_some_and(|v| v.starts_with("1."))
            {
                return Err(bad(
                    "module_protocol",
                    "Module describe identity/version does not match startup configuration",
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
                        && op["operation_versions"]
                            .as_array()
                            .is_some_and(|v| v.contains(&json!(1)))
                }) {
                    return Err(bad(
                        "unsupported",
                        format!(
                            "Configured operation {allowed} is not advertised by {}",
                            m.adapter_id
                        ),
                    ));
                }
            }
            values.push(json!({"adapter_id":m.adapter_id,"adapter_version":m.adapter_version,"allowed_operations":m.operations,"kind":m.kind.as_str(),"resident_model_assets":m.resident_assets,"description":description}));
        }
        *self.inner.capabilities.lock().unwrap() = values;
        Ok(())
    }
    fn authenticate(&self, headers: &HeaderMap) -> Result<Client, ApiError> {
        let supplied = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .ok_or(ApiError {
                status: StatusCode::UNAUTHORIZED,
                code: "unauthorized",
                message: "Bearer token required".into(),
            })?;
        for c in &self.inner.config.clients {
            if constant_eq(c.token.as_bytes(), supplied.as_bytes()) {
                return Ok(c.clone());
            }
        }
        let supplied_sha256 = digest(supplied.as_bytes());
        let db = self.inner.db.lock().unwrap();
        let mut stmt = db
            .prepare("SELECT client,token_sha256,books FROM paired_clients")
            .map_err(internal)?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })
            .map_err(internal)?;
        for row in rows {
            let (id, token_sha256, books) = row.map_err(internal)?;
            if constant_eq(token_sha256.as_bytes(), supplied_sha256.as_bytes()) {
                return Ok(Client {
                    client_id: id,
                    token: String::new(),
                    book_ids: serde_json::from_str(&books).map_err(internal)?,
                });
            }
        }
        Err(ApiError {
            status: StatusCode::UNAUTHORIZED,
            code: "unauthorized",
            message: "Invalid bearer token".into(),
        })
    }
    fn book_scope(&self, client: &Client, book: &str) -> Result<(), ApiError> {
        if book.is_empty() {
            return Err(forbidden());
        }
        if client.book_ids.iter().any(|b| b == book) {
            return Ok(());
        }
        let db = self.inner.db.lock().unwrap();
        self.book_scope_db(&db, client, book)
    }
    /// A configured book, or one the client created and has not begun deleting.
    fn book_scope_db(&self, db: &Connection, client: &Client, book: &str) -> Result<(), ApiError> {
        if book.is_empty() {
            return Err(forbidden());
        }
        if client.book_ids.iter().any(|b| b == book) {
            return Ok(());
        }
        match book_state(db, &client.client_id, book)?.as_deref() {
            Some("active") => Ok(()),
            Some(_) => Err(book_deleting()),
            None => Err(forbidden()),
        }
    }
    /// Whether `r` is one of the resident model assets of module `adapter_id`.
    fn resident(&self, adapter_id: &str, r: &ArtifactRef) -> bool {
        self.inner
            .config
            .modules
            .iter()
            .any(|m| m.adapter_id == adapter_id && m.resident_assets.contains(r))
    }
    /// The refs of `request.execution_profile.model_assets` that are resident
    /// in the request's module: the only refs that need no client grant.
    fn resident_model_assets(&self, request: &Value) -> Result<HashSet<ArtifactRef>, ApiError> {
        let adapter = request["execution_profile"]["adapter_id"]
            .as_str()
            .unwrap_or("");
        let mut assets = vec![];
        collect_refs(&request["execution_profile"]["model_assets"], &mut assets)?;
        Ok(assets
            .into_iter()
            .filter(|r| self.resident(adapter, r))
            .collect())
    }
    /// Every resident asset of the module that runs `request`.
    fn module_resident_assets(&self, request: &Value) -> Vec<ArtifactRef> {
        let adapter = request["execution_profile"]["adapter_id"]
            .as_str()
            .unwrap_or("");
        self.inner
            .config
            .modules
            .iter()
            .find(|m| m.adapter_id == adapter)
            .map(|m| m.resident_assets.clone())
            .unwrap_or_default()
    }
    fn object_path(&self, hash: &str) -> PathBuf {
        self.inner.config.data_dir.join("objects").join(hash)
    }
    fn validate_stored(&self, reference: &ArtifactRef) -> Result<(), ApiError> {
        reference.validate()?;
        let (length, sha256) = hash_file(&self.object_path(&reference.sha256))
            .map_err(|_| bad("artifact_unavailable", "Referenced bytes are unavailable"))?;
        if length != reference.byte_length || sha256 != reference.sha256 {
            return Err(bad(
                "artifact_integrity",
                "Referenced size or digest mismatch",
            ));
        }
        Ok(())
    }
    fn validate_grant(
        &self,
        db: &Connection,
        client: &str,
        book: &str,
        reference: &ArtifactRef,
    ) -> Result<(), ApiError> {
        let stored:Option<String>=db.query_row("SELECT a.reference FROM artifacts a JOIN grants g ON a.hash=g.hash WHERE g.client=? AND g.book=? AND a.hash=?",params![client,book,reference.sha256],|r|r.get(0)).optional().map_err(internal)?;
        let Some(stored) = stored else {
            return Err(forbidden());
        };
        if serde_json::from_str::<ArtifactRef>(&stored).map_err(internal)? != *reference {
            return Err(bad(
                "artifact_reference_mismatch",
                "Grant requires the complete reference tuple",
            ));
        }
        self.validate_stored(reference)
    }
}
async fn authorize(
    State(host): State<Host>,
    mut request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Result<Response, ApiError> {
    let client = host.authenticate(request.headers())?;
    request.extensions_mut().insert(client);
    Ok(next.run(request).await)
}
fn constant_eq(a: &[u8], b: &[u8]) -> bool {
    let mut v = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        v |= (*a.get(i).unwrap_or(&0) ^ *b.get(i).unwrap_or(&0)) as usize;
    }
    v == 0
}
fn atomic_file(path: &std::path::Path, bytes: &[u8]) -> Result<(), ApiError> {
    atomic_file_mode(path, bytes, 0o600)
}
/// Host objects are hard-linked into attempts, so they are written read-only.
fn atomic_object(path: &std::path::Path, bytes: &[u8]) -> Result<(), ApiError> {
    atomic_file_mode(path, bytes, 0o400)
}
fn atomic_file_mode(path: &std::path::Path, bytes: &[u8], mode: u32) -> Result<(), ApiError> {
    let tmp = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(mode);
    }
    let mut file = options.open(&tmp).map_err(internal)?;
    if let Err(e) = file.write_all(bytes).and_then(|_| file.sync_all()) {
        drop(file);
        let _ = fs::remove_file(&tmp);
        return Err(internal(e));
    }
    drop(file);
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(internal(e));
    }
    if let Some(parent) = path.parent() {
        fs::File::open(parent)
            .and_then(|f| f.sync_all())
            .map_err(internal)?;
    }
    Ok(())
}
fn append_event(
    db: &Connection,
    id: &str,
    mut event: Value,
    retained: usize,
) -> Result<(), ApiError> {
    let seq: u64 = db
        .query_row(
            "SELECT next_sequence FROM executions WHERE id=?",
            [id],
            |r| r.get(0),
        )
        .map_err(internal)?;
    let attempt_sequence: u64 = db
        .query_row(
            "SELECT attempt_next_sequence FROM executions WHERE id=?",
            [id],
            |r| r.get(0),
        )
        .map_err(internal)?;
    if let Some(received) = event.get("sequence") {
        if received.as_u64() != Some(attempt_sequence) {
            return Err(bad(
                "integrity_failure",
                "Event sequence must remain attempt-local and monotonic",
            ));
        }
    } else {
        event["sequence"] = json!(attempt_sequence);
    }
    db.execute(
        "INSERT INTO events VALUES(?,?,?)",
        params![id, seq, event.to_string()],
    )
    .map_err(internal)?;
    db.execute(
        "UPDATE executions SET next_sequence=next_sequence+1,attempt_next_sequence=attempt_next_sequence+1 WHERE id=?",
        [id],
    )
    .map_err(internal)?;
    db.execute(
        "DELETE FROM events WHERE execution=? AND sequence < ?",
        params![id, seq.saturating_add(1).saturating_sub(retained as u64)],
    )
    .map_err(internal)?;
    Ok(())
}
fn collect_refs(value: &Value, out: &mut Vec<ArtifactRef>) -> Result<(), ApiError> {
    match value {
        Value::Object(map) => {
            if map.contains_key("sha256") && map.contains_key("byte_length") {
                let reference: ArtifactRef = serde_json::from_value(value.clone())
                    .map_err(|_| bad("invalid_artifact_ref", "Malformed artifact reference"))?;
                reference.validate()?;
                out.push(reference);
            } else {
                for v in map.values() {
                    collect_refs(v, out)?;
                }
            }
        }
        Value::Array(values) => {
            for v in values {
                collect_refs(v, out)?;
            }
        }
        _ => {}
    }
    Ok(())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PairRequest {
    pairing_token: String,
    client_id: String,
}
async fn pair(
    State(host): State<Host>,
    PeerIp(ip): PeerIp,
    bytes: Bytes,
) -> Result<Json<Value>, ApiError> {
    host.inner
        .pair_throttle
        .lock()
        .unwrap()
        .check_at(ip, Instant::now())?;
    match pair_inner(&host, &bytes) {
        Ok(resp) => Ok(resp),
        Err(err) => {
            if err.status.is_client_error() {
                host.inner
                    .pair_throttle
                    .lock()
                    .unwrap()
                    .record_failure_at(ip, Instant::now());
            }
            Err(err)
        }
    }
}
fn pair_inner(host: &Host, bytes: &[u8]) -> Result<Json<Value>, ApiError> {
    let request: PairRequest = decode_json(bytes)?;
    let token_sha256 = digest(request.pairing_token.as_bytes());
    let invited = host
        .inner
        .db
        .lock()
        .unwrap()
        .query_row(
            "SELECT 1 FROM invites WHERE token_sha256=? AND client=? AND consumed IS NULL",
            params![token_sha256, request.client_id],
            |_| Ok(()),
        )
        .optional()
        .map_err(internal)?
        .is_some();
    if !invited {
        let expected = host
            .inner
            .config
            .pairing_token
            .as_ref()
            .ok_or_else(forbidden)?;
        if !constant_eq(expected.as_bytes(), request.pairing_token.as_bytes()) {
            return Err(forbidden());
        }
    }
    if !valid_client_id(&request.client_id) {
        return Err(bad(
            "invalid_client_id",
            "client_id must be 1..64 characters from [A-Za-z0-9._-]",
        ));
    }
    let token = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let mut db = host.inner.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    // An invite for a client that is already paired rotates its token.
    let (books, rotated): (Vec<String>, bool) = if invited {
        let used = tx
            .execute(
                "UPDATE invites SET consumed=? WHERE token_sha256=? AND client=? AND consumed IS NULL",
                params![
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map(|d| d.as_secs() as i64)
                        .unwrap_or(0),
                    token_sha256,
                    request.client_id
                ],
            )
            .map_err(internal)?;
        if used != 1 {
            return Err(forbidden());
        }
        if host
            .inner
            .config
            .clients
            .iter()
            .any(|c| c.client_id == request.client_id)
        {
            return Err(conflict("client_exists", "Client ID already configured"));
        }
        let held: Option<String> = tx
            .query_row(
                "SELECT books FROM paired_clients WHERE client=?",
                [&request.client_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(internal)?;
        match held {
            Some(books) => (serde_json::from_str(&books).map_err(internal)?, true),
            None => (Vec::new(), false),
        }
    } else {
        if tx
            .query_row(
                "SELECT value FROM metadata WHERE key='pairing_consumed'",
                [],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map_err(internal)?
            .is_some()
        {
            return Err(conflict(
                "pairing_consumed",
                "One-time token has already been consumed",
            ));
        }
        if host
            .inner
            .config
            .clients
            .iter()
            .any(|c| c.client_id == request.client_id)
        {
            return Err(conflict("client_exists", "Client ID already configured"));
        }
        (host.inner.config.pairing_book_ids.clone(), false)
    };
    let bearer_sha256 = digest(token.as_bytes());
    if rotated {
        // The old token stops working when this commits; the client keeps its
        // books, grants and executions.
        tx.execute(
            "UPDATE paired_clients SET token_sha256=? WHERE client=?",
            params![bearer_sha256, request.client_id],
        )
        .map_err(internal)?;
    } else {
        tx.execute(
            "INSERT INTO paired_clients(client,token_sha256,books) VALUES(?,?,?)",
            params![
                request.client_id,
                bearer_sha256,
                serde_json::to_string(&books).map_err(internal)?
            ],
        )
        .map_err(internal)?;
    }
    if !invited {
        tx.execute("INSERT INTO metadata VALUES('pairing_consumed','true')", [])
            .map_err(internal)?;
    }
    tx.commit().map_err(internal)?;
    Ok(Json(
        json!({"client_id":request.client_id,"token":token,"book_ids":books}),
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BookRequest {
    book_id: String,
}
async fn create_book(
    State(host): State<Host>,
    Extension(client): Extension<Client>,
    bytes: Bytes,
) -> Result<Json<Value>, ApiError> {
    let request: BookRequest = decode_json(&bytes)?;
    host.create_book_for(&client, &request.book_id).map(Json)
}
async fn delete_book(
    State(host): State<Host>,
    Path(book): Path<String>,
    Extension(client): Extension<Client>,
) -> Result<Json<Value>, ApiError> {
    host.delete_book_for(&client, &book).map(Json)
}
impl Host {
    fn require_client_books(&self) -> Result<(), ApiError> {
        if self.inner.config.client_books {
            return Ok(());
        }
        Err(ApiError {
            status: StatusCode::FORBIDDEN,
            code: "client_books_disabled",
            message: "This host does not let clients create books".into(),
        })
    }
    fn create_book_for(&self, client: &Client, book: &str) -> Result<Value, ApiError> {
        self.require_client_books()?;
        if !valid_book_id(book) {
            return Err(bad(
                "invalid_book_id",
                "book_id must be 1..128 characters from [A-Za-z0-9._:-]",
            ));
        }
        if client.book_ids.iter().any(|b| b == book) {
            return Ok(json!({"book_id":book,"state":"active"}));
        }
        let mut db = self.inner.db.lock().unwrap();
        let tx = db.transaction().map_err(internal)?;
        match book_state(&tx, &client.client_id, book)?.as_deref() {
            Some("active") => {}
            Some(_) => return Err(book_deleting()),
            None => {
                let owned: usize = tx
                    .query_row(
                        "SELECT COUNT(*) FROM client_books WHERE client=?",
                        [&client.client_id],
                        |r| r.get(0),
                    )
                    .map_err(internal)?;
                if owned >= self.inner.config.max_books_per_client {
                    return Err(conflict(
                        "book_limit",
                        "This client already has the most books the host allows",
                    ));
                }
                tx.execute(
                    "INSERT INTO client_books VALUES(?,?,'active',?)",
                    params![client.client_id, book, now()],
                )
                .map_err(internal)?;
            }
        }
        tx.commit().map_err(internal)?;
        Ok(json!({"book_id":book,"state":"active"}))
    }
    fn delete_book_for(&self, client: &Client, book: &str) -> Result<Value, ApiError> {
        self.require_client_books()?;
        if client.book_ids.iter().any(|b| b == book) {
            return Err(forbidden());
        }
        {
            let mut db = self.inner.db.lock().unwrap();
            let tx = db.transaction().map_err(internal)?;
            if book_state(&tx, &client.client_id, book)?.is_none() {
                return Ok(json!({"book_id":book,"state":"deleted"}));
            }
            begin_deleting(
                &tx,
                &client.client_id,
                book,
                self.inner.config.retained_events,
            )?;
            tx.commit().map_err(internal)?;
        }
        self.settle_deleting();
        let db = self.inner.db.lock().unwrap();
        let state = if book_state(&db, &client.client_id, book)?.is_some() {
            "deleting"
        } else {
            "deleted"
        };
        Ok(json!({"book_id":book,"state":state}))
    }
}
async fn capabilities(
    State(host): State<Host>,
    Extension(_client): Extension<Client>,
) -> Result<Json<Value>, ApiError> {
    let mut features = vec![
        "durable_ledger",
        "explicit_worker_lost_retry",
        "cursor_snapshots",
        "cas_cancel",
        "scoped_artifacts",
        "http_ranges",
        "fenced_attempts",
        "library_workers",
        "resident_model_assets",
        "invites",
        "required_features",
        "listed_versions",
        "worker_stores",
    ];
    if host.inner.config.client_books {
        features.push("client_books");
    }
    if host.inner.telemetry.is_some() {
        features.push("telemetry_relay");
    }
    Ok(Json(
        json!({"protocol_version":"1.0.0","host_version":env!("CARGO_PKG_VERSION"),"modules":host.inner.capabilities.lock().unwrap().clone(),"limits":{"workers":host.inner.config.workers,"max_attempts":host.inner.config.max_attempts,"max_artifact_bytes":host.inner.config.max_artifact_bytes,"max_books_per_client":host.inner.config.max_books_per_client,"max_bytes_per_client":host.inner.config.max_bytes_per_client,"job_retention_seconds":host.inner.config.job_retention_seconds,"upload_grace_seconds":host.inner.config.upload_grace_seconds},"features":features}),
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ArtifactQuery {
    book_id: String,
}
fn hstr<'a>(headers: &'a HeaderMap, key: &str) -> Result<&'a str, ApiError> {
    headers
        .get(key)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| bad("artifact_metadata", format!("Missing {key}")))
}
async fn put_artifact(
    State(host): State<Host>,
    Path(hash): Path<String>,
    Query(q): Query<ArtifactQuery>,
    Extension(client): Extension<Client>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Result<Json<Value>, ApiError> {
    host.book_scope(&client, &q.book_id)?;
    let reference = ArtifactRef {
        schema_id: hstr(&headers, "x-artifact-schema-id")?.into(),
        schema_version: hstr(&headers, "x-artifact-schema-version")?
            .parse()
            .map_err(|_| bad("artifact_metadata", "Invalid version"))?,
        sha256: hash,
        media_type: hstr(&headers, "x-artifact-media-type")?.into(),
        byte_length: hstr(&headers, "x-artifact-byte-length")?
            .parse()
            .map_err(|_| bad("artifact_metadata", "Invalid byte length"))?,
    };
    reference.validate()?;
    if bytes.len() as u64 != reference.byte_length || digest(&bytes) != reference.sha256 {
        return Err(bad("artifact_integrity", "Upload size or SHA-256 mismatch"));
    }
    validate_json_artifact(&reference, &bytes)?;
    let mut db = host.inner.db.lock().unwrap();
    let tx = db.transaction().map_err(internal)?;
    host.book_scope_db(&tx, &client, &q.book_id)?;
    // The limit covers only books the client created (configured books keep
    // their unlimited behaviour), and only the distinct objects the client
    // uploaded into them: job outputs never count. A grant keeps the origin it
    // was made with, so re-sending an output's bytes does not make it count.
    let created_book = !client.book_ids.contains(&q.book_id);
    let granted_here = tx
        .query_row(
            "SELECT 1 FROM grants WHERE client=? AND book=? AND hash=?",
            params![client.client_id, q.book_id, reference.sha256],
            |_| Ok(()),
        )
        .optional()
        .map_err(internal)?
        .is_some();
    let counted = tx
        .query_row(
            "SELECT 1 FROM grants g WHERE g.client=?1 AND g.hash=?2 AND g.uploaded=1 AND g.book IN (SELECT book FROM client_books WHERE client=?1)",
            params![client.client_id, reference.sha256],
            |_| Ok(()),
        )
        .optional()
        .map_err(internal)?
        .is_some();
    if created_book && !granted_here && !counted {
        let used: u64 = tx
            .query_row(
                "SELECT COALESCE(SUM(json_extract(a.reference,'$.byte_length')),0) FROM artifacts a WHERE a.hash IN (SELECT g.hash FROM grants g WHERE g.client=?1 AND g.uploaded=1 AND g.book IN (SELECT book FROM client_books WHERE client=?1))",
                [&client.client_id],
                |r| r.get(0),
            )
            .map_err(internal)?;
        if used.saturating_add(reference.byte_length) > host.inner.config.max_bytes_per_client {
            return Err(conflict(
                "quota_exceeded",
                "This client's stored bytes would exceed its limit",
            ));
        }
    }
    let existing: Option<String> = tx
        .query_row(
            "SELECT reference FROM artifacts WHERE hash=?",
            [&reference.sha256],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?;
    if let Some(existing) = existing {
        if serde_json::from_str::<ArtifactRef>(&existing).map_err(internal)? != reference {
            return Err(conflict(
                "artifact_metadata_conflict",
                "Bytes already registered under a different reference",
            ));
        }
        host.validate_stored(&reference)?;
    } else {
        atomic_object(&host.object_path(&reference.sha256), &bytes)?;
        tx.execute(
            "INSERT INTO artifacts VALUES(?,?)",
            params![
                reference.sha256,
                serde_json::to_string(&reference).map_err(internal)?
            ],
        )
        .map_err(internal)?;
    }
    tx.execute(
        "INSERT INTO grants(client,book,hash,uploaded,granted) VALUES(?,?,?,1,?) ON CONFLICT(client,book,hash) DO UPDATE SET granted=excluded.granted",
        params![client.client_id, q.book_id, reference.sha256, now() as i64],
    )
    .map_err(internal)?;
    tx.commit().map_err(internal)?;
    Ok(Json(json!({"artifact":reference})))
}
fn validate_json_artifact(reference: &ArtifactRef, bytes: &[u8]) -> Result<(), ApiError> {
    if reference.media_type == "application/json" || reference.media_type.ends_with("+json") {
        let v: Value = strict_json::parse(bytes)
            .map_err(|_| bad("artifact_json", "Artifact must contain valid JSON"))?;
        if v["schema_id"] != reference.schema_id || v["schema_version"] != reference.schema_version
        {
            return Err(bad(
                "artifact_schema",
                "JSON schema identity must match reference",
            ));
        }
        if canonical(&v)? != bytes {
            return Err(bad(
                "artifact_canonical",
                "JSON artifacts must use RFC 8785 canonical bytes",
            ));
        }
    }
    Ok(())
}
async fn get_artifact(
    State(host): State<Host>,
    Path(hash): Path<String>,
    Query(q): Query<ArtifactQuery>,
    Extension(client): Extension<Client>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    host.book_scope(&client, &q.book_id)?;
    if !valid_hash(&hash) {
        return Err(missing());
    }
    let reference: ArtifactRef = {
        let db = host.inner.db.lock().unwrap();
        let value:Option<String>=db.query_row("SELECT a.reference FROM artifacts a JOIN grants g ON a.hash=g.hash WHERE g.client=? AND g.book=? AND a.hash=?",params![client.client_id,q.book_id,hash],|r|r.get(0)).optional().map_err(internal)?;
        serde_json::from_str(&value.ok_or_else(missing)?).map_err(internal)?
    };
    host.validate_stored(&reference)?;
    let bytes = fs::read(host.object_path(&hash)).map_err(internal)?;
    let range = headers
        .get(header::RANGE)
        .map(|v| {
            v.to_str()
                .map_err(|_| bad("invalid_range", "Invalid Range header"))
        })
        .transpose()?;
    let mut response = if let Some(range) = range {
        let (start, end) = parse_range(range, bytes.len()).map_err(|_| ApiError {
            status: StatusCode::RANGE_NOT_SATISFIABLE,
            code: "invalid_range",
            message: "Unsatisfiable single byte range".into(),
        })?;
        let mut r = (StatusCode::PARTIAL_CONTENT, bytes[start..=end].to_vec()).into_response();
        r.headers_mut().insert(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{}", bytes.len())
                .parse()
                .map_err(internal)?,
        );
        r
    } else {
        bytes.into_response()
    };
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        reference.media_type.parse().map_err(internal)?,
    );
    response
        .headers_mut()
        .insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
    response
        .headers_mut()
        .insert(header::ETAG, format!("\"{hash}\"").parse().unwrap());
    Ok(response)
}
fn parse_range(value: &str, length: usize) -> Result<(usize, usize), ()> {
    let s = value.strip_prefix("bytes=").ok_or(())?;
    if s.contains(',') || length == 0 {
        return Err(());
    }
    let (a, b) = s.split_once('-').ok_or(())?;
    if a.is_empty() {
        let n: usize = b.parse().map_err(|_| ())?;
        if n == 0 {
            return Err(());
        }
        return Ok((length.saturating_sub(n), length - 1));
    }
    let start: usize = a.parse().map_err(|_| ())?;
    let end = if b.is_empty() {
        length - 1
    } else {
        b.parse::<usize>().map_err(|_| ())?.min(length - 1)
    };
    if start >= length || start > end {
        return Err(());
    }
    Ok((start, end))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubmitRequest {
    execution_id: String,
    book_id: String,
    request: Value,
}
fn validate_request(request: &Value) -> Result<(Vec<ArtifactRef>, String, String), ApiError> {
    strict_json::safe_numbers(request).map_err(|e| bad("invalid_input", e))?;
    let object = request
        .as_object()
        .ok_or_else(|| bad("invalid_request", "Request must be an object"))?;
    let allowed = [
        "operation_id",
        "operation_version",
        "payload",
        "input_artifacts",
        "required_features",
        "execution_profile",
    ];
    if object.len() != allowed.len()
        || object.keys().any(|k| !allowed.contains(&k.as_str()))
        || allowed.iter().any(|k| !object.contains_key(*k))
    {
        return Err(bad(
            "invalid_request",
            "Request requires exactly the v1 request fields",
        ));
    }
    let operation = request["operation_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| bad("invalid_request", "operation_id required"))?;
    if request["operation_version"] != 1 || !request["payload"].is_object() {
        return Err(bad(
            "unsupported",
            "Only operation version 1 and object payloads supported",
        ));
    }
    let features = request["required_features"]
        .as_array()
        .ok_or_else(|| bad("invalid_request", "required_features must be an array"))?;
    if features
        .iter()
        .any(|f| f.as_str().is_none_or(str::is_empty))
    {
        return Err(bad(
            "invalid_request",
            "required_features must be non-empty strings",
        ));
    }
    let refs: Vec<ArtifactRef> = serde_json::from_value(request["input_artifacts"].clone())
        .map_err(|_| {
            bad(
                "invalid_request",
                "input_artifacts must contain full references",
            )
        })?;
    let grants: HashSet<_> = refs.iter().cloned().collect();
    if grants.len() != refs.len() {
        return Err(bad("invalid_request", "Duplicate input artifact grants"));
    }
    for reference in &refs {
        reference.validate()?;
    }
    let profile = request["execution_profile"]
        .as_object()
        .ok_or_else(|| bad("invalid_profile", "execution_profile must be an object"))?;
    let pkeys = [
        "profile_id",
        "adapter_id",
        "adapter_version",
        "model_assets",
        "settings",
    ];
    if profile.len() != pkeys.len()
        || profile.keys().any(|k| !pkeys.contains(&k.as_str()))
        || !request["execution_profile"]["settings"].is_object()
        || !request["execution_profile"]["model_assets"].is_array()
    {
        return Err(bad(
            "invalid_profile",
            "Explicit profile identity, model assets and settings required",
        ));
    }
    for field in ["profile_id", "adapter_id", "adapter_version"] {
        if !request["execution_profile"][field]
            .as_str()
            .is_some_and(|s| !s.is_empty())
        {
            return Err(bad("invalid_profile", "Profile identity strings required"));
        }
    }
    let adapter = request["execution_profile"]["adapter_id"].as_str().unwrap();
    let mut payload_refs = vec![];
    collect_refs(&request["payload"], &mut payload_refs)?;
    collect_refs(
        &request["execution_profile"]["model_assets"],
        &mut payload_refs,
    )?;
    if payload_refs.iter().any(|r| !grants.contains(r)) {
        return Err(bad(
            "undeclared_artifact",
            "Payload and model references require explicit input grants",
        ));
    }
    Ok((refs, operation.into(), adapter.into()))
}
async fn submit(
    State(host): State<Host>,
    Extension(client): Extension<Client>,
    bytes: Bytes,
) -> Result<Json<Value>, ApiError> {
    let request: SubmitRequest = decode_json(&bytes)?;
    host.submit_for(&client, request).map(Json)
}
/// The entry for the request's operation in `adapter_id`'s held `describe` document.
fn held_operation<'a>(held: &'a [Value], adapter_id: &str, request: &Value) -> Option<&'a Value> {
    held.iter()
        .find(|m| m["adapter_id"] == adapter_id)
        .and_then(|m| m["description"]["operations"].as_array())
        .and_then(|ops| {
            ops.iter()
                .find(|op| op["operation_id"] == request["operation_id"])
        })
}
/// The operation's profile entry listing the request's `profile_id` at its `adapter_version`.
fn listed_profile<'a>(operation: Option<&'a Value>, request: &Value) -> Option<&'a Value> {
    let profile = &request["execution_profile"];
    operation
        .and_then(|op| op["profiles"].as_array())
        .and_then(|list| {
            list.iter().find(|p| {
                p["profile_id"] == profile["profile_id"]
                    && p["adapter_version"] == profile["adapter_version"]
            })
        })
}
impl Host {
    /// A request's adapter version is accepted for a module when it is the
    /// module's configured version (which its `describe` reported at startup),
    /// or when the module's held `describe` document lists the request's
    /// `profile_id` at that `adapter_version` among the operation's profile
    /// entries. With no document held only the configured version passes. The
    /// request is never rewritten: the processor receives the version sent.
    fn check_adapter_version(&self, request: &Value, module: &Module) -> Result<(), ApiError> {
        let profile = &request["execution_profile"];
        if profile["adapter_version"] == module.adapter_version.as_str() {
            return Ok(());
        }
        let held = self.inner.capabilities.lock().unwrap();
        let operation = held_operation(&held, &module.adapter_id, request);
        if listed_profile(operation, request).is_some() {
            return Ok(());
        }
        Err(bad(
            "unsupported_profile",
            format!(
                "Adapter version {} of profile {} is neither the installed {} {} nor listed by its describe for {}; no fallback",
                profile["adapter_version"].as_str().unwrap_or(""),
                profile["profile_id"].as_str().unwrap_or(""),
                module.adapter_id,
                module.adapter_version,
                request["operation_id"].as_str().unwrap_or(""),
            ),
        ))
    }
    /// A required feature is accepted only when the module's held `describe` document
    /// advertises it for this operation, on the operation entry or on the matching
    /// profile entry (`profile_id` + `adapter_version`). A matching entry that lists
    /// `features` without it withdraws the operation's claim. With no document held,
    /// or no matching profile entry, every feature is refused.
    fn check_required_features(&self, request: &Value, module: &Module) -> Result<(), ApiError> {
        let Some(required) = request["required_features"].as_array() else {
            return Ok(());
        };
        if required.is_empty() {
            return Ok(());
        }
        let held = self.inner.capabilities.lock().unwrap();
        let operation = held_operation(&held, &module.adapter_id, request);
        let entry = listed_profile(operation, request);
        let lists = |node: Option<&Value>, feature: &str| {
            node.and_then(|n| n["features"].as_array())
                .is_some_and(|l| l.iter().any(|f| f == feature))
        };
        for feature in required.iter().filter_map(Value::as_str) {
            let on_entry = lists(entry, feature);
            let entry_withdraws = entry.is_some_and(|e| e["features"].is_array()) && !on_entry;
            let honoured =
                entry.is_some() && !entry_withdraws && (on_entry || lists(operation, feature));
            if !honoured {
                return Err(bad(
                    "unsupported",
                    format!(
                        "Required feature {feature} is not advertised by {} for this operation and profile; no fallback is allowed",
                        module.adapter_id
                    ),
                ));
            }
        }
        Ok(())
    }
    fn submit_for(&self, client: &Client, request: SubmitRequest) -> Result<Value, ApiError> {
        self.book_scope(client, &request.book_id)?;
        if request.execution_id.is_empty() || request.execution_id.len() > 256 {
            return Err(bad(
                "invalid_execution_id",
                "execution_id length must be 1..256",
            ));
        }
        let (refs, operation, adapter) = validate_request(&request.request)?;
        let module = self
            .inner
            .config
            .modules
            .iter()
            .find(|m| m.adapter_id == adapter && m.operations.contains(&operation))
            .ok_or_else(|| {
                bad(
                    "unsupported",
                    "No configured adapter implements the requested operation",
                )
            })?;
        self.check_adapter_version(&request.request, module)?;
        self.check_required_features(&request.request, module)?;
        let canonical = String::from_utf8(canonical(&request.request)?).map_err(internal)?;
        let key = exec_key(&client.client_id, &request.execution_id);
        let mut db = self.inner.db.lock().unwrap();
        let tx = db.transaction().map_err(internal)?;
        self.book_scope_db(&tx, client, &request.book_id)?;
        let existing: Option<(String, String, String)> = tx
            .query_row(
                "SELECT client,book,request FROM executions WHERE id=?",
                [&key],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(internal)?;
        if let Some((owner, book, old)) = existing {
            if owner != client.client_id || book != request.book_id {
                return Err(forbidden());
            }
            if old != canonical {
                return Err(conflict(
                    "execution_conflict",
                    "execution_id is already bound to a different immutable request",
                ));
            }
            return execution_envelope(&tx, &key, None, self.inner.config.retained_events);
        }
        let granted: HashSet<_> = refs.iter().cloned().collect();
        let resident = self.resident_model_assets(&request.request)?;
        for reference in &refs {
            if resident.contains(reference) {
                continue;
            }
            self.validate_grant(&tx, &client.client_id, &request.book_id, reference)?;
            if reference.media_type == "application/json" || reference.media_type.ends_with("+json")
            {
                let v: Value = serde_json::from_slice(
                    &fs::read(self.object_path(&reference.sha256)).map_err(internal)?,
                )
                .map_err(internal)?;
                let mut nested = vec![];
                collect_refs(&v, &mut nested)?;
                if nested.iter().any(|r| !granted.contains(r)) {
                    return Err(bad(
                        "undeclared_artifact",
                        "Transitive artifact dependencies require explicit grants",
                    ));
                }
            }
        }
        tx.execute(
            "INSERT INTO executions(id,client,book,request,status) VALUES(?,?,?,?,'queued')",
            params![key, client.client_id, request.book_id, canonical],
        )
        .map_err(internal)?;
        for reference in &refs {
            tx.execute(
                "INSERT OR IGNORE INTO execution_artifacts VALUES(?,?)",
                params![key, reference.sha256],
            )
            .map_err(internal)?;
        }
        let envelope = execution_envelope(&tx, &key, None, self.inner.config.retained_events)?;
        tx.commit().map_err(internal)?;
        if let Some(t) = &self.inner.telemetry {
            let attributes = job_attributes(t, &key, &request.request);
            t.record(Record::log(Name::JobSubmitted, Severity::Info, attributes));
        }
        Ok(envelope)
    }
}
/// A job's attributes: which processor, operation and version, and its
/// salted hash. Values outside the contract's patterns are left out.
fn job_attributes(t: &Telemetry, key: &str, request: &Value) -> Attributes {
    let profile = &request["execution_profile"];
    Attributes {
        component: Some(Component::of_adapter(
            profile["adapter_id"].as_str().unwrap_or(""),
        )),
        operation_id: request["operation_id"].as_str().and_then(OperationId::new),
        adapter_version: profile["adapter_version"].as_str().and_then(Version::new),
        job_hash: Some(t.hash(key)),
        ..Default::default()
    }
}
/// The ledger key of the client's own execution `id`, or 404.
fn assert_owner(db: &Connection, client: &Client, id: &str) -> Result<String, ApiError> {
    let key = exec_key(&client.client_id, id);
    let book: Option<String> = db
        .query_row(
            "SELECT book FROM executions WHERE id=? AND client=?",
            params![key, client.client_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?;
    let Some(book) = book else {
        return Err(missing());
    };
    if !client.book_ids.contains(&book) && book_state(db, &client.client_id, &book)?.is_none() {
        return Err(missing());
    }
    Ok(key)
}
fn execution_envelope(
    db: &Connection,
    id: &str,
    cursor: Option<u64>,
    retained: usize,
) -> Result<Value, ApiError> {
    let(status,revision,attempt,fence,lease,next_sequence,result,error,request):(String,u64,u32,u64,u64,u64,Option<String>,Option<String>,String)=db.query_row("SELECT status,revision,attempt,fence,lease,next_sequence,result,error,request FROM executions WHERE id=?",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?))).map_err(internal)?;
    let attempt_sequence: u64 = db
        .query_row(
            "SELECT attempt_next_sequence FROM executions WHERE id=?",
            [id],
            |r| r.get(0),
        )
        .map_err(internal)?;
    let earliest = next_sequence.saturating_sub(retained as u64);
    let expired = cursor.is_some_and(|c| c < earliest);
    let start = if expired {
        earliest
    } else {
        cursor.unwrap_or(earliest)
    };
    let mut stmt = db
        .prepare("SELECT event FROM events WHERE execution=? AND sequence>=? ORDER BY sequence")
        .map_err(internal)?;
    let events = stmt
        .query_map(params![id, start], |r| r.get::<_, String>(0))
        .map_err(internal)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(internal)?
        .into_iter()
        .map(dbjson)
        .collect::<Vec<_>>();
    let owner: String = db
        .query_row("SELECT client FROM executions WHERE id=?", [id], |r| {
            r.get(0)
        })
        .map_err(internal)?;
    let public = public_id(&owner, id);
    let mut snapshot = json!({"execution_id":public,"request_digest":digest(request.as_bytes()),"state":if status=="worker_lost"{"failed"}else{&status},"last_sequence":attempt_sequence as i64-1,"fence":fence,"events":events});
    if attempt > 0 {
        snapshot["attempt_id"] = json!(format!("{public}-attempt-{attempt}"));
    }
    if status == "running" {
        snapshot["lease_expires_at_ms"] = json!(lease * 1000);
    }
    if let Some(r) = result {
        snapshot["result"] = dbjson(r);
    }
    if let Some(e) = error {
        snapshot["error"] = dbjson(e);
    }
    Ok(
        json!({"revision":revision,"cursor_expired":expired,"next_cursor":next_sequence,"snapshot":snapshot}),
    )
}
/// Records a paired phone chose to send (ADR 0021, Q14), forwarded to this
/// host's collector. Every record is parsed strictly against the contract's
/// `telemetry-record`; one that is not is refused with the whole batch, and
/// the answer names only its position and the rule it breaks.
async fn relay_telemetry(
    State(host): State<Host>,
    Extension(_client): Extension<Client>,
    body: axum::body::Bytes,
) -> Result<Json<Value>, ApiError> {
    let Some(t) = &host.inner.telemetry else {
        return Err(conflict(
            "telemetry_off",
            "This server forwards no telemetry",
        ));
    };
    let value =
        strict_json::parse(&body).map_err(|_| bad("invalid_json", "Body must be valid JSON"))?;
    let records = value
        .as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get("records"))
        .and_then(Value::as_array)
        .filter(|r| (1..=MAX_RELAYED_RECORDS).contains(&r.len()))
        .ok_or_else(|| {
            bad(
                "invalid_request",
                format!("Body is {{\"records\":[...]}} with 1 to {MAX_RELAYED_RECORDS} records"),
            )
        })?;
    let mut parsed = Vec::with_capacity(records.len());
    for (i, record) in records.iter().enumerate() {
        let record = Record::from_contract_json(record)
            .and_then(|r| {
                (r.host() == TelemetryHost::Phone)
                    .then_some(r)
                    .ok_or("a phone's record has host phone")
            })
            .map_err(|rule| bad("invalid_record", format!("record {i}: {rule}")))?;
        parsed.push(record);
    }
    let accepted = parsed.len();
    for record in parsed {
        t.record(Some(record));
    }
    Ok(Json(json!({ "accepted": accepted })))
}
/// The most records one relay call may carry.
const MAX_RELAYED_RECORDS: usize = 500;
async fn delete_execution(
    State(host): State<Host>,
    Path(id): Path<String>,
    Extension(client): Extension<Client>,
) -> Result<Json<Value>, ApiError> {
    host.delete_execution_for(&client, &id).map(Json)
}
async fn snapshot(
    State(host): State<Host>,
    Path(id): Path<String>,
    Extension(client): Extension<Client>,
) -> Result<Json<Value>, ApiError> {
    let db = host.inner.db.lock().unwrap();
    let key = assert_owner(&db, &client, &id)?;
    execution_envelope(&db, &key, None, host.inner.config.retained_events).map(Json)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ObserveQuery {
    cursor: Option<u64>,
}
async fn observe(
    State(host): State<Host>,
    Path(id): Path<String>,
    Query(q): Query<ObserveQuery>,
    Extension(client): Extension<Client>,
) -> Result<Json<Value>, ApiError> {
    let db = host.inner.db.lock().unwrap();
    let key = assert_owner(&db, &client, &id)?;
    execution_envelope(&db, &key, q.cursor, host.inner.config.retained_events).map(Json)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlRequest {
    command_id: String,
    expected_revision: u64,
    action: String,
}
async fn control(
    State(host): State<Host>,
    Path(id): Path<String>,
    Extension(client): Extension<Client>,
    bytes: Bytes,
) -> Result<Json<Value>, ApiError> {
    let request: ControlRequest = decode_json(&bytes)?;
    host.control_for(&client, &id, request).map(Json)
}
impl Host {
    fn control_for(
        &self,
        client: &Client,
        public: &str,
        request: ControlRequest,
    ) -> Result<Value, ApiError> {
        let result = self.control_inner(client, public, request);
        self.settle_deleting();
        result
    }
    fn control_inner(
        &self,
        client: &Client,
        public: &str,
        request: ControlRequest,
    ) -> Result<Value, ApiError> {
        if request.command_id.is_empty() {
            return Err(bad("invalid_command", "command_id required"));
        }
        let canonical = canonical(
            &json!({"expected_revision":request.expected_revision,"action":request.action}),
        )?;
        let canonical = String::from_utf8(canonical).map_err(internal)?;
        let mut db = self.inner.db.lock().unwrap();
        let tx = db.transaction().map_err(internal)?;
        let key = assert_owner(&tx, client, public)?;
        let id = key.as_str();
        let prior: Option<(String, String)> = tx
            .query_row(
                "SELECT request,response FROM commands WHERE execution=? AND command_id=?",
                params![id, request.command_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(internal)?;
        if let Some((prior, response)) = prior {
            if prior != canonical {
                return Err(conflict(
                    "command_conflict",
                    "command_id already bound to different control",
                ));
            }
            return Ok(dbjson(response));
        }
        let (status, revision, attempt): (String, u64, u32) = tx
            .query_row(
                "SELECT status,revision,attempt FROM executions WHERE id=?",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(internal)?;
        if request.expected_revision != revision {
            return Err(conflict(
                "revision_conflict",
                "Expected revision is stale; observe current snapshot",
            ));
        }
        match request.action.as_str() {
            "cancel" => {
                if status != "queued" && status != "running" {
                    return Err(conflict(
                        "terminal_execution",
                        "Only queued/running executions can be cancelled",
                    ));
                }
                let error =
                    json!({"code":"cancelled","message":"Cancelled by owner","retryable":false});
                tx.execute("UPDATE executions SET status='cancelled',revision=revision+1,fence=fence+1,lease=0,error=? WHERE id=?",params![error.to_string(),id]).map_err(internal)?;
                append_event(
                    &tx,
                    id,
                    json!({"execution_id":public,"attempt_id":format!("{public}-attempt-{}",attempt.max(1)),"type":"cancelled","error":error}),
                    self.inner.config.retained_events,
                )?;
            }
            "retry" => {
                let book: String = tx
                    .query_row("SELECT book FROM executions WHERE id=?", [id], |r| r.get(0))
                    .map_err(internal)?;
                self.book_scope_db(&tx, client, &book)?;
                if status != "worker_lost" && status != "failed" {
                    return Err(conflict(
                        "retry_not_allowed",
                        "Only failed/worker_lost executions may be retried explicitly",
                    ));
                }
                let error: Option<String> = tx
                    .query_row("SELECT error FROM executions WHERE id=?", [id], |r| {
                        r.get(0)
                    })
                    .map_err(internal)?;
                if !error.map(dbjson).is_some_and(|e| e["retryable"] == true) {
                    return Err(conflict("retry_not_allowed", "Failure is not retryable"));
                }
                if attempt >= self.inner.config.max_attempts {
                    return Err(conflict(
                        "attempt_limit",
                        "Configured attempt limit reached",
                    ));
                }
                tx.execute("UPDATE executions SET status='queued',revision=revision+1,result=NULL,error=NULL,lease=0 WHERE id=?",[id]).map_err(internal)?;
                if let Some(t) = &self.inner.telemetry {
                    let job: String = tx
                        .query_row("SELECT request FROM executions WHERE id=?", [id], |r| {
                            r.get(0)
                        })
                        .map_err(internal)?;
                    let attributes = job_attributes(t, id, &dbjson(job));
                    t.record(Record::log(Name::JobRetried, Severity::Info, attributes));
                }
            }
            _ => {
                return Err(bad(
                    "unsupported_control",
                    "Supported controls are cancel and retry",
                ));
            }
        }
        let response = execution_envelope(&tx, id, None, self.inner.config.retained_events)?;
        tx.execute(
            "INSERT INTO commands VALUES(?,?,?,?)",
            params![id, request.command_id, canonical, response.to_string()],
        )
        .map_err(internal)?;
        tx.commit().map_err(internal)?;
        Ok(response)
    }
    /// Starts the job workers and the periodic deletion sweep.
    pub fn start_workers(&self) -> Vec<tokio::task::JoinHandle<()>> {
        let mut handles = vec![];
        for _ in 0..self.inner.config.workers {
            let host = self.clone();
            handles.push(tokio::spawn(async move {
                loop {
                    match host.claim_next() {
                        Ok(Some(claim)) => host.run_claim(claim).await,
                        Ok(None) => tokio::time::sleep(Duration::from_millis(50)).await,
                        Err(e) => {
                            eprintln!("worker ledger error: {e}");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                }
            }));
        }
        if let Some(interval) = self.inner.telemetry.as_ref().map(|t| t.interval) {
            let host = self.clone();
            handles.push(tokio::spawn(async move {
                let mut tick = tokio::time::interval(interval);
                loop {
                    tick.tick().await;
                    host.flush_telemetry().await;
                }
            }));
        }
        // Books marked deleting outside a request (`revoke`) are finished here,
        // and the retention sweep runs every RETENTION_INTERVAL.
        let host = self.clone();
        handles.push(tokio::spawn(async move {
            let mut tick = tokio::time::interval(SWEEP_INTERVAL);
            let mut retention = tokio::time::Instant::now();
            loop {
                tick.tick().await;
                host.settle_deleting();
                if retention.elapsed() >= RETENTION_INTERVAL {
                    retention = tokio::time::Instant::now();
                    host.settle_retention_at(now());
                }
            }
        }));
        handles
    }
    /// Runs one claimed attempt; an error fails it with its portable code.
    async fn run_claim(&self, claim: Claim) {
        let id = claim.id.clone();
        let fence = claim.fence;
        let (request, attempt) = (claim.request.clone(), claim.attempt);
        let started = std::time::Instant::now();
        if let Err(error) = self.execute(claim).await {
            let code = portable_error(error.code);
            let _ = self.fail_attempt(&id, fence, code, &error.message, code == "unavailable");
        }
        self.record_finish(&id, &request, attempt, started.elapsed());
    }
    /// Records how a job's attempt ended: completed, or failed with its code.
    fn record_finish(&self, key: &str, request: &Value, attempt: u32, elapsed: Duration) {
        let Some(t) = &self.inner.telemetry else {
            return;
        };
        let row: Option<(String, Option<String>)> = self
            .inner
            .db
            .lock()
            .unwrap()
            .query_row(
                "SELECT status,error FROM executions WHERE id=?",
                [key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .ok()
            .flatten();
        let Some((status, error)) = row else { return };
        let attributes = job_attributes(t, key, request);
        match status.as_str() {
            "completed" => {
                t.record(Record::log(
                    Name::JobCompleted,
                    Severity::Info,
                    attributes.clone(),
                ));
                t.record(Record::metric(
                    Name::JobDuration,
                    elapsed.as_secs_f64() * 1000.0,
                    attributes.clone(),
                ));
                t.record(Record::metric(
                    Name::JobAttempts,
                    attempt as f64,
                    attributes,
                ));
            }
            "failed" | "worker_lost" => {
                let code = error
                    .map(dbjson)
                    .and_then(|e| e["code"].as_str().and_then(ErrorCode::new));
                let failed = Attributes {
                    error_code: code,
                    ..attributes.clone()
                };
                t.record(Record::log(
                    Name::JobFailed,
                    Severity::Error,
                    failed.clone(),
                ));
                t.record(Record::metric(Name::JobFailures, 1.0, failed));
                t.record(Record::metric(
                    Name::JobAttempts,
                    attempt as f64,
                    attributes,
                ));
            }
            _ => {}
        }
    }
    /// Samples each module's queue, then sends what telemetry holds. Errors
    /// are logged; nothing waits on the collector.
    #[doc(hidden)]
    pub async fn flush_telemetry(&self) {
        let Some(t) = &self.inner.telemetry else {
            return;
        };
        let queued: HashMap<String, i64> = {
            let db = self.inner.db.lock().unwrap();
            let rows = db
                .prepare("SELECT json_extract(request,'$.execution_profile.adapter_id'),COUNT(*) FROM executions WHERE status='queued' GROUP BY 1")
                .and_then(|mut stmt| {
                    stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
                        .collect::<Result<HashMap<_, _>, _>>()
                });
            rows.unwrap_or_default()
        };
        for m in &self.inner.config.modules {
            let attributes = Attributes {
                component: Some(Component::of_adapter(&m.adapter_id)),
                ..Default::default()
            };
            let depth = queued.get(&m.adapter_id).copied().unwrap_or(0);
            t.record(Record::metric(Name::QueueDepth, depth as f64, attributes));
        }
        if let Err(e) = t.flush().await {
            eprintln!("telemetry export failed: {e}");
        }
    }
    fn claim_next(&self) -> Result<Option<Claim>, ApiError> {
        let mut db = self.inner.db.lock().unwrap();
        let tx = db.transaction().map_err(internal)?;
        let row:Option<(String,String,String,String,u32,u64)>=tx.query_row("SELECT id,client,book,request,attempt,fence FROM executions WHERE status='queued' ORDER BY rowid LIMIT 1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional().map_err(internal)?;
        let Some((id, client, book, request, attempt, fence)) = row else {
            return Ok(None);
        };
        let attempt = attempt + 1;
        // Fences are host-wide and never reused, so an attempt of a deleted and
        // re-created key can never be mistaken for a new one.
        let drawn: u64 = tx
            .query_row(
                "SELECT COALESCE((SELECT CAST(value AS INTEGER) FROM metadata WHERE key='fence_counter'),0)",
                [],
                |r| r.get(0),
            )
            .map_err(internal)?;
        let highest: u64 = tx
            .query_row("SELECT COALESCE(MAX(fence),0) FROM executions", [], |r| {
                r.get(0)
            })
            .map_err(internal)?;
        let fence = drawn.max(highest).max(fence) + 1;
        tx.execute(
            "INSERT OR REPLACE INTO metadata VALUES('fence_counter',?)",
            [fence.to_string()],
        )
        .map_err(internal)?;
        tx.execute("UPDATE executions SET status='running',revision=revision+1,attempt_next_sequence=0,attempt=?,fence=?,lease=? WHERE id=?",params![attempt,fence,now()+self.inner.config.lease_seconds,id]).map_err(internal)?;
        tx.commit().map_err(internal)?;
        Ok(Some(Claim {
            id,
            client,
            book,
            request: dbjson(request),
            attempt,
            fence,
        }))
    }
    fn renew(&self, id: &str, fence: u64) -> Result<bool, ApiError> {
        let db = self.inner.db.lock().unwrap();
        Ok(db.execute("UPDATE executions SET lease=? WHERE id=? AND fence=? AND status='running' AND lease>?",params![now()+self.inner.config.lease_seconds,id,fence,now()]).map_err(internal)?==1)
    }
    fn fail_attempt(
        &self,
        id: &str,
        fence: u64,
        code: &str,
        message: &str,
        retryable: bool,
    ) -> Result<(), ApiError> {
        let result = self.fail_attempt_inner(id, fence, code, message, retryable);
        self.settle_deleting();
        result
    }
    fn fail_attempt_inner(
        &self,
        id: &str,
        fence: u64,
        code: &str,
        message: &str,
        retryable: bool,
    ) -> Result<(), ApiError> {
        let mut db = self.inner.db.lock().unwrap();
        let tx = db.transaction().map_err(internal)?;
        let attempt: Option<(u32, String)> = tx
            .query_row(
                "SELECT attempt,client FROM executions WHERE id=? AND fence=? AND status='running'",
                params![id, fence],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(internal)?;
        let Some((attempt, owner)) = attempt else {
            return Ok(());
        };
        let error = json!({"code":portable_error(code),"message":message,"retryable":retryable});
        tx.execute(
            "UPDATE executions SET status=?,revision=revision+1,error=?,lease=0 WHERE id=?",
            params![
                if code == "worker_lost" {
                    "worker_lost"
                } else {
                    "failed"
                },
                error.to_string(),
                id
            ],
        )
        .map_err(internal)?;
        append_event(
            &tx,
            id,
            json!({"execution_id":public_id(&owner, id),"attempt_id":format!("{}-attempt-{attempt}",public_id(&owner, id)),"type":"failed","error":error}),
            self.inner.config.retained_events,
        )?;
        tx.commit().map_err(internal)
    }
}
impl Claim {
    fn public(&self) -> &str {
        public_id(&self.client, &self.id)
    }
}
struct Claim {
    id: String,
    client: String,
    book: String,
    request: Value,
    attempt: u32,
    fence: u64,
}
/// One attempt's processor output as it is accepted, line by line.
struct AttemptEvents<'a> {
    claim: &'a Claim,
    store: &'a std::path::Path,
    attempt_id: String,
    expected: u64,
    terminal: Option<Value>,
}
/// How a processor run ended.
enum Ran {
    /// Its output ended; the held terminal event is still to be published.
    Ended,
    /// The lease was lost; the processor was killed and the attempt failed.
    LeaseLost,
}
const MAX_EVENT_LINE: usize = 1024 * 1024;
/// How often a serving host finishes books whose deletion began elsewhere.
const SWEEP_INTERVAL: Duration = Duration::from_secs(2);
const RETENTION_INTERVAL: Duration = Duration::from_secs(60);
/// The wall-clock limit on one processor run, for both module kinds.
const WALL_LIMIT: Duration = Duration::from_secs(300);
fn wall_limit_exceeded() -> ApiError {
    bad(
        "resource_exhausted",
        "Processor exceeded 300-second wall limit",
    )
}
fn oversized_event() -> ApiError {
    bad("resource_exhausted", "Processor event exceeds 1 MiB")
}
impl Host {
    /// Refuses a module whose processor files changed since startup: a worker
    /// started now would load other code than the warm ones and than the
    /// `describe` this host holds, so one pool would mix versions. Every job
    /// of that module is refused until the host restarts.
    fn check_module_unchanged(&self, module: &Module) -> Result<(), ApiError> {
        let files = self.inner.module_files.get(&module.adapter_id);
        for (path, identity) in files.into_iter().flatten() {
            if file_identity(path).ok().as_ref() != Some(identity) {
                let message = format!(
                    "{}: {} changed since the server started; restart the server so that every worker runs one version",
                    module.adapter_id,
                    path.display()
                );
                eprintln!("{message}");
                return Err(ApiError {
                    status: StatusCode::SERVICE_UNAVAILABLE,
                    code: "unavailable",
                    message,
                });
            }
        }
        Ok(())
    }
    async fn execute(&self, claim: Claim) -> Result<(), ApiError> {
        let (_, _, adapter) = validate_request(&claim.request)?;
        let module = self
            .inner
            .config
            .modules
            .iter()
            .find(|m| m.adapter_id == adapter)
            .unwrap()
            .clone();
        self.check_module_unchanged(&module)?;
        let attempt_id = format!("{}-attempt-{}", claim.public(), claim.attempt);
        let invocation =
            json!({"execution_id":claim.public(),"attempt_id":attempt_id,"request":claim.request});
        if module.kind == ModuleKind::Library {
            return self
                .execute_library(&module, &claim, attempt_id, &invocation)
                .await;
        }
        // A command gets a fresh store for each attempt.
        let store = self.inner.config.data_dir.join("attempts").join(format!(
            "{}-{}",
            digest(claim.id.as_bytes()),
            claim.fence
        ));
        fs::create_dir_all(store.join("objects"))
            .map_err(|e| host_io("Could not make the attempt store", e))?;
        self.link_inputs(&module, &claim, &store)?;
        let mut events = AttemptEvents {
            claim: &claim,
            store: &store,
            attempt_id,
            expected: 0,
            terminal: None,
        };
        match self.run_command(&module, &invocation, &mut events).await? {
            Ran::LeaseLost => Ok(()),
            Ran::Ended => {
                self.finish_events(events)?;
                // Objects are durable in the host before deleting the isolated attempt store.
                let _ = fs::remove_dir_all(&store);
                Ok(())
            }
        }
    }
    /// Runs a library attempt on one seat of the module's worker pool. The seat
    /// is held from before the inputs are linked into its store until the
    /// events are published, so no other job touches that store meanwhile.
    async fn execute_library(
        &self,
        module: &Module,
        claim: &Claim,
        attempt_id: String,
        invocation: &Value,
    ) -> Result<(), ApiError> {
        let pool = self
            .inner
            .pools
            .get(&module.adapter_id)
            .ok_or_else(|| internal("library module has no worker pool"))?;
        let Some((mut seat, store)) = self.ready_seat(pool, claim).await? else {
            return Ok(());
        };
        self.link_inputs(module, claim, &store)?;
        let mut events = AttemptEvents {
            claim,
            store: &store,
            attempt_id,
            expected: 0,
            terminal: None,
        };
        match self
            .run_library(pool, &mut seat, invocation, &mut events)
            .await?
        {
            Ran::LeaseLost => Ok(()),
            Ran::Ended => self.finish_events(events),
        }
    }
    /// Waits for a free seat and readies its store, renewing the lease
    /// meanwhile. `None` when the lease was lost (the attempt is failed).
    async fn ready_seat<'p>(
        &self,
        pool: &'p WorkerPool,
        claim: &Claim,
    ) -> Result<Option<(pool::Held<'p>, PathBuf)>, ApiError> {
        let ready = async {
            let mut seat = pool.seat().await?;
            let store = seat.prepare().await?;
            Ok::<_, ApiError>((seat, store))
        };
        tokio::pin!(ready);
        let mut renew = tokio::time::interval(Duration::from_millis(250));
        loop {
            tokio::select! {
                biased;
                _ = renew.tick() => {
                    if !self.renew(&claim.id, claim.fence)? {
                        self.fail_attempt(&claim.id, claim.fence, "unavailable", "Attempt lease expired; worker lost", true)?;
                        return Ok(None);
                    }
                }
                ready = &mut ready => return ready.map(Some),
            }
        }
    }
    /// Links the request's inputs into `store/objects`: resident model assets
    /// from the module's store, never copied; other inputs from the host object
    /// store. (A library seat links its module's `profiles/` itself.)
    fn link_inputs(
        &self,
        module: &Module,
        claim: &Claim,
        store: &std::path::Path,
    ) -> Result<(), ApiError> {
        let refs: Vec<ArtifactRef> =
            serde_json::from_value(claim.request["input_artifacts"].clone()).map_err(internal)?;
        let resident = self.resident_model_assets(&claim.request)?;
        for reference in &refs {
            let to = store.join("objects").join(&reference.sha256);
            if resident.contains(reference) {
                // Verified at startup; never copied, so a failed link is retryable.
                // A library seat already holds it: the link is kept, not made again.
                let owner = module.store.as_ref().ok_or_else(|| internal("no store"))?;
                pool::keep_or_link(&owner.join("objects").join(&reference.sha256), &to)?;
            } else {
                self.validate_stored(reference)?;
                link_or_copy(&self.object_path(&reference.sha256), &to)?;
            }
        }
        Ok(())
    }
    /// Runs one `binary execute --store ATTEMPT` child and feeds its stdout lines.
    async fn run_command(
        &self,
        module: &Module,
        invocation: &Value,
        events: &mut AttemptEvents<'_>,
    ) -> Result<Ran, ApiError> {
        let (claim, store) = (events.claim, events.store);
        let mut child = Command::new(&module.binary)
            .args(&module.args)
            .arg("execute")
            .arg("--store")
            .arg(store)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| host_io("Could not start the processor", e))?;
        let mut stdin = child.stdin.take().unwrap();
        let input = canonical(invocation)?;
        tokio::spawn(async move {
            let _ = stdin.write_all(&input).await;
            let _ = stdin.shutdown().await;
        });
        let mut stderr = child.stderr.take().unwrap();
        let diagnostic_path = store.join("diagnostics.log");
        tokio::spawn(async move {
            // Drain continuously; cap retained diagnostics so a module cannot exhaust host memory.
            let mut retained = Vec::new();
            let mut buffer = [0u8; 4096];
            loop {
                match stderr.read(&mut buffer).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let keep = n.min(64 * 1024usize - retained.len());
                        retained.extend_from_slice(&buffer[..keep]);
                    }
                }
            }
            let _ = atomic_file(&diagnostic_path, &retained);
        });
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut line = Vec::new();
        let mut renew = tokio::time::interval(Duration::from_millis(250));
        let deadline = tokio::time::sleep(self.wall_limit());
        tokio::pin!(deadline);
        loop {
            let limit = (MAX_EVENT_LINE + 1).saturating_sub(line.len()) as u64;
            let next = async {
                (&mut stdout)
                    .take(limit)
                    .read_until(b'\n', &mut line)
                    .await
                    .map_err(|e| host_io("Could not read the processor's output", e))
            };
            tokio::select! {
                biased;
                _ = &mut deadline => {
                    let _ = child.kill().await;
                    return Err(wall_limit_exceeded());
                }
                _ = renew.tick() => {
                    if !self.renew(&claim.id, claim.fence)? {
                        let _ = child.kill().await;
                        self.fail_attempt(&claim.id, claim.fence, "unavailable", "Attempt lease expired; worker lost", true)?;
                        return Ok(Ran::LeaseLost);
                    }
                    continue;
                }
                read = next => {
                    let n = read?;
                    if line.len() > MAX_EVENT_LINE {
                        let _ = child.kill().await;
                        return Err(oversized_event());
                    }
                    if n == 0 && line.is_empty() {
                        break;
                    }
                    let accepted = self.accept_event_line(events, &line);
                    line.clear();
                    if let Err(e) = accepted {
                        let _ = child.kill().await;
                        return Err(e);
                    }
                }
            }
        }
        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .map_err(|_| bad("unavailable", "Processor did not exit after closing stdout"))?
            .map_err(|e| host_io("Could not wait for the processor", e))?;
        if !status.success()
            && events
                .terminal
                .as_ref()
                .is_some_and(|e| e["type"] == "completed")
        {
            return Err(bad(
                "unavailable",
                "Processor claimed completion but exited unsuccessfully",
            ));
        }
        Ok(Ran::Ended)
    }
    /// Runs the invocation on the held seat's warm worker and feeds the
    /// returned NDJSON through the same line rules as a command's stdout.
    async fn run_library(
        &self,
        pool: &WorkerPool,
        seat: &mut pool::Held<'_>,
        invocation: &Value,
        events: &mut AttemptEvents<'_>,
    ) -> Result<Ran, ApiError> {
        let (claim, store) = (events.claim, events.store);
        let call = seat.call(invocation, self.wall_limit());
        tokio::pin!(call);
        let mut renew = tokio::time::interval(Duration::from_millis(250));
        let output = loop {
            tokio::select! {
                biased;
                _ = renew.tick() => {
                    if !self.renew(&claim.id, claim.fence)? {
                        pool.kill_busy(store);
                        self.fail_attempt(&claim.id, claim.fence, "unavailable", "Attempt lease expired; worker lost", true)?;
                        return Ok(Ran::LeaseLost);
                    }
                }
                output = &mut call => break output?,
            }
        };
        // The C call returns every event at once, when it ends.
        for line in output.as_bytes().split_inclusive(|b| *b == b'\n') {
            self.accept_event_line(events, line)?;
        }
        Ok(Ran::Ended)
    }
    /// The processor stdout rules both module kinds share, for one line: the
    /// 1 MiB limit, strict JSON, event identity and order, publication of
    /// non-terminal events, and holding back the single terminal event.
    fn accept_event_line(
        &self,
        events: &mut AttemptEvents<'_>,
        line: &[u8],
    ) -> Result<(), ApiError> {
        if line.len() > MAX_EVENT_LINE {
            return Err(oversized_event());
        }
        let event: Value = strict_json::parse(line).map_err(|_| {
            bad(
                "integrity_failure",
                "Processor stdout must contain only JSON Lines events",
            )
        })?;
        validate_event(
            &event,
            events.claim.public(),
            &events.attempt_id,
            events.expected,
        )?;
        events.expected += 1;
        if events.terminal.is_some() {
            return Err(bad(
                "integrity_failure",
                "Events after terminal processor event",
            ));
        }
        let kind = event["type"].as_str().unwrap();
        if ["completed", "failed", "cancelled"].contains(&kind) {
            events.terminal = Some(event);
            Ok(())
        } else {
            self.publish(events.claim, events.store, event)
        }
    }
    /// After the processor's output ends: requires and publishes its terminal
    /// event. (The caller then frees the attempt store.)
    fn finish_events(&self, events: AttemptEvents<'_>) -> Result<(), ApiError> {
        let event = events.terminal.ok_or_else(|| {
            bad(
                "integrity_failure",
                "Processor exited without a terminal event",
            )
        })?;
        self.publish(events.claim, events.store, event)
    }
    fn publish(
        &self,
        claim: &Claim,
        store: &std::path::Path,
        event: Value,
    ) -> Result<(), ApiError> {
        let result = self.publish_inner(claim, store, event);
        self.settle_deleting();
        result
    }
    fn publish_inner(
        &self,
        claim: &Claim,
        store: &std::path::Path,
        event: Value,
    ) -> Result<(), ApiError> {
        let mut db = self.inner.db.lock().unwrap();
        let tx = db.transaction().map_err(internal)?;
        let current: Option<(u64, String, u64)> = tx
            .query_row(
                "SELECT fence,status,lease FROM executions WHERE id=?",
                [&claim.id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(internal)?;
        if !current.is_some_and(|(f, s, l)| f == claim.fence && s == "running" && l > now()) {
            return Err(conflict(
                "stale_fence",
                "Attempt no longer owns a live lease",
            ));
        }
        let module_assets = self.module_resident_assets(&claim.request);
        let kind = event["type"].as_str().unwrap_or("");
        let input_refs: Vec<ArtifactRef> =
            serde_json::from_value(claim.request["input_artifacts"].clone()).map_err(internal)?;
        let granted: HashSet<ArtifactRef> = input_refs.iter().cloned().collect();
        if kind == "completed" {
            let installed = self
                .inner
                .config
                .modules
                .iter()
                .find(|m| m.adapter_id == claim.request["execution_profile"]["adapter_id"])
                .map(|m| m.adapter_version.as_str());
            validate_result(&event["result"], &claim.request, &granted, installed)?;
            // Resident model assets are server-held; no output may publish one.
            let outputs: Vec<ArtifactRef> =
                serde_json::from_value(event["result"]["output_refs"].clone()).map_err(|_| {
                    bad("integrity_failure", "Result output_refs must be references")
                })?;
            if outputs
                .iter()
                .any(|o| module_assets.iter().any(|a| a.sha256 == o.sha256))
            {
                return Err(bad(
                    "integrity_failure",
                    "Output references a server-held model asset",
                ));
            }
        }
        let mut references = vec![];
        collect_refs(&event, &mut references)?;
        let resident = self.resident_model_assets(&claim.request)?;
        let mut context = ImportContext {
            db: &tx,
            claim,
            store,
            granted: &granted,
            resident: &resident,
            module_assets: &module_assets,
            seen: HashSet::new(),
        };
        for reference in references {
            self.import_ref(&mut context, &reference, 0)?;
        }
        if kind == "audio_chunk" && event["durability"] != "committed" {
            return Err(bad(
                "unsupported",
                "Host publishes only durable committed chunks",
            ));
        }
        match kind {
            "completed" => {
                tx.execute("UPDATE executions SET status='completed',revision=revision+1,result=?,error=NULL,lease=0 WHERE id=?",params![event["result"].to_string(),claim.id]).map_err(internal)?;
            }
            "failed" | "cancelled" => {
                tx.execute(
                    "UPDATE executions SET status=?,revision=revision+1,error=?,lease=0 WHERE id=?",
                    params![kind, event["error"].to_string(), claim.id],
                )
                .map_err(internal)?;
            }
            _ => {}
        }
        append_event(&tx, &claim.id, event, self.inner.config.retained_events)?;
        tx.commit().map_err(internal)
    }
    fn import_ref(
        &self,
        context: &mut ImportContext<'_>,
        reference: &ArtifactRef,
        depth: usize,
    ) -> Result<(), ApiError> {
        reference.validate()?;
        if depth > 64 || context.seen.len() > 10000 {
            return Err(bad(
                "resource_exhausted",
                "Artifact dependency graph exceeds host limits",
            ));
        }
        if !context.seen.insert(reference.clone()) {
            return Ok(());
        }
        let server_held = context
            .module_assets
            .iter()
            .any(|a| a.sha256 == reference.sha256);
        if server_held {
            if context.resident.contains(reference) {
                // Named exactly in the request's `model_assets`: it lives in the
                // module's store, never in the host store.
                return Ok(());
            }
            // Every model file of the module is linked into every worker store,
            // so one the request did not name (or its bytes under another
            // tuple) would otherwise be read from there, imported and granted.
            return Err(bad(
                "integrity_failure",
                "Reference names a server-held model file the request did not name in model_assets",
            ));
        }
        if context.granted.contains(reference) {
            return self.validate_grant(
                context.db,
                &context.claim.client,
                &context.claim.book,
                reference,
            );
        }
        let path = context.store.join("objects").join(&reference.sha256);
        let metadata = fs::symlink_metadata(&path).map_err(|_| {
            bad(
                "integrity_failure",
                "Processor referenced missing output bytes",
            )
        })?;
        if !metadata.file_type().is_file()
            || metadata.len() > self.inner.config.max_artifact_bytes as u64
        {
            return Err(bad(
                "integrity_failure",
                "Output must be a bounded regular file",
            ));
        }
        let bytes = fs::read(&path)
            .map_err(|_| bad("integrity_failure", "Processor output is unreadable"))?;
        if bytes.len() as u64 != reference.byte_length || digest(&bytes) != reference.sha256 {
            return Err(bad(
                "integrity_failure",
                "Processor output digest/size mismatch",
            ));
        }
        validate_json_artifact(reference, &bytes)?;
        if reference.media_type == "application/json" || reference.media_type.ends_with("+json") {
            let value: Value = serde_json::from_slice(&bytes)
                .map_err(|_| bad("integrity_failure", "Processor output is not JSON"))?;
            let mut refs = vec![];
            collect_refs(&value, &mut refs)?;
            for nested in refs {
                self.import_ref(context, &nested, depth + 1)?;
            }
        }
        let prior: Option<String> = context
            .db
            .query_row(
                "SELECT reference FROM artifacts WHERE hash=?",
                [&reference.sha256],
                |r| r.get(0),
            )
            .optional()
            .map_err(internal)?;
        if let Some(prior) = prior {
            if serde_json::from_str::<ArtifactRef>(&prior).map_err(internal)? != *reference {
                return Err(bad(
                    "integrity_failure",
                    "Output conflicts with registered reference metadata",
                ));
            }
            self.validate_stored(reference)?;
        } else {
            atomic_object(&self.object_path(&reference.sha256), &bytes)
                .map_err(|e| host_io("Could not store an output", e.message))?;
            context
                .db
                .execute(
                    "INSERT INTO artifacts VALUES(?,?)",
                    params![
                        reference.sha256,
                        serde_json::to_string(reference).map_err(internal)?
                    ],
                )
                .map_err(internal)?;
        }
        context
            .db
            .execute(
                "INSERT INTO grants(client,book,hash,granted) VALUES(?,?,?,?) ON CONFLICT(client,book,hash) DO UPDATE SET granted=excluded.granted",
                params![context.claim.client, context.claim.book, reference.sha256, now() as i64],
            )
            .map_err(internal)?;
        context
            .db
            .execute(
                "INSERT OR IGNORE INTO execution_artifacts VALUES(?,?)",
                params![context.claim.id, reference.sha256],
            )
            .map_err(internal)?;
        Ok(())
    }
}
struct ImportContext<'a> {
    db: &'a Connection,
    claim: &'a Claim,
    store: &'a std::path::Path,
    granted: &'a HashSet<ArtifactRef>,
    resident: &'a HashSet<ArtifactRef>,
    module_assets: &'a [ArtifactRef],
    seen: HashSet<ArtifactRef>,
}
fn closed_object<'a>(
    v: &'a Value,
    required: &[&str],
    optional: &[&str],
) -> Result<&'a serde_json::Map<String, Value>, ApiError> {
    let m = v
        .as_object()
        .ok_or_else(|| bad("integrity_failure", "Expected protocol object"))?;
    if required.iter().any(|k| !m.contains_key(*k))
        || m.keys()
            .any(|k| !required.contains(&k.as_str()) && !optional.contains(&k.as_str()))
    {
        return Err(bad(
            "integrity_failure",
            "Protocol object fields do not match v1 shape",
        ));
    }
    Ok(m)
}
fn validate_error(error: &Value) -> Result<(), ApiError> {
    closed_object(error, &["code", "message", "retryable"], &[])?;
    if !error["code"].as_str().is_some_and(|c| {
        [
            "unsupported",
            "invalid_input",
            "conflict",
            "resource_exhausted",
            "unavailable",
            "integrity_failure",
            "cancelled",
        ]
        .contains(&c)
    }) || !error["message"].as_str().is_some_and(|s| !s.is_empty())
        || !error["retryable"].is_boolean()
    {
        return Err(bad("integrity_failure", "Invalid typed processor error"));
    }
    Ok(())
}
fn validate_event(event: &Value, id: &str, attempt: &str, sequence: u64) -> Result<(), ApiError> {
    if event["execution_id"] != id
        || event["attempt_id"] != attempt
        || event["sequence"] != sequence
    {
        return Err(bad(
            "integrity_failure",
            "Processor event identity or sequence mismatch",
        ));
    }
    let base = ["execution_id", "attempt_id", "sequence", "type"];
    match event["type"].as_str().unwrap_or("") {
        "progress" => {
            let required = [base.as_slice(), &["done", "total"]].concat();
            closed_object(event, &required, &["message"])?;
            if event["done"].as_u64().is_none() || event["total"].as_u64().is_none() {
                return Err(bad("integrity_failure", "Progress counts must be unsigned"));
            }
        }
        "artifact" => {
            let required = [base.as_slice(), &["artifact"]].concat();
            closed_object(event, &required, &[])?;
            let reference: ArtifactRef = serde_json::from_value(event["artifact"].clone())
                .map_err(|_| {
                    bad(
                        "integrity_failure",
                        "Artifact event requires a full artifact reference",
                    )
                })?;
            reference.validate()?;
        }
        "audio_chunk" => {
            let required = [
                base.as_slice(),
                &[
                    "audio",
                    "sample_range",
                    "channels",
                    "encoding",
                    "durability",
                ],
            ]
            .concat();
            closed_object(event, &required, &[])?;
            let audio: ArtifactRef =
                serde_json::from_value(event["audio"].clone()).map_err(|_| {
                    bad(
                        "integrity_failure",
                        "Audio event requires a full audio reference",
                    )
                })?;
            audio.validate()?;
            if audio.schema_id != "whisperbook.audio_bytes" {
                return Err(bad(
                    "integrity_failure",
                    "Audio chunk must reference audio_bytes",
                ));
            }
            let range = &event["sample_range"];
            closed_object(range, &["start_frame", "end_frame", "sample_rate"], &[])?;
            if !range["start_frame"]
                .as_u64()
                .zip(range["end_frame"].as_u64())
                .is_some_and(|(a, b)| a <= b)
                || !range["sample_rate"].as_u64().is_some_and(|v| v > 0)
                || !event["channels"].as_u64().is_some_and(|v| v > 0)
                || !["pcm_s16le", "wav"].contains(&event["encoding"].as_str().unwrap_or(""))
            {
                return Err(bad("integrity_failure", "Invalid audio chunk framing"));
            }
        }
        "completed" => {
            let required = [base.as_slice(), &["result"]].concat();
            closed_object(event, &required, &[])?;
        }
        "failed" | "cancelled" => {
            let required = [base.as_slice(), &["error"]].concat();
            closed_object(event, &required, &[])?;
            validate_error(&event["error"])?;
            if event["type"] == "cancelled" && event["error"]["code"] != "cancelled" {
                return Err(bad(
                    "integrity_failure",
                    "Cancelled event requires cancelled error",
                ));
            }
        }
        _ => return Err(bad("integrity_failure", "Unknown processor event type")),
    }
    Ok(())
}
/// `installed` is the module's configured adapter version: a processor running
/// a listed older version may name itself in provenance by the version it is,
/// while its `execution_profile` must still be exactly the one requested.
fn validate_result(
    result: &Value,
    request: &Value,
    granted: &HashSet<ArtifactRef>,
    installed: Option<&str>,
) -> Result<(), ApiError> {
    closed_object(
        result,
        &[
            "input_dependencies",
            "output_refs",
            "coverage",
            "implementation_provenance",
            "quality_observations",
        ],
        &[],
    )?;
    let deps: Vec<ArtifactRef> = serde_json::from_value(result["input_dependencies"].clone())
        .map_err(|_| {
            bad(
                "integrity_failure",
                "Result input_dependencies must be references",
            )
        })?;
    if deps.iter().any(|r| !granted.contains(r)) {
        return Err(bad(
            "integrity_failure",
            "Result claims undeclared input dependency",
        ));
    }
    let _: Vec<ArtifactRef> = serde_json::from_value(result["output_refs"].clone())
        .map_err(|_| bad("integrity_failure", "Result output_refs must be references"))?;
    closed_object(
        &result["coverage"],
        &["status"],
        &["source_ranges", "missing_ranges"],
    )?;
    if !["partial", "complete"].contains(&result["coverage"]["status"].as_str().unwrap_or(""))
        || !result["quality_observations"].is_array()
    {
        return Err(bad(
            "integrity_failure",
            "Invalid result coverage or quality observations",
        ));
    }
    for key in ["source_ranges", "missing_ranges"] {
        if let Some(value) = result["coverage"].get(key) {
            let ranges = value
                .as_array()
                .ok_or_else(|| bad("integrity_failure", "Coverage ranges must be arrays"))?;
            for range in ranges {
                closed_object(range, &["start", "end"], &[])?;
                if !range["start"]
                    .as_u64()
                    .zip(range["end"].as_u64())
                    .is_some_and(|(a, b)| a <= b)
                {
                    return Err(bad(
                        "integrity_failure",
                        "Coverage ranges must be unsigned and half-open",
                    ));
                }
            }
        }
    }
    for observation in result["quality_observations"].as_array().unwrap() {
        closed_object(observation, &["code", "message", "severity"], &[])?;
        if !observation["code"].as_str().is_some_and(|s| !s.is_empty())
            || !observation["message"].is_string()
            || !["info", "warning", "error"]
                .contains(&observation["severity"].as_str().unwrap_or(""))
        {
            return Err(bad("integrity_failure", "Invalid quality observation"));
        }
    }
    let provenance = &result["implementation_provenance"];
    closed_object(
        provenance,
        &[
            "adapter_id",
            "adapter_version",
            "execution_profile",
            "diagnostic",
        ],
        &[],
    )?;
    if provenance["execution_profile"] != request["execution_profile"]
        || provenance["adapter_id"] != request["execution_profile"]["adapter_id"]
        || (provenance["adapter_version"] != request["execution_profile"]["adapter_version"]
            && installed.is_none_or(|v| provenance["adapter_version"] != v))
        || !provenance["diagnostic"].is_boolean()
    {
        return Err(bad(
            "integrity_failure",
            "Result provenance does not match exact requested profile",
        ));
    }
    Ok(())
}

/// The portable error of a failed attempt. A host failure (`internal`: its
/// ledger, its disk; or a host object it cannot read) is `unavailable` and
/// retryable; every failure the processor causes is classified where it is
/// found, and any other host code is `integrity_failure`.
fn portable_error(code: &str) -> &str {
    match code {
        "unsupported" | "invalid_input" | "conflict" | "resource_exhausted" | "unavailable"
        | "integrity_failure" | "cancelled" => code,
        "stale_fence" => "conflict",
        "internal" | "artifact_unavailable" => "unavailable",
        _ => "integrity_failure",
    }
}
#[cfg(test)]
mod tests;

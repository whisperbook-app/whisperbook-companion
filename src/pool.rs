//! Worker pools for `library` modules. A pool has `max_workers` seats. A seat
//! is one worker's place: a fixed attempt store,
//! `data/attempts/<adapter_id>-worker-<n>`, and between jobs the warm
//! `whisperbook-companion worker` subprocess that keeps the processor's models
//! loaded. A job holds one seat from before its inputs are linked until its
//! output is published, so the store path a worker sees never changes and a
//! processor that keys warm state by that path stays warm.
//!
//! Between jobs a seat's store keeps only its links to the module's resident
//! model assets (`objects/<sha256>`) and `profiles/*`, so their files' ctime
//! does not change from job to job; a link stays only while it is the module
//! store's own file (same inode), and is made again otherwise. Everything else
//! a job leaves is removed when the seat is freed and again before the next
//! job. A worker that dies, answers `{"error":…}`, breaks the protocol, overruns
//! its wall limit or is killed for a cancelled attempt is dropped; the next job
//! on its seat waits for it to exit, empties the store completely, links in
//! fresh and starts a new worker.
use crate::{ApiError, Module, bad, host_io, internal, wall_limit_exceeded};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{Semaphore, SemaphorePermit},
};

/// Upper bound on one worker reply line: the JSON-escaped NDJSON of one call.
const MAX_REPLY_BYTES: u64 = 64 * 1024 * 1024;

/// How long a seat waits for its killed or dead worker to exit before the
/// store may be emptied for the next job.
const EXIT_WAIT: Duration = Duration::from_secs(5);

pub(crate) struct WorkerPool {
    adapter_id: String,
    binary: PathBuf,
    library: PathBuf,
    prefix: String,
    /// The module's host store: `objects/<sha256>` of each resident asset,
    /// and `profiles/`.
    module_store: PathBuf,
    /// The resident assets' digests, linked into every seat's `objects/`.
    resident: Vec<String>,
    /// One permit per seat no job holds.
    open: Semaphore,
    /// The seats no job holds.
    free: Mutex<Vec<Seat>>,
    /// Workers serving a call, by their seat's store.
    busy: Mutex<HashMap<PathBuf, Arc<Process>>>,
}

/// One worker's place in the pool.
struct Seat {
    /// The attempt store every job on this seat is given.
    store: PathBuf,
    /// The warm worker, kept between jobs while it stays healthy.
    worker: Option<Worker>,
    /// The process that last served from `store`. When it did not come back
    /// healthy, the next job waits for it to exit before emptying the store.
    last: Option<Arc<Process>>,
}

/// A seat held by one job. Dropped, it removes the store and frees the seat.
pub(crate) struct Held<'a> {
    pool: &'a WorkerPool,
    seat: Option<Seat>,
    // Released after `drop` has returned the seat to the free list.
    _permit: SemaphorePermit<'a>,
}

struct Process {
    child: Mutex<Child>,
    killed: AtomicBool,
}
impl Process {
    fn kill(&self) {
        self.killed.store(true, Ordering::SeqCst);
        let _ = self.child.lock().unwrap().start_kill();
    }
    fn exited(&self) -> bool {
        !matches!(self.child.lock().unwrap().try_wait(), Ok(None))
    }
}

struct Worker {
    process: Arc<Process>,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}
impl Drop for Worker {
    fn drop(&mut self) {
        // Only a warm worker is kept, on its seat; any other is dropped, ending its process.
        self.process.kill();
    }
}

/// Marks a worker busy on an attempt store until the call ends. Dropped
/// before `finish` (the call's future was dropped), it kills the worker.
struct Busy<'a> {
    pool: &'a WorkerPool,
    store: PathBuf,
    process: Arc<Process>,
    finished: bool,
}
impl Busy<'_> {
    /// Ends the busy mark; returns whether `kill_busy` killed the worker first.
    fn finish(mut self) -> bool {
        self.finished = true;
        self.release();
        self.process.killed.load(Ordering::SeqCst)
    }
    fn release(&self) {
        let mut busy = self.pool.busy.lock().unwrap();
        if busy
            .get(&self.store)
            .is_some_and(|p| Arc::ptr_eq(p, &self.process))
        {
            busy.remove(&self.store);
        }
    }
}
impl Drop for Busy<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.release();
            self.process.kill();
        }
    }
}

impl WorkerPool {
    /// The pool of a `library` module, whose seat `n` stores its jobs in
    /// `<attempts>/<adapter_id>-worker-<n>`.
    pub(crate) fn new(
        module: &Module,
        binary: PathBuf,
        library: PathBuf,
        prefix: String,
        attempts: &Path,
    ) -> Self {
        // Reversed, so the first job takes seat 0.
        let seats = (0..module.max_workers)
            .rev()
            .map(|n| Seat {
                store: attempts.join(format!("{}-worker-{n}", module.adapter_id)),
                worker: None,
                last: None,
            })
            .collect();
        Self {
            adapter_id: module.adapter_id.clone(),
            binary,
            library,
            prefix,
            module_store: module.store.clone().unwrap_or_default(),
            resident: module
                .resident_assets
                .iter()
                .map(|a| a.sha256.clone())
                .collect(),
            open: Semaphore::new(module.max_workers),
            free: Mutex::new(seats),
            busy: Mutex::new(HashMap::new()),
        }
    }

    /// Waits for a free seat, preferring one whose worker is warm. Waiting has
    /// no timeout of its own: the caller abandons the wait by dropping the
    /// future, which touches no seat.
    pub(crate) async fn seat(&self) -> Result<Held<'_>, ApiError> {
        let permit = self.open.acquire().await.map_err(internal)?;
        let seat = {
            let mut free = self.free.lock().unwrap();
            let warm = free
                .iter()
                .rposition(|s| s.worker.as_ref().is_some_and(|w| !w.process.exited()));
            let index = warm
                .or(free.len().checked_sub(1))
                .ok_or_else(|| internal("no free worker seat"))?;
            free.remove(index)
        };
        Ok(Held {
            pool: self,
            seat: Some(seat),
            _permit: permit,
        })
    }

    /// Kills the worker serving `attempt_store`, if one is.
    pub(crate) fn kill_busy(&self, attempt_store: &Path) {
        // Kill under the busy lock: `Busy::finish` then either removed the
        // entry first, or sees the kill and does not keep the worker warm.
        let mut busy = self.busy.lock().unwrap();
        if let Some(process) = busy.remove(attempt_store) {
            process.kill();
        }
    }

    fn spawn(&self) -> Result<Worker, ApiError> {
        let mut child = Command::new(&self.binary)
            .arg("worker")
            .arg("--library")
            .arg(&self.library)
            .arg("--prefix")
            .arg(&self.prefix)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| {
                eprintln!("{} worker could not start: {e}", self.adapter_id);
                bad("unavailable", "Processor worker could not start")
            })?;
        let stdin = child.stdin.take().ok_or_else(|| internal("worker stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| internal("worker stdout"))?;
        Ok(Worker {
            process: Arc::new(Process {
                child: Mutex::new(child),
                killed: AtomicBool::new(false),
            }),
            stdin,
            stdout: BufReader::new(stdout),
        })
    }
}

impl WorkerPool {
    /// Whether `link`, inside a seat's store at `kept` (`objects` or
    /// `profiles`), is one this pool keeps between jobs: a link to the module
    /// store's own file (same inode) for a resident asset or a profile.
    fn keeps(&self, kept: &str, link: &Path) -> bool {
        let Some(name) = link.file_name().and_then(|n| n.to_str()) else {
            return false;
        };
        if kept == "objects" && !self.resident.iter().any(|sha| sha == name) {
            return false;
        }
        same_file(&self.module_store.join(kept).join(name), link)
    }

    /// Removes everything a job left in `store` except the links kept between
    /// jobs. Directories left empty are removed, the store itself included.
    fn prune(&self, store: &Path) -> std::io::Result<()> {
        let entries = match fs::read_dir(store) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            entries => entries?,
        };
        for entry in entries {
            let path = entry?.path();
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            let holds_links = ["objects", "profiles"].contains(&name)
                && fs::symlink_metadata(&path)?.file_type().is_dir();
            if !holds_links {
                remove_any(&path)?;
                continue;
            }
            for child in fs::read_dir(&path)? {
                let child = child?.path();
                if !self.keeps(name, &child) {
                    remove_any(&child)?;
                }
            }
            if fs::read_dir(&path)?.next().is_none() {
                fs::remove_dir(&path)?;
            }
        }
        if fs::read_dir(store)?.next().is_none() {
            fs::remove_dir(store)?;
        }
        Ok(())
    }

    /// Links every resident asset into `store/objects` and every profile into
    /// `store/profiles`, keeping each link that is already the module store's
    /// own file.
    fn link_kept(&self, store: &Path) -> Result<(), ApiError> {
        for sha in &self.resident {
            keep_or_link(
                &self.module_store.join("objects").join(sha),
                &store.join("objects").join(sha),
            )?;
        }
        let profiles = self.module_store.join("profiles");
        if profiles.is_dir() {
            let io = |e| host_io("Could not link the module's profiles", e);
            fs::create_dir_all(store.join("profiles")).map_err(io)?;
            for entry in fs::read_dir(&profiles).map_err(io)? {
                let entry = entry.map_err(io)?;
                if entry.file_type().map_err(io)?.is_file() {
                    keep_or_link(
                        &entry.path(),
                        &store.join("profiles").join(entry.file_name()),
                    )?;
                }
            }
        }
        Ok(())
    }
}

impl Held<'_> {
    fn seat(&mut self) -> &mut Seat {
        self.seat.as_mut().expect("a held seat")
    }

    /// Readies the seat's store for a new job and returns its path. Under a
    /// warm worker, everything an earlier job left is removed except the kept
    /// links. A worker that did not come back healthy from its last job is
    /// first waited for, then the store is emptied completely. Either way the
    /// resident assets and profiles are then linked in (kept links stay).
    pub(crate) async fn prepare(&mut self) -> Result<PathBuf, ApiError> {
        let pool = self.pool;
        let seat = self.seat();
        if seat.worker.as_ref().is_some_and(|w| w.process.exited()) {
            seat.worker = None;
        }
        let warm = seat.worker.is_some();
        // Kept on the seat until it has exited, even if this wait is abandoned.
        if seat.worker.is_none()
            && let Some(last) = seat.last.clone()
        {
            last.kill();
            let exited = tokio::time::timeout(EXIT_WAIT, async {
                while !last.exited() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            if exited.is_err() {
                return Err(bad(
                    "unavailable",
                    "The previous worker has not exited; its store cannot be reused yet",
                ));
            }
            seat.last = None;
        }
        if !warm || pool.prune(&seat.store).is_err() {
            empty_store(&seat.store).map_err(|e| host_io("Could not empty the worker store", e))?;
        }
        fs::create_dir_all(seat.store.join("objects"))
            .map_err(|e| host_io("Could not make the worker store", e))?;
        pool.link_kept(&seat.store)?;
        Ok(seat.store.clone())
    }

    /// Runs one invocation on the seat's warm worker (starting one if it has
    /// none) and returns the processor's NDJSON verbatim. `limit` starts once
    /// the worker holds the request; a worker still busy after it is killed.
    pub(crate) async fn call(
        &mut self,
        invocation: &Value,
        limit: Duration,
    ) -> Result<String, ApiError> {
        let pool = self.pool;
        let seat = self.seat();
        let store_text = seat
            .store
            .to_str()
            .ok_or_else(|| internal("Attempt store path is not UTF-8"))?;
        let mut request = serde_json::to_vec(&json!({"store":store_text,"invocation":invocation}))
            .map_err(internal)?;
        request.push(b'\n');
        let mut worker = match seat.worker.take() {
            Some(worker) if !worker.process.exited() => worker,
            _ => pool.spawn()?,
        };
        seat.last = Some(worker.process.clone());
        pool.busy
            .lock()
            .unwrap()
            .insert(seat.store.clone(), worker.process.clone());
        let busy = Busy {
            pool,
            store: seat.store.clone(),
            process: worker.process.clone(),
            finished: false,
        };
        let outcome = tokio::time::timeout(limit, worker.exchange(&request)).await;
        let killed = busy.finish();
        // Every path but a clean reply drops `worker`, which kills its process.
        match outcome {
            Err(_) => Err(wall_limit_exceeded()),
            Ok(Err(Broken::Oversized)) => Err(bad(
                "resource_exhausted",
                "Processor worker reply exceeds 64 MiB",
            )),
            Ok(Err(Broken::Lost(diagnostic))) => {
                eprintln!("{} worker dropped: {diagnostic}", pool.adapter_id);
                Err(bad(
                    "unavailable",
                    "Processor worker failed; a new worker starts on the next job",
                ))
            }
            Ok(Ok(output)) => {
                if !killed {
                    seat.worker = Some(worker);
                }
                Ok(output)
            }
        }
    }
}
impl Drop for Held<'_> {
    fn drop(&mut self) {
        if let Some(seat) = self.seat.take() {
            // Between jobs a store holds only its kept links, and nothing once
            // its worker is lost. A worker killed mid-job may still be writing;
            // the next `prepare` waits for it and empties the store again.
            if seat.worker.is_none() || self.pool.prune(&seat.store).is_err() {
                let _ = fs::remove_dir_all(&seat.store);
            }
            self.pool.free.lock().unwrap().push(seat);
        }
    }
}

/// Hard-links `from` at `to`, unless `to` already is that file: a kept link is
/// never made again, so the file's ctime does not change. Never copies.
pub(crate) fn keep_or_link(from: &Path, to: &Path) -> Result<(), ApiError> {
    if same_file(from, to) {
        return Ok(());
    }
    crate::link_strict(from, to).map_err(|e| match e.code {
        "link_crosses_devices" => bad("unavailable", e.message),
        _ => e,
    })
}

/// Whether `link` is a regular file sharing `original`'s inode.
fn same_file(original: &Path, link: &Path) -> bool {
    match (fs::symlink_metadata(original), fs::symlink_metadata(link)) {
        (Ok(a), Ok(b)) => {
            a.file_type().is_file()
                && b.file_type().is_file()
                && a.dev() == b.dev()
                && a.ino() == b.ino()
        }
        _ => false,
    }
}

/// Removes a file, link or directory tree, without following links.
fn remove_any(path: &Path) -> std::io::Result<()> {
    if fs::symlink_metadata(path)?.file_type().is_dir() {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path)
    }
}

/// Removes a seat's store and everything in it. A tree that cannot be removed
/// in place (a processor may leave a directory it cannot be emptied from) is
/// renamed aside, so the seat's path is free for the next job.
fn empty_store(store: &Path) -> std::io::Result<()> {
    match fs::remove_dir_all(store) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            let mut aside = store.as_os_str().to_owned();
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos());
            aside.push(format!(".stale-{nanos}"));
            let aside = PathBuf::from(aside);
            fs::rename(store, &aside)?;
            let _ = fs::remove_dir_all(&aside);
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Why a worker cannot be kept after an exchange.
enum Broken {
    Oversized,
    /// It exited, answered `{"error":…}` or broke the protocol (host-log text).
    Lost(String),
}

impl Worker {
    /// Sends one request line and reads one reply line.
    async fn exchange(&mut self, request: &[u8]) -> Result<String, Broken> {
        let written = match self.stdin.write_all(request).await {
            Ok(()) => self.stdin.flush().await,
            Err(e) => Err(e),
        };
        // A worker that failed to load wrote its error line before exiting, so
        // read the reply even when the request could not be written.
        let mut line = Vec::new();
        let read = (&mut self.stdout)
            .take(MAX_REPLY_BYTES + 1)
            .read_until(b'\n', &mut line)
            .await;
        if line.len() as u64 > MAX_REPLY_BYTES {
            return Err(Broken::Oversized);
        }
        if let Err(e) = read {
            return Err(Broken::Lost(format!("cannot read its reply: {e}")));
        }
        if !line.ends_with(b"\n") {
            return Err(Broken::Lost(match written {
                Err(e) => format!("it exited; the request was not delivered: {e}"),
                Ok(()) => "it exited before replying".into(),
            }));
        }
        let reply: Value = serde_json::from_slice(&line).map_err(|_| {
            Broken::Lost(
                "its reply is not one JSON line (did the processor print to stdout?)".into(),
            )
        })?;
        match (reply.get("output"), reply.get("error")) {
            (Some(Value::String(output)), None) => Ok(output.clone()),
            (None, Some(Value::String(message))) => Err(Broken::Lost(format!("error: {message}"))),
            _ => Err(Broken::Lost(
                "its reply has neither output nor error".into(),
            )),
        }
    }
}

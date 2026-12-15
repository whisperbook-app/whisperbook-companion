//! Warm worker pools for `library` modules with live event streaming, cooperative cancellation,
//! seat-availability reporting, and idle RAM reaping (ADR 0028).
//!
//! Each `Seat` owns a fixed attempt store (`data/attempts/<adapter_id>-worker-<n>`) and a warm
//! `whisperbook-companion worker` subprocess that loads the processor's C library once via
//! `libloading`. Events stream line-by-line via `wb_<prefix>_call_with_events` as they occur.

use crate::config::Module;
use crate::error::{ApiError, bad, host_io, internal, oversized_event, wall_limit_exceeded};
use crate::store::link_strict;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{Notify, Semaphore, SemaphorePermit};
use tokio_util::sync::CancellationToken;

/// Maximum length of one JSON-line message emitted by the worker process.
const MAX_LINE_BYTES: u64 = 2 * 1024 * 1024;
/// Grace window after sending `{"cmd":"cancel"}` before hard-killing a non-cooperative worker.
const COOPERATIVE_CANCEL_GRACE: Duration = Duration::from_secs(2);
/// Maximum time a seat waits for a dead/killed worker to exit before resetting its store.
const EXIT_WAIT: Duration = Duration::from_secs(5);

pub(crate) struct WorkerPool {
    adapter_id: String,
    binary: PathBuf,
    library: PathBuf,
    prefix: String,
    module_store: PathBuf,
    packs_objects_dir: PathBuf,
    resident: Vec<String>,
    open: Semaphore,
    free: Mutex<Vec<Seat>>,
    busy: Mutex<HashMap<PathBuf, Arc<Process>>>,
    work_notify: Arc<Notify>,
}

struct Seat {
    store: PathBuf,
    worker: Option<Worker>,
    last: Option<Arc<Process>>,
    last_used: Option<Instant>,
}

pub(crate) struct Held<'a> {
    pool: &'a WorkerPool,
    seat: Option<Seat>,
    permit: Option<SemaphorePermit<'a>>,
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
        self.process.kill();
    }
}

struct Busy<'a> {
    pool: &'a WorkerPool,
    store: PathBuf,
    process: Arc<Process>,
    finished: bool,
}

impl Busy<'_> {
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
    pub(crate) fn new(
        module: &Module,
        binary: PathBuf,
        library: PathBuf,
        prefix: String,
        attempts: &Path,
        packs_objects_dir: PathBuf,
        work_notify: Arc<Notify>,
    ) -> Self {
        let seats = (0..module.max_workers)
            .rev()
            .map(|n| Seat {
                store: attempts.join(format!("{}-worker-{n}", module.adapter_id)),
                worker: None,
                last: None,
                last_used: None,
            })
            .collect();
        Self {
            adapter_id: module.adapter_id.clone(),
            binary,
            library,
            prefix,
            module_store: module.store.clone().unwrap_or_default(),
            packs_objects_dir,
            resident: module
                .resident_assets
                .iter()
                .map(|a| a.sha256.clone())
                .collect(),
            open: Semaphore::new(module.max_workers),
            free: Mutex::new(seats),
            busy: Mutex::new(HashMap::new()),
            work_notify,
        }
    }

    /// Number of currently idle seats available for immediate scheduling (used by seat-aware `claim_next`).
    pub(crate) fn available_seats(&self) -> usize {
        self.open.available_permits()
    }

    /// Number of warm worker processes currently loaded in idle seats.
    pub(crate) fn warm_idle_count(&self) -> usize {
        self.free
            .lock()
            .unwrap()
            .iter()
            .filter(|s| s.worker.as_ref().is_some_and(|w| !w.process.exited()))
            .count()
    }

    /// Drop idle warm workers untouched for longer than `idle_timeout` to free multi-GB model RAM (ADR 0028).
    pub(crate) fn reap_idle(&self, idle_timeout: Duration) -> usize {
        let now = Instant::now();
        let mut free = self.free.lock().unwrap();
        let mut reaped = 0;
        for seat in free.iter_mut() {
            if let (Some(_), Some(last_used)) = (&seat.worker, seat.last_used)
                && now.saturating_duration_since(last_used) >= idle_timeout
            {
                seat.worker = None;
                seat.last_used = None;
                let _ = fs::remove_dir_all(&seat.store);
                reaped += 1;
            }
        }
        reaped
    }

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
            permit: Some(permit),
        })
    }

    pub(crate) fn kill_busy(&self, attempt_store: &Path) {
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

    fn keeps(&self, kept: &str, link: &Path) -> bool {
        let Some(name) = link.file_name().and_then(|n| n.to_str()) else {
            return false;
        };
        if kept == "objects" {
            if self.resident.iter().any(|sha| sha == name)
                && same_file(&self.module_store.join(kept).join(name), link)
            {
                return true;
            }
            return same_file(&self.packs_objects_dir.join(name), link);
        }
        same_file(&self.module_store.join(kept).join(name), link)
    }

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

    pub(crate) async fn prepare(&mut self) -> Result<PathBuf, ApiError> {
        let pool = self.pool;
        let seat = self.seat();
        if seat.worker.as_ref().is_some_and(|w| w.process.exited()) {
            seat.worker = None;
        }
        let warm = seat.worker.is_some();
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
                    "Previous worker did not exit in time; its store cannot be reused yet",
                ));
            }
            seat.last = None;
        }
        if !warm || pool.prune(&seat.store).is_err() {
            empty_store(&seat.store).map_err(|e| host_io("Could not empty the worker store", e))?;
        }
        fs::create_dir_all(seat.store.join("objects"))
            .map_err(|e| host_io("Could not create the worker store", e))?;
        pool.link_kept(&seat.store)?;
        Ok(seat.store.clone())
    }

    /// Execute one invocation on the warm worker, streaming each `{"event": ...}` line live to
    /// `on_event` and sending `{"cmd":"cancel"}` cooperatively if `cancel` triggers.
    ///
    /// Returns `Ok(true)` if the call finished normally (or cancelled cooperatively), keeping the
    /// warm worker alive for subsequent jobs, or `Ok(false)` if the worker was forcefully killed
    /// after ignoring cooperative cancellation.
    pub(crate) async fn call_streaming<F, Fut>(
        &mut self,
        invocation: &Value,
        limit: Duration,
        cancel: CancellationToken,
        mut on_event: F,
    ) -> Result<bool, ApiError>
    where
        F: FnMut(Value) -> Fut,
        Fut: Future<Output = Result<(), ApiError>>,
    {
        let pool = self.pool;
        let seat = self.seat();
        let store_text = seat
            .store
            .to_str()
            .ok_or_else(|| internal("Attempt store path is not UTF-8"))?;
        let mut request = serde_json::to_vec(&json!({
            "cmd": "call",
            "store": store_text,
            "invocation": invocation,
        }))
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

        let result: Result<StreamOutcome, ApiError> = async {
            let written = match worker.stdin.write_all(&request).await {
                Ok(()) => worker.stdin.flush().await,
                Err(e) => Err(e),
            };
            let wall_deadline = tokio::time::sleep(limit);
            tokio::pin!(wall_deadline);
            let mut cancel_sent = false;
            let cancel_grace = tokio::time::sleep(Duration::from_secs(86_400));
            tokio::pin!(cancel_grace);
            let mut line = Vec::new();

            loop {
                line.clear();
                let read_fut = async {
                    (&mut worker.stdout)
                        .take(MAX_LINE_BYTES + 1)
                        .read_until(b'\n', &mut line)
                        .await
                };
                tokio::select! {
                    biased;
                    _ = &mut wall_deadline => {
                        return Err(wall_limit_exceeded());
                    }
                    _ = cancel.cancelled(), if !cancel_sent => {
                        cancel_sent = true;
                        let _ = worker.stdin.write_all(b"{\"cmd\":\"cancel\"}\n").await;
                        let _ = worker.stdin.flush().await;
                        cancel_grace.as_mut().reset(tokio::time::Instant::now() + COOPERATIVE_CANCEL_GRACE);
                    }
                    _ = &mut cancel_grace, if cancel_sent => {
                        return Ok(StreamOutcome::ForceKilledAfterCancel);
                    }
                    read = read_fut => {
                        if line.len() as u64 > MAX_LINE_BYTES {
                            return Err(oversized_event());
                        }
                        match read {
                            Err(e) => {
                                return Err(bad("unavailable", format!("Cannot read worker reply: {e}")));
                            }
                            Ok(0) => {
                                let msg = match written {
                                    Err(e) => format!("Processor worker exited before receiving request: {e}"),
                                    Ok(()) => "Processor worker exited before completing call".into(),
                                };
                                return Err(bad("unavailable", msg));
                            }
                            Ok(_) => {}
                        }
                        if !line.ends_with(b"\n") {
                            return Err(bad("unavailable", "Processor worker closed stdout mid-line"));
                        }
                        let msg: Value = serde_json::from_slice(&line).map_err(|_| {
                            bad(
                                "unavailable",
                                "Processor worker emitted non-JSON protocol line (did the processor write to stdout?)",
                            )
                        })?;
                        if let Some(err) = msg.get("error").and_then(Value::as_str) {
                            eprintln!("{} worker error: {err}", pool.adapter_id);
                            return Err(bad(
                                "unavailable",
                                "Processor worker failed; a fresh worker starts on the next job",
                            ));
                        }
                        if msg.get("done").and_then(Value::as_bool) == Some(true) {
                            return Ok(StreamOutcome::Done);
                        }
                        if let Some(event) = msg.get("event") {
                            on_event(event.clone()).await?;
                        } else {
                            return Err(bad(
                                "unavailable",
                                "Processor worker emitted unknown protocol message",
                            ));
                        }
                    }
                }
            }
        }
        .await;

        let killed = busy.finish();
        match result {
            Ok(StreamOutcome::Done) => {
                if !killed {
                    seat.worker = Some(worker);
                    seat.last_used = Some(Instant::now());
                }
                Ok(true)
            }
            Ok(StreamOutcome::ForceKilledAfterCancel) => {
                drop(worker);
                Ok(false)
            }
            Err(e) => {
                drop(worker);
                Err(e)
            }
        }
    }
}

enum StreamOutcome {
    Done,
    ForceKilledAfterCancel,
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        if let Some(seat) = self.seat.take() {
            if seat.worker.is_none() || self.pool.prune(&seat.store).is_err() {
                let _ = fs::remove_dir_all(&seat.store);
            }
            self.pool.free.lock().unwrap().push(seat);
        }
        // Release the semaphore permit BEFORE waking scheduler workers so `available_seats()` sees it.
        drop(self.permit.take());
        self.pool.work_notify.notify_waiters();
    }
}

pub(crate) fn keep_or_link(from: &Path, to: &Path) -> Result<(), ApiError> {
    if same_file(from, to) {
        return Ok(());
    }
    link_strict(from, to).map_err(|e| match e.code {
        "link_crosses_devices" => bad("unavailable", e.message),
        _ => e,
    })
}

#[cfg(unix)]
fn same_file(original: &Path, link: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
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

#[cfg(not(unix))]
fn same_file(_original: &Path, _link: &Path) -> bool {
    false
}

fn remove_any(path: &Path) -> std::io::Result<()> {
    if fs::symlink_metadata(path)?.file_type().is_dir() {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path)
    }
}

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

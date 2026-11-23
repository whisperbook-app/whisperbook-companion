//! Worker pools for `library` modules. Each pool keeps up to `max_workers`
//! `whisperbook-companion worker` subprocesses, so a processor's models stay
//! loaded across jobs. A worker that dies, answers `{"error":…}`, breaks the
//! protocol, overruns the deadline or is killed for a cancelled attempt is
//! dropped; the next job starts a new one.
use crate::{ApiError, bad, internal};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::Semaphore,
    time::Instant,
};

/// Upper bound on one worker reply line: the JSON-escaped NDJSON of one call.
const MAX_REPLY_BYTES: u64 = 64 * 1024 * 1024;

pub(crate) struct WorkerPool {
    adapter_id: String,
    binary: PathBuf,
    library: PathBuf,
    prefix: String,
    /// One permit per worker process the module may run at once.
    slots: Semaphore,
    idle: Mutex<Vec<Worker>>,
    /// Workers serving a call, by the attempt store they were given.
    busy: Mutex<HashMap<PathBuf, Arc<Process>>>,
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
        // Only idle workers are kept; any other worker is dropped, ending its process.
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
    pub(crate) fn new(
        adapter_id: &str,
        binary: PathBuf,
        library: PathBuf,
        prefix: String,
        max_workers: usize,
    ) -> Self {
        Self {
            adapter_id: adapter_id.into(),
            binary,
            library,
            prefix,
            slots: Semaphore::new(max_workers),
            idle: Mutex::new(Vec::new()),
            busy: Mutex::new(HashMap::new()),
        }
    }

    /// Runs one invocation on a warm worker (starting one if none is idle)
    /// and returns the processor's NDJSON verbatim. The worker is killed if
    /// it is still busy at `deadline`. Waiting for a free worker counts
    /// against the same deadline.
    pub(crate) async fn call(
        &self,
        store: &Path,
        invocation: &Value,
        deadline: Instant,
    ) -> Result<String, ApiError> {
        let store_text = store
            .to_str()
            .ok_or_else(|| internal("Attempt store path is not UTF-8"))?;
        let mut request = serde_json::to_vec(&json!({"store":store_text,"invocation":invocation}))
            .map_err(internal)?;
        request.push(b'\n');
        let _slot = match tokio::time::timeout_at(deadline, self.slots.acquire()).await {
            Ok(permit) => permit.map_err(internal)?,
            Err(_) => {
                return Err(bad(
                    "unavailable",
                    "No processor worker became free before the 300-second wall limit",
                ));
            }
        };
        let mut worker = match self.take_idle() {
            Some(worker) => worker,
            None => self.spawn()?,
        };
        self.busy
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), worker.process.clone());
        let busy = Busy {
            pool: self,
            store: store.to_path_buf(),
            process: worker.process.clone(),
            finished: false,
        };
        let outcome = tokio::time::timeout_at(deadline, worker.exchange(&request)).await;
        let killed = busy.finish();
        // Every path but a clean reply drops `worker`, which kills its process.
        match outcome {
            Err(_) => Err(bad(
                "resource_exhausted",
                "Processor exceeded 300-second wall limit",
            )),
            Ok(Err(Broken::Oversized)) => Err(bad(
                "resource_exhausted",
                "Processor worker reply exceeds 64 MiB",
            )),
            Ok(Err(Broken::Lost(diagnostic))) => {
                eprintln!("{} worker dropped: {diagnostic}", self.adapter_id);
                Err(bad(
                    "unavailable",
                    "Processor worker failed; a new worker starts on the next job",
                ))
            }
            Ok(Ok(output)) => {
                if !killed {
                    self.idle.lock().unwrap().push(worker);
                }
                Ok(output)
            }
        }
    }

    /// Kills the worker serving `attempt_store`, if one is.
    pub(crate) fn kill_busy(&self, attempt_store: &Path) {
        // Kill under the busy lock: `Busy::finish` then either removed the
        // entry first, or sees the kill and does not return the worker to idle.
        let mut busy = self.busy.lock().unwrap();
        if let Some(process) = busy.remove(attempt_store) {
            process.kill();
        }
    }

    fn take_idle(&self) -> Option<Worker> {
        let mut idle = self.idle.lock().unwrap();
        while let Some(worker) = idle.pop() {
            if !worker.process.exited() {
                return Some(worker);
            }
        }
        None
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

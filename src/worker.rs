//! Cross-platform long-lived C library worker using `libloading` (ADR 0023/0028).
//!
//! Loads a Contracts v2.0 processor shared library once and serves JSON-line requests over
//! stdin/stdout, streaming every event live via `wb_<prefix>_call_with_events` and supporting
//! cooperative cancellation via `{"cmd":"cancel"}` without killing the warm worker process.

use libloading::Library;
use serde_json::{Value, json};
use std::ffi::{CStr, CString, c_char, c_void};
use std::fs::File;
use std::io::{BufRead, Write};
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
    mpsc,
};

type EventCallback = unsafe extern "C" fn(event_json: *const c_char, user_data: *mut c_void);
type CancelCallback = unsafe extern "C" fn(user_data: *mut c_void) -> bool;

type CallWithEventsFn = unsafe extern "C" fn(
    invocation_json: *const c_char,
    store_path: *const c_char,
    event_cb: Option<EventCallback>,
    cancel_cb: Option<CancelCallback>,
    user_data: *mut c_void,
) -> *mut c_char;

type CallFn =
    unsafe extern "C" fn(invocation_json: *const c_char, store_path: *const c_char) -> *mut c_char;

type DescribeFn = unsafe extern "C" fn() -> *mut c_char;
type FreeFn = unsafe extern "C" fn(*mut c_char);

pub(crate) fn valid_prefix(prefix: &str) -> bool {
    prefix
        .strip_prefix("wb_")
        .is_some_and(|r| !r.is_empty() && r.bytes().all(|b| b.is_ascii_lowercase()))
}

#[cfg(unix)]
fn protocol_channel() -> std::io::Result<File> {
    use std::ffi::c_int;
    use std::os::fd::FromRawFd;

    unsafe extern "C" {
        fn dup(fd: c_int) -> c_int;
        fn dup2(fd: c_int, target: c_int) -> c_int;
        fn fcntl(fd: c_int, cmd: c_int, ...) -> c_int;
    }
    const F_SETFD: c_int = 2;
    const FD_CLOEXEC: c_int = 1;

    std::io::stdout().lock().flush()?;
    let fd = unsafe { dup(1) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let channel = unsafe { File::from_raw_fd(fd) };
    if unsafe { fcntl(fd, F_SETFD, FD_CLOEXEC) } < 0 || unsafe { dup2(2, 1) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(channel)
}

#[cfg(not(unix))]
fn protocol_channel() -> std::io::Result<Box<dyn Write + Send>> {
    Ok(Box::new(std::io::stdout()))
}

struct LoadedSymbols {
    _lib: Library,
    call_with_events: Option<CallWithEventsFn>,
    call_sync: Option<CallFn>,
    describe: Option<DescribeFn>,
    free: FreeFn,
}

fn load_library(library: &Path, prefix: &str) -> Result<LoadedSymbols, String> {
    if !valid_prefix(prefix) {
        return Err(format!("invalid prefix {prefix:?}; expected ^wb_[a-z]+$"));
    }
    // SAFETY: Caller supplies a validated processor dynamic library path.
    let lib = unsafe { Library::new(library) }
        .map_err(|e| format!("cannot open {}: {e}", library.display()))?;

    let free: FreeFn = unsafe {
        *lib.get::<FreeFn>(format!("{prefix}_free\0").as_bytes())
            .map_err(|e| format!("missing symbol {prefix}_free: {e}"))?
    };

    let call_with_events: Option<CallWithEventsFn> = unsafe {
        lib.get::<CallWithEventsFn>(format!("{prefix}_call_with_events\0").as_bytes())
            .ok()
            .map(|s| *s)
    };
    let call_sync: Option<CallFn> = unsafe {
        lib.get::<CallFn>(format!("{prefix}_call\0").as_bytes())
            .ok()
            .map(|s| *s)
            .or_else(|| {
                lib.get::<CallFn>(format!("{prefix}_execute\0").as_bytes())
                    .ok()
                    .map(|s| *s)
            })
    };
    if call_with_events.is_none() && call_sync.is_none() {
        return Err(format!(
            "library {} exports neither {prefix}_call_with_events nor {prefix}_call/{prefix}_execute",
            library.display()
        ));
    }
    let describe: Option<DescribeFn> = unsafe {
        lib.get::<DescribeFn>(format!("{prefix}_describe\0").as_bytes())
            .ok()
            .map(|s| *s)
    };

    Ok(LoadedSymbols {
        _lib: lib,
        call_with_events,
        call_sync,
        describe,
        free,
    })
}

struct CallbackState {
    channel: Arc<Mutex<File>>,
    cancel: Arc<AtomicBool>,
}

unsafe extern "C" fn on_event(event_json: *const c_char, user_data: *mut c_void) {
    if event_json.is_null() || user_data.is_null() {
        return;
    }
    let state = unsafe { &*(user_data as *const CallbackState) };
    let text = unsafe { CStr::from_ptr(event_json) }
        .to_string_lossy()
        .into_owned();
    if let Ok(val) = serde_json::from_str::<Value>(&text) {
        let mut ch = state.channel.lock().unwrap_or_else(|e| e.into_inner());
        let _ = writeln!(ch, "{}", json!({ "event": val }));
        let _ = ch.flush();
    }
}

unsafe extern "C" fn poll_cancel(user_data: *mut c_void) -> bool {
    if user_data.is_null() {
        return false;
    }
    let state = unsafe { &*(user_data as *const CallbackState) };
    state.cancel.load(Ordering::Acquire)
}

fn write_line(channel: &Arc<Mutex<File>>, value: &Value) -> std::io::Result<()> {
    let mut ch = channel.lock().unwrap_or_else(|e| e.into_inner());
    writeln!(ch, "{value}")?;
    ch.flush()
}

/// Serve JSON-line requests from stdin until EOF:
/// - `{"cmd":"describe"}` -> `{"capabilities": ...}`
/// - `{"cmd":"call","store":"...","invocation":{...}}` (or legacy `{"store":"...","invocation":{...}}`)
///   -> zero or more `{"event": ...}` lines followed by `{"done": true}` (or `{"error": "..."}`)
/// - `{"cmd":"cancel"}` -> flips cooperative cancellation flag for the in-flight call immediately!
pub fn run(library: &Path, prefix: &str) -> Result<(), Box<dyn std::error::Error>> {
    let channel = Arc::new(Mutex::new(protocol_channel()?));
    let syms = match load_library(library, prefix) {
        Ok(s) => s,
        Err(message) => {
            write_line(&channel, &json!({ "error": message }))?;
            std::process::exit(2);
        }
    };

    let cancel_flag = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel::<Value>();

    // Dedicated stdin reader thread so `{"cmd":"cancel"}` arrives even while a C call is running!
    let cancel_for_reader = cancel_flag.clone();
    std::thread::spawn(move || {
        let stdin = std::io::stdin();
        for line in stdin.lock().lines() {
            let Ok(line) = line else { break };
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str::<Value>(&line) {
                Ok(v) if v.get("cmd").and_then(Value::as_str) == Some("cancel") => {
                    cancel_for_reader.store(true, Ordering::Release);
                }
                Ok(v) => {
                    if tx.send(v).is_err() {
                        break;
                    }
                }
                Err(e) => {
                    let _ = tx.send(json!({"cmd": "__parse_error", "message": e.to_string()}));
                }
            }
        }
        // EOF cancels any in-flight call cleanly.
        cancel_for_reader.store(true, Ordering::Release);
    });

    while let Ok(req) = rx.recv() {
        let cmd = req.get("cmd").and_then(Value::as_str).unwrap_or("call");

        match cmd {
            "__parse_error" => {
                let msg = req["message"].as_str().unwrap_or("bad request JSON");
                write_line(&channel, &json!({ "error": format!("bad request: {msg}") }))?;
            }
            "describe" => {
                let Some(desc_fn) = syms.describe else {
                    write_line(
                        &channel,
                        &json!({ "error": "library does not export _describe" }),
                    )?;
                    continue;
                };
                let ptr = unsafe { desc_fn() };
                if ptr.is_null() {
                    write_line(&channel, &json!({ "error": "describe returned null" }))?;
                    continue;
                }
                let text = unsafe { CStr::from_ptr(ptr) }
                    .to_string_lossy()
                    .into_owned();
                unsafe { (syms.free)(ptr) };
                match serde_json::from_str::<Value>(&text) {
                    Ok(caps) => write_line(&channel, &json!({ "capabilities": caps }))?,
                    Err(e) => write_line(
                        &channel,
                        &json!({ "error": format!("bad describe JSON: {e}") }),
                    )?,
                }
            }
            "call" => {
                cancel_flag.store(false, Ordering::Release);
                let Some(store) = req["store"].as_str() else {
                    write_line(
                        &channel,
                        &json!({ "error": "request needs a string store" }),
                    )?;
                    continue;
                };
                let Some(invocation) = req.get("invocation") else {
                    write_line(&channel, &json!({ "error": "request needs an invocation" }))?;
                    continue;
                };
                let (Ok(inv_c), Ok(store_c)) =
                    (CString::new(invocation.to_string()), CString::new(store))
                else {
                    write_line(
                        &channel,
                        &json!({ "error": "interior NUL in call arguments" }),
                    )?;
                    continue;
                };

                if let Some(call_ev) = syms.call_with_events {
                    let cb_state = CallbackState {
                        channel: channel.clone(),
                        cancel: cancel_flag.clone(),
                    };
                    let ptr = unsafe {
                        call_ev(
                            inv_c.as_ptr(),
                            store_c.as_ptr(),
                            Some(on_event),
                            Some(poll_cancel),
                            (&cb_state as *const CallbackState) as *mut c_void,
                        )
                    };
                    if ptr.is_null() {
                        write_line(&channel, &json!({ "error": "processor returned null" }))?;
                        continue;
                    }
                    unsafe { (syms.free)(ptr) };
                    write_line(&channel, &json!({ "done": true }))?;
                } else if let Some(call_sync) = syms.call_sync {
                    let ptr = unsafe { call_sync(inv_c.as_ptr(), store_c.as_ptr()) };
                    if ptr.is_null() {
                        write_line(&channel, &json!({ "error": "processor returned null" }))?;
                        continue;
                    }
                    let text = unsafe { CStr::from_ptr(ptr) }
                        .to_string_lossy()
                        .into_owned();
                    unsafe { (syms.free)(ptr) };
                    // Contracts v2.0 `wb_*_call` returns a JSON array of Events; also tolerate NDJSON.
                    if let Ok(Value::Array(events)) = serde_json::from_str::<Value>(&text) {
                        for ev in events {
                            write_line(&channel, &json!({ "event": ev }))?;
                        }
                    } else {
                        for line in text.lines().filter(|l| !l.trim().is_empty()) {
                            if let Ok(ev) = serde_json::from_str::<Value>(line) {
                                write_line(&channel, &json!({ "event": ev }))?;
                            }
                        }
                    }
                    write_line(&channel, &json!({ "done": true }))?;
                }
            }
            other => {
                write_line(
                    &channel,
                    &json!({ "error": format!("unknown worker cmd {other}") }),
                )?;
            }
        }
    }
    Ok(())
}

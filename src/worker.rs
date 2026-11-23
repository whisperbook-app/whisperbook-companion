//! Long-lived worker: loads a processor's C library once and serves
//! requests over stdin/stdout, one JSON line each.
use serde_json::{Value, json};
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::fs::File;
use std::io::{BufRead, Write};
use std::os::fd::FromRawFd;
use std::path::Path;

#[cfg(target_os = "macos")]
const RTLD_NOW_LOCAL: c_int = 0x2 | 0x4;
#[cfg(not(target_os = "macos"))]
const RTLD_NOW_LOCAL: c_int = 0x2; // RTLD_LOCAL is 0 on glibc

unsafe extern "C" {
    fn dlopen(path: *const c_char, flags: c_int) -> *mut c_void;
    fn dlsym(handle: *mut c_void, name: *const c_char) -> *mut c_void;
    fn dlerror() -> *const c_char;
    fn dlclose(handle: *mut c_void) -> c_int;
    fn dup(fd: c_int) -> c_int;
    fn dup2(fd: c_int, target: c_int) -> c_int;
    fn fcntl(fd: c_int, cmd: c_int, ...) -> c_int;
}
// Identical on macOS and Linux.
const F_SETFD: c_int = 2;
const FD_CLOEXEC: c_int = 1;

/// Moves the protocol off fd 1: returns a private duplicate of stdout for
/// protocol lines and points fd 1 at stderr, so whatever the processor
/// prints to stdout lands in the log instead of corrupting a reply.
fn protocol_channel() -> std::io::Result<File> {
    std::io::stdout().lock().flush()?;
    // SAFETY: plain descriptor calls on this process's own standard streams.
    let fd = unsafe { dup(1) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fd` is a descriptor this function now owns exclusively.
    let channel = unsafe { File::from_raw_fd(fd) };
    // SAFETY: as above; children the processor spawns must not hold the pipe.
    if unsafe { fcntl(fd, F_SETFD, FD_CLOEXEC) } < 0 || unsafe { dup2(2, 1) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(channel)
}

type CallFn = unsafe extern "C" fn(*const c_char, *const c_char) -> *mut c_char;
type FreeFn = unsafe extern "C" fn(*mut c_char);

struct Library(*mut c_void);
impl Drop for Library {
    fn drop(&mut self) {
        // SAFETY: the handle came from a successful dlopen and is closed once.
        unsafe { dlclose(self.0) };
    }
}

fn last_error() -> String {
    // SAFETY: dlerror returns null or a valid NUL-terminated string.
    let p = unsafe { dlerror() };
    if p.is_null() {
        "unknown dynamic loader error".into()
    } else {
        unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned()
    }
}

fn symbol(lib: &Library, name: &str) -> Result<*mut c_void, String> {
    let c = CString::new(name).map_err(|e| e.to_string())?;
    // SAFETY: handle is live; name is NUL-terminated.
    unsafe { dlerror() };
    let p = unsafe { dlsym(lib.0, c.as_ptr()) };
    if p.is_null() {
        Err(format!("missing symbol {name}: {}", last_error()))
    } else {
        Ok(p)
    }
}

pub(crate) fn valid_prefix(prefix: &str) -> bool {
    prefix
        .strip_prefix("wb_")
        .is_some_and(|r| !r.is_empty() && r.bytes().all(|b| b.is_ascii_lowercase()))
}

fn load(library: &Path, prefix: &str) -> Result<(Library, CallFn, FreeFn), String> {
    if !valid_prefix(prefix) {
        return Err(format!("invalid prefix {prefix:?}; expected ^wb_[a-z]+$"));
    }
    let path = CString::new(library.to_string_lossy().as_bytes()).map_err(|e| e.to_string())?;
    // SAFETY: path is NUL-terminated.
    let handle = unsafe { dlopen(path.as_ptr(), RTLD_NOW_LOCAL) };
    if handle.is_null() {
        return Err(format!(
            "cannot open {}: {}",
            library.display(),
            last_error()
        ));
    }
    let lib = Library(handle);
    let call = symbol(&lib, &format!("{prefix}_call"))?;
    let free = symbol(&lib, &format!("{prefix}_free"))?;
    // SAFETY: the processor C ABI defines these exact signatures.
    let call = unsafe { std::mem::transmute::<*mut c_void, CallFn>(call) };
    let free = unsafe { std::mem::transmute::<*mut c_void, FreeFn>(free) };
    Ok((lib, call, free))
}

fn serve_one(line: &str, call: CallFn, free: FreeFn) -> Result<String, String> {
    let request: Value = serde_json::from_str(line).map_err(|e| format!("bad request: {e}"))?;
    let store = request["store"]
        .as_str()
        .ok_or("request needs a string store")?;
    let invocation = request
        .get("invocation")
        .ok_or("request needs an invocation")?;
    let store = CString::new(store).map_err(|e| e.to_string())?;
    let invocation = CString::new(invocation.to_string()).map_err(|e| e.to_string())?;
    // SAFETY: both pointers are valid NUL-terminated strings for the call.
    let out = unsafe { call(store.as_ptr(), invocation.as_ptr()) };
    if out.is_null() {
        return Err("processor returned no output".into());
    }
    // SAFETY: non-null, NUL-terminated, allocated by the library; freed once.
    let text = unsafe { CStr::from_ptr(out) }
        .to_string_lossy()
        .into_owned();
    unsafe { free(out) };
    Ok(text)
}

/// Writes one protocol line in a single write.
fn reply(channel: &mut File, value: &Value) -> std::io::Result<()> {
    channel.write_all(format!("{value}\n").as_bytes())
}

/// Serves stdin requests until EOF. Exits the process with status 2 after
/// writing an `error` line when the library or its symbols cannot be loaded.
/// Protocol lines go to the original stdout; from before the library loads,
/// fd 1 is stderr.
pub fn run(library: &Path, prefix: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut channel = protocol_channel()?;
    let (_lib, call, free) = match load(library, prefix) {
        Ok(loaded) => loaded,
        Err(message) => {
            reply(&mut channel, &json!({"error": message}))?;
            std::process::exit(2);
        }
    };
    for line in std::io::stdin().lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let answer = match serve_one(&line, call, free) {
            Ok(output) => json!({"output": output}),
            Err(message) => json!({"error": message}),
        };
        reply(&mut channel, &answer)?;
    }
    Ok(())
}

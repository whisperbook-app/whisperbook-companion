mod common;

use axum::{body::Body, http::Request};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;
use tower::ServiceExt;
use whisperbook_companion::{Config, Host};

const TOKEN: &str = "alice-test-token-123456";

fn spawn(library: &Path, prefix: &str) -> std::process::Child {
    Command::new(env!("CARGO_BIN_EXE_whisperbook-companion"))
        .arg("worker")
        .arg("--library")
        .arg(library)
        .args(["--prefix", prefix])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap()
}

fn profile() -> Value {
    json!({"profile_id":"default","adapter_id":"fake","adapter_version":"0.1.0","model_assets":[],"settings":{}})
}

#[test]
fn worker_keeps_state_between_calls() {
    let dir = tempfile::tempdir().unwrap();
    let lib = common::fake_library(dir.path());
    let mut child = spawn(&lib, "wb_fake");
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    for expected in [1, 2] {
        let req = json!({"store":"/tmp/store-x","invocation":{"execution_id":"e1","attempt_id":"a1","request":{"payload":{},"execution_profile":profile()}}});
        writeln!(stdin, "{req}").unwrap();
        let mut line = String::new();
        stdout.read_line(&mut line).unwrap();
        let reply: Value = serde_json::from_str(&line).unwrap();
        let events: Vec<Value> = reply["output"]
            .as_str()
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["type"], "progress");
        assert_eq!(events[0]["done"], expected);
        assert_eq!(events[0]["message"], "/tmp/store-x");
        assert_eq!(events[1]["type"], "completed");
        assert_eq!(events[1]["execution_id"], "e1");
        assert_eq!(events[1]["sequence"], 1);
        assert_eq!(
            events[1]["result"]["implementation_provenance"]["execution_profile"],
            profile()
        );
    }
    drop(stdin);
    assert!(child.wait().unwrap().success());
}

#[test]
fn worker_reports_missing_symbol() {
    let dir = tempfile::tempdir().unwrap();
    let lib = common::fake_library(dir.path());
    let mut child = spawn(&lib, "wb_absent");
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    let reply: Value = serde_json::from_str(&line).unwrap();
    assert!(reply["error"].as_str().is_some_and(|m| !m.is_empty()));
    assert_eq!(child.wait().unwrap().code(), Some(2));
}

/// The JSON configuration of a host with one `library` module on the fake.
fn library_config(dir: &Path) -> Value {
    let store = dir.join("store");
    std::fs::create_dir_all(&store).unwrap();
    json!({
        "data_dir": dir.join("data"),
        "clients": [{"client_id":"alice","token":TOKEN,"book_ids":["book-a"]}],
        "worker_binary": env!("CARGO_BIN_EXE_whisperbook-companion"),
        "modules": [{
            "adapter_id": "fake",
            "binary": "/bin/sh",
            "operations": ["fake.run"],
            "kind": "library",
            "library": common::fake_library(dir),
            "symbol_prefix": "wb_fake",
            "store": store,
        }],
    })
}

fn open(config: Value) -> Result<Host, Box<dyn std::error::Error>> {
    let config: Config = serde_json::from_value(config)?;
    Host::open(config)
}

async fn call(host: &Host, method: &str, url: &str, body: Value) -> (u16, Value) {
    let request = Request::builder()
        .method(method)
        .uri(url)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {TOKEN}"))
        .body(Body::from(if body.is_null() {
            String::new()
        } else {
            body.to_string()
        }))
        .unwrap();
    let response = host.router().oneshot(request).await.unwrap();
    let status = response.status().as_u16();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn submit(host: &Host, id: &str, mode: &str) {
    let request = json!({"operation_id":"fake.run","operation_version":1,"payload":{"mode":mode},"input_artifacts":[],"required_features":[],"execution_profile":profile()});
    let body = json!({"execution_id":id,"book_id":"book-a","request":request});
    let (status, value) = call(host, "POST", "/v1/executions", body).await;
    assert_eq!(status, 200, "{value}");
}

async fn snapshot(host: &Host, id: &str) -> Value {
    let (status, value) = call(host, "GET", &format!("/v1/executions/{id}"), Value::Null).await;
    assert_eq!(status, 200, "{value}");
    value
}

/// Polls until the execution reaches a terminal state and returns its snapshot.
async fn settled(host: &Host, id: &str, within: Duration) -> Value {
    tokio::time::timeout(within, async {
        loop {
            let value = snapshot(host, id).await;
            let state = value["snapshot"]["state"].as_str().unwrap_or("").to_owned();
            if ["completed", "failed", "cancelled"].contains(&state.as_str()) {
                return value["snapshot"].clone();
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{id} did not settle within {within:?}"))
}

/// The fake reports its call counter as the `done` of the progress event it
/// emits before `completed`, and its store path as that event's message.
fn calls(snapshot: &Value) -> u64 {
    progress(snapshot)["done"].as_u64().unwrap()
}

fn progress(snapshot: &Value) -> Value {
    snapshot["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "progress")
        .unwrap_or_else(|| panic!("no progress event in {snapshot}"))
        .clone()
}

fn stop(workers: Vec<tokio::task::JoinHandle<()>>) {
    for worker in workers {
        worker.abort();
    }
}

#[tokio::test]
async fn library_jobs_share_one_warm_worker() {
    let dir = tempfile::tempdir().unwrap();
    let host = open(library_config(dir.path())).unwrap();
    let workers = host.start_workers();
    let attempts = dir.path().join("data").join("attempts");
    for (id, expected) in [("first", 1), ("second", 2)] {
        submit(&host, id, "ok").await;
        let done = settled(&host, id, Duration::from_secs(20)).await;
        assert_eq!(done["state"], "completed", "{done}");
        assert_eq!(calls(&done), expected);
        let store = progress(&done)["message"].as_str().unwrap().to_owned();
        assert!(Path::new(&store).starts_with(&attempts), "{store}");
        assert!(
            !Path::new(&store).exists(),
            "attempt store kept after success"
        );
    }
    stop(workers);
}

#[tokio::test]
async fn dead_worker_fails_retryable_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let host = open(library_config(dir.path())).unwrap();
    let workers = host.start_workers();
    submit(&host, "warm", "ok").await;
    let warm = settled(&host, "warm", Duration::from_secs(20)).await;
    assert_eq!(calls(&warm), 1);
    submit(&host, "crash", "crash").await;
    let crashed = settled(&host, "crash", Duration::from_secs(20)).await;
    assert_eq!(crashed["state"], "failed", "{crashed}");
    assert_eq!(crashed["error"]["code"], "unavailable");
    assert_eq!(crashed["error"]["retryable"], true);
    submit(&host, "after", "ok").await;
    let after = settled(&host, "after", Duration::from_secs(20)).await;
    assert_eq!(after["state"], "completed", "{after}");
    assert_eq!(calls(&after), 1);
    stop(workers);
}

/// Finds the `sleeping.pid` marker the fake writes into its attempt store.
fn sleeping_pid(attempts: &Path) -> Option<u32> {
    std::fs::read_dir(attempts)
        .ok()?
        .flatten()
        .map(|entry| entry.path().join("sleeping.pid"))
        .find_map(|marker| std::fs::read_to_string(marker).ok()?.trim().parse().ok())
}

/// A process has ended once `ps` no longer lists it, or lists it as a zombie.
fn process_ended(pid: u32) -> bool {
    let out = Command::new("ps")
        .args(["-o", "stat=", "-p", &pid.to_string()])
        .output()
        .unwrap();
    let stat = String::from_utf8_lossy(&out.stdout);
    stat.trim().is_empty() || stat.trim().starts_with('Z')
}

#[tokio::test]
async fn cancel_kills_a_busy_worker() {
    let dir = tempfile::tempdir().unwrap();
    let host = open(library_config(dir.path())).unwrap();
    let workers = host.start_workers();
    let attempts = dir.path().join("data").join("attempts");
    submit(&host, "sleepy", "sleep").await;
    let pid = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(pid) = sleeping_pid(&attempts) {
                return pid;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the fake never started sleeping");
    let revision = snapshot(&host, "sleepy").await["revision"].clone();
    let body = json!({"command_id":"stop","expected_revision":revision,"action":"cancel"});
    let (status, value) = call(&host, "POST", "/v1/executions/sleepy/control", body).await;
    assert_eq!(status, 200, "{value}");
    let cancelled = settled(&host, "sleepy", Duration::from_secs(2)).await;
    assert_eq!(cancelled["state"], "cancelled");
    tokio::time::timeout(Duration::from_secs(2), async {
        while !process_ended(pid) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the busy worker survived the cancel");
    submit(&host, "next", "ok").await;
    let next = settled(&host, "next", Duration::from_secs(10)).await;
    assert_eq!(next["state"], "completed", "{next}");
    assert_eq!(calls(&next), 1);
    stop(workers);
}

#[tokio::test]
async fn chatty_processor_output_cannot_corrupt_the_protocol() {
    let dir = tempfile::tempdir().unwrap();
    let host = open(library_config(dir.path())).unwrap();
    let workers = host.start_workers();
    submit(&host, "chatty", "chatty").await;
    let done = settled(&host, "chatty", Duration::from_secs(20)).await;
    assert_eq!(done["state"], "completed", "{done}");
    assert_eq!(calls(&done), 1);
    stop(workers);
}

#[test]
fn library_module_validation() {
    let dir = tempfile::tempdir().unwrap();
    let valid = library_config(dir.path());
    let module = |key: &str, value: Value| {
        let mut config = valid.clone();
        config["modules"][0][key] = value;
        config
    };
    let invalid = [
        (
            "relative library",
            module("library", json!("libfake.dylib")),
        ),
        (
            "missing library",
            module("library", json!("/no/such/libfake.so")),
        ),
        ("no library", module("library", Value::Null)),
        ("bad prefix", module("symbol_prefix", json!("fake"))),
        (
            "uppercase prefix",
            module("symbol_prefix", json!("wb_Fake")),
        ),
        ("no prefix", module("symbol_prefix", Value::Null)),
        (
            "missing store",
            module("store", json!(dir.path().join("no-such-store"))),
        ),
        ("no store", module("store", Value::Null)),
        ("zero workers", module("max_workers", json!(0))),
        ("nine workers", module("max_workers", json!(9))),
        ("unknown kind", module("kind", json!("plugin"))),
        (
            "library fields on a command",
            module("kind", json!("command")),
        ),
    ];
    for (case, config) in invalid {
        assert!(open(config).is_err(), "{case} was accepted");
    }
    assert!(!dir.path().join("data").exists());
    open(module("max_workers", json!(8))).expect("a valid library module was refused");
}

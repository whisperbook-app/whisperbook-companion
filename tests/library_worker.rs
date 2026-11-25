mod common;

use axum::{body::Body, http::Request};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sha2::Digest;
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
    submit_payload(host, id, json!({ "mode": mode })).await;
}

async fn submit_payload(host: &Host, id: &str, payload: Value) {
    let request = json!({"operation_id":"fake.run","operation_version":1,"payload":payload,"input_artifacts":[],"required_features":[],"execution_profile":profile()});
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

/// The monotonic start and end (ms) of a `nap` call, from its "window" event.
fn window(snapshot: &Value) -> (u64, u64) {
    let event = snapshot["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "progress" && e["message"] == "window")
        .unwrap_or_else(|| panic!("no window event in {snapshot}"))
        .clone();
    (
        event["done"].as_u64().unwrap(),
        event["total"].as_u64().unwrap(),
    )
}

#[tokio::test]
async fn queued_library_job_keeps_its_full_wall_limit() {
    let dir = tempfile::tempdir().unwrap();
    let host = open(library_config(dir.path())).unwrap();
    // Two host workers, one library worker: one job waits for the other.
    // Each nap fits the limit; nap plus wait does not.
    host.set_wall_limit(Duration::from_millis(2000));
    let workers = host.start_workers();
    for id in ["a", "b"] {
        submit_payload(&host, id, json!({"mode":"nap","ms":1200})).await;
    }
    let mut counts = vec![];
    for id in ["a", "b"] {
        let done = settled(&host, id, Duration::from_secs(20)).await;
        assert_eq!(done["state"], "completed", "{done}");
        counts.push(calls(&done));
    }
    counts.sort();
    assert_eq!(counts, [1, 2], "both jobs ran on the one warm worker");
    stop(workers);
}

#[tokio::test]
async fn one_worker_serves_concurrent_jobs_one_at_a_time() {
    let dir = tempfile::tempdir().unwrap();
    let host = open(library_config(dir.path())).unwrap();
    let workers = host.start_workers();
    for id in ["x", "y"] {
        submit_payload(&host, id, json!({"mode":"nap","ms":300})).await;
    }
    let x = settled(&host, "x", Duration::from_secs(20)).await;
    let y = settled(&host, "y", Duration::from_secs(20)).await;
    assert_eq!(x["state"], "completed", "{x}");
    assert_eq!(y["state"], "completed", "{y}");
    let mut counts = [calls(&x), calls(&y)];
    counts.sort();
    assert_eq!(counts, [1, 2], "max_workers 1 started a second worker");
    let ((x0, x1), (y0, y1)) = (window(&x), window(&y));
    assert!(
        x1 <= y0 || y1 <= x0,
        "calls overlapped: x {x0}..{x1}, y {y0}..{y1}"
    );
    stop(workers);
}

// ---- resident model assets, linked inputs ----

fn reference(bytes: &[u8], media_type: &str) -> Value {
    json!({
        "schema_id": "whisperbook.blob",
        "schema_version": 1,
        "sha256": hex::encode(sha2::Sha256::digest(bytes)),
        "media_type": media_type,
        "byte_length": bytes.len(),
    })
}

fn read_only(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o444)).unwrap();
}

/// A library config whose module holds `bytes` as a resident model asset.
fn resident_config(dir: &Path, bytes: &[u8]) -> (Value, Value) {
    let mut config = library_config(dir);
    let asset = reference(bytes, "application/octet-stream");
    let objects = dir.join("store").join("objects");
    std::fs::create_dir_all(&objects).unwrap();
    let file = objects.join(asset["sha256"].as_str().unwrap());
    std::fs::write(&file, bytes).unwrap();
    read_only(&file);
    config["modules"][0]["resident_assets"] = json!([asset]);
    (config, asset)
}

async fn submit_request(host: &Host, id: &str, request: Value) -> (u16, Value) {
    let body = json!({"execution_id":id,"book_id":"book-a","request":request});
    call(host, "POST", "/v1/executions", body).await
}

fn request(payload: Value, inputs: &[&Value], assets: &[&Value]) -> Value {
    let mut profile = profile();
    profile["model_assets"] = json!(assets);
    json!({"operation_id":"fake.run","operation_version":1,"payload":payload,"input_artifacts":inputs,"required_features":[],"execution_profile":profile})
}

fn error_code(body: &Value) -> &str {
    body["error"]["code"].as_str().unwrap_or("")
}

/// The inode the fake saw for `inode_path` inside the attempt store.
fn seen_inode(snapshot: &Value) -> u64 {
    snapshot["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "progress" && e["message"] == "inode")
        .unwrap_or_else(|| panic!("no inode event in {snapshot}"))["done"]
        .as_u64()
        .unwrap()
}

fn inode(path: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).unwrap().ino()
}

async fn upload(host: &Host, bytes: &[u8]) -> Value {
    let asset = reference(bytes, "application/octet-stream");
    let request = Request::builder()
        .method("PUT")
        .uri(format!(
            "/v1/artifacts/{}?book_id=book-a",
            asset["sha256"].as_str().unwrap()
        ))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("x-artifact-schema-id", "whisperbook.blob")
        .header("x-artifact-schema-version", "1")
        .header("x-artifact-media-type", "application/octet-stream")
        .header("x-artifact-byte-length", bytes.len().to_string())
        .body(Body::from(bytes.to_vec()))
        .unwrap();
    let response = host.router().oneshot(request).await.unwrap();
    assert_eq!(response.status().as_u16(), 200);
    asset
}

#[tokio::test]
async fn resident_model_asset_needs_no_grant() {
    let dir = tempfile::tempdir().unwrap();
    let (config, asset) = resident_config(dir.path(), b"pretend this is a model");
    let host = open(config).unwrap();
    let workers = host.start_workers();
    let path = format!("objects/{}", asset["sha256"].as_str().unwrap());
    let payload = json!({"mode":"inode","inode_path":path});
    let (status, body) = submit_request(&host, "r1", request(payload, &[&asset], &[&asset])).await;
    assert_eq!(status, 200, "{body}");
    let done = settled(&host, "r1", Duration::from_secs(20)).await;
    assert_eq!(done["state"], "completed", "{done}");
    // Linked from the module's store, never copied or imported into the host.
    let owner = dir.path().join("store").join(&path);
    assert_eq!(seen_inode(&done), inode(&owner));
    assert!(!dir.path().join("data").join(&path).exists());
    let (status, _) = call(
        &host,
        "GET",
        &format!(
            "/v1/artifacts/{}?book_id=book-a",
            asset["sha256"].as_str().unwrap()
        ),
        Value::Null,
    )
    .await;
    assert!(
        [403, 404].contains(&status),
        "a resident asset was granted to the client: {status}"
    );
    stop(workers);
}

#[tokio::test]
async fn non_resident_model_asset_still_needs_grant() {
    let dir = tempfile::tempdir().unwrap();
    let (config, asset) = resident_config(dir.path(), b"pretend this is a model");
    let host = open(config).unwrap();
    // Not resident at all.
    let other = reference(b"some other model", "application/octet-stream");
    let (status, body) =
        submit_request(&host, "n1", request(json!({}), &[&other], &[&other])).await;
    assert_eq!(status, 403, "{body}");
    assert_eq!(error_code(&body), "forbidden");
    // Same digest, other media type: not the full resident tuple.
    let mut kin = asset.clone();
    kin["media_type"] = json!("application/x-model");
    let (status, body) = submit_request(&host, "n2", request(json!({}), &[&kin], &[&kin])).await;
    assert_eq!(status, 403, "{body}");
    // Resident, but listed as an ordinary input only: today's grant rules.
    let (status, body) = submit_request(&host, "n3", request(json!({}), &[&asset], &[])).await;
    assert_eq!(status, 403, "{body}");
    // Resident in the profile but not listed as an input: undeclared.
    let (status, body) = submit_request(&host, "n4", request(json!({}), &[], &[&asset])).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(error_code(&body), "undeclared_artifact");
}

#[tokio::test]
async fn inputs_are_hard_linked() {
    let dir = tempfile::tempdir().unwrap();
    let host = open(library_config(dir.path())).unwrap();
    let workers = host.start_workers();
    let input = upload(&host, b"an ordinary input").await;
    let name = input["sha256"].as_str().unwrap();
    let path = format!("objects/{name}");
    let payload = json!({"mode":"inode","inode_path":path});
    let (status, body) = submit_request(&host, "h1", request(payload, &[&input], &[])).await;
    assert_eq!(status, 200, "{body}");
    let done = settled(&host, "h1", Duration::from_secs(20)).await;
    assert_eq!(done["state"], "completed", "{done}");
    assert_eq!(
        seen_inode(&done),
        inode(&dir.path().join("data").join(&path))
    );
    stop(workers);
}

#[tokio::test]
async fn host_only_profiles_are_linked_into_the_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = library_config(dir.path());
    config["modules"][0]["resident_assets"] = json!([]);
    let profiles = dir.path().join("store").join("profiles");
    std::fs::create_dir_all(&profiles).unwrap();
    std::fs::write(profiles.join("voice-v1.json"), b"{\"runtime\":\"/models\"}").unwrap();
    let host = open(config).unwrap();
    let workers = host.start_workers();
    let payload = json!({"mode":"inode","inode_path":"profiles/voice-v1.json"});
    let (status, body) = submit_request(&host, "p1", request(payload, &[], &[])).await;
    assert_eq!(status, 200, "{body}");
    let done = settled(&host, "p1", Duration::from_secs(20)).await;
    assert_eq!(done["state"], "completed", "{done}");
    assert_eq!(seen_inode(&done), inode(&profiles.join("voice-v1.json")));
    stop(workers);
}

#[tokio::test]
async fn capabilities_list_resident_assets() {
    let dir = tempfile::tempdir().unwrap();
    let (mut config, asset) = resident_config(dir.path(), b"pretend this is a model");
    let describe = dir.path().join("describe.sh");
    std::fs::write(
        &describe,
        "#!/bin/sh\necho '{\"adapter_id\":\"fake\",\"adapter_version\":\"0.1.0\",\"wire_version\":\"1.0\",\"operations\":[{\"operation_id\":\"fake.run\",\"operation_versions\":[1]}]}'\n",
    )
    .unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&describe, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    config["modules"][0]["binary"] = json!(describe);
    let host = open(config).unwrap();
    host.load_capabilities().await.unwrap();
    let (status, body) = call(&host, "GET", "/v1/capabilities", Value::Null).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["modules"][0]["kind"], "library");
    assert_eq!(body["modules"][0]["resident_model_assets"], json!([asset]));
    let features = body["features"].as_array().unwrap();
    for f in ["library_workers", "resident_model_assets"] {
        assert!(features.contains(&json!(f)), "{f} missing: {body}");
    }
}

#[test]
fn startup_refuses_missing_resident_asset() {
    let dir = tempfile::tempdir().unwrap();
    let bytes = b"pretend this is a model";
    let (config, asset) = resident_config(dir.path(), bytes);
    let object = dir
        .path()
        .join("store/objects")
        .join(asset["sha256"].as_str().unwrap());
    let refused = |config: Value, case: &str| {
        assert!(open(config).is_err(), "{case} was accepted");
        assert!(!dir.path().join("data").exists());
    };
    // Wrong length in the declaration.
    let mut long = config.clone();
    long["modules"][0]["resident_assets"][0]["byte_length"] = json!(bytes.len() + 1);
    refused(long, "wrong length");
    // Bytes that do not match the digest, same length.
    std::fs::remove_file(&object).unwrap();
    std::fs::write(&object, b"pretend this is a modeL").unwrap();
    read_only(&object);
    refused(config.clone(), "wrong digest");
    // Missing file.
    std::fs::remove_file(&object).unwrap();
    refused(config.clone(), "missing object");
    // A command module has no store to hold assets.
    let mut command = config.clone();
    command["modules"][0]["kind"] = json!("command");
    command["modules"][0]["library"] = Value::Null;
    command["modules"][0]["symbol_prefix"] = Value::Null;
    refused(command, "resident assets on a command");
    // Writable by its owner: a processor could change it in place.
    std::fs::write(&object, bytes).unwrap();
    refused(config.clone(), "writable resident asset");
    // And the good case opens.
    read_only(&object);
    open(config).expect("a present resident asset was refused");
}

#[tokio::test]
async fn output_cannot_publish_a_resident_model_asset() {
    let dir = tempfile::tempdir().unwrap();
    let (config, asset) = resident_config(dir.path(), b"pretend this is a model");
    let host = open(config).unwrap();
    let workers = host.start_workers();
    let sha = asset["sha256"].as_str().unwrap();
    // Same bytes under another tuple, and the exact resident ref, as outputs.
    for (id, media) in [
        ("o1", "application/x-other"),
        ("o2", "application/octet-stream"),
    ] {
        let payload = json!({"emit_sha":sha,"emit_len":asset["byte_length"],"emit_media":media});
        let (status, body) =
            submit_request(&host, id, request(payload, &[&asset], &[&asset])).await;
        assert_eq!(status, 200, "{body}");
        let done = settled(&host, id, Duration::from_secs(20)).await;
        assert_eq!(done["state"], "failed", "{done}");
        assert_eq!(done["error"]["code"], "integrity_failure", "{done}");
        assert!(!dir.path().join("data/objects").join(sha).exists());
    }
    stop(workers);
}

#[tokio::test]
async fn in_place_write_into_a_linked_input_cannot_change_the_host_object() {
    let dir = tempfile::tempdir().unwrap();
    let host = open(library_config(dir.path())).unwrap();
    let workers = host.start_workers();
    let input = upload(&host, b"an ordinary input").await;
    let path = format!("objects/{}", input["sha256"].as_str().unwrap());
    let payload = json!({"write_path": path});
    let (status, body) = submit_request(&host, "w1", request(payload, &[&input], &[])).await;
    assert_eq!(status, 200, "{body}");
    let done = settled(&host, "w1", Duration::from_secs(30)).await;
    assert_eq!(done["state"], "failed", "{done}");
    assert_eq!(
        std::fs::read(dir.path().join("data").join(&path)).unwrap(),
        b"an ordinary input"
    );
    // An identity transform through temp file and rename still works.
    let payload = json!({"rewrite_path": path, "emit_sha": input["sha256"],
        "emit_len": input["byte_length"], "emit_media": input["media_type"]});
    let (status, body) = submit_request(&host, "w2", request(payload, &[&input], &[])).await;
    assert_eq!(status, 200, "{body}");
    let done = settled(&host, "w2", Duration::from_secs(30)).await;
    assert_eq!(done["state"], "completed", "{done}");
    assert_eq!(
        std::fs::read(dir.path().join("data").join(&path)).unwrap(),
        b"an ordinary input"
    );
    stop(workers);
}

// ---- versions the processor lists, one store per worker ----

/// A `describe` script for the fake: its own version is `version`, and it
/// lists the "default" profile of `fake.run` at each of `listed`.
fn describe_script(dir: &Path, version: &str, listed: &[&str]) -> std::path::PathBuf {
    let profiles: Vec<Value> = listed
        .iter()
        .map(|v| json!({"profile_id":"default","adapter_id":"fake","adapter_version":v,"model_assets":[],"settings":{}}))
        .collect();
    let description = json!({"adapter_id":"fake","adapter_version":version,"wire_version":"1.0.0",
        "operations":[{"operation_id":"fake.run","operation_versions":[1],"profiles":profiles}]});
    let path = dir.join("describe.sh");
    std::fs::write(&path, format!("#!/bin/sh\necho '{description}'\n")).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    path
}

#[tokio::test]
async fn listed_adapter_version_is_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = library_config(dir.path());
    config["modules"][0]["adapter_version"] = json!("1.1.5");
    config["modules"][0]["binary"] =
        json!(describe_script(dir.path(), "1.1.5", &["1.1.0", "1.1.5"]));
    let host = open(config).unwrap();
    host.load_capabilities().await.unwrap();
    let (status, body) = call(&host, "GET", "/v1/capabilities", Value::Null).await;
    assert_eq!(status, 200, "{body}");
    for f in ["listed_versions", "worker_stores"] {
        assert!(
            body["features"].as_array().unwrap().contains(&json!(f)),
            "{f} missing: {body}"
        );
    }
    let workers = host.start_workers();
    let mut older = request(json!({"mode":"ok"}), &[], &[]);
    older["execution_profile"]["adapter_version"] = json!("1.1.0");
    let (status, body) = submit_request(&host, "older", older.clone()).await;
    assert_eq!(status, 200, "{body}");
    let done = settled(&host, "older", Duration::from_secs(20)).await;
    assert_eq!(done["state"], "completed", "{done}");
    // The fake echoes the profile it received: the request reached it unchanged.
    let provenance = &done["result"]["implementation_provenance"];
    assert_eq!(provenance["adapter_version"], "1.1.0", "{done}");
    assert_eq!(provenance["execution_profile"], older["execution_profile"]);
    stop(workers);
}

#[tokio::test]
async fn library_jobs_reuse_one_store_per_worker() {
    let dir = tempfile::tempdir().unwrap();
    let host = open(library_config(dir.path())).unwrap();
    let attempts = dir.path().join("data").join("attempts");
    let seat = attempts.join("fake-worker-0");
    // What a worker killed mid-job could leave in its store for the next job.
    std::fs::create_dir_all(seat.join("objects")).unwrap();
    std::fs::write(seat.join("objects/planted"), b"x").unwrap();
    std::fs::write(seat.join("stray"), b"x").unwrap();
    let workers = host.start_workers();
    let input = upload(&host, b"the first job's input").await;
    let input_path = format!("objects/{}", input["sha256"].as_str().unwrap());
    // The first job has an input linked and writes a file of its own.
    let payload =
        json!({"mode":"inode","inode_path":"objects/planted","write_path":"objects/leftover"});
    let (status, body) = submit_request(&host, "first", request(payload, &[&input], &[])).await;
    assert_eq!(status, 200, "{body}");
    let first = settled(&host, "first", Duration::from_secs(20)).await;
    assert_eq!(first["state"], "completed", "{first}");
    assert_eq!(progress(&first)["message"], seat.to_str().unwrap());
    assert_eq!(seen_inode(&first), 0, "the first job saw a leftover file");
    let mut last = first;
    for (id, path) in [
        ("second", "objects/leftover"),
        ("third", input_path.as_str()),
    ] {
        let payload = json!({"mode":"inode","inode_path":path});
        let (status, body) = submit_request(&host, id, request(payload, &[], &[])).await;
        assert_eq!(status, 200, "{body}");
        let done = settled(&host, id, Duration::from_secs(20)).await;
        assert_eq!(done["state"], "completed", "{done}");
        assert_eq!(
            progress(&done)["message"],
            seat.to_str().unwrap(),
            "{id} ran in another store"
        );
        assert_eq!(seen_inode(&done), 0, "{id} saw {path} from the first job");
        last = done;
    }
    assert_eq!(calls(&last), 3, "the jobs did not share one warm worker");
    stop(workers);
}

// ---- resident links kept between jobs ----

/// The paths the fake listed under its `list_path`, sorted.
fn listed(snapshot: &Value) -> Vec<String> {
    let message = snapshot["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["message"].as_str())
        .find_map(|m| m.strip_prefix("list:"))
        .unwrap_or_else(|| panic!("no list event in {snapshot}"))
        .to_owned();
    let mut paths: Vec<String> = message
        .split(',')
        .filter(|p| !p.is_empty())
        .map(str::to_owned)
        .collect();
    paths.sort();
    paths
}

/// Inode and ctime (seconds, nanoseconds) of `path`.
fn identity(path: &Path) -> (u64, i64, i64) {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::symlink_metadata(path).unwrap();
    (meta.ino(), meta.ctime(), meta.ctime_nsec())
}

#[tokio::test]
async fn resident_links_survive_between_jobs() {
    let dir = tempfile::tempdir().unwrap();
    let (config, asset) = resident_config(dir.path(), b"pretend this is a model");
    let host = open(config).unwrap();
    let workers = host.start_workers();
    let sha = asset["sha256"].as_str().unwrap();
    let model = dir.path().join("store/objects").join(sha);
    let seat = dir.path().join("data/attempts/fake-worker-0");
    let link = seat.join("objects").join(sha);
    let input = upload(&host, b"the first job's input").await;
    // The first job has an input linked and writes an output of its own.
    let output = reference(b"overwritten in place", "application/octet-stream");
    let out_sha = output["sha256"].as_str().unwrap();
    let payload = json!({"write_path":format!("objects/{out_sha}"),"emit_sha":out_sha,
        "emit_len":output["byte_length"],"emit_media":output["media_type"]});
    let (status, body) = submit_request(
        &host,
        "first",
        request(payload, &[&input, &asset], &[&asset]),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let first = settled(&host, "first", Duration::from_secs(20)).await;
    assert_eq!(first["state"], "completed", "{first}");
    let before = identity(&link);
    assert_eq!(
        before.0,
        inode(&model),
        "the kept link is not the model file"
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    let payload = json!({"mode":"inode","inode_path":format!("objects/{sha}"),"list_path":"."});
    let (status, body) =
        submit_request(&host, "second", request(payload, &[&asset], &[&asset])).await;
    assert_eq!(status, 200, "{body}");
    let second = settled(&host, "second", Duration::from_secs(20)).await;
    assert_eq!(second["state"], "completed", "{second}");
    assert_eq!(seen_inode(&second), inode(&model));
    // The first job's input and output are gone; only the resident link stayed.
    assert_eq!(
        listed(&second),
        ["objects".to_owned(), format!("objects/{sha}")]
    );
    assert_eq!(identity(&link), before, "the resident link was made again");
    assert_eq!(calls(&second), 2);
    stop(workers);
}

#[tokio::test]
async fn non_resident_files_never_survive() {
    let dir = tempfile::tempdir().unwrap();
    let (config, asset) = resident_config(dir.path(), b"pretend this is a model");
    let host = open(config).unwrap();
    let workers = host.start_workers();
    let sha = asset["sha256"].as_str().unwrap();
    let model = dir.path().join("store/objects").join(sha);
    // The first job plants a file in objects/, stages engine-work/, and swaps
    // the resident link for a copy of its own.
    let payload = json!({"write_path":"objects/planted","stage_dir":"engine-work",
        "rewrite_path":format!("objects/{sha}")});
    let (status, body) = submit_request(&host, "first", request(payload, &[], &[])).await;
    assert_eq!(status, 200, "{body}");
    let first = settled(&host, "first", Duration::from_secs(20)).await;
    assert_eq!(first["state"], "completed", "{first}");
    let payload = json!({"mode":"inode","inode_path":format!("objects/{sha}"),"list_path":"."});
    let (status, body) = submit_request(&host, "second", request(payload, &[], &[])).await;
    assert_eq!(status, 200, "{body}");
    let second = settled(&host, "second", Duration::from_secs(20)).await;
    assert_eq!(second["state"], "completed", "{second}");
    assert_eq!(
        listed(&second),
        ["objects".to_owned(), format!("objects/{sha}")]
    );
    assert_eq!(
        seen_inode(&second),
        inode(&model),
        "the swapped link was kept"
    );
    assert_eq!(calls(&second), 2, "the worker did not stay warm");
    stop(workers);
}

#[tokio::test]
async fn dead_worker_empties_everything() {
    let dir = tempfile::tempdir().unwrap();
    let (config, asset) = resident_config(dir.path(), b"pretend this is a model");
    let host = open(config).unwrap();
    let workers = host.start_workers();
    let sha = asset["sha256"].as_str().unwrap();
    let model = dir.path().join("store/objects").join(sha);
    let seat = dir.path().join("data/attempts/fake-worker-0");
    submit(&host, "warm", "ok").await;
    let warm = settled(&host, "warm", Duration::from_secs(20)).await;
    assert_eq!(warm["state"], "completed", "{warm}");
    submit(&host, "crash", "crash").await;
    let crashed = settled(&host, "crash", Duration::from_secs(20)).await;
    assert_eq!(crashed["state"], "failed", "{crashed}");
    // What the dead worker's seat could still hold: a resident link that would
    // pass for a kept one, and files of its own.
    std::fs::create_dir_all(seat.join("objects")).unwrap();
    let link = seat.join("objects").join(sha);
    if !link.exists() {
        std::fs::hard_link(&model, &link).unwrap();
    }
    std::fs::write(seat.join("objects/planted"), b"x").unwrap();
    std::fs::write(seat.join("stray"), b"x").unwrap();
    let before = identity(&link);
    tokio::time::sleep(Duration::from_millis(20)).await;
    let payload = json!({"mode":"inode","inode_path":format!("objects/{sha}"),"list_path":"."});
    let (status, body) = submit_request(&host, "after", request(payload, &[], &[])).await;
    assert_eq!(status, 200, "{body}");
    let after = settled(&host, "after", Duration::from_secs(20)).await;
    assert_eq!(after["state"], "completed", "{after}");
    assert_eq!(calls(&after), 1, "the dead worker was reused");
    assert_eq!(
        listed(&after),
        ["objects".to_owned(), format!("objects/{sha}")]
    );
    assert_eq!(seen_inode(&after), inode(&model));
    assert_ne!(
        identity(&link),
        before,
        "the dead worker's resident link was kept"
    );
    stop(workers);
}

#[test]
fn command_only_config_opens_with_a_new_relative_data_dir() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = std::env::current_dir().unwrap();
    std::env::set_current_dir(dir.path()).unwrap();
    let config = json!({
        "data_dir": "data",
        "clients": [{"client_id":"alice","token":TOKEN,"book_ids":["book-a"]}],
        "modules": [{"adapter_id":"fake","binary":"/bin/sh","operations":["fake.run"]}],
    });
    let opened = open(config);
    std::env::set_current_dir(cwd).unwrap();
    opened.expect("a command-only config with a relative data_dir was refused");
    assert!(dir.path().join("data").is_dir());
}

// ---- host-side I/O failures are retryable ----

#[tokio::test]
async fn seat_preparation_failure_is_retryable() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let host = open(library_config(dir.path())).unwrap();
    let workers = host.start_workers();
    let attempts = dir.path().join("data/attempts");
    // The seat's store cannot be made.
    std::fs::set_permissions(&attempts, std::fs::Permissions::from_mode(0o500)).unwrap();
    submit(&host, "blocked", "ok").await;
    let failed = settled(&host, "blocked", Duration::from_secs(20)).await;
    std::fs::set_permissions(&attempts, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(failed["state"], "failed", "{failed}");
    assert_eq!(failed["error"]["code"], "unavailable", "{failed}");
    assert_eq!(failed["error"]["retryable"], true, "{failed}");
    let revision = snapshot(&host, "blocked").await["revision"].clone();
    let body = json!({"command_id":"again","expected_revision":revision,"action":"retry"});
    let (status, value) = call(&host, "POST", "/v1/executions/blocked/control", body).await;
    assert_eq!(status, 200, "{value}");
    let done = settled(&host, "blocked", Duration::from_secs(20)).await;
    assert_eq!(done["state"], "completed", "{done}");
    stop(workers);
}

#[tokio::test]
async fn a_library_replaced_while_serving_is_refused_until_restart() {
    let dir = tempfile::tempdir().unwrap();
    let config = library_config(dir.path());
    let host = open(config.clone()).unwrap();
    let workers = host.start_workers();
    submit(&host, "before", "ok").await;
    assert_eq!(
        settled(&host, "before", Duration::from_secs(20)).await["state"],
        "completed"
    );
    // A newer build lands on the same path while a warm worker still runs the old one.
    std::thread::sleep(Duration::from_millis(20));
    common::fake_library(dir.path());
    submit(&host, "after", "ok").await;
    let refused = settled(&host, "after", Duration::from_secs(20)).await;
    assert_eq!(refused["state"], "failed", "{refused}");
    assert_eq!(refused["error"]["code"], "unavailable", "{refused}");
    let message = refused["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("changed since the server started"),
        "{message}"
    );
    // Restart: the aborted workers must have let go of the host before it reopens.
    for worker in workers {
        worker.abort();
        let _ = worker.await;
    }
    drop(host);
    let host = open(config).unwrap();
    let workers = host.start_workers();
    submit(&host, "restarted", "ok").await;
    assert_eq!(
        settled(&host, "restarted", Duration::from_secs(20)).await["state"],
        "completed"
    );
    stop(workers);
}

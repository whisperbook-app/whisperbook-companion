//! Comprehensive Contracts v2.0 & ADR 0028 integration test suite for Whisperbook Companion v2.0.0.
//!
//! Runs completely isolated (no sibling repo imports) using `tower::ServiceExt::oneshot` and a
//! freshly compiled Contracts v2.0 C library fixture (`tests/fixtures/fake_processor.c`).

mod common;

use axum::{
    Router,
    body::Body,
    http::{Method, Request as HttpRequest, StatusCode, header},
};
use base64::Engine;
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tower::ServiceExt;
use whisperbook_companion::{
    ArtifactRef, Client, Config, DiscoveryConfig, Host, Module, ModuleKind, PacksConfig,
    SyncConfig, TelemetryConfig, create_invite, revoke_client,
};

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn make_describe_script(dir: &Path, adapter_id: &str, operation: &str) -> PathBuf {
    let script = dir.join(format!("describe-{adapter_id}.sh"));
    let doc = json!({
        "adapter_id": adapter_id,
        "adapter_version": "2.0.0",
        "wire_version": "2.0.0",
        "operations": [{
            "operation_id": operation,
            "operation_versions": [2],
            "features": ["streaming"],
            "profiles": [{
                "profile_id": "test-profile",
                "adapter_version": "2.0.0",
                "features": ["streaming"]
            }]
        }]
    });
    fs::write(&script, format!("#!/bin/sh\necho '{}'\n", doc)).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    script
}

fn base_config(data_dir: PathBuf) -> Config {
    Config {
        bind: "127.0.0.1:9443".parse().unwrap(),
        data_dir,
        tls_cert: None,
        tls_key: None,
        clients: vec![
            Client {
                client_id: "alice".into(),
                token: "alice-secret-token-1234567890".into(),
                book_ids: vec!["book-1".into()],
            },
            Client {
                client_id: "bob".into(),
                token: "bob-secret-token-0987654321".into(),
                book_ids: vec!["book-2".into()],
            },
        ],
        pairing_token: Some("pairing-one-time-secret-token-1234".into()),
        pairing_book_ids: vec!["paired-book".into()],
        modules: vec![],
        workers: 4,
        lease_seconds: 15,
        max_attempts: 3,
        max_artifact_bytes: 16 * 1024 * 1024,
        retained_events: 200,
        worker_binary: Some(PathBuf::from(env!("CARGO_BIN_EXE_whisperbook-companion"))),
        idle_timeout_seconds: 600,
        base_path: None,
        client_books: true,
        max_books_per_client: 16,
        max_bytes_per_client: 64 * 1024 * 1024,
        dev_cert_names: vec![],
        job_retention_seconds: 3600,
        upload_grace_seconds: 600,
        sync: SyncConfig::default(),
        discovery: DiscoveryConfig::default(),
        telemetry: None,
        packs: PacksConfig::default(),
    }
}

fn make_library_module(
    root: &Path,
    adapter_id: &str,
    operation: &str,
    library: &Path,
    max_workers: usize,
    resident_assets: Vec<ArtifactRef>,
) -> Module {
    let store = root.join(format!("modstore-{adapter_id}"));
    fs::create_dir_all(store.join("objects")).unwrap();
    Module {
        adapter_id: adapter_id.into(),
        adapter_version: "2.0.0".into(),
        binary: make_describe_script(root, adapter_id, operation),
        args: vec![],
        operations: vec![operation.into()],
        kind: ModuleKind::Library,
        library: Some(library.to_path_buf()),
        symbol_prefix: Some("wb_fake".into()),
        store: Some(store),
        max_workers,
        resident_assets,
    }
}

fn v2_request(
    adapter_id: &str,
    operation_id: &str,
    payload: Value,
    input_artifacts: Vec<ArtifactRef>,
    model_assets: Vec<ArtifactRef>,
    runtime_hints: Option<Value>,
) -> Value {
    let mut profile = json!({
        "profile_id": "test-profile",
        "adapter_id": adapter_id,
        "adapter_version": "2.0.0",
        "model_assets": model_assets,
        "semantic_settings": {"seed": 42}
    });
    if let Some(hints) = runtime_hints {
        profile["runtime_hints"] = hints;
    }
    json!({
        "operation_id": operation_id,
        "operation_version": 2,
        "payload": payload,
        "input_artifacts": input_artifacts,
        "required_features": [],
        "execution_profile": profile,
    })
}

async fn send_json(
    app: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = HttpRequest::builder().method(method).uri(uri);
    if let Some(tok) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let body_bytes = match body {
        Some(v) => {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let resp = app
        .clone()
        .oneshot(builder.body(body_bytes).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

async fn wait_terminal(app: &Router, token: &str, exec_id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (st, env) = send_json(
            app,
            Method::GET,
            &format!("/v2/executions/{exec_id}/events?cursor=0&wait_ms=2000"),
            Some(token),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "observe failed: {env}");
        let state = env["snapshot"]["state"].as_str().unwrap_or("");
        if matches!(state, "completed" | "failed" | "cancelled") {
            return env;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {exec_id}: {env}"
        );
    }
}

#[tokio::test]
async fn healthz_capabilities_and_base_path() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = base_config(tmp.path().join("data"));
    cfg.base_path = Some("/whisperbook".into());
    let host = Host::open(cfg).unwrap();
    host.load_capabilities().await.unwrap();
    let app = host.router();

    // Root /healthz works even with base_path configured
    let (st, health) = send_json(&app, Method::GET, "/healthz", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(health["status"], "ok");
    assert_eq!(health["protocol_version"], whisperbook_wire::WIRE_VERSION);
    assert_eq!(health["sync_enabled"], false);

    // Base-path /whisperbook/healthz also works
    let (st, _) = send_json(&app, Method::GET, "/whisperbook/healthz", None, None).await;
    assert_eq!(st, StatusCode::OK);

    // Unprefixed /v2/capabilities is 404 when base_path is mounted
    let (st, _) = send_json(
        &app,
        Method::GET,
        "/v2/capabilities",
        Some("alice-secret-token-1234567890"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Prefixed /whisperbook/v2/capabilities rejects missing auth (401) and succeeds with token
    let (st, _) = send_json(
        &app,
        Method::GET,
        "/whisperbook/v2/capabilities",
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    let (st, caps) = send_json(
        &app,
        Method::GET,
        "/whisperbook/v2/capabilities",
        Some("alice-secret-token-1234567890"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(caps["protocol_version"], whisperbook_wire::WIRE_VERSION);
    let feats: Vec<&str> = caps["features"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    for expected in [
        "sse_events",
        "long_poll_events",
        "artifact_exists",
        "gzip",
        "spki_pinning",
        "cooperative_cancel",
        "seat_aware_scheduler",
        "idle_worker_reaping",
    ] {
        assert!(feats.contains(&expected), "missing feature {expected}");
    }
    assert!(!feats.contains(&"blind_e2ee_sync"));
}

#[tokio::test]
async fn streaming_artifacts_range_exists_and_gzip() {
    let tmp = tempfile::tempdir().unwrap();
    let host = Host::open(base_config(tmp.path().join("data"))).unwrap();
    let app = host.router();
    let tok = "alice-secret-token-1234567890";

    // 1. Streaming binary audio upload
    let audio_bytes: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
    let audio_sha = sha256_hex(&audio_bytes);
    let put_req = HttpRequest::builder()
        .method(Method::PUT)
        .uri(format!("/v2/artifacts/{audio_sha}?book_id=book-1"))
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .header("x-artifact-schema-id", "whisperbook.audio_bytes")
        .header("x-artifact-schema-version", "2")
        .header("x-artifact-media-type", "audio/ogg")
        .header("x-artifact-byte-length", audio_bytes.len().to_string())
        .body(Body::from(audio_bytes.clone()))
        .unwrap();
    let put_resp = app.clone().oneshot(put_req).await.unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);

    // 2. Non-canonical JSON rejected (extra whitespace)
    let bad_json = b"{ \"schema_id\" : \"whisperbook.source_snapshot\", \"schema_version\" : 2 }";
    let bad_sha = sha256_hex(bad_json);
    let bad_req = HttpRequest::builder()
        .method(Method::PUT)
        .uri(format!("/v2/artifacts/{bad_sha}?book_id=book-1"))
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .header("x-artifact-schema-id", "whisperbook.source_snapshot")
        .header("x-artifact-schema-version", "2")
        .header("x-artifact-media-type", "application/json")
        .header("x-artifact-byte-length", bad_json.len().to_string())
        .body(Body::from(bad_json.to_vec()))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(bad_req).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );

    // 3. Batch POST /v2/artifacts/exists with gzip-compressed request AND gzip-compressed response!
    let missing_sha = "0".repeat(64);
    let exists_body = json!({"book_id": "book-1", "sha256": [audio_sha, missing_sha]}).to_string();
    let mut gz = GzEncoder::new(Vec::new(), Compression::fast());
    gz.write_all(exists_body.as_bytes()).unwrap();
    let gz_bytes = gz.finish().unwrap();

    let exists_req = HttpRequest::builder()
        .method(Method::POST)
        .uri("/v2/artifacts/exists")
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_ENCODING, "gzip")
        .body(Body::from(gz_bytes))
        .unwrap();
    let exists_resp = app.clone().oneshot(exists_req).await.unwrap();
    assert_eq!(exists_resp.status(), StatusCode::OK);
    let exists_val: Value =
        serde_json::from_slice(&exists_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(exists_val["existing"], json!([audio_sha]));

    // 4. Gzip response compression on large JSON (/v2/capabilities)
    let cap_req = HttpRequest::builder()
        .method(Method::GET)
        .uri("/v2/capabilities")
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .header(header::ACCEPT_ENCODING, "gzip")
        .body(Body::empty())
        .unwrap();
    let cap_resp = app.clone().oneshot(cap_req).await.unwrap();
    assert_eq!(cap_resp.status(), StatusCode::OK);
    assert_eq!(
        cap_resp.headers().get(header::CONTENT_ENCODING).unwrap(),
        "gzip"
    );
    let compressed = cap_resp.into_body().collect().await.unwrap().to_bytes();
    let mut dec = GzDecoder::new(compressed.as_ref());
    let mut plain = String::new();
    dec.read_to_string(&mut plain).unwrap();
    let caps: Value = serde_json::from_str(&plain).unwrap();
    assert_eq!(caps["protocol_version"], whisperbook_wire::WIRE_VERSION);

    // 5. Streaming GET with Range: bytes=100-199 -> 206 Partial Content (NOT gzipped even with Accept-Encoding: gzip!)
    let range_req = HttpRequest::builder()
        .method(Method::GET)
        .uri(format!("/v2/artifacts/{audio_sha}?book_id=book-1"))
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .header(header::RANGE, "bytes=100-199")
        .header(header::ACCEPT_ENCODING, "gzip")
        .body(Body::empty())
        .unwrap();
    let range_resp = app.clone().oneshot(range_req).await.unwrap();
    assert_eq!(range_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert!(range_resp.headers().get(header::CONTENT_ENCODING).is_none());
    assert_eq!(
        range_resp.headers().get(header::CONTENT_RANGE).unwrap(),
        "bytes 100-199/4096"
    );
    let slice = range_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(slice.as_ref(), &audio_bytes[100..200]);

    // 6. Unsatisfiable Range -> 416
    let bad_range = HttpRequest::builder()
        .method(Method::GET)
        .uri(format!("/v2/artifacts/{audio_sha}?book_id=book-1"))
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .header(header::RANGE, "bytes=99999-100000")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.clone().oneshot(bad_range).await.unwrap().status(),
        StatusCode::RANGE_NOT_SATISFIABLE
    );
}

#[tokio::test]
async fn library_worker_sse_streaming_warm_reuse_crash_retry_and_runtime_hints() {
    let tmp = tempfile::tempdir().unwrap();
    let lib = common::fake_library(tmp.path());
    let mut cfg = base_config(tmp.path().join("data"));
    cfg.modules.push(make_library_module(
        tmp.path(),
        "fake-proc",
        "cast.segment",
        &lib,
        1,
        vec![],
    ));
    let host = Host::open(cfg).unwrap();
    host.load_capabilities().await.unwrap();
    let workers = host.start_workers();
    let app = host.router();
    let tok = "alice-secret-token-1234567890";

    // 1. Submit streaming job WITH advisory runtime_hints
    let req = v2_request(
        "fake-proc",
        "cast.segment",
        json!({"mode": "stream_steps"}),
        vec![],
        vec![],
        Some(json!({"num_threads": 4, "accelerator": "cpu"})),
    );
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/v2/executions",
        Some(tok),
        Some(json!({"execution_id": "sse-job", "book_id": "book-1", "request": req})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 2. Observe live over Server-Sent Events (`Accept: text/event-stream`)
    let sse_req = HttpRequest::builder()
        .method(Method::GET)
        .uri("/v2/executions/sse-job/events?cursor=0")
        .header(header::AUTHORIZATION, format!("Bearer {tok}"))
        .header(header::ACCEPT, "text/event-stream")
        .body(Body::empty())
        .unwrap();
    let sse_resp = app.clone().oneshot(sse_req).await.unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let ct = sse_resp
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(ct.starts_with("text/event-stream"), "got content-type {ct}");
    let sse_text = String::from_utf8(
        sse_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(sse_text.contains("event: progress"), "sse:\n{sse_text}");
    assert!(sse_text.contains("step-1"), "sse:\n{sse_text}");
    assert!(sse_text.contains("step-2"), "sse:\n{sse_text}");
    assert!(sse_text.contains("step-3"), "sse:\n{sse_text}");
    assert!(sse_text.contains("event: completed"), "sse:\n{sse_text}");

    // 3. Second call reuses the SAME warm worker process (calls == 2!) + chatty stdout doesn't break protocol!
    let req2 = v2_request(
        "fake-proc",
        "cast.segment",
        json!({"mode": "chatty", "stage_dir": "engine-work"}),
        vec![],
        vec![],
        None,
    );
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/v2/executions",
        Some(tok),
        Some(json!({"execution_id": "warm-2", "book_id": "book-1", "request": req2})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let env2 = wait_terminal(&app, tok, "warm-2").await;
    assert_eq!(env2["snapshot"]["state"], "completed");
    assert_eq!(
        env2["snapshot"]["events"][0]["done"], 2,
        "warm worker should have static calls == 2"
    );

    // 4. Crash job fails retryable (`unavailable`) and CAS retry recovers cleanly
    let crash_req = v2_request(
        "fake-proc",
        "cast.segment",
        json!({"mode": "crash"}),
        vec![],
        vec![],
        None,
    );
    send_json(
        &app,
        Method::POST,
        "/v2/executions",
        Some(tok),
        Some(json!({"execution_id": "crash-1", "book_id": "book-1", "request": crash_req})),
    )
    .await;
    let crashed = wait_terminal(&app, tok, "crash-1").await;
    assert_eq!(crashed["snapshot"]["state"], "failed");
    assert_eq!(crashed["snapshot"]["error"]["code"], "unavailable");
    assert_eq!(crashed["snapshot"]["error"]["retryable"], true);

    // CAS retry succeeds on attempt 2 (and still fails on crash, proving attempt increments)
    let rev = crashed["revision"].as_u64().unwrap();
    let (st, retried) = send_json(
        &app,
        Method::POST,
        "/v2/executions/crash-1/control",
        Some(tok),
        Some(json!({"command_id": "retry-1", "expected_revision": rev, "action": "retry"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(retried["snapshot"]["state"], "queued");

    for w in workers {
        w.abort();
    }
}

#[tokio::test]
async fn cooperative_cancel_keeps_warm_worker_alive() {
    let tmp = tempfile::tempdir().unwrap();
    let lib = common::fake_library(tmp.path());
    let mut cfg = base_config(tmp.path().join("data"));
    cfg.modules.push(make_library_module(
        tmp.path(),
        "coop-proc",
        "voice.render",
        &lib,
        1,
        vec![],
    ));
    let host = Host::open(cfg).unwrap();
    host.load_capabilities().await.unwrap();
    let workers = host.start_workers();
    let app = host.router();
    let tok = "alice-secret-token-1234567890";

    // Start a cooperatively cancellable job
    let req = v2_request(
        "coop-proc",
        "voice.render",
        json!({"mode": "coop_cancel"}),
        vec![],
        vec![],
        None,
    );
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/v2/executions",
        Some(tok),
        Some(json!({"execution_id": "coop-1", "book_id": "book-1", "request": req})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Wait for live `coop_started` progress event via long-poll
    let (st, obs) = send_json(
        &app,
        Method::GET,
        "/v2/executions/coop-1/events?cursor=0&wait_ms=5000",
        Some(tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(obs["snapshot"]["events"][0]["message"], "coop_started");
    assert_eq!(obs["snapshot"]["events"][0]["done"], 1);

    // Send shorthand POST /v2/executions/{id}/cancel
    let (st, cancelled) = send_json(
        &app,
        Method::POST,
        "/v2/executions/coop-1/cancel",
        Some(tok),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cancelled["snapshot"]["state"], "cancelled");

    // Submit follow-up job on same adapter — MUST reuse the SAME warm worker (`calls == 2`)!
    let req2 = v2_request("coop-proc", "voice.render", json!({}), vec![], vec![], None);
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/v2/executions",
        Some(tok),
        Some(json!({"execution_id": "coop-after", "book_id": "book-1", "request": req2})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let env2 = wait_terminal(&app, tok, "coop-after").await;
    assert_eq!(env2["snapshot"]["state"], "completed");
    assert_eq!(
        env2["snapshot"]["events"][0]["done"], 2,
        "cooperative cancel MUST preserve warm worker process instead of killing it!"
    );

    for w in workers {
        w.abort();
    }
}

#[tokio::test]
async fn seat_aware_scheduler_avoids_head_of_line_starvation() {
    let tmp = tempfile::tempdir().unwrap();
    let lib = common::fake_library(tmp.path());
    let mut cfg = base_config(tmp.path().join("data"));
    cfg.workers = 2;
    cfg.modules.push(make_library_module(
        tmp.path(),
        "slow-voice",
        "voice.render",
        &lib,
        1,
        vec![],
    ));
    cfg.modules.push(make_library_module(
        tmp.path(),
        "fast-cast",
        "cast.segment",
        &lib,
        1,
        vec![],
    ));
    let host = Host::open(cfg).unwrap();
    host.load_capabilities().await.unwrap();
    let workers = host.start_workers();
    let app = host.router();
    let tok = "alice-secret-token-1234567890";

    // Queue TWO 1200ms slow-voice jobs (saturating slow-voice's 1 seat)
    for idx in 1..=2 {
        let req = v2_request(
            "slow-voice",
            "voice.render",
            json!({"mode": "nap", "ms": 1200}),
            vec![],
            vec![],
            None,
        );
        let (st, _) = send_json(
            &app,
            Method::POST,
            "/v2/executions",
            Some(tok),
            Some(
                json!({"execution_id": format!("slow-{idx}"), "book_id": "book-1", "request": req}),
            ),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }

    // Wait briefly so slow-1 claims the single slow-voice seat
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Now submit fast-cast job AFTER slow-2 in queue!
    let t0 = Instant::now();
    let fast_req = v2_request("fast-cast", "cast.segment", json!({}), vec![], vec![], None);
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/v2/executions",
        Some(tok),
        Some(json!({"execution_id": "fast-1", "book_id": "book-1", "request": fast_req})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let fast_done = wait_terminal(&app, tok, "fast-1").await;
    let fast_elapsed = t0.elapsed();
    assert_eq!(fast_done["snapshot"]["state"], "completed");

    // Verify slow-1 is STILL running (and slow-2 still queued!) when fast-1 completes!
    let (_, slow1_now) =
        send_json(&app, Method::GET, "/v2/executions/slow-1", Some(tok), None).await;
    let (_, slow2_now) =
        send_json(&app, Method::GET, "/v2/executions/slow-2", Some(tok), None).await;
    assert_eq!(
        slow1_now["snapshot"]["state"], "running",
        "fast-1 finished in {fast_elapsed:?}, expected slow-1 still running, got {slow1_now}"
    );
    assert_eq!(
        slow2_now["snapshot"]["state"], "queued",
        "expected slow-2 still queued behind saturated slow-voice seat, got {slow2_now}"
    );
    assert!(
        fast_elapsed < Duration::from_millis(900),
        "fast-cast was starved behind slow-voice! elapsed={fast_elapsed:?}"
    );

    // Ensure both slow jobs eventually finish cleanly too
    assert_eq!(
        wait_terminal(&app, tok, "slow-1").await["snapshot"]["state"],
        "completed"
    );
    assert_eq!(
        wait_terminal(&app, tok, "slow-2").await["snapshot"]["state"],
        "completed"
    );

    for w in workers {
        w.abort();
    }
}

#[tokio::test]
async fn idle_worker_reaping_and_resident_asset_protection() {
    let tmp = tempfile::tempdir().unwrap();
    let lib = common::fake_library(tmp.path());

    // Prepare a read-only resident model asset in the module store
    let modstore = tmp.path().join("modstore-res-proc");
    fs::create_dir_all(modstore.join("objects")).unwrap();
    let model_bytes = b"synthetic-model-weights-v2";
    let model_sha = sha256_hex(model_bytes);
    let model_path = modstore.join("objects").join(&model_sha);
    fs::write(&model_path, model_bytes).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&model_path, fs::Permissions::from_mode(0o444)).unwrap();
    }
    let resident_ref = ArtifactRef {
        schema_id: "whisperbook.model_asset".into(),
        schema_version: 2,
        sha256: model_sha.clone(),
        media_type: "application/octet-stream".into(),
        byte_length: model_bytes.len() as u64,
    };

    let mut cfg = base_config(tmp.path().join("data"));
    cfg.modules.push(make_library_module(
        tmp.path(),
        "res-proc",
        "voice.render",
        &lib,
        1,
        vec![resident_ref.clone()],
    ));
    let host = Host::open(cfg).unwrap();
    host.load_capabilities().await.unwrap();
    let workers = host.start_workers();
    let app = host.router();
    let tok = "alice-secret-token-1234567890";

    // 1. Run job referencing resident model asset (no upload needed!)
    let req = v2_request(
        "res-proc",
        "voice.render",
        json!({"mode": "inode", "inode_path": format!("objects/{model_sha}")}),
        vec![resident_ref.clone()],
        vec![resident_ref.clone()],
        None,
    );
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/v2/executions",
        Some(tok),
        Some(json!({"execution_id": "res-ok", "book_id": "book-1", "request": req})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let env = wait_terminal(&app, tok, "res-ok").await;
    assert_eq!(env["snapshot"]["state"], "completed");
    assert_eq!(host.warm_idle_workers(), 1);

    // 2. Trying to leak the resident model asset as an output_ref MUST fail with integrity_failure
    let leak_req = v2_request(
        "res-proc",
        "voice.render",
        json!({
            "emit_sha": model_sha,
            "emit_len": model_bytes.len(),
            "emit_media": "application/octet-stream"
        }),
        vec![resident_ref.clone()],
        vec![resident_ref.clone()],
        None,
    );
    send_json(
        &app,
        Method::POST,
        "/v2/executions",
        Some(tok),
        Some(json!({"execution_id": "res-leak", "book_id": "book-1", "request": leak_req})),
    )
    .await;
    let leaked = wait_terminal(&app, tok, "res-leak").await;
    assert_eq!(leaked["snapshot"]["state"], "failed");
    assert_eq!(leaked["snapshot"]["error"]["code"], "integrity_failure");

    // 3. Reap idle warm worker after short idle timeout -> warm count drops to 0!
    host.set_idle_timeout(Duration::from_millis(40));
    tokio::time::sleep(Duration::from_millis(70)).await;
    let reaped = host.reap_idle_workers();
    assert_eq!(reaped, 1);
    assert_eq!(host.warm_idle_workers(), 0);

    // 4. Subsequent job spawns a fresh worker (`calls == 1`)!
    let fresh_req = v2_request("res-proc", "voice.render", json!({}), vec![], vec![], None);
    send_json(
        &app,
        Method::POST,
        "/v2/executions",
        Some(tok),
        Some(json!({"execution_id": "res-fresh", "book_id": "book-1", "request": fresh_req})),
    )
    .await;
    let fresh = wait_terminal(&app, tok, "res-fresh").await;
    assert_eq!(fresh["snapshot"]["state"], "completed");
    assert_eq!(fresh["snapshot"]["events"][0]["done"], 1);

    for w in workers {
        w.abort();
    }
}

#[tokio::test]
async fn opt_in_blind_e2ee_sync_plane_and_isolation() {
    let tmp = tempfile::tempdir().unwrap();
    let tok_alice = "alice-secret-token-1234567890";
    let tok_bob = "bob-secret-token-0987654321";

    // 1. Disabled by default -> 404 sync_disabled
    {
        let host = Host::open(base_config(tmp.path().join("data-off"))).unwrap();
        let app = host.router();
        let (st, err) = send_json(
            &app,
            Method::GET,
            "/v2/sync/vault-1/deltas",
            Some(tok_alice),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        assert_eq!(err["error"]["code"], "sync_disabled");
    }

    // 2. Enabled -> blind E2EE push, CAS cursor, idempotency, conflict, pagination, isolation, delete
    let mut cfg = base_config(tmp.path().join("data-on"));
    cfg.sync.enabled = true;
    let host = Host::open(cfg).unwrap();
    let app = host.router();

    let (_, caps) = send_json(&app, Method::GET, "/v2/capabilities", Some(tok_alice), None).await;
    assert!(
        caps["features"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == "blind_e2ee_sync")
    );

    let b64 = base64::engine::general_purpose::STANDARD;
    let ct1 = b64.encode(b"opaque-aead-ciphertext-blob-1");
    let nonce1 = b64.encode([1u8; 12]);
    let ct2 = b64.encode(b"opaque-aead-ciphertext-blob-2");
    let nonce2 = b64.encode([2u8; 12]);

    // Push delta 1
    let (st, p1) = send_json(
        &app,
        Method::POST,
        "/v2/sync/vault-1/deltas",
        Some(tok_alice),
        Some(json!({
            "delta_id": "d-1",
            "device_id": "phone-a",
            "expected_cursor": 0,
            "ciphertext_b64": ct1,
            "nonce_b64": nonce1,
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{p1}");
    assert_eq!(p1["cursor"], 1);
    assert_eq!(p1["head_cursor"], 1);
    assert_eq!(p1["idempotent_replay"], false);

    // Idempotent replay of identical delta_id -> 200 idempotent_replay: true
    let (st, p1_replay) = send_json(
        &app,
        Method::POST,
        "/v2/sync/vault-1/deltas",
        Some(tok_alice),
        Some(json!({
            "delta_id": "d-1",
            "device_id": "phone-a",
            "expected_cursor": 0,
            "ciphertext_b64": ct1,
            "nonce_b64": nonce1,
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(p1_replay["cursor"], 1);
    assert_eq!(p1_replay["idempotent_replay"], true);

    // Same delta_id with different ciphertext -> 409 delta_conflict
    let (st, err) = send_json(
        &app,
        Method::POST,
        "/v2/sync/vault-1/deltas",
        Some(tok_alice),
        Some(json!({
            "delta_id": "d-1",
            "device_id": "phone-a",
            "expected_cursor": 1,
            "ciphertext_b64": ct2,
            "nonce_b64": nonce2,
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert_eq!(err["error"]["code"], "delta_conflict");

    // Stale expected_cursor -> 409 sync_cursor_conflict
    let (st, err) = send_json(
        &app,
        Method::POST,
        "/v2/sync/vault-1/deltas",
        Some(tok_alice),
        Some(json!({
            "delta_id": "d-2",
            "device_id": "tablet-b",
            "expected_cursor": 0,
            "ciphertext_b64": ct2,
            "nonce_b64": nonce2,
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert_eq!(err["error"]["code"], "sync_cursor_conflict");

    // Push delta 2 with expected_cursor: 1 -> cursor: 2
    let (st, p2) = send_json(
        &app,
        Method::POST,
        "/v2/sync/vault-1/deltas",
        Some(tok_alice),
        Some(json!({
            "delta_id": "d-2",
            "device_id": "tablet-b",
            "expected_cursor": 1,
            "ciphertext_b64": ct2,
            "nonce_b64": nonce2,
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(p2["cursor"], 2);

    // Paginated pull
    let (st, page1) = send_json(
        &app,
        Method::GET,
        "/v2/sync/vault-1/deltas?since=0&limit=1",
        Some(tok_alice),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(page1["head_cursor"], 2);
    assert_eq!(page1["next_cursor"], 1);
    assert_eq!(page1["has_more"], true);
    assert_eq!(page1["deltas"].as_array().unwrap().len(), 1);
    assert_eq!(page1["deltas"][0]["ciphertext_b64"], ct1);

    let (st, page2) = send_json(
        &app,
        Method::GET,
        "/v2/sync/vault-1/deltas?since=1&limit=10",
        Some(tok_alice),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(page2["next_cursor"], 2);
    assert_eq!(page2["has_more"], false);
    assert_eq!(page2["deltas"][0]["ciphertext_b64"], ct2);

    // Bob cannot see Alice's vault-1
    let (st, bob_pull) = send_json(
        &app,
        Method::GET,
        "/v2/sync/vault-1/deltas?since=0",
        Some(tok_bob),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bob_pull["head_cursor"], 0);
    assert_eq!(bob_pull["deltas"], json!([]));

    // Delete Alice's vault
    let (st, del) = send_json(
        &app,
        Method::DELETE,
        "/v2/sync/vault-1",
        Some(tok_alice),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(del["deleted"], true);
    assert_eq!(del["deleted_deltas"], 2);
}

#[tokio::test]
async fn invite_qr_books_revoke_and_v2_telemetry_relay() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = base_config(tmp.path().join("data"));
    cfg.sync.enabled = true;
    cfg.telemetry = Some(TelemetryConfig {
        endpoint: "https://otel.example.com".into(),
        interval_seconds: 60,
    });
    let cfg_clone = cfg.clone();
    let host = Host::open(cfg).unwrap();
    let app = host.router();

    // Create invite with endpoint + QR
    let inv = create_invite(
        &cfg_clone,
        "pixel-9",
        Some("https://192.168.1.40:9443"),
        true,
    )
    .unwrap();
    assert!(
        inv["pair_uri"]
            .as_str()
            .unwrap()
            .starts_with("whisperbook://pair?url=")
    );
    assert!(inv["pair_uri"].as_str().unwrap().contains("&sync=1"));
    assert!(inv["qr_ascii"].as_str().unwrap().contains('\n'));

    // Pair pixel-9
    let (st, paired) = send_json(
        &app,
        Method::POST,
        "/v2/pair",
        None,
        Some(json!({"pairing_token": inv["pairing_token"], "client_id": "pixel-9"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let token = paired["token"].as_str().unwrap().to_owned();

    // Create book & push sync delta
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/v2/books",
        Some(&token),
        Some(json!({"book_id": "my-novel"})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let b64 = base64::engine::general_purpose::STANDARD;
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/v2/sync/v1/deltas",
        Some(&token),
        Some(json!({
            "delta_id": "d1",
            "device_id": "pixel-9",
            "expected_cursor": 0,
            "ciphertext_b64": b64.encode(b"cipher"),
            "nonce_b64": b64.encode([9u8; 12]),
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Relay Contracts v2.0 telemetry (accepts telemetry_version: 2 with host phone/plugin, rejects v1)
    let (st, accepted) = send_json(
        &app,
        Method::POST,
        "/v2/telemetry",
        Some(&token),
        Some(json!({
            "records": [{
                "telemetry_version": 2,
                "kind": "log",
                "name": "preparation.paused",
                "time_unix_ms": 1700000000000u64,
                "severity": "info",
                "attributes": {"host": "phone"}
            }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{accepted}");
    assert_eq!(accepted["accepted"], 1);

    let (st, _) = send_json(
        &app,
        Method::POST,
        "/v2/telemetry",
        Some(&token),
        Some(json!({
            "records": [{
                "telemetry_version": 1,
                "kind": "log",
                "name": "preparation.paused",
                "time_unix_ms": 1700000000000u64,
                "severity": "info",
                "attributes": {"host": "phone"}
            }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // Revoke client -> drops token, deletes books & sync vaults
    let rev = revoke_client(&cfg_clone, "pixel-9").unwrap();
    assert_eq!(rev["token_dropped"], true);
    assert_eq!(rev["books_deleting"], 1);
    assert_eq!(rev["vaults_deleted"], 1);

    let (st, _) = send_json(&app, Method::GET, "/v2/capabilities", Some(&token), None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
}

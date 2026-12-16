//! Stage 3A (ADR 0030) integration tests for Whisperbook Companion Model Library:
//! - Embedded catalog validation (supertonic3, phonon-31m-en, phonon-40m-fr)
//! - Local import (license acceptance gate, tamper rejection, symlink canonicalization, disk cap)
//! - Streaming loopback HTTP download with 302 redirect & SHA-256 verification
//! - Opt-in remote management gate (OFF by default -> 403), SSRF unknown-field rejection
//! - Dynamic `GET /v2/capabilities` `resident_model_assets` exposure without restart
//! - Active-job `409 pack_in_use` removal guard & shared-blob reference counting
//! - CLI `pack list | import | remove` end-to-end verification

mod common;

use axum::{
    Router,
    body::Body,
    http::{Method, Request as HttpRequest, StatusCode, header},
    response::Redirect,
    routing::get,
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use tower::ServiceExt;
use whisperbook_companion::packs::{
    PackDistribution, import_pack, install_pack, list_packs, load_catalog, remove_pack_cli,
};
use whisperbook_companion::{
    Client, Config, DiscoveryConfig, Host, Module, ModuleKind, PacksConfig, SyncConfig,
};

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn make_describe_script(dir: &Path, adapter_id: &str, profile_id: &str) -> PathBuf {
    let script = dir.join(format!("describe-{adapter_id}.sh"));
    let doc = json!({
        "adapter_id": adapter_id,
        "adapter_version": "2.2.0",
        "wire_version": "2.1.0",
        "operations": [{
            "operation_id": "voice.render",
            "operation_versions": [2],
            "features": ["streaming"],
            "profiles": [{
                "profile_id": profile_id,
                "adapter_version": "2.2.0",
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

fn test_config(data_dir: PathBuf, packs: PacksConfig) -> Config {
    Config {
        bind: "127.0.0.1:9443".parse().unwrap(),
        data_dir,
        tls_cert: None,
        tls_key: None,
        clients: vec![Client {
            client_id: "alice".into(),
            token: "alice-secret-token-1234567890".into(),
            book_ids: vec!["book-1".into()],
        }],
        pairing_token: None,
        pairing_book_ids: vec![],
        modules: vec![],
        workers: 2,
        lease_seconds: 15,
        max_attempts: 2,
        max_artifact_bytes: 16 * 1024 * 1024,
        retained_events: 100,
        worker_binary: Some(PathBuf::from(env!("CARGO_BIN_EXE_whisperbook-companion"))),
        idle_timeout_seconds: 600,
        base_path: None,
        client_books: true,
        max_books_per_client: 8,
        max_bytes_per_client: 64 * 1024 * 1024,
        dev_cert_names: vec![],
        job_retention_seconds: 3600,
        upload_grace_seconds: 600,
        sync: SyncConfig::default(),
        discovery: DiscoveryConfig::default(),
        telemetry: None,
        packs,
    }
}

async fn send_json(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = HttpRequest::builder().method(method).uri(uri).header(
        header::AUTHORIZATION,
        "Bearer alice-secret-token-1234567890",
    );
    let payload = match body {
        Some(v) => {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            Body::from(serde_json::to_vec(&v).unwrap())
        }
        None => Body::empty(),
    };
    let resp = app
        .clone()
        .oneshot(builder.body(payload).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let parsed: Value = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    (status, parsed)
}

#[test]
fn embedded_catalog_declares_all_three_pinned_voice_packs() {
    let catalog = load_catalog(&PacksConfig::default()).unwrap();
    assert!(catalog.contains_key("supertonic3-int8-2026-05-11"));
    assert!(catalog.contains_key("phonon-31m-en-q8-2026-10-20"));
    assert!(catalog.contains_key("phonon-40m-fr-q8-2026-10-20"));

    let en = &catalog["phonon-31m-en-q8-2026-10-20"];
    assert_eq!(en.distribution, PackDistribution::DirectUrl);
    assert!(!en.requires_acceptance);
    assert!(en.commercial_use);
    assert_eq!(en.files.len(), 5);

    let fr = &catalog["phonon-40m-fr-q8-2026-10-20"];
    assert_eq!(fr.distribution, PackDistribution::LocalImport);
    assert!(fr.requires_acceptance);
    assert!(!fr.commercial_use);
    assert_eq!(fr.files.len(), 5);
}

#[test]
fn local_import_enforces_license_tamper_symlinks_disk_cap_and_shared_blob_gc() {
    let tmp = tempfile::tempdir().unwrap();
    let catalog_dir = tmp.path().join("catalog");
    let src_dir = tmp.path().join("src");
    fs::create_dir_all(&catalog_dir).unwrap();
    fs::create_dir_all(&src_dir).unwrap();

    let shared_bytes = b"shared-speaker-embedding-bytes-0123456789";
    let unique_a = b"pack-a-weights-payload";
    let unique_b = b"pack-b-weights-payload-different";
    let shared_sha = sha256_hex(shared_bytes);
    let unique_a_sha = sha256_hex(unique_a);
    let unique_b_sha = sha256_hex(unique_b);

    // Real target + symlink for shared file to prove symlink canonicalization works.
    let real_shared = tmp.path().join("real-shared.safetensors");
    fs::write(&real_shared, shared_bytes).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&real_shared, src_dir.join("shared.safetensors")).unwrap();
    #[cfg(not(unix))]
    fs::write(src_dir.join("shared.safetensors"), shared_bytes).unwrap();
    fs::write(src_dir.join("a.bin"), unique_a).unwrap();
    fs::write(src_dir.join("b.bin"), unique_b).unwrap();

    fs::write(
        catalog_dir.join("pack-a.json"),
        serde_json::to_vec(&json!({
            "pack_id": "test-pack-a",
            "adapter_id": "whisperbook-voice",
            "engine_id": "phonon",
            "profile_id": "test-profile-a",
            "title": "Test Pack A",
            "license": "CC BY-NC 4.0",
            "requires_acceptance": true,
            "commercial_use": false,
            "distribution": "local_import",
            "languages": ["fr"],
            "files": [
                {
                    "role": "weights",
                    "filename": "a.bin",
                    "artifact": {
                        "schema_id": "whisperbook.model_asset",
                        "schema_version": 2,
                        "sha256": unique_a_sha,
                        "media_type": "application/octet-stream",
                        "byte_length": unique_a.len()
                    }
                },
                {
                    "role": "voice",
                    "filename": "shared.safetensors",
                    "artifact": {
                        "schema_id": "whisperbook.model_asset",
                        "schema_version": 2,
                        "sha256": shared_sha,
                        "media_type": "application/octet-stream",
                        "byte_length": shared_bytes.len()
                    }
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    fs::write(
        catalog_dir.join("pack-b.json"),
        serde_json::to_vec(&json!({
            "pack_id": "test-pack-b",
            "adapter_id": "whisperbook-voice",
            "engine_id": "phonon",
            "profile_id": "test-profile-b",
            "title": "Test Pack B",
            "license": "Apache-2.0",
            "requires_acceptance": false,
            "commercial_use": true,
            "distribution": "local_import",
            "languages": ["en"],
            "files": [
                {
                    "role": "weights",
                    "filename": "b.bin",
                    "artifact": {
                        "schema_id": "whisperbook.model_asset",
                        "schema_version": 2,
                        "sha256": unique_b_sha,
                        "media_type": "application/octet-stream",
                        "byte_length": unique_b.len()
                    }
                },
                {
                    "role": "voice",
                    "filename": "shared.safetensors",
                    "artifact": {
                        "schema_id": "whisperbook.model_asset",
                        "schema_version": 2,
                        "sha256": shared_sha,
                        "media_type": "application/octet-stream",
                        "byte_length": shared_bytes.len()
                    }
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    let mut cfg = test_config(
        tmp.path().join("data"),
        PacksConfig {
            allow_remote_management: false,
            max_disk_bytes: (shared_bytes.len() + unique_a.len() + unique_b.len()) as u64,
            catalog_dir: Some(catalog_dir.clone()),
        },
    );

    // 1. Missing license acceptance fails.
    let err = import_pack(&cfg, "test-pack-a", &src_dir, None, false).unwrap_err();
    assert_eq!(err.code, "license_acceptance_required");

    // 2. Tampered file fails integrity check and leaves zero blobs committed.
    let bad_dir = tmp.path().join("bad-src");
    fs::create_dir_all(&bad_dir).unwrap();
    fs::write(bad_dir.join("a.bin"), b"corrupted-weights-data").unwrap();
    fs::write(bad_dir.join("shared.safetensors"), shared_bytes).unwrap();
    let err = import_pack(&cfg, "test-pack-a", &bad_dir, None, true).unwrap_err();
    assert_eq!(err.code, "artifact_integrity");
    assert!(
        !cfg.data_dir
            .join("packs/objects")
            .join(&unique_a_sha)
            .exists()
    );

    // 3. Disk cap smaller than pack fails BEFORE writing.
    cfg.packs.max_disk_bytes = 10;
    let err = import_pack(&cfg, "test-pack-a", &src_dir, None, true).unwrap_err();
    assert_eq!(err.code, "resource_exhausted");
    cfg.packs.max_disk_bytes = (shared_bytes.len() + unique_a.len() + unique_b.len()) as u64;

    // 4. Import both packs (shared blob is deduplicated, fits exact cap!).
    let r_a = import_pack(&cfg, "test-pack-a", &src_dir, None, true).unwrap();
    assert_eq!(r_a.pack_id, "test-pack-a");
    let r_b = import_pack(&cfg, "test-pack-b", &src_dir, None, false).unwrap();
    assert_eq!(r_b.pack_id, "test-pack-b");

    let view = list_packs(&cfg).unwrap();
    assert_eq!(
        view.used_bytes,
        (shared_bytes.len() + unique_a.len() + unique_b.len()) as u64
    );
    assert!(
        view.packs
            .iter()
            .find(|p| p.pack_id == "test-pack-a")
            .unwrap()
            .installed
    );

    // 5. Removing pack-a deletes unique_a but preserves shared_sha still used by pack-b.
    remove_pack_cli(&cfg, "test-pack-a").unwrap();
    assert!(
        !cfg.data_dir
            .join("packs/objects")
            .join(&unique_a_sha)
            .exists()
    );
    assert!(
        cfg.data_dir
            .join("packs/objects")
            .join(&shared_sha)
            .is_file()
    );
    assert!(
        cfg.data_dir
            .join("packs/objects")
            .join(&unique_b_sha)
            .is_file()
    );

    // 6. Removing pack-b cleans up both remaining objects.
    remove_pack_cli(&cfg, "test-pack-b").unwrap();
    assert_eq!(list_packs(&cfg).unwrap().used_bytes, 0);
}

#[tokio::test]
async fn remote_pack_endpoints_enforce_opt_in_ssrf_capabilities_and_active_job_guard() {
    let tmp = tempfile::tempdir().unwrap();
    let catalog_dir = tmp.path().join("catalog");
    fs::create_dir_all(&catalog_dir).unwrap();

    // Spin up a local loopback HTTP fixture serving a 302 redirect -> verified model blob.
    let blob_bytes: Vec<u8> = b"phonon-synthetic-model-bytes-for-loopback-test".to_vec();
    let blob_sha = sha256_hex(&blob_bytes);
    let blob_for_route = blob_bytes.clone();
    let upstream = Router::new()
        .route(
            "/resolve/model.bin",
            get(|| async { Redirect::temporary("/cdn/model.bin") }),
        )
        .route(
            "/cdn/model.bin",
            get(move || {
                let data = blob_for_route.clone();
                async move { data }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });

    fs::write(
        catalog_dir.join("loopback-pack.json"),
        serde_json::to_vec(&json!({
            "pack_id": "loopback-voice-v1",
            "adapter_id": "whisperbook-voice",
            "engine_id": "phonon",
            "profile_id": "phonon-loopback-v2",
            "title": "Loopback Test Voice",
            "license": "Apache-2.0",
            "requires_acceptance": false,
            "commercial_use": true,
            "distribution": "direct_url",
            "languages": ["en"],
            "files": [{
                "role": "weights",
                "filename": "model.bin",
                "url": format!("http://{addr}/resolve/model.bin"),
                "artifact": {
                    "schema_id": "whisperbook.model_asset",
                    "schema_version": 2,
                    "sha256": blob_sha,
                    "media_type": "application/octet-stream",
                    "byte_length": blob_bytes.len()
                }
            }]
        }))
        .unwrap(),
    )
    .unwrap();

    // Part A: With allow_remote_management = false (default), GET /v2/packs works, POST/DELETE -> 403.
    let mod_store = tmp.path().join("modstore");
    fs::create_dir_all(mod_store.join("objects")).unwrap();
    let lib_path = common::fake_library(tmp.path());
    let describe_bin = make_describe_script(tmp.path(), "whisperbook-voice", "phonon-loopback-v2");

    let mut cfg_ro = test_config(
        tmp.path().join("data-ro"),
        PacksConfig {
            allow_remote_management: false,
            max_disk_bytes: 1024 * 1024,
            catalog_dir: Some(catalog_dir.clone()),
        },
    );
    cfg_ro.modules.push(Module {
        adapter_id: "whisperbook-voice".into(),
        adapter_version: "2.2.0".into(),
        binary: describe_bin.clone(),
        args: vec![],
        operations: vec!["voice.render".into()],
        kind: ModuleKind::Library,
        library: Some(lib_path.clone()),
        symbol_prefix: Some("wb_fake".into()),
        store: Some(mod_store.clone()),
        max_workers: 1,
        resident_assets: vec![],
    });
    let host_ro = Host::open(cfg_ro).unwrap();
    host_ro.load_capabilities().await.unwrap();
    let app_ro = host_ro.router();

    let (st, list_body) = send_json(&app_ro, Method::GET, "/v2/packs", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(list_body["remote_management_enabled"], false);

    let (st, err_body) = send_json(
        &app_ro,
        Method::POST,
        "/v2/packs/loopback-voice-v1/install",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(err_body["error"]["code"], "remote_management_disabled");

    let (st, err_body) =
        send_json(&app_ro, Method::DELETE, "/v2/packs/loopback-voice-v1", None).await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    assert_eq!(err_body["error"]["code"], "remote_management_disabled");
    drop(host_ro);

    // Part B: With allow_remote_management = true, test install, SSRF guard, capabilities, active-job 409, delete.
    let mut cfg_rw = test_config(
        tmp.path().join("data-rw"),
        PacksConfig {
            allow_remote_management: true,
            max_disk_bytes: 1024 * 1024,
            catalog_dir: Some(catalog_dir.clone()),
        },
    );
    cfg_rw.modules.push(Module {
        adapter_id: "whisperbook-voice".into(),
        adapter_version: "2.2.0".into(),
        binary: describe_bin,
        args: vec![],
        operations: vec!["voice.render".into()],
        kind: ModuleKind::Library,
        library: Some(lib_path),
        symbol_prefix: Some("wb_fake".into()),
        store: Some(mod_store),
        max_workers: 1,
        resident_assets: vec![],
    });
    let host_rw = Host::open(cfg_rw.clone()).unwrap();
    host_rw.load_capabilities().await.unwrap();
    let app_rw = host_rw.router();

    // Reject client-supplied URLs (deny_unknown_fields -> 400 invalid_input).
    let (st, err_body) = send_json(
        &app_rw,
        Method::POST,
        "/v2/packs/loopback-voice-v1/install",
        Some(json!({ "url": "http://169.254.169.254/latest/meta-data/" })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert_eq!(err_body["error"]["code"], "invalid_input");

    // Reject local_import pack via remote install endpoint.
    let (st, err_body) = send_json(
        &app_rw,
        Method::POST,
        "/v2/packs/phonon-40m-fr-q8-2026-10-20/install",
        Some(json!({ "accept_license": true })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    assert_eq!(err_body["error"]["code"], "local_import_required");

    // Install loopback-voice-v1 (follows 302 redirect, verifies SHA-256, updates capabilities live).
    let (st, installed_body) = send_json(
        &app_rw,
        Method::POST,
        "/v2/packs/loopback-voice-v1/install",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "install failed: {installed_body}");
    assert_eq!(installed_body["installed"], true);

    // GET /v2/capabilities immediately exposes resident_model_assets + model_library + remote_pack_management.
    let (st, caps) = send_json(&app_rw, Method::GET, "/v2/capabilities", None).await;
    assert_eq!(st, StatusCode::OK);
    let features = caps["features"].as_array().unwrap();
    assert!(features.contains(&json!("model_library")));
    assert!(features.contains(&json!("remote_pack_management")));
    let resident = caps["modules"][0]["resident_model_assets"]
        .as_array()
        .unwrap();
    assert_eq!(resident.len(), 1);
    assert_eq!(resident[0]["sha256"], blob_sha);

    // Submit a queued execution referencing the installed pack's resident model asset (worker not started -> stays queued).
    let exec_req = json!({
        "execution_id": "exec-active-pack-guard",
        "book_id": "book-1",
        "request": {
            "operation_id": "voice.render",
            "operation_version": 2,
            "execution_profile": {
                "profile_id": "phonon-loopback-v2",
                "adapter_id": "whisperbook-voice",
                "adapter_version": "2.2.0",
                "model_assets": [{
                    "schema_id": "whisperbook.model_asset",
                    "schema_version": 2,
                    "sha256": blob_sha,
                    "media_type": "application/octet-stream",
                    "byte_length": blob_bytes.len()
                }],
                "semantic_settings": {}
            },
            "input_artifacts": [{
                "schema_id": "whisperbook.model_asset",
                "schema_version": 2,
                "sha256": blob_sha,
                "media_type": "application/octet-stream",
                "byte_length": blob_bytes.len()
            }],
            "payload": {},
            "required_features": ["streaming"]
        }
    });
    let (st, sub_body) = send_json(&app_rw, Method::POST, "/v2/executions", Some(exec_req)).await;
    assert_eq!(st, StatusCode::OK, "submit failed: {sub_body}");

    // DELETE /v2/packs/loopback-voice-v1 must fail with 409 pack_in_use while job is queued!
    let (st, err_body) =
        send_json(&app_rw, Method::DELETE, "/v2/packs/loopback-voice-v1", None).await;
    assert_eq!(st, StatusCode::CONFLICT, "expected 409: {err_body}");
    assert_eq!(err_body["error"]["code"], "pack_in_use");

    // Cancel the queued execution -> DELETE now succeeds and capabilities drop the asset.
    let (st, _) = send_json(
        &app_rw,
        Method::POST,
        "/v2/executions/exec-active-pack-guard/cancel",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, del_body) =
        send_json(&app_rw, Method::DELETE, "/v2/packs/loopback-voice-v1", None).await;
    assert_eq!(st, StatusCode::OK, "delete failed: {del_body}");
    assert_eq!(del_body["removed"], true);
    assert_eq!(del_body["used_bytes"], 0);

    let (st, caps_after) = send_json(&app_rw, Method::GET, "/v2/capabilities", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        caps_after["modules"][0]["resident_model_assets"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // Direct standalone install_pack works cleanly via the same loopback fixture too.
    let receipt = install_pack(&cfg_rw, "loopback-voice-v1", false, false)
        .await
        .unwrap();
    assert_eq!(receipt.pack_id, "loopback-voice-v1");
}

#[test]
fn cli_pack_list_import_remove_roundtrip() {
    let tmp = tempfile::tempdir().unwrap();
    let catalog_dir = tmp.path().join("catalog");
    let src_dir = tmp.path().join("src");
    fs::create_dir_all(&catalog_dir).unwrap();
    fs::create_dir_all(&src_dir).unwrap();

    let payload = b"cli-pack-test-blob";
    let sha = sha256_hex(payload);
    fs::write(src_dir.join("model.bin"), payload).unwrap();
    fs::write(
        catalog_dir.join("cli-pack.json"),
        serde_json::to_vec(&json!({
            "pack_id": "cli-test-pack",
            "adapter_id": "whisperbook-voice",
            "engine_id": "phonon",
            "profile_id": "cli-profile",
            "title": "CLI Test Pack",
            "license": "Apache-2.0",
            "distribution": "local_import",
            "languages": ["en"],
            "files": [{
                "role": "weights",
                "filename": "model.bin",
                "artifact": {
                    "schema_id": "whisperbook.model_asset",
                    "schema_version": 2,
                    "sha256": sha,
                    "media_type": "application/octet-stream",
                    "byte_length": payload.len()
                }
            }]
        }))
        .unwrap(),
    )
    .unwrap();

    let cfg_path = tmp.path().join("config.json");
    fs::write(
        &cfg_path,
        serde_json::to_vec(&json!({
            "data_dir": tmp.path().join("data"),
            "packs": {
                "catalog_dir": catalog_dir
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_whisperbook-companion");

    let out = Command::new(bin)
        .args(["pack", "list", "--config"])
        .arg(&cfg_path)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let listed: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(
        listed["packs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["pack_id"] == "cli-test-pack" && p["installed"] == false)
    );

    let out = Command::new(bin)
        .args(["pack", "import", "--config"])
        .arg(&cfg_path)
        .arg("cli-test-pack")
        .arg(&src_dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let out = Command::new(bin)
        .args(["pack", "remove", "--config"])
        .arg(&cfg_path)
        .arg("cli-test-pack")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let removed: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(removed["removed"], true);
    assert_eq!(removed["used_bytes"], 0);
}

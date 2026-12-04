use super::*;
use axum::{body::Body, http::Request};
use http_body_util::BodyExt;
use tower::ServiceExt;

fn config(dir: &std::path::Path) -> Config {
    config_with(dir, json!({}))
}
fn config_with(dir: &std::path::Path, extra: Value) -> Config {
    let mut base = config_value(dir);
    base.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(base).unwrap()
}
fn config_value(dir: &std::path::Path) -> Value {
    json!({"data_dir":dir,"clients":[{"client_id":"alice","token":"alice-test-token-123456","book_ids":["book-a"]},{"client_id":"bob","token":"bob-test-token-12345678","book_ids":["book-b"]}],"workers":2,"retained_events":2,"modules":[{"adapter_id":"test","binary":"/usr/bin/python3","args":[dir.parent().unwrap().join("processor.py")],"operations":["document.capture"]}]})
}
fn fixture() -> (tempfile::TempDir, Host) {
    fixture_with(json!({}))
}
fn fixture_with(extra: Value) -> (tempfile::TempDir, Host) {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("processor.py"),r#"import json,sys,time,pathlib,hashlib
if sys.argv[1]=='describe':
 print(json.dumps({'adapter_id':'test','operations':['document.capture']}));sys.exit(0)
v=json.load(sys.stdin);r=v['request'];mode=r['payload'].get('mode','ok')
if mode=='slow': time.sleep(.5)
if mode=='hang':
 import os
 store=pathlib.Path(sys.argv[sys.argv.index('--store')+1]);(store/'processor.pid').write_text(str(os.getpid()));time.sleep(5)
if mode=='partial':
 print(json.dumps({'execution_id':v['execution_id'],'attempt_id':v['attempt_id'],'sequence':0,'type':'progress','done':0,'total':1})[:15],end='',flush=True);time.sleep(.4)
 print(json.dumps({'execution_id':v['execution_id'],'attempt_id':v['attempt_id'],'sequence':0,'type':'progress','done':0,'total':1})[15:],flush=True)
sequence=1 if mode=='partial' else 0
if mode=='typed-fail':
 print(json.dumps({'execution_id':v['execution_id'],'attempt_id':v['attempt_id'],'sequence':0,'type':'failed','error':{'code':'unsupported','message':'Synthetic unsupported profile','retryable':False}}),flush=True);sys.exit(1)
outputs=[]
if mode in ('missing','mismatch','output'):
 data=b'hello';h=hashlib.sha256(data).hexdigest();ref={'schema_id':'whisperbook.text_bytes','schema_version':1,'sha256':h,'media_type':'text/plain','byte_length':len(data)};outputs=[ref]
 if mode!='missing':
  p=pathlib.Path(sys.argv[sys.argv.index('--store')+1])/'objects'/h;p.write_bytes(b'wrong' if mode=='mismatch' else data)
if mode=='json_out':
 p=r['payload'];data=json.dumps({'schema_id':'whisperbook.cast_candidates','schema_version':p['body_version'],'candidates':[]},sort_keys=True,separators=(',',':')).encode();h=hashlib.sha256(data).hexdigest();outputs=[{'schema_id':'whisperbook.cast_candidates','schema_version':p['ref_version'],'sha256':h,'media_type':'application/json','byte_length':len(data)}]
 (pathlib.Path(sys.argv[sys.argv.index('--store')+1])/'objects'/h).write_bytes(data)
result={'input_dependencies':r['input_artifacts'],'output_refs':outputs,'coverage':{'status':'complete'},'implementation_provenance':{'adapter_id':'test','adapter_version':'0.1.0','execution_profile':r['execution_profile'],'diagnostic':True},'quality_observations':[]}
print(json.dumps({'execution_id':v['execution_id'],'attempt_id':v['attempt_id'],'sequence':sequence,'type':'completed','result':result}),flush=True)
"#).unwrap();
    let host = Host::open(config_with(&dir.path().join("data"), extra)).unwrap();
    (dir, host)
}
fn client(host: &Host) -> Client {
    host.inner.config.clients[0].clone()
}
fn request(mode: &str) -> Value {
    json!({"operation_id":"document.capture","operation_version":1,"payload":{"mode":mode},"input_artifacts":[],"required_features":[],"execution_profile":{"profile_id":"default","adapter_id":"test","adapter_version":"0.1.0","model_assets":[],"settings":{}}})
}
fn submission(id: &str, mode: &str) -> SubmitRequest {
    SubmitRequest {
        execution_id: id.into(),
        book_id: "book-a".into(),
        request: request(mode),
    }
}
fn completed(claim: &Claim) -> Value {
    json!({"execution_id":claim.public(),"attempt_id":format!("{}-attempt-{}",claim.public(),claim.attempt),"sequence":0,"type":"completed","result":{"input_dependencies":[],"output_refs":[],"coverage":{"status":"complete"},"implementation_provenance":{"adapter_id":"test","adapter_version":"0.1.0","execution_profile":claim.request["execution_profile"],"diagnostic":true},"quality_observations":[]}})
}
fn current(host: &Host, id: &str) -> Value {
    let db = host.inner.db.lock().unwrap();
    execution_envelope(
        &db,
        &format!("alice/{id}"),
        None,
        host.inner.config.retained_events,
    )
    .unwrap()
}
async fn call(
    host: &Host,
    method: &str,
    url: &str,
    token: Option<&str>,
    body: Value,
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(url)
        .header("content-type", "application/json");
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    let response = host
        .router()
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}
#[test]
fn duplicate_concurrent_submission_and_immutable_request() {
    let (_dir, host) = fixture();
    let barrier = Arc::new(std::sync::Barrier::new(12));
    let threads = (0..12)
        .map(|_| {
            let h = host.clone();
            let b = barrier.clone();
            std::thread::spawn(move || {
                b.wait();
                h.submit_for(&client(&h), submission("same", "ok")).unwrap()
            })
        })
        .collect::<Vec<_>>();
    for t in threads {
        assert_eq!(t.join().unwrap()["snapshot"]["execution_id"], "same");
    }
    assert_eq!(
        host.inner
            .db
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM executions", [], |r| r
                .get::<_, u32>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        host.submit_for(&client(&host), submission("same", "different"))
            .unwrap_err()
            .code,
        "execution_conflict"
    );
}
#[test]
fn cancel_complete_race_is_atomic_and_stale_fence_rejected() {
    let (_dir, host) = fixture();
    for i in 0..25 {
        let id = format!("race-{i}");
        host.submit_for(&client(&host), submission(&id, "ok"))
            .unwrap();
        let claim = host.claim_next().unwrap().unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let h = host.clone();
        let b = barrier.clone();
        let id_copy = id.clone();
        let cancel = std::thread::spawn(move || {
            b.wait();
            h.control_for(
                &client(&h),
                &id_copy,
                ControlRequest {
                    command_id: "cancel".into(),
                    expected_revision: 1,
                    action: "cancel".into(),
                },
            )
        });
        barrier.wait();
        let result = host.publish(&claim, std::path::Path::new("unused"), completed(&claim));
        let cancelled = cancel.join().unwrap();
        assert_ne!(result.is_ok(), cancelled.is_ok());
        let snapshot = current(&host, &id);
        let events = snapshot["snapshot"]["events"].as_array().unwrap();
        assert_eq!(events.len(), 1);
        assert!(["completed", "cancelled"].contains(&events[0]["type"].as_str().unwrap()));
        assert_eq!(
            host.publish(&claim, std::path::Path::new("unused"), completed(&claim))
                .unwrap_err()
                .code,
            "stale_fence"
        );
    }
}
#[test]
fn controls_are_idempotent_cas_and_conflict_checked() {
    let (_dir, host) = fixture();
    host.submit_for(&client(&host), submission("id", "ok"))
        .unwrap();
    let make = || ControlRequest {
        command_id: "cmd".into(),
        expected_revision: 0,
        action: "cancel".into(),
    };
    let a = host.control_for(&client(&host), "id", make()).unwrap();
    assert_eq!(host.control_for(&client(&host), "id", make()).unwrap(), a);
    assert_eq!(
        host.control_for(
            &client(&host),
            "id",
            ControlRequest {
                command_id: "cmd".into(),
                expected_revision: 1,
                action: "cancel".into()
            }
        )
        .unwrap_err()
        .code,
        "command_conflict"
    );
}
#[tokio::test]
async fn process_outputs_durable_missing_mismatch_fail_and_partial_lines_work() {
    let (_dir, host) = fixture();
    for mode in ["output", "missing", "mismatch", "partial"] {
        host.submit_for(&client(&host), submission(mode, mode))
            .unwrap();
        let claim = host.claim_next().unwrap().unwrap();
        let id = claim.id.clone();
        let fence = claim.fence;
        if let Err(e) = host.execute(claim).await {
            host.fail_attempt(&id, fence, portable_error(e.code), &e.message, false)
                .unwrap();
        }
        let value = current(&host, mode);
        if ["missing", "mismatch"].contains(&mode) {
            assert_eq!(value["snapshot"]["state"], "failed");
            assert_eq!(value["snapshot"]["error"]["code"], "integrity_failure");
        } else {
            assert_eq!(value["snapshot"]["state"], "completed");
        }
        if mode == "output" {
            let r: ArtifactRef =
                serde_json::from_value(value["snapshot"]["result"]["output_refs"][0].clone())
                    .unwrap();
            host.validate_stored(&r).unwrap();
        }
    }
}
#[tokio::test]
async fn auth_book_owner_and_hash_probes_are_scoped() {
    let (_dir, host) = fixture();
    assert_eq!(
        call(&host, "GET", "/v1/capabilities", None, Value::Null)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(&host, "GET", "/v1/capabilities", Some("bad"), Value::Null)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    let token = &client(&host).token;
    host.submit_for(&client(&host), submission("private", "ok"))
        .unwrap();
    assert_eq!(
        call(
            &host,
            "GET",
            "/v1/executions/private",
            Some("bob-test-token-12345678"),
            Value::Null
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(
            &host,
            "GET",
            &format!("/v1/artifacts/{}?book_id=book-b", "0".repeat(64)),
            Some(token),
            Value::Null
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
}
#[tokio::test]
async fn artifact_upload_integrity_and_range_boundaries() {
    let (_dir, host) = fixture();
    let bytes = b"abcdef";
    let hash = digest(bytes);
    let url = format!("/v1/artifacts/{hash}?book_id=book-a");
    let upload = |declared: &str| {
        Request::builder()
            .method("PUT")
            .uri(&url)
            .header("authorization", "Bearer alice-test-token-123456")
            .header("x-artifact-schema-id", "whisperbook.text_bytes")
            .header("x-artifact-schema-version", "1")
            .header("x-artifact-media-type", "text/plain")
            .header("x-artifact-byte-length", declared)
            .body(Body::from(bytes.to_vec()))
            .unwrap()
    };
    assert_eq!(
        host.router().oneshot(upload("7")).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        host.router().oneshot(upload("6")).await.unwrap().status(),
        StatusCode::OK
    );
    for (range, status, expected) in [
        ("bytes=1-3", 206, "bcd"),
        ("bytes=-2", 206, "ef"),
        ("bytes=4-", 206, "ef"),
        ("bytes=6-8", 416, ""),
        ("bytes=3-1", 416, ""),
        ("bytes=0-1,3-4", 416, ""),
    ] {
        let req = Request::builder()
            .uri(&url)
            .header("authorization", "Bearer alice-test-token-123456")
            .header("range", range)
            .body(Body::empty())
            .unwrap();
        let r = host.router().oneshot(req).await.unwrap();
        assert_eq!(r.status().as_u16(), status);
        let actual = r.into_body().collect().await.unwrap().to_bytes();
        if status == 206 {
            assert_eq!(&actual[..], expected.as_bytes());
        }
    }
    let private = Request::builder()
        .uri(&url)
        .header("authorization", "Bearer bob-test-token-12345678")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        host.router().oneshot(private).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
}
#[test]
fn observation_cursor_expiry_returns_current_snapshot() {
    let (_dir, host) = fixture();
    host.submit_for(&client(&host), submission("events", "ok"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    for i in 0..5 {
        host.publish(&claim,std::path::Path::new("unused"),json!({"execution_id":"events","attempt_id":"events-attempt-1","sequence":i,"type":"progress","done":i,"total":5})).unwrap();
    }
    let db = host.inner.db.lock().unwrap();
    let value = execution_envelope(&db, "alice/events", Some(0), 2).unwrap();
    assert_eq!(value["cursor_expired"], true);
    assert_eq!(value["next_cursor"], 5);
    assert_eq!(value["snapshot"]["events"].as_array().unwrap().len(), 2);
}
#[tokio::test]
async fn bounded_workers_and_durable_queued_resume() {
    let (dir, host) = fixture();
    for i in 0..5 {
        host.submit_for(&client(&host), submission(&format!("job-{i}"), "slow"))
            .unwrap();
    }
    let config = host.inner.config.clone();
    drop(host);
    let host = Host::open(config).unwrap();
    let handles = host.start_workers();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        host.inner
            .db
            .lock()
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM executions WHERE status='running'",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
        2
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let count = host
                .inner
                .db
                .lock()
                .unwrap()
                .query_row(
                    "SELECT COUNT(*) FROM executions WHERE status='completed'",
                    [],
                    |r| r.get::<_, u32>(0),
                )
                .unwrap();
            if count == 5 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        host.inner
            .db
            .lock()
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM executions WHERE status='completed'",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
        5
    );
    for h in handles {
        h.abort();
        let _ = h.await;
    }
    drop(host);
    drop(dir);
}
#[test]
fn restart_interrupts_live_attempt_requires_explicit_bounded_retry() {
    let (_dir, host) = fixture();
    host.submit_for(&client(&host), submission("restart", "ok"))
        .unwrap();
    let old = host.claim_next().unwrap().unwrap();
    let config = host.inner.config.clone();
    drop(host);
    let host = Host::open(config).unwrap();
    assert_eq!(current(&host, "restart")["snapshot"]["state"], "failed");
    assert_eq!(
        current(&host, "restart")["snapshot"]["error"]["code"],
        "unavailable"
    );
    assert_eq!(
        host.publish(&old, std::path::Path::new("unused"), completed(&old))
            .unwrap_err()
            .code,
        "stale_fence"
    );
    let revision = current(&host, "restart")["revision"].as_u64().unwrap();
    host.control_for(
        &client(&host),
        "restart",
        ControlRequest {
            command_id: "retry-1".into(),
            expected_revision: revision,
            action: "retry".into(),
        },
    )
    .unwrap();
    let new = host.claim_next().unwrap().unwrap();
    assert!(new.fence > old.fence);
    assert_eq!(new.attempt, 2);
}
#[tokio::test]
async fn pairing_is_one_time_and_persists_consumption() {
    let (dir, host) = fixture();
    let mut config = host.inner.config.clone();
    drop(host);
    config.pairing_token = Some("one-time-test-token-1234".into());
    config.pairing_book_ids = vec!["book-a".into()];
    let host = Host::open(config.clone()).unwrap();
    let body = json!({"pairing_token":"one-time-test-token-1234","client_id":"paired"});
    let (status, value) = call(&host, "POST", "/v1/pair", None, body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        call(
            &host,
            "GET",
            "/v1/capabilities",
            value["token"].as_str(),
            Value::Null
        )
        .await
        .0,
        StatusCode::OK
    );
    drop(host);
    let host = Host::open(config).unwrap();
    assert_eq!(
        call(&host, "POST", "/v1/pair", None, body).await.0,
        StatusCode::CONFLICT
    );
    drop(host);
    drop(dir);
}
#[test]
fn exclusive_host_lock_and_profile_no_fallback() {
    let (_dir, host) = fixture();
    assert!(Host::open(host.inner.config.clone()).is_err());
    let mut request = submission("profile", "ok");
    request.request["execution_profile"]["adapter_version"] = json!("99.0.0");
    assert_eq!(
        host.submit_for(&client(&host), request).unwrap_err().code,
        "unsupported_profile"
    );
}

#[test]
fn expired_lease_and_attempt_limit_are_enforced() {
    let (_dir, host) = fixture();
    host.submit_for(&client(&host), submission("lease", "ok"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    host.inner
        .db
        .lock()
        .unwrap()
        .execute("UPDATE executions SET lease=0 WHERE id='alice/lease'", [])
        .unwrap();
    assert!(!host.renew("alice/lease", claim.fence).unwrap());
    assert_eq!(
        host.publish(&claim, std::path::Path::new("unused"), completed(&claim))
            .unwrap_err()
            .code,
        "stale_fence"
    );
    host.fail_attempt(
        "alice/lease",
        claim.fence,
        "unavailable",
        "Worker lost",
        true,
    )
    .unwrap();
    for i in 0..2 {
        let revision = current(&host, "lease")["revision"].as_u64().unwrap();
        host.control_for(
            &client(&host),
            "lease",
            ControlRequest {
                command_id: format!("retry-{i}"),
                expected_revision: revision,
                action: "retry".into(),
            },
        )
        .unwrap();
        let next = host.claim_next().unwrap().unwrap();
        assert!(next.fence > claim.fence);
        host.fail_attempt(
            "alice/lease",
            next.fence,
            "unavailable",
            "Worker lost",
            true,
        )
        .unwrap();
    }
    let revision = current(&host, "lease")["revision"].as_u64().unwrap();
    assert_eq!(
        host.control_for(
            &client(&host),
            "lease",
            ControlRequest {
                command_id: "retry-over-limit".into(),
                expected_revision: revision,
                action: "retry".into()
            }
        )
        .unwrap_err()
        .code,
        "attempt_limit"
    );
}

#[tokio::test]
async fn authentication_precedes_json_decoding() {
    let (_dir, host) = fixture();
    let req = Request::builder()
        .method("POST")
        .uri("/v1/executions")
        .header("content-type", "application/json")
        .body(Body::from("malformed JSON"))
        .unwrap();
    assert_eq!(
        host.router().oneshot(req).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn cancellation_terminates_the_owned_processor() {
    let (_dir, host) = fixture();
    host.submit_for(&client(&host), submission("cancel-process", "hang"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    let marker = host
        .inner
        .config
        .data_dir
        .join("attempts")
        .join(format!("{}-{}", digest(claim.id.as_bytes()), claim.fence))
        .join("processor.pid");
    let worker = host.clone();
    let task = tokio::spawn(async move { worker.execute(claim).await });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !marker.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    host.control_for(
        &client(&host),
        "cancel-process",
        ControlRequest {
            command_id: "cancel-own-process".into(),
            expected_revision: 1,
            action: "cancel".into(),
        },
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        current(&host, "cancel-process")["snapshot"]["state"],
        "cancelled"
    );
}

#[tokio::test]
async fn nonzero_exit_preserves_valid_typed_failure() {
    let (_dir, host) = fixture();
    host.submit_for(&client(&host), submission("typed-fail", "typed-fail"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    host.execute(claim).await.unwrap();
    let value = current(&host, "typed-fail");
    assert_eq!(value["snapshot"]["error"]["code"], "unsupported");
    assert_eq!(value["snapshot"]["error"]["retryable"], false);
}
#[test]
fn retry_keeps_portable_attempt_sequences_and_independent_http_cursor() {
    let (_dir, host) = fixture();
    host.submit_for(&client(&host), submission("sequences", "ok"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    host.fail_attempt(&claim.id, claim.fence, "unavailable", "Worker lost", true)
        .unwrap();
    let revision = current(&host, "sequences")["revision"].as_u64().unwrap();
    host.control_for(
        &client(&host),
        "sequences",
        ControlRequest {
            command_id: "retry-sequence".into(),
            expected_revision: revision,
            action: "retry".into(),
        },
    )
    .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    assert_eq!(current(&host, "sequences")["snapshot"]["last_sequence"], -1);
    let event = completed(&claim);
    host.publish(&claim, std::path::Path::new("unused"), event.clone())
        .unwrap();
    let value = current(&host, "sequences");
    assert_eq!(value["next_cursor"], 2);
    assert_eq!(value["snapshot"]["last_sequence"], 0);
    assert_eq!(value["snapshot"]["events"][1], event);
    assert_eq!(value["snapshot"]["events"][0]["sequence"], 0);
}

#[test]
fn full_reference_and_transitive_grants_are_required() {
    let (_dir, host) = fixture();
    let raw = b"synthetic text";
    let text = ArtifactRef {
        schema_id: "whisperbook.text_bytes".into(),
        schema_version: 1,
        sha256: digest(raw),
        media_type: "text/plain".into(),
        byte_length: raw.len() as u64,
    };
    let json = canonical(
        &json!({"schema_id":"whisperbook.source_snapshot","schema_version":1,"content":text}),
    )
    .unwrap();
    let source = ArtifactRef {
        schema_id: "whisperbook.source_snapshot".into(),
        schema_version: 1,
        sha256: digest(&json),
        media_type: "application/json".into(),
        byte_length: json.len() as u64,
    };
    {
        let db = host.inner.db.lock().unwrap();
        for (r, b) in [(&text, raw.as_slice()), (&source, json.as_slice())] {
            atomic_file(&host.object_path(&r.sha256), b).unwrap();
            db.execute(
                "INSERT INTO artifacts VALUES(?,?)",
                params![r.sha256, serde_json::to_string(r).unwrap()],
            )
            .unwrap();
        }
        db.execute(
            "INSERT INTO grants(client,book,hash) VALUES('alice','book-a',?)",
            [&source.sha256],
        )
        .unwrap();
    }
    let mut submission = submission("transitive", "ok");
    submission.request["payload"] = json!({"source_snapshot":source});
    submission.request["input_artifacts"] = json!([source]);
    assert_eq!(
        host.submit_for(
            &client(&host),
            SubmitRequest {
                execution_id: submission.execution_id.clone(),
                book_id: submission.book_id.clone(),
                request: submission.request.clone()
            }
        )
        .unwrap_err()
        .code,
        "undeclared_artifact"
    );
    submission.request["input_artifacts"] = json!([source, text]);
    assert_eq!(
        host.submit_for(
            &client(&host),
            SubmitRequest {
                execution_id: submission.execution_id.clone(),
                book_id: submission.book_id.clone(),
                request: submission.request.clone()
            }
        )
        .unwrap_err()
        .code,
        "forbidden"
    );
    host.inner
        .db
        .lock()
        .unwrap()
        .execute(
            "INSERT INTO grants(client,book,hash) VALUES('alice','book-a',?)",
            [&text.sha256],
        )
        .unwrap();
    let mut wrong = text.clone();
    wrong.byte_length += 1;
    submission.request["input_artifacts"] = json!([source, wrong]);
    assert_eq!(
        host.submit_for(
            &client(&host),
            SubmitRequest {
                execution_id: submission.execution_id.clone(),
                book_id: submission.book_id.clone(),
                request: submission.request.clone()
            }
        )
        .unwrap_err()
        .code,
        "undeclared_artifact"
    );
    submission.request["input_artifacts"] = json!([source, text]);
    host.submit_for(&client(&host), submission).unwrap();
}

#[tokio::test]
async fn http_and_library_reject_ambiguous_request_identity() {
    let (_dir, host) = fixture();
    let request_text = serde_json::to_string(&request("ok")).unwrap();
    let duplicate = format!(
        "{{\"execution_id\":\"a\",\"execution_id\":\"b\",\"book_id\":\"book-a\",\"request\":{request_text}}}"
    );
    let unsafe_number = format!(
        "{{\"execution_id\":\"a\",\"book_id\":\"book-a\",\"request\":{}}}",
        request_text.replace("\"mode\":\"ok\"", "\"mode\":9007199254740992")
    );
    for body in [duplicate, unsafe_number] {
        let req = Request::builder()
            .method("POST")
            .uri("/v1/executions")
            .header("authorization", "Bearer alice-test-token-123456")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        assert_eq!(
            host.router().oneshot(req).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }
    let mut invalid = submission("unsafe-library", "ok");
    invalid.request["payload"]["number"] = json!(9_007_199_254_740_992u64);
    assert_eq!(
        host.submit_for(&client(&host), invalid).unwrap_err().code,
        "invalid_input"
    );
    assert_eq!(
        host.inner
            .db
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM executions", [], |r| r
                .get::<_, u32>(0))
            .unwrap(),
        0
    );
}

#[cfg(unix)]
#[test]
fn retired_host_releases_lock_despite_inherited_descriptor() {
    let (_dir, host) = fixture();
    let config = host.inner.config.clone();
    // dup() and fork() retain the same open file description. This deterministically models
    // a concurrent processor child retaining CLOEXEC descriptors until its exec completes.
    let inherited = host.inner._lock.0.try_clone().unwrap();
    let lifetime = Arc::downgrade(&host.inner);
    drop(host);
    assert!(
        lifetime.upgrade().is_none(),
        "A live Host Arc still owns the lock"
    );
    let reopened = Host::open(config.clone()).expect("A retired host must explicitly unlock");
    assert!(inherited.try_lock_exclusive().is_err());
    drop(inherited);
    assert!(
        Host::open(config).is_err(),
        "The new live host must retain exclusivity"
    );
    drop(reopened);
}

fn bob(host: &Host) -> Client {
    host.inner.config.clients[1].clone()
}
const ALICE: &str = "alice-test-token-123456";
const BOB: &str = "bob-test-token-12345678";
fn books_on() -> Value {
    json!({"client_books":true})
}
async fn create_book(host: &Host, token: &str, book: &str) -> (StatusCode, Value) {
    call(
        host,
        "POST",
        "/v1/books",
        Some(token),
        json!({"book_id":book}),
    )
    .await
}
async fn put(host: &Host, token: &str, book: &str, bytes: &[u8]) -> StatusCode {
    let req = Request::builder()
        .method("PUT")
        .uri(format!("/v1/artifacts/{}?book_id={book}", digest(bytes)))
        .header("authorization", format!("Bearer {token}"))
        .header("x-artifact-schema-id", "whisperbook.text_bytes")
        .header("x-artifact-schema-version", "1")
        .header("x-artifact-media-type", "text/plain")
        .header("x-artifact-byte-length", bytes.len().to_string())
        .body(Body::from(bytes.to_vec()))
        .unwrap();
    host.router().oneshot(req).await.unwrap().status()
}
async fn fetch(host: &Host, token: &str, book: &str, bytes: &[u8]) -> StatusCode {
    let req = Request::builder()
        .uri(format!("/v1/artifacts/{}?book_id={book}", digest(bytes)))
        .header("authorization", format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap();
    host.router().oneshot(req).await.unwrap().status()
}
fn sub(id: &str, book: &str, mode: &str) -> SubmitRequest {
    SubmitRequest {
        execution_id: id.into(),
        book_id: book.into(),
        request: request(mode),
    }
}
fn count(host: &Host, sql: &str) -> i64 {
    host.inner
        .db
        .lock()
        .unwrap()
        .query_row(sql, [], |r| r.get(0))
        .unwrap()
}

#[tokio::test]
async fn client_creates_and_uses_its_own_book() {
    let (_dir, host) = fixture_with(books_on());
    assert_eq!(
        host.submit_for(&client(&host), sub("e1", "mine", "ok"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    let (status, body) = create_book(&host, ALICE, "mine").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"book_id":"mine","state":"active"}));
    assert_eq!(create_book(&host, ALICE, "mine").await.1["state"], "active");
    assert_eq!(put(&host, ALICE, "mine", b"hello").await, StatusCode::OK);
    assert_eq!(fetch(&host, ALICE, "mine", b"hello").await, StatusCode::OK);
    let envelope = host
        .submit_for(&client(&host), sub("e1", "mine", "ok"))
        .unwrap();
    assert_eq!(envelope["snapshot"]["execution_id"], "e1");
    let (status, snap) = call(&host, "GET", "/v1/executions/e1", Some(ALICE), Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(snap["snapshot"]["execution_id"], "e1");
}

#[tokio::test]
async fn two_clients_same_ids_are_apart() {
    let (_dir, host) = fixture_with(books_on());
    for t in [ALICE, BOB] {
        assert_eq!(create_book(&host, t, "book-x").await.0, StatusCode::OK);
    }
    let a = host
        .submit_for(&client(&host), sub("e1", "book-x", "ok"))
        .unwrap();
    let b = host
        .submit_for(&bob(&host), sub("e1", "book-x", "slow"))
        .unwrap();
    assert_eq!(a["snapshot"]["execution_id"], "e1");
    assert_eq!(b["snapshot"]["execution_id"], "e1");
    assert_ne!(
        a["snapshot"]["request_digest"],
        b["snapshot"]["request_digest"]
    );
    assert_eq!(count(&host, "SELECT COUNT(*) FROM executions"), 2);
    let (_, sa) = call(&host, "GET", "/v1/executions/e1", Some(ALICE), Value::Null).await;
    let (_, sb) = call(&host, "GET", "/v1/executions/e1", Some(BOB), Value::Null).await;
    assert_eq!(
        sa["snapshot"]["request_digest"],
        a["snapshot"]["request_digest"]
    );
    assert_eq!(
        sb["snapshot"]["request_digest"],
        b["snapshot"]["request_digest"]
    );
    assert_eq!(
        put(&host, ALICE, "book-x", b"alice-secret").await,
        StatusCode::OK
    );
    assert_eq!(
        fetch(&host, ALICE, "book-x", b"alice-secret").await,
        StatusCode::OK
    );
    assert_eq!(
        fetch(&host, BOB, "book-x", b"alice-secret").await,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn book_limit_and_quota() {
    let (_dir, host) = fixture_with(
        json!({"client_books":true,"max_books_per_client":2,"max_bytes_per_client":10}),
    );
    assert_eq!(create_book(&host, ALICE, "b1").await.0, StatusCode::OK);
    assert_eq!(create_book(&host, ALICE, "b2").await.0, StatusCode::OK);
    let (status, body) = create_book(&host, ALICE, "b3").await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "book_limit");
    assert_eq!(create_book(&host, ALICE, "b2").await.0, StatusCode::OK);
    assert_eq!(create_book(&host, BOB, "b3").await.0, StatusCode::OK);
    assert_eq!(put(&host, ALICE, "b1", b"123456").await, StatusCode::OK);
    assert_eq!(put(&host, ALICE, "b1", b"123456").await, StatusCode::OK);
    assert_eq!(put(&host, ALICE, "b2", b"123456").await, StatusCode::OK);
    assert_eq!(
        put(&host, ALICE, "b2", b"abcdef").await,
        StatusCode::CONFLICT
    );
    assert_eq!(put(&host, ALICE, "b2", b"abcd").await, StatusCode::OK);
    assert_eq!(put(&host, BOB, "b3", b"abcdef").await, StatusCode::OK);
}

#[tokio::test]
async fn delete_waits_for_running_then_removes_objects() {
    let (_dir, host) = fixture_with(books_on());
    assert_eq!(create_book(&host, ALICE, "mine").await.0, StatusCode::OK);
    assert_eq!(
        put(&host, ALICE, "mine", b"only-alice").await,
        StatusCode::OK
    );
    assert_eq!(put(&host, ALICE, "mine", b"shared").await, StatusCode::OK);
    assert_eq!(put(&host, BOB, "book-b", b"shared").await, StatusCode::OK);
    host.submit_for(&client(&host), sub("running", "mine", "slow"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    host.submit_for(&client(&host), sub("queued", "mine", "ok"))
        .unwrap();
    let (status, body) = call(&host, "DELETE", "/v1/books/mine", Some(ALICE), Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"book_id":"mine","state":"deleting"}));
    let only = host.object_path(&digest(b"only-alice"));
    assert!(only.exists());
    assert_eq!(
        host.submit_for(&client(&host), sub("late", "mine", "ok"))
            .unwrap_err()
            .code,
        "book_deleting"
    );
    assert_eq!(
        put(&host, ALICE, "mine", b"more").await,
        StatusCode::CONFLICT
    );
    assert_eq!(host.claim_next().unwrap().map(|c| c.id), None);
    host.execute(claim).await.unwrap();
    assert!(!only.exists());
    assert!(host.object_path(&digest(b"shared")).exists());
    assert_eq!(fetch(&host, BOB, "book-b", b"shared").await, StatusCode::OK);
    assert_eq!(count(&host, "SELECT COUNT(*) FROM executions"), 0);
    assert_eq!(count(&host, "SELECT COUNT(*) FROM events"), 0);
    assert_eq!(count(&host, "SELECT COUNT(*) FROM client_books"), 0);
    assert_eq!(
        count(&host, "SELECT COUNT(*) FROM grants WHERE client='alice'"),
        0
    );
    let attempts = host.inner.config.data_dir.join("attempts");
    assert_eq!(fs::read_dir(attempts).unwrap().count(), 0);
    let (status, body) = call(&host, "DELETE", "/v1/books/mine", Some(ALICE), Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["state"], "deleted");
    assert_eq!(
        call(
            &host,
            "GET",
            "/v1/executions/running",
            Some(ALICE),
            Value::Null
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn delete_without_running_jobs_is_immediate_and_scoped() {
    let (_dir, host) = fixture_with(books_on());
    assert_eq!(create_book(&host, ALICE, "mine").await.0, StatusCode::OK);
    assert_eq!(put(&host, ALICE, "mine", b"gone").await, StatusCode::OK);
    assert_eq!(put(&host, ALICE, "book-a", b"kept").await, StatusCode::OK);
    let (_, body) = call(&host, "DELETE", "/v1/books/mine", Some(ALICE), Value::Null).await;
    assert_eq!(body["state"], "deleted");
    assert!(!host.object_path(&digest(b"gone")).exists());
    assert!(host.object_path(&digest(b"kept")).exists());
    assert_eq!(
        call(
            &host,
            "DELETE",
            "/v1/books/book-a",
            Some(ALICE),
            Value::Null
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn client_books_off_forbids_create() {
    let (_dir, host) = fixture();
    assert_eq!(
        create_book(&host, ALICE, "mine").await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&host, "DELETE", "/v1/books/mine", Some(ALICE), Value::Null)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        create_book(&host, "bad", "mine").await.0,
        StatusCode::UNAUTHORIZED
    );
}

#[test]
fn invalid_client_ids_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir.path().join("data"));
    cfg.clients[0].client_id = "al/ice".into();
    assert!(Host::open(cfg).is_err());
}

#[test]
fn old_execution_ids_survive_migration() {
    let (dir, host) = fixture();
    host.submit_for(&client(&host), submission("legacy/x", "ok"))
        .unwrap();
    host.control_for(
        &client(&host),
        "legacy/x",
        ControlRequest {
            command_id: "c1".into(),
            expected_revision: 0,
            action: "cancel".into(),
        },
    )
    .unwrap();
    drop(host);
    let data = dir.path().join("data");
    {
        let db = Connection::open(data.join("ledger.sqlite3")).unwrap();
        db.execute_batch("UPDATE executions SET id=substr(id,7); UPDATE events SET execution=substr(execution,7); UPDATE commands SET execution=substr(execution,7); DELETE FROM metadata WHERE key='execution_keys';").unwrap();
    }
    let host = Host::open(config(&data)).unwrap();
    assert_eq!(
        count(
            &host,
            "SELECT COUNT(*) FROM executions WHERE id='alice/legacy/x'"
        ),
        1
    );
    assert_eq!(
        count(
            &host,
            "SELECT COUNT(*) FROM events WHERE execution='alice/legacy/x'"
        ),
        1
    );
    assert_eq!(
        count(
            &host,
            "SELECT COUNT(*) FROM commands WHERE execution='alice/legacy/x'"
        ),
        1
    );
    drop(host);
    let host = Host::open(config(&data)).unwrap();
    assert_eq!(
        count(
            &host,
            "SELECT COUNT(*) FROM executions WHERE id='alice/legacy/x'"
        ),
        1
    );
    let again = host
        .control_for(
            &client(&host),
            "legacy/x",
            ControlRequest {
                command_id: "c1".into(),
                expected_revision: 0,
                action: "cancel".into(),
            },
        )
        .unwrap();
    assert_eq!(again["snapshot"]["execution_id"], "legacy/x");
    assert_eq!(again["snapshot"]["state"], "cancelled");
}

#[tokio::test]
async fn fences_are_never_reused_after_delete_and_recreate() {
    let (_dir, host) = fixture_with(books_on());
    assert_eq!(create_book(&host, ALICE, "mine").await.0, StatusCode::OK);
    host.submit_for(&client(&host), sub("e", "mine", "ok"))
        .unwrap();
    let old = host.claim_next().unwrap().unwrap();
    host.control_for(
        &client(&host),
        "e",
        ControlRequest {
            command_id: "c".into(),
            expected_revision: 1,
            action: "cancel".into(),
        },
    )
    .unwrap();
    let (_, body) = call(&host, "DELETE", "/v1/books/mine", Some(ALICE), Value::Null).await;
    assert_eq!(body["state"], "deleted");
    assert_eq!(create_book(&host, ALICE, "mine").await.0, StatusCode::OK);
    host.submit_for(&client(&host), sub("e", "mine", "ok"))
        .unwrap();
    let new = host.claim_next().unwrap().unwrap();
    assert_eq!(new.id, old.id);
    assert!(new.fence > old.fence);
    assert!(!host.renew(&old.id, old.fence).unwrap());
    let dir = |c: &Claim| format!("{}-{}", digest(c.id.as_bytes()), c.fence);
    assert_ne!(dir(&old), dir(&new));
    assert!(host.renew(&new.id, new.fence).unwrap());
}

#[tokio::test]
async fn quota_covers_only_client_created_books() {
    let (_dir, host) = fixture_with(json!({"client_books":true,"max_bytes_per_client":10}));
    assert_eq!(
        put(&host, ALICE, "book-a", b"well over ten bytes").await,
        StatusCode::OK
    );
    assert_eq!(create_book(&host, ALICE, "mine").await.0, StatusCode::OK);
    assert_eq!(
        put(&host, ALICE, "mine", b"well over ten bytes").await,
        StatusCode::CONFLICT
    );
    assert_eq!(put(&host, ALICE, "mine", b"123456").await, StatusCode::OK);
    assert_eq!(
        put(&host, ALICE, "book-a", b"another configured upload").await,
        StatusCode::OK
    );
}

#[test]
fn legacy_slash_client_ids_cannot_collide() {
    assert_eq!(public_id("p", "p/1/x"), "1/x");
    assert_eq!(public_id("p/1", "p/1/x"), "x");
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let mut cfg = config(&data);
    cfg.clients.push(Client {
        client_id: "p".into(),
        token: "p-test-token-1234567890".into(),
        book_ids: vec!["bp".into()],
    });
    std::fs::write(dir.path().join("processor.py"), "").unwrap();
    let host = Host::open(cfg.clone()).unwrap();
    let configured = host.inner.config.clients[2].clone();
    let legacy = Client {
        client_id: "p/1".into(),
        token: "legacy-token-1234567890".into(),
        book_ids: vec!["bl".into()],
    };
    let a = host
        .submit_for(
            &configured,
            SubmitRequest {
                execution_id: "1/x".into(),
                book_id: "bp".into(),
                request: request("ok"),
            },
        )
        .unwrap();
    assert_eq!(a["snapshot"]["execution_id"], "1/x");
    let err = host
        .submit_for(
            &legacy,
            SubmitRequest {
                execution_id: "x".into(),
                book_id: "bl".into(),
                request: request("ok"),
            },
        )
        .unwrap_err();
    assert_eq!(err.code, "forbidden");
    drop(host);
    {
        let db = Connection::open(data.join("ledger.sqlite3")).unwrap();
        db.execute_batch("UPDATE executions SET id='1/x'; DELETE FROM metadata WHERE key='execution_keys'; INSERT INTO executions(id,client,book,request,status) VALUES('x','p/1','bl','{}','queued');").unwrap();
    }
    let error = Host::open(cfg).err().unwrap().to_string();
    assert!(error.contains("'p'") && error.contains("'p/1'"), "{error}");
}

#[tokio::test]
async fn delete_cancels_queued_executions_with_a_terminal_event() {
    let (_dir, host) = fixture_with(books_on());
    assert_eq!(create_book(&host, ALICE, "mine").await.0, StatusCode::OK);
    host.submit_for(&client(&host), sub("run", "mine", "slow"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    host.submit_for(&client(&host), sub("wait", "mine", "ok"))
        .unwrap();
    call(&host, "DELETE", "/v1/books/mine", Some(ALICE), Value::Null).await;
    let value = current(&host, "wait");
    assert_eq!(value["snapshot"]["state"], "cancelled");
    let events = value["snapshot"]["events"].as_array().unwrap();
    assert_eq!(events.last().unwrap()["type"], "cancelled");
    assert_eq!(events.last().unwrap()["execution_id"], "wait");
    drop(claim);
}

#[tokio::test]
async fn pairing_rejects_an_invalid_client_id_with_400() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config_with(
        &dir.path().join("data"),
        json!({"pairing_token":"pairing-token-123456"}),
    );
    let host = Host::open(cfg).unwrap();
    let (status, body) = call(
        &host,
        "POST",
        "/v1/pair",
        None,
        json!({"pairing_token":"pairing-token-123456","client_id":"bad/id"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_client_id");
}

fn invite_token(value: &Value) -> String {
    value["pairing_token"].as_str().unwrap().to_string()
}

#[tokio::test]
async fn invite_pairs_once_while_serving() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::open(config_with(
        &dir.path().join("data"),
        json!({"client_books": true}),
    ))
    .unwrap();
    // The host holds the data-directory lock; the invite must still work.
    let invite = create_invite(&host.inner.config, "phone-1").unwrap();
    assert_eq!(invite["client_id"], "phone-1");
    let body = json!({"pairing_token":invite_token(&invite),"client_id":"phone-1"});
    let (status, value) = call(&host, "POST", "/v1/pair", None, body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["book_ids"], json!([]));
    let token = value["token"].as_str().unwrap();
    let (status, caps) = call(&host, "GET", "/v1/capabilities", Some(token), Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    let features = caps["features"].as_array().unwrap();
    assert!(features.contains(&json!("invites")));
    assert!(features.contains(&json!("client_books")));
    let (status, _) = call(&host, "POST", "/v1/pair", None, body).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = call(
        &host,
        "POST",
        "/v1/books",
        Some(token),
        json!({"book_id":"mine"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn client_books_feature_only_when_enabled() {
    let (_dir, host) = fixture();
    let (_, caps) = call(
        &host,
        "GET",
        "/v1/capabilities",
        Some("alice-test-token-123456"),
        Value::Null,
    )
    .await;
    let features = caps["features"].as_array().unwrap();
    assert!(features.contains(&json!("invites")));
    assert!(!features.contains(&json!("client_books")));
}

#[test]
fn invite_token_is_not_stored() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::open(config(&dir.path().join("data"))).unwrap();
    let invite = create_invite(&host.inner.config, "phone-2").unwrap();
    let token = invite_token(&invite);
    assert!(token.len() >= 32);
    let db = host.inner.db.lock().unwrap();
    let stored: String = db
        .query_row(
            "SELECT token_sha256 FROM invites WHERE client='phone-2'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stored, digest(token.as_bytes()));
    assert_ne!(stored, token);
    drop(db);
    drop(host);
    for entry in fs::read_dir(dir.path().join("data")).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let bytes = fs::read(&path).unwrap();
            assert!(
                !bytes.windows(token.len()).any(|w| w == token.as_bytes()),
                "token found in {path:?}"
            );
        }
    }
}

#[tokio::test]
async fn invite_for_other_client_id_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::open(config(&dir.path().join("data"))).unwrap();
    let invite = create_invite(&host.inner.config, "phone-3").unwrap();
    let (status, _) = call(
        &host,
        "POST",
        "/v1/pair",
        None,
        json!({"pairing_token":invite_token(&invite),"client_id":"someone-else"}),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // The refused attempt did not consume it.
    let (status, _) = call(
        &host,
        "POST",
        "/v1/pair",
        None,
        json!({"pairing_token":invite_token(&invite),"client_id":"phone-3"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(create_invite(&host.inner.config, "bad/id").is_err());
    // A paired client may be invited again: that rotates its token.
    assert!(create_invite(&host.inner.config, "phone-3").is_ok());
}

#[test]
fn dev_cert_names_are_added_and_a_change_regenerates() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let host = Host::open(config(&data)).unwrap();
    host.tls_files().unwrap();
    let plain = fs::read(data.join("dev-cert.pem")).unwrap();
    drop(host);
    let named = config_with(
        &data,
        json!({"dev_cert_names":["192.0.2.5","companion.example"]}),
    );
    let host = Host::open(named.clone()).unwrap();
    host.tls_files().unwrap();
    let pem = fs::read(data.join("dev-cert.pem")).unwrap();
    assert_ne!(pem, plain);
    let der = rustls_pemfile::certs(&mut std::io::BufReader::new(pem.as_slice()))
        .next()
        .unwrap()
        .unwrap();
    let der = der.as_ref();
    assert!(der.windows(17).any(|w| w == b"companion.example"));
    assert!(der.windows(4).any(|w| w == [192, 0, 2, 5]));
    // The same names keep the same certificate.
    drop(host);
    let host = Host::open(named.clone()).unwrap();
    host.tls_files().unwrap();
    assert_eq!(fs::read(data.join("dev-cert.pem")).unwrap(), pem);
    drop(host);
    // The invite reports the fingerprint of the certificate the server presents.
    let invite = create_invite(&named, "phone-4").unwrap();
    assert_eq!(invite["certificate_sha256"], digest(der));
}

#[test]
fn invite_certificate_follows_what_serve_will_present() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let host = Host::open(config(&data)).unwrap();
    host.tls_files().unwrap();
    let pem = fs::read(data.join("dev-cert.pem")).unwrap();
    drop(host);
    // Names changed, serve not restarted: the old fingerprint must not be handed out.
    let changed = config_with(&data, json!({"dev_cert_names":["10.0.0.7"]}));
    let invite = create_invite(&changed, "phone-5").unwrap();
    assert_eq!(invite["certificate_sha256"], Value::Null);
    assert!(
        invite["certificate_note"]
            .as_str()
            .unwrap()
            .contains("restart serve")
    );
    // Re-running is safe: the unused invite is replaced.
    let again = create_invite(&changed, "phone-5").unwrap();
    assert_ne!(again["pairing_token"], invite["pairing_token"]);
    // Reordering the same set keeps the certificate.
    let host = Host::open(config_with(
        &data,
        json!({"dev_cert_names":["b.local","a.local"]}),
    ))
    .unwrap();
    host.tls_files().unwrap();
    let first = fs::read(data.join("dev-cert.pem")).unwrap();
    assert_ne!(first, pem);
    drop(host);
    let host = Host::open(config_with(
        &data,
        json!({"dev_cert_names":["a.local","b.local","a.local"]}),
    ))
    .unwrap();
    host.tls_files().unwrap();
    assert_eq!(fs::read(data.join("dev-cert.pem")).unwrap(), first);
    drop(host);
    // A half-configured pair is refused as serve refuses it, and a bad
    // certificate path leaves an earlier invite alone.
    let half = config_with(&data, json!({"tls_cert":data.join("nope.pem")}));
    assert!(create_invite(&half, "phone-5").is_err());
    let both = config_with(
        &data,
        json!({"tls_cert":data.join("nope.pem"),"tls_key":data.join("nope.key")}),
    );
    let before: String = {
        let db = Connection::open(data.join("ledger.sqlite3")).unwrap();
        db.query_row(
            "SELECT token_sha256 FROM invites WHERE client='phone-5'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    assert!(create_invite(&both, "phone-5").is_err());
    let db = Connection::open(data.join("ledger.sqlite3")).unwrap();
    let after: String = db
        .query_row(
            "SELECT token_sha256 FROM invites WHERE client='phone-5'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(before, after);
}
fn describe_with(op_features: Value, profile_features: Option<Value>) -> Vec<Value> {
    let mut profile = json!({"profile_id":"default","adapter_id":"test","adapter_version":"0.1.0","model_assets":[],"settings":{}});
    if let Some(f) = profile_features {
        profile["features"] = f;
    }
    vec![
        json!({"adapter_id":"test","adapter_version":"0.1.0","allowed_operations":["document.capture"],"description":{"wire_version":"1.2.0","adapter_id":"test","adapter_version":"0.1.0","diagnostic":false,"operations":[{"operation_id":"document.capture","operation_versions":[1],"features":op_features,"profiles":[profile]}]}}),
    ]
}
fn featured(features: &[&str]) -> SubmitRequest {
    let mut s = submission("feat", "ok");
    s.request["required_features"] = json!(features);
    s
}
#[tokio::test]
async fn advertised_required_feature_is_accepted() {
    let (_dir, host) = fixture();
    *host.inner.capabilities.lock().unwrap() = describe_with(json!(["genders.v1"]), None);
    host.submit_for(&client(&host), featured(&["genders.v1"]))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    assert_eq!(claim.request["required_features"], json!(["genders.v1"]));
    host.execute(claim).await.unwrap();
    assert_eq!(current(&host, "feat")["snapshot"]["state"], "completed");
    // The profile entry may also be the one listing it; an entry that lists features
    // without it withdraws the operation's claim.
    *host.inner.capabilities.lock().unwrap() =
        describe_with(json!([]), Some(json!(["genders.v1"])));
    host.submit_for(&client(&host), featured(&["genders.v1"]))
        .unwrap();
    *host.inner.capabilities.lock().unwrap() =
        describe_with(json!(["genders.v1"]), Some(json!(["other.v1"])));
    let e = host
        .submit_for(&client(&host), featured(&["genders.v1", "x"]))
        .unwrap_err();
    assert_eq!(e.code, "unsupported");
}
#[test]
fn unadvertised_required_feature_is_refused() {
    let (_dir, host) = fixture();
    *host.inner.capabilities.lock().unwrap() = describe_with(json!(["genders.v1"]), None);
    let e = host
        .submit_for(&client(&host), featured(&["genders.v1", "other.v1"]))
        .unwrap_err();
    assert_eq!(e.code, "unsupported");
    assert!(e.message.contains("other.v1"), "{}", e.message);
}
#[test]
fn required_features_fail_closed_without_description() {
    let (_dir, host) = fixture();
    let e = host
        .submit_for(&client(&host), featured(&["genders.v1"]))
        .unwrap_err();
    assert_eq!(e.code, "unsupported");
    assert!(e.message.contains("genders.v1"), "{}", e.message);
}
/// A held description of the fixture module listing its "default" profile of
/// `document.capture` at each of `versions`.
fn describe_versions(versions: &[&str]) -> Vec<Value> {
    let profiles: Vec<Value> = versions
        .iter()
        .map(|v| json!({"profile_id":"default","adapter_id":"test","adapter_version":v,"model_assets":[],"settings":{}}))
        .collect();
    vec![
        json!({"adapter_id":"test","adapter_version":"0.1.0","allowed_operations":["document.capture"],"description":{"wire_version":"1.2.0","adapter_id":"test","adapter_version":"0.1.0","diagnostic":false,"operations":[{"operation_id":"document.capture","operation_versions":[1],"profiles":profiles}]}}),
    ]
}
fn versioned(id: &str, version: &str) -> SubmitRequest {
    let mut s = submission(id, "ok");
    s.request["execution_profile"]["adapter_version"] = json!(version);
    s
}
#[test]
fn unlisted_adapter_version_is_refused() {
    let (_dir, host) = fixture();
    *host.inner.capabilities.lock().unwrap() = describe_versions(&["0.0.9", "0.1.0"]);
    let e = host
        .submit_for(&client(&host), versioned("v1", "9.9.9"))
        .unwrap_err();
    assert_eq!(e.code, "unsupported_profile");
    assert!(e.message.contains("9.9.9"), "{}", e.message);
    // A listed version counts only for the profile that lists it.
    let mut other = versioned("v2", "0.0.9");
    other.request["execution_profile"]["profile_id"] = json!("other");
    let e = host.submit_for(&client(&host), other).unwrap_err();
    assert_eq!(e.code, "unsupported_profile");
    // With no description held, no version but the configured one is accepted.
    host.inner.capabilities.lock().unwrap().clear();
    let e = host
        .submit_for(&client(&host), versioned("v3", "0.0.9"))
        .unwrap_err();
    assert_eq!(e.code, "unsupported_profile");
    assert!(e.message.contains("0.0.9"), "{}", e.message);
}
#[test]
fn command_module_runs_a_listed_version_unchanged() {
    let (_dir, host) = fixture();
    *host.inner.capabilities.lock().unwrap() = describe_versions(&["0.0.9", "0.1.0"]);
    host.submit_for(&client(&host), versioned("older", "0.0.9"))
        .unwrap();
    // The claim's request is the invocation's request, as the client sent it.
    let claim = host.claim_next().unwrap().unwrap();
    assert_eq!(
        claim.request["execution_profile"]["adapter_version"],
        "0.0.9"
    );
}
#[tokio::test]
async fn listed_version_result_may_name_the_installed_version() {
    let (_dir, host) = fixture();
    *host.inner.capabilities.lock().unwrap() = describe_versions(&["0.0.9", "0.1.0"]);
    // Like Voice, the fixture's provenance names its installed version (0.1.0)
    // and echoes the requested profile (0.0.9) unchanged.
    host.submit_for(&client(&host), versioned("older", "0.0.9"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    host.execute(claim).await.unwrap();
    assert_eq!(current(&host, "older")["snapshot"]["state"], "completed");
    // Any other provenance version is still an integrity failure.
    host.submit_for(&client(&host), versioned("stray", "0.0.9"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    let mut event = completed(&claim);
    event["result"]["implementation_provenance"]["adapter_version"] = json!("0.0.8");
    let e = host
        .publish(&claim, std::path::Path::new("unused"), event)
        .unwrap_err();
    assert_eq!(e.code, "integrity_failure");
}
/// Uploads `bytes` to alice's book-a under the given schema headers.
async fn put_as(
    host: &Host,
    bytes: &[u8],
    schema: &str,
    version: Option<&str>,
    media: &str,
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method("PUT")
        .uri(format!("/v1/artifacts/{}?book_id=book-a", digest(bytes)))
        .header("authorization", format!("Bearer {ALICE}"))
        .header("x-artifact-schema-id", schema)
        .header("x-artifact-media-type", media)
        .header("x-artifact-byte-length", bytes.len().to_string());
    if let Some(v) = version {
        req = req.header("x-artifact-schema-version", v);
    }
    let response = host
        .router()
        .oneshot(req.body(Body::from(bytes.to_vec())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}
/// A canonical JSON artifact whose envelope states `schema` at `version`.
fn envelope(schema: &str, version: u32) -> Vec<u8> {
    canonical(&json!({"schema_id":schema,"schema_version":version,"voices":[]})).unwrap()
}
/// Submits and runs one `json_out` job: the fixture writes a JSON output whose
/// bytes say `body_version` and whose reference says `ref_version`.
async fn run_json_out(
    host: &Host,
    id: &str,
    inputs: Value,
    ref_version: u32,
    body_version: u32,
) -> Value {
    let mut s = submission(id, "json_out");
    s.request["payload"] =
        json!({"mode":"json_out","ref_version":ref_version,"body_version":body_version});
    s.request["input_artifacts"] = inputs;
    host.submit_for(&client(host), s).unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    let (claim_id, fence) = (claim.id.clone(), claim.fence);
    if let Err(e) = host.execute(claim).await {
        host.fail_attempt(&claim_id, fence, portable_error(e.code), &e.message, false)
            .unwrap();
    }
    current(host, id)["snapshot"].clone()
}
#[tokio::test]
async fn schema_version_two_is_accepted_everywhere() {
    let (_dir, host) = fixture();
    // Uploaded at version 2.
    let bytes = envelope("whisperbook.voice_library", 2);
    let (status, body) = put_as(
        &host,
        &bytes,
        "whisperbook.voice_library",
        Some("2"),
        "application/json",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let input = body["artifact"].clone();
    assert_eq!(input["schema_version"], 2);
    // Used as an input and as a payload reference, and a version-2 output produced.
    let mut s = submission("v2", "json_out");
    s.request["payload"] =
        json!({"mode":"json_out","ref_version":2,"body_version":2,"library":input});
    s.request["input_artifacts"] = json!([input]);
    host.submit_for(&client(&host), s).unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    host.execute(claim).await.unwrap();
    let done = current(&host, "v2")["snapshot"].clone();
    assert_eq!(done["state"], "completed", "{done}");
    let output = done["result"]["output_refs"][0].clone();
    assert_eq!(output["schema_version"], 2, "{done}");
    // Both are granted and served.
    for reference in [&input, &output] {
        let (status, _) = call(
            &host,
            "GET",
            &format!(
                "/v1/artifacts/{}?book_id=book-a",
                reference["sha256"].as_str().unwrap()
            ),
            Some(ALICE),
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{reference}");
    }
}
#[tokio::test]
async fn envelope_must_match_reference_version() {
    let (_dir, host) = fixture();
    // Uploads: the bytes say one version, the headers another.
    for (header, stated) in [("2", 1), ("1", 2)] {
        let bytes = envelope("whisperbook.voice_library", stated);
        let (status, body) = put_as(
            &host,
            &bytes,
            "whisperbook.voice_library",
            Some(header),
            "application/json",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"]["code"], "artifact_schema", "{body}");
    }
    // Outputs: the same mismatch fails the job.
    for (id, ref_version, body_version) in [("lie-2", 2, 1), ("lie-1", 1, 2)] {
        let done = run_json_out(&host, id, json!([]), ref_version, body_version).await;
        assert_eq!(done["state"], "failed", "{done}");
        assert_eq!(done["error"]["code"], "integrity_failure", "{done}");
        assert_eq!(
            done["error"]["message"], "JSON schema identity must match reference",
            "{done}"
        );
    }
}
#[tokio::test]
async fn schema_version_zero_is_refused() {
    let (_dir, host) = fixture();
    let bytes = envelope("whisperbook.voice_library", 0);
    for version in [Some("0"), Some("-1"), Some("1.5"), Some(""), None] {
        let (status, body) = put_as(
            &host,
            &bytes,
            "whisperbook.voice_library",
            version,
            "application/json",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{version:?}: {body}");
    }
    // As a request input.
    let zero = json!({"schema_id":"whisperbook.voice_library","schema_version":0,"sha256":digest(&bytes),"media_type":"application/json","byte_length":bytes.len()});
    let mut s = submission("zero-in", "ok");
    s.request["input_artifacts"] = json!([zero]);
    assert_eq!(
        host.submit_for(&client(&host), s).unwrap_err().code,
        "invalid_artifact_ref"
    );
    // As an output.
    let done = run_json_out(&host, "zero-out", json!([]), 0, 0).await;
    assert_eq!(done["state"], "failed", "{done}");
    assert_eq!(done["error"]["code"], "integrity_failure", "{done}");
}
// ---- storage limit: only uploaded bytes count ----
#[tokio::test]
async fn outputs_do_not_count_toward_the_storage_limit() {
    let (_dir, host) = fixture_with(json!({"client_books":true,"max_bytes_per_client":4}));
    let (_, caps) = call(&host, "GET", "/v1/capabilities", Some(ALICE), Value::Null).await;
    assert_eq!(caps["limits"]["max_bytes_per_client"], 4, "{caps}");
    assert_eq!(caps["limits"]["max_books_per_client"], 64, "{caps}");
    assert_eq!(create_book(&host, ALICE, "mine").await.0, StatusCode::OK);
    // A job in the book produces "hello": 5 bytes, past the limit.
    host.submit_for(&client(&host), sub("out", "mine", "output"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    host.execute(claim).await.unwrap();
    assert_eq!(current(&host, "out")["snapshot"]["state"], "completed");
    assert_eq!(fetch(&host, ALICE, "mine", b"hello").await, StatusCode::OK);
    // Uploads still have the whole limit.
    assert_eq!(put(&host, ALICE, "mine", b"abcd").await, StatusCode::OK);
    // Re-sending the job's output keeps it an output: it does not count.
    assert_eq!(put(&host, ALICE, "mine", b"hello").await, StatusCode::OK);
    // Past the limit, uploads are still refused.
    assert_eq!(put(&host, ALICE, "mine", b"e").await, StatusCode::CONFLICT);
}
#[tokio::test]
async fn legacy_grants_gain_an_origin_without_loss() {
    let (dir, host) = fixture_with(json!({"client_books":true,"max_bytes_per_client":12}));
    assert_eq!(create_book(&host, ALICE, "mine").await.0, StatusCode::OK);
    assert_eq!(
        put(&host, ALICE, "mine", b"0123456789").await,
        StatusCode::OK
    );
    let config = host.inner.config.clone();
    drop(host);
    let ledger = dir.path().join("data/ledger.sqlite3");
    // A 0.2.4 ledger: grants without an origin.
    Connection::open(&ledger)
        .unwrap()
        .execute_batch("ALTER TABLE grants DROP COLUMN uploaded")
        .unwrap();
    for _ in 0..2 {
        let host = Host::open(config.clone()).unwrap();
        assert_eq!(count(&host, "SELECT COUNT(*) FROM grants"), 1);
        assert_eq!(
            count(&host, "SELECT COUNT(*) FROM grants WHERE uploaded=0"),
            1
        );
        assert_eq!(
            fetch(&host, ALICE, "mine", b"0123456789").await,
            StatusCode::OK
        );
    }
    let host = Host::open(config.clone()).unwrap();
    // Legacy grants count as not uploaded; new uploads count.
    assert_eq!(
        put(&host, ALICE, "mine", b"abcdefghij").await,
        StatusCode::OK
    );
    assert_eq!(
        put(&host, ALICE, "mine", b"xyz").await,
        StatusCode::CONFLICT
    );
    drop(host);
    // Going back to 0.2.4 needs 0.3.0's retention columns and 0.2.5's origin dropped.
    let db = Connection::open(&ledger).unwrap();
    db.execute_batch(
        "DROP TRIGGER execution_finished; DROP TABLE execution_artifacts; ALTER TABLE executions DROP COLUMN finished; ALTER TABLE grants DROP COLUMN granted; ALTER TABLE grants DROP COLUMN uploaded; INSERT INTO grants VALUES('alice','mine','x')",
    )
    .unwrap();
}
// ---- host-side I/O failures are retryable ----
fn set_mode(path: &std::path::Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}
fn assert_retryable(snapshot: &Value) {
    assert_eq!(snapshot["state"], "failed", "{snapshot}");
    assert_eq!(snapshot["error"]["code"], "unavailable", "{snapshot}");
    assert_eq!(snapshot["error"]["retryable"], true, "{snapshot}");
}
/// Retries alice's `id` by CAS, runs its next attempt and returns its snapshot.
async fn retry_and_run(host: &Host, id: &str) -> Value {
    let revision = current(host, id)["revision"].as_u64().unwrap();
    host.control_for(
        &client(host),
        id,
        ControlRequest {
            command_id: format!("retry-{revision}"),
            expected_revision: revision,
            action: "retry".into(),
        },
    )
    .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    host.run_claim(claim).await;
    current(host, id)["snapshot"].clone()
}
#[tokio::test]
async fn staging_failures_are_retryable() {
    let (_dir, host) = fixture();
    assert_eq!(
        put(&host, ALICE, "book-a", b"an input").await,
        StatusCode::OK
    );
    let sha = digest(b"an input");
    let input = json!({"schema_id":"whisperbook.text_bytes","schema_version":1,"sha256":sha,"media_type":"text/plain","byte_length":8});
    for (id, plant_file) in [("mkdir", true), ("unlink", false)] {
        let mut s = submission(id, "output");
        s.request["input_artifacts"] = json!([input]);
        host.submit_for(&client(&host), s).unwrap();
        let claim = host.claim_next().unwrap().unwrap();
        let store = host.inner.config.data_dir.join("attempts").join(format!(
            "{}-{}",
            digest(claim.id.as_bytes()),
            claim.fence
        ));
        if plant_file {
            // The attempt store cannot be made: a file holds its path.
            fs::write(&store, b"in the way").unwrap();
        } else {
            // The link target cannot be unlinked: a directory holds its path.
            fs::create_dir_all(store.join("objects").join(&sha).join("in-the-way")).unwrap();
        }
        host.run_claim(claim).await;
        assert_retryable(&current(&host, id)["snapshot"]);
        let done = retry_and_run(&host, id).await;
        assert_eq!(done["state"], "completed", "{done}");
    }
}
#[tokio::test]
async fn import_failures_are_retryable() {
    let (_dir, host) = fixture();
    host.submit_for(&client(&host), submission("import", "output"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    // The host store cannot take the output (as on a full disk).
    let objects = host.inner.config.data_dir.join("objects");
    set_mode(&objects, 0o500);
    host.run_claim(claim).await;
    set_mode(&objects, 0o700);
    assert_retryable(&current(&host, "import")["snapshot"]);
    let done = retry_and_run(&host, "import").await;
    assert_eq!(done["state"], "completed", "{done}");
    assert!(host.object_path(&digest(b"hello")).exists());
}
#[test]
fn hash_file_streams_past_its_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("big");
    let bytes: Vec<u8> = (0..3 * 1024 * 1024 + 17).map(|i| (i % 251) as u8).collect();
    fs::write(&path, &bytes).unwrap();
    assert_eq!(
        hash_file(&path).unwrap(),
        (bytes.len() as u64, digest(&bytes))
    );
}
// ---- re-pairing and revoking a phone ----
/// Invites `client` in the running host's ledger and pairs with the invite.
async fn pair_invite(host: &Host, client: &str) -> (StatusCode, Value) {
    let invite = create_invite(&host.inner.config, client).unwrap();
    let body = json!({"pairing_token":invite_token(&invite),"client_id":client});
    call(host, "POST", "/v1/pair", None, body).await
}
#[tokio::test]
async fn re_pairing_rotates_the_token_and_keeps_the_books() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::open(config_with(&dir.path().join("data"), books_on())).unwrap();
    let (status, first) = pair_invite(&host, "phone").await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let old = first["token"].as_str().unwrap().to_string();
    assert_eq!(create_book(&host, &old, "mine").await.0, StatusCode::OK);
    assert_eq!(
        put(&host, &old, "mine", b"kept bytes").await,
        StatusCode::OK
    );
    let body = json!({"execution_id":"e1","book_id":"mine","request":request("ok")});
    let (status, _) = call(&host, "POST", "/v1/executions", Some(&old), body).await;
    assert_eq!(status, StatusCode::OK);
    // A new invite for the paired phone, paired while the host serves.
    let (status, second) = pair_invite(&host, "phone").await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["client_id"], "phone");
    let new = second["token"].as_str().unwrap();
    assert_ne!(new, old);
    // The old token stopped working; the new one keeps the books, grants and executions.
    let (status, _) = call(&host, "GET", "/v1/capabilities", Some(&old), Value::Null).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = call(&host, "GET", "/v1/executions/e1", Some(new), Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        fetch(&host, new, "mine", b"kept bytes").await,
        StatusCode::OK
    );
    assert_eq!(create_book(&host, new, "mine").await.1["state"], "active");
    assert_eq!(
        count(
            &host,
            "SELECT COUNT(*) FROM paired_clients WHERE client='phone'"
        ),
        1
    );
}
#[tokio::test]
async fn revoke_drops_the_token_and_deletes_the_books() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::open(config_with(&dir.path().join("data"), books_on())).unwrap();
    let (_, paired) = pair_invite(&host, "phone").await;
    let token = paired["token"].as_str().unwrap().to_string();
    assert_eq!(create_book(&host, &token, "mine").await.0, StatusCode::OK);
    assert_eq!(
        put(&host, &token, "mine", b"phone bytes").await,
        StatusCode::OK
    );
    let body = json!({"execution_id":"queued","book_id":"mine","request":request("ok")});
    let (status, _) = call(&host, "POST", "/v1/executions", Some(&token), body).await;
    assert_eq!(status, StatusCode::OK);
    // Revoked from outside while the host serves.
    let revoked = revoke_client(&host.inner.config, "phone").unwrap();
    assert_eq!(
        revoked,
        json!({"client_id":"phone","token_dropped":true,"invite_cancelled":false,"books_deleting":1})
    );
    let (status, _) = call(&host, "GET", "/v1/capabilities", Some(&token), Value::Null).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        count(
            &host,
            "SELECT COUNT(*) FROM executions WHERE client='phone' AND status='cancelled'"
        ),
        1
    );
    // The running host's sweep then removes the book's data.
    let object = host.object_path(&digest(b"phone bytes"));
    assert!(object.exists());
    let workers = host.start_workers();
    tokio::time::timeout(Duration::from_secs(10), async {
        while object.exists() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the sweep did not remove the revoked client's book");
    for worker in workers {
        worker.abort();
    }
    for table in ["client_books", "executions", "grants", "paired_clients"] {
        let sql = format!("SELECT COUNT(*) FROM {table} WHERE client='phone'");
        assert_eq!(count(&host, &sql), 0, "{table}");
    }
    // Idempotent.
    assert_eq!(
        revoke_client(&host.inner.config, "phone").unwrap(),
        json!({"client_id":"phone","token_dropped":false,"invite_cancelled":false,"books_deleting":0})
    );
    // Configured clients and invalid IDs are refused.
    assert!(revoke_client(&host.inner.config, "alice").is_err());
    assert!(revoke_client(&host.inner.config, "bad/id").is_err());
}
#[tokio::test]
async fn revoke_cancels_an_unused_invite() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::open(config(&dir.path().join("data"))).unwrap();
    let invite = create_invite(&host.inner.config, "phone").unwrap();
    let revoked = revoke_client(&host.inner.config, "phone").unwrap();
    assert_eq!(revoked["invite_cancelled"], true);
    let body = json!({"pairing_token":invite_token(&invite),"client_id":"phone"});
    assert_eq!(
        call(&host, "POST", "/v1/pair", None, body).await.0,
        StatusCode::FORBIDDEN
    );
    // A new invite pairs it again.
    assert_eq!(pair_invite(&host, "phone").await.0, StatusCode::OK);
}
// ---- import-side guard on server-held model files ----
/// A host whose library module "lib" keeps each of `models` resident.
fn library_host(dir: &std::path::Path, models: &[&[u8]]) -> (Host, Vec<ArtifactRef>) {
    let store = dir.join("store");
    fs::create_dir_all(store.join("objects")).unwrap();
    let refs: Vec<ArtifactRef> = models
        .iter()
        .map(|bytes| {
            let model = ArtifactRef {
                schema_id: "whisperbook.blob".into(),
                schema_version: 1,
                sha256: digest(bytes),
                media_type: "application/octet-stream".into(),
                byte_length: bytes.len() as u64,
            };
            let path = store.join("objects").join(&model.sha256);
            fs::write(&path, bytes).unwrap();
            set_mode(&path, 0o444);
            model
        })
        .collect();
    let library = dir.join("libfake.so");
    fs::write(&library, b"").unwrap();
    let module = json!({"adapter_id":"lib","binary":"/bin/sh","operations":["fake.run"],"kind":"library","library":library,"symbol_prefix":"wb_fake","store":store,"resident_assets":refs});
    let config = config_with(&dir.join("data"), json!({ "modules": [module] }));
    (Host::open(config).unwrap(), refs)
}
#[test]
fn outputs_cannot_name_an_unrequested_server_held_model() {
    let dir = tempfile::tempdir().unwrap();
    let (host, models) = library_host(dir.path(), &[b"model one", b"model two"]);
    let (named, other) = (&models[0], &models[1]);
    // The job names only the first model.
    let profile = json!({"profile_id":"default","adapter_id":"lib","adapter_version":"0.1.0","model_assets":[named],"settings":{}});
    let request = json!({"operation_id":"fake.run","operation_version":1,"payload":{},"input_artifacts":[named],"required_features":[],"execution_profile":profile});
    host.submit_for(
        &client(&host),
        SubmitRequest {
            execution_id: "m1".into(),
            book_id: "book-a".into(),
            request,
        },
    )
    .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    // Like a worker store, the seat holds a link to every model of the module.
    let seat = dir.path().join("seat");
    fs::create_dir_all(seat.join("objects")).unwrap();
    for model in &models {
        fs::hard_link(
            dir.path().join("store/objects").join(&model.sha256),
            seat.join("objects").join(&model.sha256),
        )
        .unwrap();
    }
    let event = |sequence: u64, artifact: &ArtifactRef| json!({"execution_id":"m1","attempt_id":"m1-attempt-1","sequence":sequence,"type":"artifact","artifact":artifact});
    // The named model is skipped, as before: never imported or granted.
    host.publish(&claim, &seat, event(0, named)).unwrap();
    // The other is refused, referenced directly ...
    let e = host.publish(&claim, &seat, event(1, other)).unwrap_err();
    assert_eq!(e.code, "integrity_failure", "{e}");
    // ... or nested in a JSON output.
    let index =
        canonical(&json!({"schema_id":"whisperbook.model_index","schema_version":1,"model":other}))
            .unwrap();
    let index_ref = ArtifactRef {
        schema_id: "whisperbook.model_index".into(),
        schema_version: 1,
        sha256: digest(&index),
        media_type: "application/json".into(),
        byte_length: index.len() as u64,
    };
    fs::write(seat.join("objects").join(&index_ref.sha256), &index).unwrap();
    let e = host
        .publish(&claim, &seat, event(1, &index_ref))
        .unwrap_err();
    assert_eq!(e.code, "integrity_failure", "{e}");
    assert!(!host.object_path(&other.sha256).exists());
    assert!(!host.object_path(&named.sha256).exists());
    assert_eq!(count(&host, "SELECT COUNT(*) FROM grants"), 0);
    assert_eq!(count(&host, "SELECT COUNT(*) FROM artifacts"), 0);
}

// Retention (0.3.0): a job's files live only while a job of that client and book needs them.
fn text_ref(bytes: &[u8]) -> Value {
    json!({"schema_id":"whisperbook.text_bytes","schema_version":1,"sha256":digest(bytes),"media_type":"text/plain","byte_length":bytes.len()})
}
fn sub_with(id: &str, book: &str, mode: &str, inputs: &[&[u8]]) -> SubmitRequest {
    let mut request = request(mode);
    request["input_artifacts"] = Value::Array(inputs.iter().map(|b| text_ref(b)).collect());
    SubmitRequest {
        execution_id: id.into(),
        book_id: book.into(),
        request,
    }
}
async fn run_next(host: &Host) {
    let claim = host.claim_next().unwrap().unwrap();
    host.execute(claim).await.unwrap();
}
fn no_grace() -> Value {
    json!({"client_books":true,"upload_grace_seconds":0})
}

#[tokio::test]
async fn a_collected_job_releases_its_files() {
    let (_dir, host) = fixture_with(no_grace());
    assert_eq!(create_book(&host, ALICE, "mine").await.0, StatusCode::OK);
    assert_eq!(
        put(&host, ALICE, "mine", b"book-text").await,
        StatusCode::OK
    );
    host.submit_for(
        &client(&host),
        sub_with("e1", "mine", "output", &[b"book-text"]),
    )
    .unwrap();
    run_next(&host).await;
    assert_eq!(fetch(&host, ALICE, "mine", b"hello").await, StatusCode::OK);
    assert_eq!(
        call(&host, "DELETE", "/v1/executions/e1", Some(BOB), Value::Null)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    let (status, body) = call(
        &host,
        "DELETE",
        "/v1/executions/e1",
        Some(ALICE),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"execution_id":"e1","state":"deleted"}));
    assert!(!host.object_path(&digest(b"book-text")).exists());
    assert!(!host.object_path(&digest(b"hello")).exists());
    assert_eq!(
        fetch(&host, ALICE, "mine", b"hello").await,
        StatusCode::NOT_FOUND
    );
    for table in [
        "executions",
        "events",
        "commands",
        "execution_artifacts",
        "grants",
        "artifacts",
    ] {
        assert_eq!(
            count(&host, &format!("SELECT COUNT(*) FROM {table}")),
            0,
            "{table}"
        );
    }
    let attempts = host.inner.config.data_dir.join("attempts");
    assert_eq!(fs::read_dir(attempts).unwrap().count(), 0);
    assert_eq!(
        call(&host, "GET", "/v1/executions/e1", Some(ALICE), Value::Null)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(
            &host,
            "DELETE",
            "/v1/executions/e1",
            Some(ALICE),
            Value::Null
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    // The book scope stays: the phone may send its next job.
    assert_eq!(count(&host, "SELECT COUNT(*) FROM client_books"), 1);
}

#[tokio::test]
async fn an_active_job_cannot_be_released() {
    let (_dir, host) = fixture_with(no_grace());
    host.submit_for(&client(&host), sub("running", "book-a", "slow"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    host.submit_for(&client(&host), sub("queued", "book-a", "ok"))
        .unwrap();
    for id in ["running", "queued"] {
        let (status, body) = call(
            &host,
            "DELETE",
            &format!("/v1/executions/{id}"),
            Some(ALICE),
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{id}");
        assert_eq!(body["error"]["code"], "execution_active", "{id}");
    }
    host.execute(claim).await.unwrap();
    assert_eq!(
        call(
            &host,
            "DELETE",
            "/v1/executions/running",
            Some(ALICE),
            Value::Null
        )
        .await
        .0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn a_file_another_job_uses_is_kept() {
    let (_dir, host) = fixture_with(no_grace());
    assert_eq!(put(&host, ALICE, "book-a", b"shared").await, StatusCode::OK);
    assert_eq!(put(&host, BOB, "book-b", b"shared").await, StatusCode::OK);
    for id in ["e1", "e2"] {
        host.submit_for(&client(&host), sub_with(id, "book-a", "ok", &[b"shared"]))
            .unwrap();
        run_next(&host).await;
    }
    call(
        &host,
        "DELETE",
        "/v1/executions/e1",
        Some(ALICE),
        Value::Null,
    )
    .await;
    assert_eq!(
        fetch(&host, ALICE, "book-a", b"shared").await,
        StatusCode::OK
    );
    call(
        &host,
        "DELETE",
        "/v1/executions/e2",
        Some(ALICE),
        Value::Null,
    )
    .await;
    assert_eq!(
        fetch(&host, ALICE, "book-a", b"shared").await,
        StatusCode::NOT_FOUND
    );
    // Bob's grant of the same bytes was never Alice's to release, but no job of Bob's
    // holds it either and the grace is zero: it goes at the same sweep, file included.
    assert_eq!(
        fetch(&host, BOB, "book-b", b"shared").await,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn finished_jobs_expire_after_the_retention() {
    let (_dir, host) = fixture();
    assert_eq!(
        put(&host, ALICE, "book-a", b"book-text").await,
        StatusCode::OK
    );
    host.submit_for(
        &client(&host),
        sub_with("e1", "book-a", "output", &[b"book-text"]),
    )
    .unwrap();
    run_next(&host).await;
    host.settle_retention_at(now() + 86_400 - 60);
    assert_eq!(count(&host, "SELECT COUNT(*) FROM executions"), 1);
    assert!(host.object_path(&digest(b"book-text")).exists());
    host.settle_retention_at(now() + 86_400 + 700);
    assert_eq!(count(&host, "SELECT COUNT(*) FROM executions"), 0);
    assert!(!host.object_path(&digest(b"book-text")).exists());
    assert!(!host.object_path(&digest(b"hello")).exists());
}

#[tokio::test]
async fn queued_and_running_jobs_never_expire() {
    let (_dir, host) = fixture();
    assert_eq!(
        put(&host, ALICE, "book-a", b"book-text").await,
        StatusCode::OK
    );
    host.submit_for(
        &client(&host),
        sub_with("running", "book-a", "slow", &[b"book-text"]),
    )
    .unwrap();
    let _claim = host.claim_next().unwrap().unwrap();
    host.submit_for(
        &client(&host),
        sub_with("queued", "book-a", "ok", &[b"book-text"]),
    )
    .unwrap();
    host.settle_retention_at(now() + 10 * 86_400);
    assert_eq!(count(&host, "SELECT COUNT(*) FROM executions"), 2);
    assert!(host.object_path(&digest(b"book-text")).exists());
}

#[tokio::test]
async fn an_upload_no_job_uses_waits_for_the_grace() {
    let (_dir, host) = fixture();
    assert_eq!(
        put(&host, ALICE, "book-a", b"waiting").await,
        StatusCode::OK
    );
    host.settle_retention_at(now() + 590);
    assert_eq!(
        fetch(&host, ALICE, "book-a", b"waiting").await,
        StatusCode::OK
    );
    host.settle_retention_at(now() + 601);
    assert_eq!(
        fetch(&host, ALICE, "book-a", b"waiting").await,
        StatusCode::NOT_FOUND
    );
    assert!(!host.object_path(&digest(b"waiting")).exists());
    let (_, capabilities) = call(&host, "GET", "/v1/capabilities", Some(ALICE), Value::Null).await;
    assert_eq!(capabilities["limits"]["job_retention_seconds"], 86_400);
    assert_eq!(capabilities["limits"]["upload_grace_seconds"], 600);
}

#[tokio::test]
async fn a_released_input_is_refused_as_the_app_expects() {
    let (_dir, host) = fixture_with(no_grace());
    assert_eq!(
        put(&host, ALICE, "book-a", b"book-text").await,
        StatusCode::OK
    );
    host.submit_for(
        &client(&host),
        sub_with("e1", "book-a", "ok", &[b"book-text"]),
    )
    .unwrap();
    run_next(&host).await;
    call(
        &host,
        "DELETE",
        "/v1/executions/e1",
        Some(ALICE),
        Value::Null,
    )
    .await;
    // The app reads "forbidden" on submit as "the server lost this book's files" and uploads again.
    let refused = host
        .submit_for(
            &client(&host),
            sub_with("e2", "book-a", "ok", &[b"book-text"]),
        )
        .unwrap_err();
    assert_eq!(
        (refused.status, refused.code),
        (StatusCode::FORBIDDEN, "forbidden")
    );
    assert_eq!(
        put(&host, ALICE, "book-a", b"book-text").await,
        StatusCode::OK
    );
    host.submit_for(
        &client(&host),
        sub_with("e2", "book-a", "ok", &[b"book-text"]),
    )
    .unwrap();
}

#[tokio::test]
async fn a_retried_job_is_not_expired_by_its_first_finish() {
    let (_dir, host) = fixture();
    host.submit_for(&client(&host), submission("lost", "slow"))
        .unwrap();
    let _claim = host.claim_next().unwrap().unwrap();
    host.recover().unwrap();
    assert_eq!(
        count(
            &host,
            "SELECT COUNT(*) FROM executions WHERE finished IS NOT NULL"
        ),
        1
    );
    host.control_for(
        &client(&host),
        "lost",
        ControlRequest {
            command_id: "r1".into(),
            expected_revision: 2,
            action: "retry".into(),
        },
    )
    .unwrap();
    assert_eq!(
        count(
            &host,
            "SELECT COUNT(*) FROM executions WHERE finished IS NULL"
        ),
        1
    );
    host.settle_retention_at(now() + 10 * 86_400);
    assert_eq!(count(&host, "SELECT COUNT(*) FROM executions"), 1);
}

#[tokio::test]
async fn the_retention_migration_starts_every_clock_at_the_upgrade() {
    let (dir, host) = fixture();
    assert_eq!(
        put(&host, ALICE, "book-a", b"old-input").await,
        StatusCode::OK
    );
    assert_eq!(
        put(&host, ALICE, "book-a", b"old-unused").await,
        StatusCode::OK
    );
    host.submit_for(
        &client(&host),
        sub_with("e1", "book-a", "output", &[b"old-input"]),
    )
    .unwrap();
    run_next(&host).await;
    drop(host);
    let data = dir.path().join("data");
    {
        let db = Connection::open(data.join("ledger.sqlite3")).unwrap();
        db.execute_batch("DROP TABLE execution_artifacts; ALTER TABLE grants DROP COLUMN granted; ALTER TABLE executions DROP COLUMN finished;").unwrap();
    }
    let host = Host::open(config(&data)).unwrap();
    let held = count(
        &host,
        &format!(
            "SELECT COUNT(*) FROM execution_artifacts WHERE execution='alice/e1' AND hash IN ('{}','{}')",
            digest(b"old-input"),
            digest(b"hello")
        ),
    );
    assert_eq!(held, 2);
    assert_eq!(
        count(
            &host,
            "SELECT COUNT(*) FROM executions WHERE finished IS NULL"
        ),
        0
    );
    host.settle_retention_at(now() + 601);
    assert!(host.object_path(&digest(b"old-input")).exists());
    assert!(!host.object_path(&digest(b"old-unused")).exists());
    host.settle_retention_at(now() + 86_400 + 700);
    assert!(!host.object_path(&digest(b"old-input")).exists());
}

// One version per pool (0.3.1): a module whose files changed since startup refuses every job.
#[tokio::test]
async fn a_processor_changed_since_startup_is_refused_until_restart() {
    let (dir, host) = fixture();
    host.submit_for(&client(&host), submission("before", "ok"))
        .unwrap();
    run_next(&host).await;
    assert_eq!(current(&host, "before")["snapshot"]["state"], "completed");
    let script = dir.path().join("processor.py");
    let mut text = fs::read_to_string(&script).unwrap();
    text.push_str("\n# a newer build\n");
    fs::write(&script, text).unwrap();
    host.submit_for(&client(&host), submission("after", "ok"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    host.run_claim(claim).await;
    let snapshot = current(&host, "after")["snapshot"].clone();
    assert_eq!(snapshot["state"], "failed", "{snapshot}");
    assert_eq!(snapshot["error"]["code"], "unavailable", "{snapshot}");
    assert_eq!(snapshot["error"]["retryable"], true, "{snapshot}");
    let message = snapshot["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("changed since the server started"),
        "{message}"
    );
    assert!(message.contains("processor.py"), "{message}");
    drop(host);
    let host = Host::open(config(&dir.path().join("data"))).unwrap();
    host.submit_for(&client(&host), submission("restarted", "ok"))
        .unwrap();
    run_next(&host).await;
    assert_eq!(
        current(&host, "restarted")["snapshot"]["state"],
        "completed"
    );
}

// Telemetry (0.4.0): content-free OTLP/HTTP JSON to a configured collector.
async fn fake_collector() -> (String, Arc<Mutex<Vec<(String, Value)>>>) {
    let received: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(vec![]));
    let store = received.clone();
    let app = Router::new().route(
        "/{*path}",
        axum::routing::post(move |uri: axum::http::Uri, body: String| {
            let store = store.clone();
            async move {
                store
                    .lock()
                    .unwrap()
                    .push((uri.path().to_owned(), serde_json::from_str(&body).unwrap()));
                "{}"
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{address}"), received)
}

#[tokio::test]
async fn telemetry_reaches_the_collector_without_book_content() {
    let (endpoint, received) = fake_collector().await;
    let (_dir, host) = fixture_with(json!({"telemetry":{"endpoint":endpoint}}));
    host.submit_for(&client(&host), submission("pride-chapter-1", "ok"))
        .unwrap();
    host.submit_for(&client(&host), submission("pride-chapter-2", "typed-fail"))
        .unwrap();
    host.submit_for(&client(&host), submission("pride-chapter-3", "ok"))
        .unwrap();
    for _ in 0..2 {
        let claim = host.claim_next().unwrap().unwrap();
        host.run_claim(claim).await;
    }
    host.flush_telemetry().await;
    let received = received.lock().unwrap().clone();
    let paths: Vec<_> = received.iter().map(|(p, _)| p.as_str()).collect();
    assert_eq!(paths, ["/v1/logs", "/v1/metrics"]);
    let text = serde_json::to_string(&received).unwrap();
    for secret in [
        "pride-chapter",
        "book-a",
        "alice",
        "processor.py",
        "Synthetic",
    ] {
        assert!(!text.contains(secret), "{secret} leaked: {text}");
    }
    let logs = &received[0].1["resourceLogs"][0]["scopeLogs"][0]["logRecords"];
    let events: Vec<_> = logs
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["eventName"].as_str().unwrap())
        .collect();
    assert_eq!(
        events,
        [
            "job.submitted",
            "job.submitted",
            "job.submitted",
            "job.completed",
            "job.failed"
        ]
    );
    let failed = &logs[4]["attributes"];
    assert!(
        failed
            .as_array()
            .unwrap()
            .contains(&json!({"key":"error_code","value":{"stringValue":"unsupported"}}))
    );
    let metrics = received[1].1["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
        .as_array()
        .unwrap()
        .clone();
    let named = |n: &str| metrics.iter().find(|m| m["name"] == n).unwrap().clone();
    assert_eq!(named("job.duration")["unit"], "ms");
    assert_eq!(
        named("job.failures")["gauge"]["dataPoints"][0]["asDouble"],
        1.0
    );
    assert_eq!(
        named("queue.depth")["gauge"]["dataPoints"][0]["asDouble"],
        1.0
    );
    assert_eq!(named("job.attempts")["unit"], "{attempt}");
    // Every attribute key is on the contract's list.
    let allowed = [
        "component",
        "host",
        "operation_id",
        "adapter_version",
        "error_code",
        "job_hash",
    ];
    let mut keys = HashSet::new();
    for (_, body) in &received {
        fn walk(v: &Value, keys: &mut HashSet<String>) {
            match v {
                Value::Object(m) => {
                    if let (Some(Value::String(k)), Some(_)) = (m.get("key"), m.get("value")) {
                        keys.insert(k.clone());
                    }
                    m.values().for_each(|c| walk(c, keys));
                }
                Value::Array(a) => a.iter().for_each(|c| walk(c, keys)),
                _ => {}
            }
        }
        walk(body, &mut keys);
    }
    keys.remove("service.name");
    keys.remove("service.version");
    for key in &keys {
        assert!(allowed.contains(&key.as_str()), "{key}");
    }
    // Sent records are not sent twice.
    host.flush_telemetry().await;
}

#[tokio::test]
async fn an_unreachable_collector_never_holds_up_jobs() {
    let (_dir, host) = fixture_with(json!({"telemetry":{"endpoint":"http://127.0.0.1:9"}}));
    host.submit_for(&client(&host), submission("e1", "ok"))
        .unwrap();
    let claim = host.claim_next().unwrap().unwrap();
    host.run_claim(claim).await;
    host.flush_telemetry().await;
    assert_eq!(current(&host, "e1")["snapshot"]["state"], "completed");
}

#[test]
fn a_bad_telemetry_endpoint_stops_startup() {
    let dir = tempfile::tempdir().unwrap();
    for endpoint in ["https://collector:4318", "collector:4318"] {
        let config = config_with(
            &dir.path().join("data"),
            json!({"telemetry":{"endpoint":endpoint}}),
        );
        assert!(Host::open(config).is_err(), "{endpoint}");
    }
}

// Relaying a phone's telemetry (0.4.1): strict, content-free, only when configured.
fn phone_records() -> Value {
    json!({"records":[
        {"telemetry_version":1,"kind":"metric","name":"preparation.audio_rate","time_unix_ms":1795600000000u64,
         "value":1.93,"unit":"1","attributes":{"host":"phone","process":"preparation","app_version":"1.6.33",
         "device_hash":"0b1e2d3c4f5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0","thermal_status":1,"screen_on":true}},
        {"telemetry_version":1,"kind":"log","name":"preparation.paused","time_unix_ms":1795600000000u64,
         "severity":"warn","attributes":{"host":"phone"}}
    ]})
}

#[tokio::test]
async fn a_phones_records_are_relayed_to_the_collector() {
    let (endpoint, received) = fake_collector().await;
    let (_dir, host) = fixture_with(json!({"telemetry":{"endpoint":endpoint}}));
    let (_, capabilities) = call(&host, "GET", "/v1/capabilities", Some(ALICE), Value::Null).await;
    assert!(
        capabilities["features"]
            .as_array()
            .unwrap()
            .contains(&json!("telemetry_relay"))
    );
    let (status, body) = call(&host, "POST", "/v1/telemetry", Some(ALICE), phone_records()).await;
    assert_eq!((status, body), (StatusCode::OK, json!({"accepted":2})));
    host.flush_telemetry().await;
    let received = received.lock().unwrap().clone();
    let text = serde_json::to_string(&received).unwrap();
    assert!(text.contains("preparation.audio_rate") && text.contains("preparation.paused"));
    assert!(text.contains(r#"{"key":"host","value":{"stringValue":"phone"}}"#));
    assert!(text.contains(r#"{"key":"thermal_status","value":{"intValue":"1"}}"#));
    assert!(!text.contains("alice"), "the client is not named: {text}");
}

#[tokio::test]
async fn one_bad_record_refuses_the_whole_batch_without_echoing_it() {
    let (endpoint, received) = fake_collector().await;
    let (_dir, host) = fixture_with(json!({"telemetry":{"endpoint":endpoint}}));
    let mut batch = phone_records();
    batch["records"][1]["attributes"]["book_title"] = json!("Pride and Prejudice");
    let (status, body) = call(&host, "POST", "/v1/telemetry", Some(ALICE), batch).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_record");
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.starts_with("record 1:"), "{message}");
    assert!(!message.contains("Pride"), "{message}");
    let mut server = phone_records();
    server["records"][0]["attributes"]["host"] = json!("server");
    let (status, body) = call(&host, "POST", "/v1/telemetry", Some(ALICE), server).await;
    assert_eq!(
        (status, body["error"]["code"].clone()),
        (StatusCode::BAD_REQUEST, json!("invalid_record"))
    );
    for wrong in [
        json!({"records":[]}),
        json!({"records":phone_records()["records"],"extra":1}),
        json!([]),
    ] {
        let (status, _) = call(&host, "POST", "/v1/telemetry", Some(ALICE), wrong).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    assert_eq!(
        call(&host, "POST", "/v1/telemetry", None, phone_records())
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    host.flush_telemetry().await;
    let text = serde_json::to_string(&*received.lock().unwrap()).unwrap();
    assert!(
        !text.contains("preparation.audio_rate"),
        "nothing of a refused batch is sent: {text}"
    );
}

#[tokio::test]
async fn a_server_without_telemetry_refuses_relays() {
    let (_dir, host) = fixture();
    let (_, capabilities) = call(&host, "GET", "/v1/capabilities", Some(ALICE), Value::Null).await;
    assert!(
        !capabilities["features"]
            .as_array()
            .unwrap()
            .contains(&json!("telemetry_relay"))
    );
    let (status, body) = call(&host, "POST", "/v1/telemetry", Some(ALICE), phone_records()).await;
    assert_eq!(
        (status, body["error"]["code"].clone()),
        (StatusCode::CONFLICT, json!("telemetry_off"))
    );
}

#[tokio::test]
async fn paired_bearer_token_is_hashed_and_not_stored_in_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let host = Host::open(config(&data)).unwrap();
    let (status, paired) = pair_invite(&host, "phone-hashed").await;
    assert_eq!(status, StatusCode::OK);
    let token = paired["token"].as_str().unwrap().to_string();
    assert_eq!(
        call(&host, "GET", "/v1/capabilities", Some(&token), Value::Null)
            .await
            .0,
        StatusCode::OK
    );
    {
        let db = host.inner.db.lock().unwrap();
        let stored: String = db
            .query_row(
                "SELECT token_sha256 FROM paired_clients WHERE client='phone-hashed'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(stored, digest(token.as_bytes()));
        assert_ne!(stored, token);
    }
    drop(host);
    for entry in fs::read_dir(&data).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let bytes = fs::read(&path).unwrap();
            assert!(
                !bytes.windows(token.len()).any(|w| w == token.as_bytes()),
                "raw bearer token found in {path:?}"
            );
        }
    }
}

#[tokio::test]
async fn legacy_plaintext_paired_clients_migrate_to_hashed_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let raw_token = "legacy-plaintext-bearer-token-0123456789abcdef";
    {
        let db = Connection::open(data.join("ledger.sqlite3")).unwrap();
        db.execute_batch(
            "CREATE TABLE paired_clients (client TEXT PRIMARY KEY, token TEXT UNIQUE, books TEXT);",
        )
        .unwrap();
        db.execute(
            "INSERT INTO paired_clients(client,token,books) VALUES('legacy-phone',?,'[\"book-a\"]')",
            [raw_token],
        )
        .unwrap();
    }
    let host = Host::open(config(&data)).unwrap();
    assert_eq!(
        call(
            &host,
            "GET",
            "/v1/capabilities",
            Some(raw_token),
            Value::Null
        )
        .await
        .0,
        StatusCode::OK
    );
    {
        let db = host.inner.db.lock().unwrap();
        let stored: String = db
            .query_row(
                "SELECT token_sha256 FROM paired_clients WHERE client='legacy-phone'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(stored, digest(raw_token.as_bytes()));
    }
    // Raw token must already be gone from on-disk SQLite/WAL files while host is still running.
    for entry in fs::read_dir(&data).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let bytes = fs::read(&path).unwrap();
            assert!(
                !bytes
                    .windows(raw_token.len())
                    .any(|w| w == raw_token.as_bytes()),
                "legacy raw bearer token still present while running in {path:?}"
            );
        }
    }
    drop(host);
    // Re-opening is idempotent and raw token is gone from the SQLite file.
    for entry in fs::read_dir(&data).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let bytes = fs::read(&path).unwrap();
            assert!(
                !bytes
                    .windows(raw_token.len())
                    .any(|w| w == raw_token.as_bytes()),
                "legacy raw bearer token still present in {path:?}"
            );
        }
    }
    let host = Host::open(config(&data)).unwrap();
    assert_eq!(
        call(
            &host,
            "GET",
            "/v1/capabilities",
            Some(raw_token),
            Value::Null
        )
        .await
        .0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn body_limit_is_scoped_to_artifact_uploads() {
    let (_dir, host) = fixture_with(json!({
        "max_artifact_bytes": 2 * 1024 * 1024,
        "pairing_token": "body-limit-pairing-token-1234"
    }));
    let oversize_json = vec![b' '; MAX_JSON_BODY_BYTES + 1024];
    for (uri, auth) in [
        ("/v1/pair", None),
        ("/v1/executions", Some(ALICE)),
        ("/v1/telemetry", Some(ALICE)),
    ] {
        let mut req = Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/json");
        if let Some(t) = auth {
            req = req.header("authorization", format!("Bearer {t}"));
        }
        let resp = host
            .router()
            .oneshot(req.body(Body::from(oversize_json.clone())).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE, "{uri}");
    }
    // PUT /v1/artifacts/{hash} accepts > 1 MiB up to max_artifact_bytes (2 MiB).
    let medium = vec![b'a'; MAX_JSON_BODY_BYTES + 256 * 1024];
    assert_eq!(put(&host, ALICE, "book-a", &medium).await, StatusCode::OK);
    // PUT /v1/artifacts/{hash} rejects > max_artifact_bytes.
    let too_big = vec![b'b'; 2 * 1024 * 1024 + 1024];
    assert_eq!(
        put(&host, ALICE, "book-a", &too_big).await,
        StatusCode::PAYLOAD_TOO_LARGE
    );
}

#[tokio::test]
async fn pair_failures_are_rate_limited_per_ip_and_globally() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::open(config_with(
        &dir.path().join("data"),
        json!({"pairing_token": "valid-pairing-token-123456"}),
    ))
    .unwrap();
    let ip_a: SocketAddr = "10.0.0.1:40000".parse().unwrap();
    let ip_b: SocketAddr = "10.0.0.2:40001".parse().unwrap();

    let pair_from = |addr: SocketAddr, body: Value| {
        let router = host.router();
        async move {
            let mut req = Request::builder()
                .method("POST")
                .uri("/v1/pair")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(addr));
            let resp = router.oneshot(req).await.unwrap();
            let status = resp.status();
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            (
                status,
                serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
            )
        }
    };

    let bad_body = json!({"pairing_token": "wrong-token-1234567890", "client_id": "probe"});
    for _ in 0..PAIR_MAX_FAILURES_PER_IP {
        let (status, _) = pair_from(ip_a, bad_body.clone()).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    // IP A is now throttled even with a valid pairing token.
    let valid_body = json!({"pairing_token": "valid-pairing-token-123456", "client_id": "legit-a"});
    let (status, body) = pair_from(ip_a, valid_body).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body["error"]["code"], "rate_limited");

    // IP B is unaffected and can pair normally.
    let invite = create_invite(&host.inner.config, "legit-b").unwrap();
    let (status, _) = pair_from(
        ip_b,
        json!({"pairing_token": invite_token(&invite), "client_id": "legit-b"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Verify sliding-window expiration, global cap, and bounded IP tracking.
    let mut throttle = PairThrottle::default();
    let t0 = Instant::now();
    let a: IpAddr = "192.0.2.1".parse().unwrap();
    for _ in 0..PAIR_MAX_FAILURES_PER_IP {
        assert!(throttle.check_at(Some(a), t0).is_ok());
        throttle.record_failure_at(Some(a), t0);
    }
    assert_eq!(
        throttle.check_at(Some(a), t0).unwrap_err().status,
        StatusCode::TOO_MANY_REQUESTS
    );
    let after_window = t0 + PAIR_WINDOW + Duration::from_secs(1);
    assert!(throttle.check_at(Some(a), after_window).is_ok());

    // Global cap blocks a fresh IP after PAIR_MAX_FAILURES_GLOBAL failures across distinct IPs.
    let t1 = after_window;
    for i in 0..PAIR_MAX_FAILURES_GLOBAL {
        let ip = IpAddr::from([198, 51, 100, (i % 250) as u8]);
        throttle.record_failure_at(Some(ip), t1);
    }
    let fresh: IpAddr = "203.0.113.99".parse().unwrap();
    assert_eq!(
        throttle.check_at(Some(fresh), t1).unwrap_err().status,
        StatusCode::TOO_MANY_REQUESTS
    );
    assert!(
        throttle
            .check_at(Some(fresh), t1 + PAIR_WINDOW + Duration::from_secs(1))
            .is_ok()
    );

    // Bounded IP map never grows past MAX_PAIR_TRACKED_IPS.
    let t2 = t1 + PAIR_WINDOW + Duration::from_secs(2);
    for i in 0..(MAX_PAIR_TRACKED_IPS + 50) {
        let ip = IpAddr::from([10, 0, (i / 256) as u8, (i % 256) as u8]);
        throttle.record_failure_at(Some(ip), t2);
    }
    assert!(throttle.by_ip.len() <= MAX_PAIR_TRACKED_IPS);
}

#[cfg(unix)]
#[test]
fn sensitive_files_and_ledger_have_strict_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let cfg = config(&data);
    // create_invite on a fresh directory creates 0o700 dir and 0o600 ledger.
    create_invite(&cfg, "early-phone").unwrap();
    assert_eq!(
        fs::metadata(&data).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        fs::metadata(data.join("ledger.sqlite3"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let host = Host::open(cfg).unwrap();
    let (_cert, key) = host.tls_files().unwrap();
    assert_eq!(
        fs::metadata(&key).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let obj = data.join("ro-test");
    atomic_object(&obj, b"immutable").unwrap();
    assert_eq!(
        fs::metadata(&obj).unwrap().permissions().mode() & 0o777,
        0o400
    );
}

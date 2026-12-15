//! HTTP/2-capable `/v2/*` Axum router, SSE & long-poll event streaming, `/healthz`,
//! `flate2` gzip compression/decompression middleware, and optional `base_path` nesting (ADR 0028).

use crate::Host;
use crate::auth::{authorize, pair};
use crate::config::{Client, normalized_base_path};
use crate::db::dbjson;
use crate::error::{ApiError, bad, conflict, internal};
use crate::packs::{http_install_pack, http_list_packs, http_remove_pack};
use crate::scheduler::{CancelShorthand, ControlRequest, SubmitRequest, assert_owner};
use crate::store::{artifacts_exists, get_artifact, put_artifact};
use crate::sync::{delete_vault, get_deltas, push_delta};
use crate::telemetry::{Host as TelemetryHost, Record};
use axum::{
    Extension, Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, Path, Query, Request as AxumRequest, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{
        IntoResponse, Response,
        sse::{Event as SseEvent, KeepAlive, Sse},
    },
    routing::{delete, get, post, put},
};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use http_body_util::BodyExt;
use rusqlite::params;
use serde::Deserialize;
use serde_json::{Value, json};
use std::convert::Infallible;
use std::io::{Read, Write};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;

pub(crate) const MAX_JSON_BODY_BYTES: usize = 1024 * 1024;
const MAX_RELAYED_RECORDS: usize = 500;
const GZIP_MIN_BYTES: usize = 256;

impl Host {
    /// Build the `/v2/*` Axum router, optionally mounted under `config.base_path`.
    pub fn router(&self) -> Router {
        let protected = Router::new()
            .route("/v2/capabilities", get(capabilities))
            .route("/v2/packs", get(http_list_packs))
            .route("/v2/packs/{pack_id}/install", post(http_install_pack))
            .route("/v2/packs/{pack_id}", delete(http_remove_pack))
            .route("/v2/artifacts/exists", post(artifacts_exists))
            .route(
                "/v2/artifacts/{hash}",
                put(put_artifact)
                    .layer(DefaultBodyLimit::disable())
                    .get(get_artifact),
            )
            .route("/v2/books", post(create_book))
            .route("/v2/books/{id}", delete(delete_book))
            .route("/v2/executions", post(submit))
            .route(
                "/v2/executions/{id}",
                get(snapshot).delete(delete_execution),
            )
            .route("/v2/executions/{id}/events", get(observe))
            .route("/v2/executions/{id}/cancel", post(cancel_shorthand))
            .route("/v2/executions/{id}/control", post(control))
            .route("/v2/telemetry", post(relay_telemetry))
            .route(
                "/v2/sync/{vault_id}/deltas",
                get(get_deltas).post(push_delta),
            )
            .route("/v2/sync/{vault_id}", delete(delete_vault))
            .route_layer(middleware::from_fn_with_state(self.clone(), authorize));

        let core = Router::new()
            .route("/healthz", get(healthz))
            .route("/v2/pair", post(pair))
            .merge(protected)
            .layer(DefaultBodyLimit::max(MAX_JSON_BODY_BYTES))
            .layer(middleware::from_fn(gzip_middleware))
            .with_state(self.clone());

        if let Ok(Some(base)) = normalized_base_path(self.inner.config.base_path.as_deref()) {
            Router::new()
                .route("/healthz", get(healthz).with_state(self.clone()))
                .nest(&base, core)
        } else {
            core
        }
    }
}

/// `flate2`-backed gzip request decompression & selective JSON response compression middleware.
/// Never buffers or compresses `audio/*`, `image/*`, `text/event-stream`, `206 Partial Content`,
/// or streaming `PUT /v2/artifacts/*` uploads.
async fn gzip_middleware(req: AxumRequest, next: Next) -> Result<Response, ApiError> {
    let accepts_gzip = req
        .headers()
        .get(header::ACCEPT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.to_ascii_lowercase().contains("gzip"));

    let is_artifact_put =
        req.method() == Method::PUT && req.uri().path().contains("/v2/artifacts/");
    let req_is_gzip = !is_artifact_put
        && req
            .headers()
            .get(header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("gzip"));

    let req = if req_is_gzip {
        let (mut parts, body) = req.into_parts();
        let compressed = body
            .collect()
            .await
            .map_err(|e| bad("invalid_input", format!("Failed reading gzip body: {e}")))?
            .to_bytes();
        if compressed.len() > MAX_JSON_BODY_BYTES {
            return Err(ApiError {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                code: "resource_exhausted",
                message: "Compressed request body too large".into(),
                retryable: false,
            });
        }
        let mut decoder =
            GzDecoder::new(compressed.as_ref()).take((MAX_JSON_BODY_BYTES * 2 + 1) as u64);
        let mut decompressed = Vec::new();
        decoder
            .read_to_end(&mut decompressed)
            .map_err(|_| bad("invalid_input", "Malformed gzip request body"))?;
        if decompressed.len() > MAX_JSON_BODY_BYTES * 2 {
            return Err(ApiError {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                code: "resource_exhausted",
                message: "Decompressed request body exceeds host limit".into(),
                retryable: false,
            });
        }
        parts.headers.remove(header::CONTENT_ENCODING);
        parts.headers.remove(header::CONTENT_LENGTH);
        AxumRequest::from_parts(parts, Body::from(decompressed))
    } else {
        req
    };

    let response = next.run(req).await;
    if !accepts_gzip {
        return Ok(response);
    }

    let status = response.status();
    if status == StatusCode::PARTIAL_CONTENT
        || status == StatusCode::NO_CONTENT
        || status == StatusCode::NOT_MODIFIED
    {
        return Ok(response);
    }
    if response.headers().contains_key(header::CONTENT_ENCODING) {
        return Ok(response);
    }

    let ct = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let compressible =
        ct.starts_with("application/json") || ct.contains("+json") || ct.starts_with("text/plain");
    if !compressible || ct.starts_with("text/event-stream") {
        return Ok(response);
    }

    let (mut parts, body) = response.into_parts();
    let raw = match body.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => return Ok(Response::from_parts(parts, Body::empty())),
    };
    if raw.len() < GZIP_MIN_BYTES {
        return Ok(Response::from_parts(parts, Body::from(raw)));
    }
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    if encoder.write_all(&raw).is_err() {
        return Ok(Response::from_parts(parts, Body::from(raw)));
    }
    let Ok(compressed) = encoder.finish() else {
        return Ok(Response::from_parts(parts, Body::from(raw)));
    };
    parts
        .headers
        .insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
    parts
        .headers
        .insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    if let Ok(len_val) = HeaderValue::from_str(&compressed.len().to_string()) {
        parts.headers.insert(header::CONTENT_LENGTH, len_val);
    }
    Ok(Response::from_parts(parts, Body::from(compressed)))
}

async fn healthz(State(host): State<Host>) -> Json<Value> {
    let modules_loaded = host.inner.capabilities.lock().unwrap().len();
    Json(json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
        "protocol_version": whisperbook_wire::WIRE_VERSION,
        "sync_enabled": host.inner.config.sync.enabled,
        "discovery_enabled": host.inner.config.discovery.enabled,
        "remote_pack_management_enabled": host.inner.config.packs.allow_remote_management,
        "workers": host.inner.config.workers,
        "modules_loaded": modules_loaded,
        "warm_idle_workers": host.warm_idle_workers(),
    }))
}

async fn capabilities(
    State(host): State<Host>,
    Extension(_client): Extension<Client>,
) -> Result<Json<Value>, ApiError> {
    let mut features = vec![
        "durable_ledger",
        "explicit_worker_lost_retry",
        "cursor_snapshots",
        "sse_events",
        "long_poll_events",
        "artifact_exists",
        "cas_cancel",
        "cooperative_cancel",
        "seat_aware_scheduler",
        "idle_worker_reaping",
        "scoped_artifacts",
        "http_ranges",
        "streaming_artifacts",
        "gzip",
        "spki_pinning",
        "fenced_attempts",
        "library_workers",
        "resident_model_assets",
        "invites",
        "required_features",
        "listed_versions",
        "worker_stores",
        "model_library",
    ];
    if host.inner.config.packs.allow_remote_management {
        features.push("remote_pack_management");
    }
    if host.inner.config.client_books {
        features.push("client_books");
    }
    if host.inner.telemetry.is_some() {
        features.push("telemetry_relay");
    }
    if host.inner.config.sync.enabled {
        features.push("blind_e2ee_sync");
    }
    if host.inner.config.discovery.enabled {
        features.push("mdns_discovery");
    }
    let mut modules = host.inner.capabilities.lock().unwrap().clone();
    for m in &mut modules {
        if let Some(adapter_id) = m["adapter_id"].as_str().map(str::to_owned) {
            m["resident_model_assets"] = json!(host.effective_resident_assets(&adapter_id));
        }
    }
    Ok(Json(json!({
        "protocol_version": whisperbook_wire::WIRE_VERSION,
        "host_version": env!("CARGO_PKG_VERSION"),
        "modules": modules,
        "limits": {
            "workers": host.inner.config.workers,
            "max_attempts": host.inner.config.max_attempts,
            "max_artifact_bytes": host.inner.config.max_artifact_bytes,
            "max_books_per_client": host.inner.config.max_books_per_client,
            "max_bytes_per_client": host.inner.config.max_bytes_per_client,
            "job_retention_seconds": host.inner.config.job_retention_seconds,
            "upload_grace_seconds": host.inner.config.upload_grace_seconds,
            "idle_timeout_seconds": host.inner.config.idle_timeout_seconds,
        },
        "features": features,
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BookRequest {
    book_id: String,
}

async fn create_book(
    State(host): State<Host>,
    Extension(client): Extension<Client>,
    bytes: Bytes,
) -> Result<Json<Value>, ApiError> {
    let req: BookRequest = whisperbook_wire::from_slice_strict(&bytes)
        .map_err(|e| bad("invalid_input", e.to_string()))?;
    host.create_book_for(&client, &req.book_id).await.map(Json)
}

async fn delete_book(
    State(host): State<Host>,
    Path(book): Path<String>,
    Extension(client): Extension<Client>,
) -> Result<Json<Value>, ApiError> {
    host.delete_book_for(&client, &book).await.map(Json)
}

async fn submit(
    State(host): State<Host>,
    Extension(client): Extension<Client>,
    bytes: Bytes,
) -> Result<Json<Value>, ApiError> {
    let req: SubmitRequest = whisperbook_wire::from_slice_strict(&bytes)
        .map_err(|e| bad("invalid_input", e.to_string()))?;
    host.submit_for(&client, req).await.map(Json)
}

async fn snapshot(
    State(host): State<Host>,
    Path(id): Path<String>,
    Extension(client): Extension<Client>,
) -> Result<Json<Value>, ApiError> {
    host.snapshot_for(&client, &id).await.map(Json)
}

async fn delete_execution(
    State(host): State<Host>,
    Path(id): Path<String>,
    Extension(client): Extension<Client>,
) -> Result<Json<Value>, ApiError> {
    host.delete_execution_for(&client, &id).await.map(Json)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ObserveQuery {
    cursor: Option<u64>,
    #[serde(default)]
    wait_ms: u64,
}

/// `GET /v2/executions/{id}/events`:
/// - When `Accept: text/event-stream`, streams live Server-Sent Events (`Sse`) with `Last-Event-ID`
///   resumption and 15s keep-alive comments until a terminal event is emitted.
/// - Otherwise returns JSON snapshot envelope, optionally long-polling up to `?wait_ms=30000`.
async fn observe(
    State(host): State<Host>,
    Path(id): Path<String>,
    Query(q): Query<ObserveQuery>,
    Extension(client): Extension<Client>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let wants_sse = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.contains("text/event-stream"));

    if !wants_sse {
        let env = host.observe_for(&client, &id, q.cursor, q.wait_ms).await?;
        return Ok(Json(env).into_response());
    }

    // Verify ownership upfront so 404 returns cleanly as ApiError before starting SSE stream.
    let client_check = client.clone();
    let id_check = id.clone();
    let key = host
        .with_db_async(move |db| assert_owner(db, &client_check, &id_check))
        .await?;

    let start_cursor = q.cursor.unwrap_or_else(|| {
        headers
            .get("last-event-id")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .map(|last_id| last_id.saturating_add(1))
            .unwrap_or(0)
    });

    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(64);
    let host_stream = host.clone();
    let key_stream = key.clone();
    tokio::spawn(async move {
        let mut bus_rx = host_stream.subscribe_events(&key_stream);
        let mut cursor = start_cursor;

        loop {
            let key_q = key_stream.clone();
            let batch_res: Result<(String, Vec<(u64, String)>), ApiError> = host_stream
                .with_db_async(move |db| {
                    let status: String = db
                        .query_row(
                            "SELECT status FROM executions WHERE id=?1",
                            [&key_q],
                            |r| r.get(0),
                        )
                        .map_err(internal)?;
                    let mut stmt = db
                        .prepare(
                            "SELECT sequence, event FROM events WHERE execution=?1 AND sequence>=?2 ORDER BY sequence",
                        )
                        .map_err(internal)?;
                    let rows = stmt
                        .query_map(params![key_q, cursor as i64], |r| {
                            Ok((r.get::<_, i64>(0)? as u64, r.get::<_, String>(1)?))
                        })
                        .map_err(internal)?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(internal)?;
                    Ok((status, rows))
                })
                .await;

            let Ok((status, rows)) = batch_res else {
                break;
            };

            let mut saw_terminal = false;
            for (seq, raw_ev) in rows {
                let parsed = dbjson(raw_ev.clone());
                let ev_type = parsed["type"].as_str().unwrap_or("message").to_owned();
                if matches!(ev_type.as_str(), "completed" | "failed" | "cancelled") {
                    saw_terminal = true;
                }
                let sse = SseEvent::default()
                    .id(seq.to_string())
                    .event(ev_type)
                    .data(raw_ev);
                if tx.send(Ok(sse)).await.is_err() {
                    return;
                }
                cursor = seq.saturating_add(1);
            }

            if saw_terminal
                || matches!(
                    status.as_str(),
                    "completed" | "failed" | "cancelled" | "worker_lost"
                )
            {
                break;
            }

            tokio::select! {
                _ = tx.closed() => break,
                res = bus_rx.recv() => {
                    match res {
                        Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => {
                            // Re-subscribe once in case channel was pruned while quiet
                            bus_rx = host_stream.subscribe_events(&key_stream);
                        }
                    }
                }
            }
        }
    });

    let stream = ReceiverStream::new(rx);
    Ok(Sse::new(stream)
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("keepalive"),
        )
        .into_response())
}

async fn cancel_shorthand(
    State(host): State<Host>,
    Path(id): Path<String>,
    Extension(client): Extension<Client>,
    bytes: Bytes,
) -> Result<Json<Value>, ApiError> {
    let body = if bytes.is_empty() || bytes.iter().all(u8::is_ascii_whitespace) {
        None
    } else {
        Some(
            whisperbook_wire::from_slice_strict::<CancelShorthand>(&bytes)
                .map_err(|e| bad("invalid_input", e.to_string()))?,
        )
    };
    host.cancel_shorthand_for(&client, &id, body)
        .await
        .map(Json)
}

async fn control(
    State(host): State<Host>,
    Path(id): Path<String>,
    Extension(client): Extension<Client>,
    bytes: Bytes,
) -> Result<Json<Value>, ApiError> {
    let req: ControlRequest = whisperbook_wire::from_slice_strict(&bytes)
        .map_err(|e| bad("invalid_input", e.to_string()))?;
    host.control_for(&client, &id, req).await.map(Json)
}

async fn relay_telemetry(
    State(host): State<Host>,
    Extension(_client): Extension<Client>,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    let Some(t) = &host.inner.telemetry else {
        return Err(conflict(
            "telemetry_off",
            "This server forwards no telemetry",
        ));
    };
    let value: Value = whisperbook_wire::from_slice_strict(&body)
        .map_err(|_| bad("invalid_json", "Body must be valid strict JSON"))?;
    let records = value
        .as_object()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.get("records"))
        .and_then(Value::as_array)
        .filter(|r| (1..=MAX_RELAYED_RECORDS).contains(&r.len()))
        .ok_or_else(|| {
            bad(
                "invalid_request",
                format!(
                    "Body must be {{\"records\":[...]}} with 1 to {MAX_RELAYED_RECORDS} records"
                ),
            )
        })?;
    let mut parsed = Vec::with_capacity(records.len());
    for (i, record) in records.iter().enumerate() {
        let record = Record::from_contract_json(record)
            .and_then(|r| {
                matches!(r.host(), TelemetryHost::Phone | TelemetryHost::Plugin)
                    .then_some(r)
                    .ok_or("a client record must have host phone or plugin")
            })
            .map_err(|rule| bad("invalid_record", format!("record {i}: {rule}")))?;
        parsed.push(record);
    }
    let accepted = parsed.len();
    for record in parsed {
        t.record(Some(record));
    }
    Ok(Json(json!({ "accepted": accepted })))
}

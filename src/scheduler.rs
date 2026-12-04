//! Event-driven seat-aware execution scheduler, live event bus, cooperative cancellation,
//! zero-SQLite-lock output staging, and Contracts v2.0 protocol enforcement (ADR 0028).

use crate::Host;
use crate::auth::sha256_hex;
use crate::config::{Client, Module, ModuleKind, file_identity, valid_book_id};
use crate::db::{
    FINISHED_SQL, append_event, begin_deleting_book, book_state, dbjson, exec_key,
    forget_executions, now_secs, public_id, release_unused,
};
use crate::error::{
    ApiError, bad, book_deleting, conflict, forbidden, host_io, internal, missing, oversized_event,
    portable_error, wall_limit_exceeded,
};
use crate::pool::{self, WorkerPool};
use crate::store::{atomic_file, atomic_object, link_or_copy, validate_json_artifact};
use crate::telemetry::{
    Attributes, Component, ErrorCode, Name, OperationId, Record, Severity, Telemetry, Version,
};
use axum::http::StatusCode;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use whisperbook_wire::{
    ArtifactRef, AudioDurability, AudioEncoding, Event, ExecutionResult, OPERATION_VERSION,
    Request, canonical_bytes,
};

pub(crate) const MAX_EVENT_LINE: usize = 1024 * 1024;
pub(crate) const WALL_LIMIT: Duration = Duration::from_secs(300);
const SWEEP_INTERVAL: Duration = Duration::from_secs(5);
const RETENTION_INTERVAL: Duration = Duration::from_secs(60);
const WORKER_IDLE_FALLBACK: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SubmitRequest {
    pub execution_id: String,
    pub book_id: String,
    pub request: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ControlRequest {
    pub command_id: String,
    pub expected_revision: u64,
    pub action: String,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct CancelShorthand {
    pub command_id: Option<String>,
    pub expected_revision: Option<u64>,
}

#[derive(Clone)]
pub(crate) struct Claim {
    pub id: String,
    pub client: String,
    pub book: String,
    pub request: Value,
    pub attempt: u32,
    pub fence: u64,
}

impl Claim {
    pub(crate) fn public(&self) -> &str {
        public_id(&self.client, &self.id)
    }
}

struct AttemptState {
    claim: Claim,
    store: PathBuf,
    attempt_id: String,
    expected: u64,
    terminal: Option<Value>,
}

enum Ran {
    Ended,
    LeaseLostOrCancelled,
}

pub(crate) fn canonical_json_bytes(v: &Value) -> Result<Vec<u8>, ApiError> {
    canonical_bytes(v, whisperbook_wire::DEFAULT_MAX_JSON_BYTES)
        .map_err(|e| bad("invalid_input", e.to_string()))
}

pub(crate) fn collect_refs(value: &Value, out: &mut Vec<ArtifactRef>) -> Result<(), ApiError> {
    match value {
        Value::Object(map) => {
            if map.contains_key("sha256") && map.contains_key("byte_length") {
                let reference: ArtifactRef = serde_json::from_value(value.clone())
                    .map_err(|_| bad("invalid_artifact_ref", "Malformed artifact reference"))?;
                reference
                    .validate_format()
                    .map_err(|e| bad("invalid_artifact_ref", e.to_string()))?;
                out.push(reference);
            } else {
                for v in map.values() {
                    collect_refs(v, out)?;
                }
            }
        }
        Value::Array(values) => {
            for v in values {
                collect_refs(v, out)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Strictly validate a Contracts v2.0 `Request` JSON value.
pub(crate) fn validate_request(
    request: &Value,
) -> Result<(Request, Vec<ArtifactRef>, String, String), ApiError> {
    // Enforce RFC 8785 safe numbers & canonical serializability first.
    let bytes = canonical_json_bytes(request)?;
    let parsed: Request = whisperbook_wire::from_slice_strict(&bytes).map_err(|e| {
        if request.get("operation_version").and_then(Value::as_u64)
            != Some(OPERATION_VERSION as u64)
        {
            bad(
                "unsupported",
                format!(
                    "Only Contracts v2.0 (operation_version: {OPERATION_VERSION}) is supported"
                ),
            )
        } else {
            bad("invalid_request", format!("Invalid v2 request: {e}"))
        }
    })?;

    if parsed.operation_id.is_empty() {
        return Err(bad("invalid_request", "operation_id required"));
    }
    if parsed.operation_version != OPERATION_VERSION {
        return Err(bad(
            "unsupported",
            format!("Only operation_version {OPERATION_VERSION} is supported"),
        ));
    }
    if !parsed.payload.is_object() {
        return Err(bad("invalid_request", "payload must be a JSON object"));
    }

    let mut feat_set = HashSet::new();
    for f in &parsed.required_features {
        if f.is_empty() {
            return Err(bad(
                "invalid_request",
                "required_features must be non-empty strings",
            ));
        }
        if !feat_set.insert(f.as_str()) {
            return Err(bad(
                "invalid_request",
                "required_features must not contain duplicates",
            ));
        }
    }

    let mut grants = HashSet::new();
    for r in &parsed.input_artifacts {
        r.validate_format()
            .map_err(|e| bad("invalid_artifact_ref", e.to_string()))?;
        if !grants.insert(r.clone()) {
            return Err(bad("invalid_request", "Duplicate input artifact grants"));
        }
    }

    let p = &parsed.execution_profile;
    if p.profile_id.is_empty() || p.adapter_id.is_empty() || p.adapter_version.is_empty() {
        return Err(bad(
            "invalid_profile",
            "Profile identity strings (profile_id, adapter_id, adapter_version) required",
        ));
    }
    for asset in &p.model_assets {
        asset
            .validate_format()
            .map_err(|e| bad("invalid_artifact_ref", e.to_string()))?;
    }

    let mut payload_refs = Vec::new();
    collect_refs(&parsed.payload, &mut payload_refs)?;
    payload_refs.extend(p.model_assets.iter().cloned());
    if payload_refs.iter().any(|r| !grants.contains(r)) {
        return Err(bad(
            "undeclared_artifact",
            "Payload and model references require explicit input_artifacts grants",
        ));
    }

    let refs = parsed.input_artifacts.clone();
    let op = parsed.operation_id.clone();
    let adapter = parsed.execution_profile.adapter_id.clone();
    Ok((parsed, refs, op, adapter))
}

fn validate_event(
    event: &Value,
    id: &str,
    attempt: &str,
    sequence: u64,
) -> Result<Event, ApiError> {
    let bytes = canonical_json_bytes(event).map_err(|_| {
        bad(
            "integrity_failure",
            "Processor event contains invalid JSON numbers",
        )
    })?;
    let parsed: Event = whisperbook_wire::from_slice_strict(&bytes).map_err(|e| {
        bad(
            "integrity_failure",
            format!("Invalid v2 processor event: {e}"),
        )
    })?;

    let (ev_exec, ev_attempt, ev_seq) = match &parsed {
        Event::Progress {
            execution_id,
            attempt_id,
            sequence,
            ..
        }
        | Event::Artifact {
            execution_id,
            attempt_id,
            sequence,
            ..
        }
        | Event::AudioChunk {
            execution_id,
            attempt_id,
            sequence,
            ..
        }
        | Event::Completed {
            execution_id,
            attempt_id,
            sequence,
            ..
        }
        | Event::Failed {
            execution_id,
            attempt_id,
            sequence,
            ..
        }
        | Event::Cancelled {
            execution_id,
            attempt_id,
            sequence,
            ..
        } => (execution_id.as_str(), attempt_id.as_str(), *sequence),
    };

    if ev_exec != id || ev_attempt != attempt || ev_seq != sequence {
        return Err(bad(
            "integrity_failure",
            "Processor event identity or sequence mismatch",
        ));
    }

    match &parsed {
        Event::Artifact { artifact, .. } => {
            artifact
                .validate_format()
                .map_err(|e| bad("integrity_failure", e.to_string()))?;
        }
        Event::AudioChunk {
            audio,
            sample_range,
            channels,
            encoding,
            durability,
            ..
        } => {
            audio
                .validate_format()
                .map_err(|e| bad("integrity_failure", e.to_string()))?;
            if audio.schema_id != "whisperbook.audio_bytes" {
                return Err(bad(
                    "integrity_failure",
                    "Audio chunk must reference whisperbook.audio_bytes",
                ));
            }
            if sample_range.start_frame > sample_range.end_frame
                || sample_range.sample_rate == 0
                || *channels == 0
                || !matches!(
                    encoding,
                    AudioEncoding::Opus | AudioEncoding::PcmS16le | AudioEncoding::Wav
                )
            {
                return Err(bad("integrity_failure", "Invalid audio chunk framing"));
            }
            if *durability != AudioDurability::Committed {
                return Err(bad(
                    "unsupported",
                    "Host publishes only durable committed audio chunks",
                ));
            }
        }
        Event::Failed { error, .. } => {
            if error.message.is_empty() {
                return Err(bad("integrity_failure", "Failed event error message empty"));
            }
        }
        Event::Cancelled { error, .. } => {
            if error.code != whisperbook_wire::ErrorCode::Cancelled || error.message.is_empty() {
                return Err(bad(
                    "integrity_failure",
                    "Cancelled event requires error.code == cancelled",
                ));
            }
        }
        Event::Progress { .. } | Event::Completed { .. } => {}
    }

    Ok(parsed)
}

fn validate_result(
    result: &ExecutionResult,
    request: &Request,
    granted: &HashSet<ArtifactRef>,
    installed_version: Option<&str>,
    module_assets: &[ArtifactRef],
) -> Result<(), ApiError> {
    for dep in &result.input_dependencies {
        dep.validate_format()
            .map_err(|e| bad("integrity_failure", e.to_string()))?;
        if !granted.contains(dep) {
            return Err(bad(
                "integrity_failure",
                "Result claims undeclared input dependency",
            ));
        }
    }
    for out in &result.output_refs {
        out.validate_format()
            .map_err(|e| bad("integrity_failure", e.to_string()))?;
        if module_assets.iter().any(|a| a.sha256 == out.sha256) {
            return Err(bad(
                "integrity_failure",
                "Output references a server-held resident model asset",
            ));
        }
    }
    for list in [
        &result.coverage.source_ranges,
        &result.coverage.missing_ranges,
    ]
    .into_iter()
    .flatten()
    {
        for r in list {
            if r.start > r.end {
                return Err(bad(
                    "integrity_failure",
                    "Coverage ranges must be half-open (start <= end)",
                ));
            }
        }
    }
    for obs in &result.quality_observations {
        if obs.code.is_empty() {
            return Err(bad("integrity_failure", "Quality observation code empty"));
        }
    }
    let prov = &result.implementation_provenance;
    // Contracts v2.0: provenance carries SemanticExecutionProfile (runtime_hints stripped)!
    let expected_semantic = request.execution_profile.to_semantic();
    if prov.execution_profile != expected_semantic
        || prov.adapter_id != request.execution_profile.adapter_id
        || (prov.adapter_version != request.execution_profile.adapter_version
            && installed_version.is_none_or(|v| prov.adapter_version != v))
    {
        return Err(bad(
            "integrity_failure",
            "Result provenance does not match exact requested semantic execution profile",
        ));
    }
    Ok(())
}

fn held_operation<'a>(held: &'a [Value], adapter_id: &str, request: &Value) -> Option<&'a Value> {
    held.iter()
        .find(|m| m["adapter_id"] == adapter_id)
        .and_then(|m| m["description"]["operations"].as_array())
        .and_then(|ops| {
            ops.iter()
                .find(|op| op["operation_id"] == request["operation_id"])
        })
}

fn listed_profile<'a>(operation: Option<&'a Value>, request: &Value) -> Option<&'a Value> {
    let profile = &request["execution_profile"];
    operation
        .and_then(|op| op["profiles"].as_array())
        .and_then(|list| {
            list.iter().find(|p| {
                p["profile_id"] == profile["profile_id"]
                    && p["adapter_version"] == profile["adapter_version"]
            })
        })
}

pub(crate) fn assert_owner(db: &Connection, client: &Client, id: &str) -> Result<String, ApiError> {
    let key = exec_key(&client.client_id, id);
    let book: Option<String> = db
        .query_row(
            "SELECT book FROM executions WHERE id=?1 AND client=?2",
            params![key, client.client_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(internal)?;
    let Some(book) = book else {
        return Err(missing());
    };
    if !client.book_ids.contains(&book) && book_state(db, &client.client_id, &book)?.is_none() {
        return Err(missing());
    }
    Ok(key)
}

pub(crate) fn execution_envelope(
    db: &Connection,
    id: &str,
    cursor: Option<u64>,
    retained: usize,
) -> Result<Value, ApiError> {
    struct ExecutionRow {
        status: String,
        revision: u64,
        attempt: u32,
        fence: u64,
        lease: u64,
        next_sequence: u64,
        attempt_sequence: u64,
        result: Option<String>,
        error: Option<String>,
        request: String,
        owner: String,
    }
    let ExecutionRow {
        status,
        revision,
        attempt,
        fence,
        lease,
        next_sequence,
        attempt_sequence,
        result,
        error,
        request,
        owner,
    } = db
        .query_row(
            "SELECT status, revision, attempt, fence, lease, next_sequence, attempt_next_sequence, result, error, request, client
             FROM executions WHERE id=?1",
            [id],
            |r| {
                Ok(ExecutionRow {
                    status: r.get(0)?,
                    revision: r.get::<_, i64>(1)? as u64,
                    attempt: r.get(2)?,
                    fence: r.get::<_, i64>(3)? as u64,
                    lease: r.get::<_, i64>(4)? as u64,
                    next_sequence: r.get::<_, i64>(5)? as u64,
                    attempt_sequence: r.get::<_, i64>(6)? as u64,
                    result: r.get(7)?,
                    error: r.get(8)?,
                    request: r.get(9)?,
                    owner: r.get(10)?,
                })
            },
        )
        .map_err(internal)?;

    let earliest = next_sequence.saturating_sub(retained as u64);
    let expired = cursor.is_some_and(|c| c < earliest);
    let start = if expired {
        earliest
    } else {
        cursor.unwrap_or(earliest)
    };
    let mut stmt = db
        .prepare("SELECT event FROM events WHERE execution=?1 AND sequence>=?2 ORDER BY sequence")
        .map_err(internal)?;
    let events: Vec<Value> = stmt
        .query_map(params![id, start as i64], |r| r.get::<_, String>(0))
        .map_err(internal)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(internal)?
        .into_iter()
        .map(dbjson)
        .collect();

    let public = public_id(&owner, id);
    let mut snapshot = json!({
        "execution_id": public,
        "request_digest": sha256_hex(request.as_bytes()),
        "state": if status == "worker_lost" { "failed" } else { &status },
        "last_sequence": attempt_sequence as i64 - 1,
        "fence": fence,
        "events": events,
    });
    if attempt > 0 {
        snapshot["attempt_id"] = json!(format!("{public}-attempt-{attempt}"));
    }
    if status == "running" {
        snapshot["lease_expires_at_ms"] = json!(lease * 1000);
    }
    if let Some(r) = result {
        snapshot["result"] = dbjson(r);
    }
    if let Some(e) = error {
        snapshot["error"] = dbjson(e);
    }
    Ok(json!({
        "revision": revision,
        "cursor_expired": expired,
        "next_cursor": next_sequence,
        "snapshot": snapshot,
    }))
}

pub(crate) fn job_attributes(t: &Telemetry, key: &str, request: &Value) -> Attributes {
    let profile = &request["execution_profile"];
    Attributes {
        component: Some(Component::of_adapter(
            profile["adapter_id"].as_str().unwrap_or(""),
        )),
        operation_id: request["operation_id"].as_str().and_then(OperationId::new),
        adapter_version: profile["adapter_version"].as_str().and_then(Version::new),
        job_hash: Some(t.hash(key)),
        ..Default::default()
    }
}

impl Host {
    // -------------------------------------------------------------------------
    // Live Event Bus & Cooperative Cancellation Registry
    // -------------------------------------------------------------------------

    pub(crate) fn subscribe_events(&self, key: &str) -> broadcast::Receiver<u64> {
        let mut bus = self.inner.event_bus.lock().unwrap();
        bus.entry(key.to_owned())
            .or_insert_with(|| broadcast::channel(64).0)
            .subscribe()
    }

    pub(crate) fn notify_event(&self, key: &str, next_seq: u64) {
        let mut bus = self.inner.event_bus.lock().unwrap();
        if let Some(tx) = bus.get(key)
            && tx.send(next_seq).is_err()
        {
            bus.remove(key);
        }
    }

    fn register_cancel(&self, key: &str) -> CancellationToken {
        let token = CancellationToken::new();
        self.inner
            .active_cancels
            .lock()
            .unwrap()
            .insert(key.to_owned(), token.clone());
        token
    }

    pub(crate) fn cancel_active(&self, key: &str) {
        if let Some(token) = self.inner.active_cancels.lock().unwrap().get(key) {
            token.cancel();
        }
    }

    fn clear_cancel(&self, key: &str, token: &CancellationToken) {
        let mut map = self.inner.active_cancels.lock().unwrap();
        if map
            .get(key)
            .is_some_and(|t| t.is_cancelled() == token.is_cancelled())
        {
            // Only remove if it's still the current attempt's entry
            map.remove(key);
        }
    }

    // -------------------------------------------------------------------------
    // Book & Scope Helpers
    // -------------------------------------------------------------------------

    pub(crate) async fn book_scope(&self, client: &Client, book: &str) -> Result<(), ApiError> {
        if book.is_empty() {
            return Err(forbidden());
        }
        if client.book_ids.iter().any(|b| b == book) {
            return Ok(());
        }
        let host = self.clone();
        let client = client.clone();
        let book = book.to_owned();
        self.with_db_async(move |db| host.book_scope_db(db, &client, &book))
            .await
    }

    pub(crate) fn book_scope_db(
        &self,
        db: &Connection,
        client: &Client,
        book: &str,
    ) -> Result<(), ApiError> {
        if book.is_empty() {
            return Err(forbidden());
        }
        if client.book_ids.iter().any(|b| b == book) {
            return Ok(());
        }
        match book_state(db, &client.client_id, book)?.as_deref() {
            Some("active") => Ok(()),
            Some(_) => Err(book_deleting()),
            None => Err(forbidden()),
        }
    }

    fn require_client_books(&self) -> Result<(), ApiError> {
        if self.inner.config.client_books {
            return Ok(());
        }
        Err(ApiError {
            status: StatusCode::FORBIDDEN,
            code: "client_books_disabled",
            message: "This host does not let clients create books".into(),
            retryable: false,
        })
    }

    pub(crate) async fn create_book_for(
        &self,
        client: &Client,
        book: &str,
    ) -> Result<Value, ApiError> {
        self.require_client_books()?;
        if !valid_book_id(book) {
            return Err(bad(
                "invalid_book_id",
                "book_id must be 1..128 characters from [A-Za-z0-9._:-]",
            ));
        }
        if client.book_ids.iter().any(|b| b == book) {
            return Ok(json!({"book_id": book, "state": "active"}));
        }
        let max_books = self.inner.config.max_books_per_client;
        let client_id = client.client_id.clone();
        let book_id = book.to_owned();
        self.with_db_async(move |db| {
            let tx = db.transaction().map_err(internal)?;
            match book_state(&tx, &client_id, &book_id)?.as_deref() {
                Some("active") => {}
                Some(_) => return Err(book_deleting()),
                None => {
                    let owned: usize = tx
                        .query_row(
                            "SELECT COUNT(*) FROM client_books WHERE client=?1",
                            [&client_id],
                            |r| Ok(r.get::<_, i64>(0)? as usize),
                        )
                        .map_err(internal)?;
                    if owned >= max_books {
                        return Err(conflict(
                            "book_limit",
                            "This client already has the maximum number of books allowed",
                        ));
                    }
                    tx.execute(
                        "INSERT INTO client_books(client, book, state, created) VALUES(?1, ?2, 'active', ?3)",
                        params![client_id, book_id, now_secs() as i64],
                    )
                    .map_err(internal)?;
                }
            }
            tx.commit().map_err(internal)?;
            Ok(json!({"book_id": book_id, "state": "active"}))
        })
        .await
    }

    pub(crate) async fn delete_book_for(
        &self,
        client: &Client,
        book: &str,
    ) -> Result<Value, ApiError> {
        self.require_client_books()?;
        if client.book_ids.iter().any(|b| b == book) {
            return Err(forbidden());
        }
        let retained = self.inner.config.retained_events;
        let client_id = client.client_id.clone();
        let book_id = book.to_owned();
        let (existed, running_keys, cancelled_keys): (bool, Vec<String>, Vec<String>) = self
            .with_db_async(move |db| {
                let tx = db.transaction().map_err(internal)?;
                if book_state(&tx, &client_id, &book_id)?.is_none() {
                    return Ok((false, Vec::new(), Vec::new()));
                }
                let running: Vec<String> = {
                    let mut stmt = tx
                        .prepare(
                            "SELECT id FROM executions WHERE client=?1 AND book=?2 AND status='running'",
                        )
                        .map_err(internal)?;
                    stmt.query_map(params![client_id, book_id], |r| r.get(0))
                        .map_err(internal)?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(internal)?
                };
                let cancelled = begin_deleting_book(&tx, &client_id, &book_id, retained)?;
                tx.commit().map_err(internal)?;
                Ok((true, running, cancelled))
            })
            .await?;

        if !existed {
            return Ok(json!({"book_id": book, "state": "deleted"}));
        }
        for key in &cancelled_keys {
            self.notify_event(key, u64::MAX);
        }
        for key in &running_keys {
            self.cancel_active(key);
        }
        if running_keys.is_empty() {
            // Can settle immediately asynchronously; trigger GC sweep and settle cleanly.
            let _ = self.run_gc_sweep(now_secs()).await;
        } else {
            self.trigger_gc();
        }
        let client_id = client.client_id.clone();
        let book_id = book.to_owned();
        let still_present = self
            .with_db_async(move |db| Ok(book_state(db, &client_id, &book_id)?.is_some()))
            .await?;
        Ok(json!({
            "book_id": book,
            "state": if still_present { "deleting" } else { "deleted" },
        }))
    }

    // -------------------------------------------------------------------------
    // Capabilities, Profiles & Resident Assets
    // -------------------------------------------------------------------------

    fn resident(&self, adapter_id: &str, r: &ArtifactRef) -> bool {
        self.inner
            .config
            .modules
            .iter()
            .any(|m| m.adapter_id == adapter_id && m.resident_assets.contains(r))
    }

    fn resident_model_assets(&self, request: &Value) -> Result<HashSet<ArtifactRef>, ApiError> {
        let adapter = request["execution_profile"]["adapter_id"]
            .as_str()
            .unwrap_or("");
        let mut assets = Vec::new();
        collect_refs(&request["execution_profile"]["model_assets"], &mut assets)?;
        Ok(assets
            .into_iter()
            .filter(|r| self.resident(adapter, r))
            .collect())
    }

    fn module_resident_assets(&self, request: &Value) -> Vec<ArtifactRef> {
        let adapter = request["execution_profile"]["adapter_id"]
            .as_str()
            .unwrap_or("");
        self.inner
            .config
            .modules
            .iter()
            .find(|m| m.adapter_id == adapter)
            .map(|m| m.resident_assets.clone())
            .unwrap_or_default()
    }

    fn check_adapter_version(&self, request: &Value, module: &Module) -> Result<(), ApiError> {
        let profile = &request["execution_profile"];
        if profile["adapter_version"] == module.adapter_version.as_str() {
            return Ok(());
        }
        let held = self.inner.capabilities.lock().unwrap();
        let operation = held_operation(&held, &module.adapter_id, request);
        if listed_profile(operation, request).is_some() {
            return Ok(());
        }
        Err(bad(
            "unsupported_profile",
            format!(
                "Adapter version {} of profile {} is neither installed {} {} nor listed by its describe for {}",
                profile["adapter_version"].as_str().unwrap_or(""),
                profile["profile_id"].as_str().unwrap_or(""),
                module.adapter_id,
                module.adapter_version,
                request["operation_id"].as_str().unwrap_or(""),
            ),
        ))
    }

    fn check_required_features(&self, request: &Value, module: &Module) -> Result<(), ApiError> {
        let Some(required) = request["required_features"].as_array() else {
            return Ok(());
        };
        if required.is_empty() {
            return Ok(());
        }
        let held = self.inner.capabilities.lock().unwrap();
        let operation = held_operation(&held, &module.adapter_id, request);
        let entry = listed_profile(operation, request);
        let lists = |node: Option<&Value>, feature: &str| {
            node.and_then(|n| n["features"].as_array())
                .is_some_and(|l| l.iter().any(|f| f == feature))
        };
        for feature in required.iter().filter_map(Value::as_str) {
            let on_entry = lists(entry, feature);
            let entry_withdraws = entry.is_some_and(|e| e["features"].is_array()) && !on_entry;
            let honoured =
                entry.is_some() && !entry_withdraws && (on_entry || lists(operation, feature));
            if !honoured {
                return Err(bad(
                    "unsupported",
                    format!(
                        "Required feature {feature} is not advertised by {} for this operation and profile",
                        module.adapter_id
                    ),
                ));
            }
        }
        Ok(())
    }

    fn check_module_unchanged(&self, module: &Module) -> Result<(), ApiError> {
        let files = self.inner.module_files.get(&module.adapter_id);
        for (path, identity) in files.into_iter().flatten() {
            if file_identity(path).ok().as_ref() != Some(identity) {
                let message = format!(
                    "{}: {} changed since the server started; restart the server so every worker runs one version",
                    module.adapter_id,
                    path.display()
                );
                eprintln!("{message}");
                return Err(ApiError {
                    status: StatusCode::SERVICE_UNAVAILABLE,
                    code: "unavailable",
                    message,
                    retryable: true,
                });
            }
        }
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Execution Submission, Observation, Control & Deletion
    // -------------------------------------------------------------------------

    pub(crate) async fn submit_for(
        &self,
        client: &Client,
        req: SubmitRequest,
    ) -> Result<Value, ApiError> {
        self.book_scope(client, &req.book_id).await?;
        if req.execution_id.is_empty() || req.execution_id.len() > 256 {
            return Err(bad(
                "invalid_execution_id",
                "execution_id length must be 1..256",
            ));
        }
        let (_parsed, refs, operation, adapter) = validate_request(&req.request)?;
        let module = self
            .inner
            .config
            .modules
            .iter()
            .find(|m| m.adapter_id == adapter && m.operations.contains(&operation))
            .ok_or_else(|| {
                bad(
                    "unsupported",
                    "No configured adapter implements the requested operation",
                )
            })?
            .clone();
        self.check_adapter_version(&req.request, &module)?;
        self.check_required_features(&req.request, &module)?;

        let canonical_str =
            String::from_utf8(canonical_json_bytes(&req.request)?).map_err(internal)?;
        let key = exec_key(&client.client_id, &req.execution_id);
        let resident = self.resident_model_assets(&req.request)?;
        let granted: HashSet<ArtifactRef> = refs.iter().cloned().collect();

        // Validate stored bytes & transitive JSON dependencies OUTSIDE SQLite lock!
        let host_io_check = self.clone();
        let refs_check = refs.clone();
        let resident_check = resident.clone();
        let granted_check = granted.clone();
        tokio::task::spawn_blocking(move || -> Result<(), ApiError> {
            for reference in &refs_check {
                if resident_check.contains(reference) {
                    continue;
                }
                host_io_check.validate_stored(reference)?;
                if reference.media_type == "application/json"
                    || reference.media_type.ends_with("+json")
                {
                    let bytes =
                        fs::read(host_io_check.object_path(&reference.sha256)).map_err(internal)?;
                    let v: Value = serde_json::from_slice(&bytes).map_err(internal)?;
                    let mut nested = Vec::new();
                    collect_refs(&v, &mut nested)?;
                    if nested.iter().any(|r| !granted_check.contains(r)) {
                        return Err(bad(
                            "undeclared_artifact",
                            "Transitive artifact dependencies require explicit grants",
                        ));
                    }
                }
            }
            Ok(())
        })
        .await
        .map_err(internal)??;

        let host_db = self.clone();
        let client_db = client.clone();
        let book_id = req.book_id.clone();
        let key_db = key.clone();
        let adapter_db = adapter.clone();
        let req_val = req.request.clone();
        let retained = self.inner.config.retained_events;

        let (envelope, created_new) = self
            .with_db_async(move |db| {
                let tx = db.transaction().map_err(internal)?;
                host_db.book_scope_db(&tx, &client_db, &book_id)?;

                let existing: Option<(String, String, String)> = tx
                    .query_row(
                        "SELECT client, book, request FROM executions WHERE id=?1",
                        [&key_db],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()
                    .map_err(internal)?;
                if let Some((owner, book, old)) = existing {
                    if owner != client_db.client_id || book != book_id {
                        return Err(forbidden());
                    }
                    if old != canonical_str {
                        return Err(conflict(
                            "execution_conflict",
                            "execution_id is already bound to a different immutable request",
                        ));
                    }
                    return Ok((execution_envelope(&tx, &key_db, None, retained)?, false));
                }

                for reference in &refs {
                    if resident.contains(reference) {
                        continue;
                    }
                    let stored: Option<String> = tx
                        .query_row(
                            "SELECT a.reference FROM artifacts a
                             JOIN grants g ON a.hash = g.hash
                             WHERE g.client=?1 AND g.book=?2 AND a.hash=?3",
                            params![client_db.client_id, book_id, reference.sha256],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(internal)?;
                    let Some(stored) = stored else {
                        return Err(forbidden());
                    };
                    if serde_json::from_str::<ArtifactRef>(&stored).map_err(internal)? != *reference
                    {
                        return Err(bad(
                            "artifact_reference_mismatch",
                            "Grant requires the complete reference tuple",
                        ));
                    }
                }

                tx.execute(
                    "INSERT INTO executions(id, client, book, adapter_id, request, status)
                     VALUES(?1, ?2, ?3, ?4, ?5, 'queued')",
                    params![
                        key_db,
                        client_db.client_id,
                        book_id,
                        adapter_db,
                        canonical_str
                    ],
                )
                .map_err(internal)?;
                for reference in &refs {
                    tx.execute(
                        "INSERT OR IGNORE INTO execution_artifacts(execution, hash) VALUES(?1, ?2)",
                        params![key_db, reference.sha256],
                    )
                    .map_err(internal)?;
                }
                let envelope = execution_envelope(&tx, &key_db, None, retained)?;
                tx.commit().map_err(internal)?;
                Ok((envelope, true))
            })
            .await?;

        if created_new {
            self.inner.work_notify.notify_waiters();
            if let Some(t) = &self.inner.telemetry {
                let attributes = job_attributes(t, &key, &req_val);
                t.record(Record::log(Name::JobSubmitted, Severity::Info, attributes));
            }
        }
        Ok(envelope)
    }

    pub(crate) async fn snapshot_for(&self, client: &Client, id: &str) -> Result<Value, ApiError> {
        let client = client.clone();
        let id = id.to_owned();
        let retained = self.inner.config.retained_events;
        self.with_db_async(move |db| {
            let key = assert_owner(db, &client, &id)?;
            execution_envelope(db, &key, None, retained)
        })
        .await
    }

    /// Observe execution events with optional long-poll (`wait_ms > 0`).
    pub(crate) async fn observe_for(
        &self,
        client: &Client,
        id: &str,
        cursor: Option<u64>,
        wait_ms: u64,
    ) -> Result<Value, ApiError> {
        let key = exec_key(&client.client_id, id);
        let mut rx = if wait_ms > 0 {
            Some(self.subscribe_events(&key))
        } else {
            None
        };

        let read_once = || {
            let client = client.clone();
            let id = id.to_owned();
            let retained = self.inner.config.retained_events;
            self.with_db_async(move |db| {
                let key = assert_owner(db, &client, &id)?;
                execution_envelope(db, &key, cursor, retained)
            })
        };

        let first = read_once().await?;
        let wait_ms = wait_ms.min(30_000);
        if wait_ms == 0 {
            return Ok(first);
        }

        let has_events = first["snapshot"]["events"]
            .as_array()
            .is_some_and(|a| !a.is_empty());
        let state = first["snapshot"]["state"].as_str().unwrap_or("");
        let is_terminal = matches!(state, "completed" | "failed" | "cancelled");
        if has_events || is_terminal || first["cursor_expired"] == true {
            return Ok(first);
        }

        if let Some(ref mut rx) = rx {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(wait_ms);
            loop {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, rx.recv()).await {
                    Ok(Ok(_)) | Ok(Err(broadcast::error::RecvError::Lagged(_))) => {
                        let next = read_once().await?;
                        let has_now = next["snapshot"]["events"]
                            .as_array()
                            .is_some_and(|a| !a.is_empty());
                        let state_now = next["snapshot"]["state"].as_str().unwrap_or("");
                        if has_now || matches!(state_now, "completed" | "failed" | "cancelled") {
                            return Ok(next);
                        }
                    }
                    Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => break,
                }
            }
        }
        read_once().await
    }

    pub(crate) async fn cancel_shorthand_for(
        &self,
        client: &Client,
        id: &str,
        body: Option<CancelShorthand>,
    ) -> Result<Value, ApiError> {
        let opts = body.unwrap_or_default();
        let (cmd_id, expected_rev) = match (opts.command_id, opts.expected_revision) {
            (Some(cid), Some(rev)) => (cid, rev),
            (cid_opt, rev_opt) => {
                let snap = self.snapshot_for(client, id).await?;
                let current_rev = snap["revision"].as_u64().unwrap_or(0);
                (
                    cid_opt.unwrap_or_else(|| format!("cancel-{}", uuid::Uuid::new_v4().simple())),
                    rev_opt.unwrap_or(current_rev),
                )
            }
        };
        self.control_for(
            client,
            id,
            ControlRequest {
                command_id: cmd_id,
                expected_revision: expected_rev,
                action: "cancel".into(),
            },
        )
        .await
    }

    pub(crate) async fn control_for(
        &self,
        client: &Client,
        public: &str,
        request: ControlRequest,
    ) -> Result<Value, ApiError> {
        if request.command_id.is_empty() {
            return Err(bad("invalid_command", "command_id required"));
        }
        let canonical = String::from_utf8(canonical_json_bytes(&json!({
            "expected_revision": request.expected_revision,
            "action": request.action,
        }))?)
        .map_err(internal)?;

        let host_db = self.clone();
        let client_db = client.clone();
        let public_db = public.to_owned();
        let action = request.action.clone();
        let retained = self.inner.config.retained_events;
        let max_attempts = self.inner.config.max_attempts;

        let (response, key, applied_action, next_seq): (Value, String, Option<String>, u64) = self
            .with_db_async(move |db| {
                let tx = db.transaction().map_err(internal)?;
                let key = assert_owner(&tx, &client_db, &public_db)?;
                let id = key.as_str();

                let prior: Option<(String, String)> = tx
                    .query_row(
                        "SELECT request, response FROM commands WHERE execution=?1 AND command_id=?2",
                        params![id, request.command_id],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(internal)?;
                if let Some((prior, resp)) = prior {
                    if prior != canonical {
                        return Err(conflict(
                            "command_conflict",
                            "command_id already bound to different control",
                        ));
                    }
                    return Ok((dbjson(resp), key, None, 0));
                }

                let (status, revision, attempt): (String, u64, u32) = tx
                    .query_row(
                        "SELECT status, revision, attempt FROM executions WHERE id=?1",
                        [id],
                        |r| Ok((r.get(0)?, r.get::<_, i64>(1)? as u64, r.get(2)?)),
                    )
                    .map_err(internal)?;
                if request.expected_revision != revision {
                    return Err(conflict(
                        "revision_conflict",
                        "Expected revision is stale; observe current snapshot",
                    ));
                }

                let mut new_seq = 0u64;
                match action.as_str() {
                    "cancel" => {
                        if status != "queued" && status != "running" {
                            return Err(conflict(
                                "terminal_execution",
                                "Only queued/running executions can be cancelled",
                            ));
                        }
                        let error = json!({
                            "code": "cancelled",
                            "message": "Cancelled by owner",
                            "retryable": false,
                        });
                        tx.execute(
                            "UPDATE executions SET status='cancelled', revision=revision+1, fence=fence+1, lease=0, error=?1 WHERE id=?2",
                            params![error.to_string(), id],
                        )
                        .map_err(internal)?;
                        new_seq = append_event(
                            &tx,
                            id,
                            json!({
                                "execution_id": public_db,
                                "attempt_id": format!("{public_db}-attempt-{}", attempt.max(1)),
                                "type": "cancelled",
                                "error": error,
                            }),
                            retained,
                        )?;
                    }
                    "retry" => {
                        let book: String = tx
                            .query_row("SELECT book FROM executions WHERE id=?1", [id], |r| {
                                r.get(0)
                            })
                            .map_err(internal)?;
                        host_db.book_scope_db(&tx, &client_db, &book)?;
                        if status != "worker_lost" && status != "failed" {
                            return Err(conflict(
                                "retry_not_allowed",
                                "Only failed/worker_lost executions may be retried explicitly",
                            ));
                        }
                        let error: Option<String> = tx
                            .query_row("SELECT error FROM executions WHERE id=?1", [id], |r| {
                                r.get(0)
                            })
                            .map_err(internal)?;
                        if !error.map(dbjson).is_some_and(|e| e["retryable"] == true) {
                            return Err(conflict("retry_not_allowed", "Failure is not retryable"));
                        }
                        if attempt >= max_attempts {
                            return Err(conflict(
                                "attempt_limit",
                                "Configured attempt limit reached",
                            ));
                        }
                        tx.execute(
                            "UPDATE executions SET status='queued', revision=revision+1, result=NULL, error=NULL, lease=0 WHERE id=?1",
                            [id],
                        )
                        .map_err(internal)?;
                        if let Some(t) = &host_db.inner.telemetry {
                            let job: String = tx
                                .query_row(
                                    "SELECT request FROM executions WHERE id=?1",
                                    [id],
                                    |r| r.get(0),
                                )
                                .map_err(internal)?;
                            let attributes = job_attributes(t, id, &dbjson(job));
                            t.record(Record::log(Name::JobRetried, Severity::Info, attributes));
                        }
                    }
                    _ => {
                        return Err(bad(
                            "unsupported_control",
                            "Supported controls are cancel and retry",
                        ));
                    }
                }

                let response = execution_envelope(&tx, id, None, retained)?;
                tx.execute(
                    "INSERT INTO commands(execution, command_id, request, response) VALUES(?1, ?2, ?3, ?4)",
                    params![id, request.command_id, canonical, response.to_string()],
                )
                .map_err(internal)?;
                tx.commit().map_err(internal)?;
                Ok((response, key, Some(action), new_seq))
            })
            .await?;

        match applied_action.as_deref() {
            Some("cancel") => {
                self.cancel_active(&key);
                self.notify_event(&key, next_seq);
                self.trigger_gc();
            }
            Some("retry") => {
                self.inner.work_notify.notify_waiters();
            }
            _ => {}
        }
        Ok(response)
    }

    pub(crate) async fn delete_execution_for(
        &self,
        client: &Client,
        id: &str,
    ) -> Result<Value, ApiError> {
        let client = client.clone();
        let id_owned = id.to_owned();
        let grace = self.inner.config.upload_grace_seconds;
        self.with_db_async(move |db| {
            let key = assert_owner(db, &client, &id_owned)?;
            let finished: bool = db
                .query_row(
                    &format!("SELECT status IN {FINISHED_SQL} FROM executions WHERE id=?1"),
                    [&key],
                    |r| r.get(0),
                )
                .map_err(internal)?;
            if !finished {
                return Err(conflict(
                    "execution_active",
                    "A queued or running execution cannot be deleted; cancel it first",
                ));
            }
            let tx = db.transaction().map_err(internal)?;
            forget_executions(&tx, &[key])?;
            release_unused(&tx, now_secs().saturating_sub(grace))?;
            tx.commit().map_err(internal)?;
            Ok(())
        })
        .await?;

        // Asynchronous GC sweeps orphaned files outside the HTTP request path!
        self.trigger_gc();
        Ok(json!({"execution_id": id, "state": "deleted"}))
    }

    // -------------------------------------------------------------------------
    // Startup Recovery, Background Loops & Seat-Aware Event-Driven Scheduler
    // -------------------------------------------------------------------------

    pub(crate) fn recover(&self) -> Result<(), ApiError> {
        self.with_db(|db| {
            let tx = db.transaction().map_err(internal)?;
            let ids: Vec<(String, u32, String)> = {
                let mut stmt = tx
                    .prepare("SELECT id, attempt, client FROM executions WHERE status='running'")
                    .map_err(internal)?;
                stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .map_err(internal)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(internal)?
            };
            for (id, attempt, owner) in ids {
                let public = public_id(&owner, &id).to_string();
                let error = json!({
                    "code": "unavailable",
                    "message": "Worker lost: host restarted while attempt was running; explicit retry required",
                    "retryable": true,
                });
                tx.execute(
                    "UPDATE executions SET status='worker_lost', revision=revision+1, fence=fence+1, lease=0, error=?1 WHERE id=?2",
                    params![error.to_string(), id],
                )
                .map_err(internal)?;
                append_event(
                    &tx,
                    &id,
                    json!({
                        "execution_id": public,
                        "attempt_id": format!("{public}-attempt-{attempt}"),
                        "type": "failed",
                        "error": error,
                    }),
                    self.inner.config.retained_events,
                )?;
            }
            tx.commit().map_err(internal)
        })
    }

    /// Reap warm idle library workers older than the configured `idle_timeout_seconds`.
    #[doc(hidden)]
    pub fn reap_idle_workers(&self) -> usize {
        let timeout = *self.inner.idle_timeout.lock().unwrap();
        if timeout.is_zero() {
            return 0;
        }
        let mut total = 0;
        for pool in self.inner.pools.values() {
            total += pool.reap_idle(timeout);
        }
        total
    }

    /// Count warm idle library worker subprocesses across all pools (for healthz & tests).
    #[doc(hidden)]
    pub fn warm_idle_workers(&self) -> usize {
        self.inner.pools.values().map(|p| p.warm_idle_count()).sum()
    }

    /// Override processor wall limit (for tests).
    #[doc(hidden)]
    pub fn set_wall_limit(&self, limit: Duration) {
        *self.inner.wall_limit.lock().unwrap() = limit;
    }

    /// Override idle worker timeout (for tests).
    #[doc(hidden)]
    pub fn set_idle_timeout(&self, timeout: Duration) {
        *self.inner.idle_timeout.lock().unwrap() = timeout;
    }

    /// Run retention + deleting-book + orphaned-file GC sweep as of timestamp `at` (for tests).
    #[doc(hidden)]
    pub async fn settle_retention_at(&self, at: u64) {
        if let Err(e) = self.run_gc_sweep(at).await {
            eprintln!("retention sweep failed: {e}");
        }
    }

    fn wall_limit(&self) -> Duration {
        *self.inner.wall_limit.lock().unwrap()
    }

    /// Starts the event-driven worker tasks, async GC task, idle worker reaper, and optional telemetry flusher.
    pub fn start_workers(&self) -> Vec<tokio::task::JoinHandle<()>> {
        let mut handles = Vec::new();

        // 1. Event-driven workers (ZERO 50ms idle polling!)
        for _ in 0..self.inner.config.workers {
            let host = self.clone();
            handles.push(tokio::spawn(async move {
                loop {
                    let claim = {
                        // Register wakeup BEFORE checking DB, and drop it BEFORE running any claimed job
                        // so busy workers NEVER steal notifications from idle workers!
                        let notified = host.inner.work_notify.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();

                        match host.claim_next().await {
                            Ok(Some(claim)) => Some(claim),
                            Ok(None) => {
                                tokio::select! {
                                    _ = notified => {}
                                    _ = tokio::time::sleep(WORKER_IDLE_FALLBACK) => {}
                                }
                                None
                            }
                            Err(e) => {
                                eprintln!("worker ledger error: {e}");
                                tokio::time::sleep(Duration::from_secs(1)).await;
                                None
                            }
                        }
                    };
                    if let Some(claim) = claim {
                        host.run_claim(claim).await;
                    }
                }
            }));
        }

        // 2. Async background GC & deleting-book sweeper
        {
            let host = self.clone();
            handles.push(tokio::spawn(async move {
                let mut last_retention = Instant::now();
                loop {
                    let gc_wait = host.inner.gc_notify.notified();
                    tokio::select! {
                        _ = gc_wait => {
                            let _ = host.run_gc_sweep(now_secs()).await;
                        }
                        _ = tokio::time::sleep(SWEEP_INTERVAL) => {
                            if last_retention.elapsed() >= RETENTION_INTERVAL {
                                last_retention = Instant::now();
                            }
                            let _ = host.run_gc_sweep(now_secs()).await;
                        }
                    }
                }
            }));
        }

        // 3. Idle warm-worker reaper (frees multi-GB model RAM after `idle_timeout_seconds`)
        if !self.inner.pools.is_empty() {
            let host = self.clone();
            handles.push(tokio::spawn(async move {
                loop {
                    let timeout = *host.inner.idle_timeout.lock().unwrap();
                    let sleep_for = if timeout.is_zero() {
                        Duration::from_secs(30)
                    } else {
                        (timeout / 4).clamp(Duration::from_millis(200), Duration::from_secs(30))
                    };
                    tokio::time::sleep(sleep_for).await;
                    let reaped = host.reap_idle_workers();
                    if reaped > 0 {
                        eprintln!("reaped {reaped} idle warm library worker(s)");
                    }
                }
            }));
        }

        // 4. Optional telemetry exporter
        if let Some(interval) = self.inner.telemetry.as_ref().map(|t| t.interval) {
            let host = self.clone();
            handles.push(tokio::spawn(async move {
                let mut tick = tokio::time::interval(interval);
                loop {
                    tick.tick().await;
                    host.flush_telemetry().await;
                }
            }));
        }

        handles
    }

    /// Seat-aware job claim: atomically skips queued jobs whose `library` adapter already has
    /// `max_workers` running executions (or 0 free pool seats) inside the `IMMEDIATE` transaction,
    /// eliminating any race window so fast adapters NEVER starve behind a saturated adapter!
    async fn claim_next(&self) -> Result<Option<Claim>, ApiError> {
        let mut saturated_pool: HashSet<String> = self
            .inner
            .pools
            .iter()
            .filter(|(_, pool)| pool.available_seats() == 0)
            .map(|(id, _)| id.clone())
            .collect();
        let library_limits: HashMap<String, i64> = self
            .inner
            .config
            .modules
            .iter()
            .filter(|m| m.kind == ModuleKind::Library)
            .map(|m| (m.adapter_id.clone(), m.max_workers as i64))
            .collect();
        let lease_secs = self.inner.config.lease_seconds;

        self.with_db_async(move |db| {
            let tx = db
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(internal)?;

            if !library_limits.is_empty() {
                let mut stmt = tx
                    .prepare(
                        "SELECT adapter_id, COUNT(*) FROM executions WHERE status='running' GROUP BY adapter_id",
                    )
                    .map_err(internal)?;
                let counts = stmt
                    .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
                    .map_err(internal)?;
                for row in counts {
                    let (adapter_id, running) = row.map_err(internal)?;
                    if library_limits
                        .get(&adapter_id)
                        .is_some_and(|&limit| running >= limit)
                    {
                        saturated_pool.insert(adapter_id);
                    }
                }
            }
            let saturated: Vec<String> = saturated_pool.into_iter().collect();
            let row: Option<(String, String, String, String, u32, u64)> = if saturated.is_empty() {
                tx.query_row(
                    "SELECT id, client, book, request, attempt, fence
                     FROM executions
                     WHERE status='queued'
                     ORDER BY rowid LIMIT 1",
                    [],
                    |r| {
                        Ok((
                            r.get(0)?,
                            r.get(1)?,
                            r.get(2)?,
                            r.get(3)?,
                            r.get(4)?,
                            r.get::<_, i64>(5)? as u64,
                        ))
                    },
                )
                .optional()
                .map_err(internal)?
            } else {
                let placeholders: String = (1..=saturated.len())
                    .map(|i| format!("?{i}"))
                    .collect::<Vec<_>>()
                    .join(",");
                let sql = format!(
                    "SELECT id, client, book, request, attempt, fence
                     FROM executions
                     WHERE status='queued' AND adapter_id NOT IN ({placeholders})
                     ORDER BY rowid LIMIT 1"
                );
                let mut stmt = tx.prepare(&sql).map_err(internal)?;
                let mut rows = stmt
                    .query(rusqlite::params_from_iter(saturated.iter()))
                    .map_err(internal)?;
                if let Some(r) = rows.next().map_err(internal)? {
                    Some((
                        r.get(0).map_err(internal)?,
                        r.get(1).map_err(internal)?,
                        r.get(2).map_err(internal)?,
                        r.get(3).map_err(internal)?,
                        r.get(4).map_err(internal)?,
                        r.get::<_, i64>(5).map_err(internal)? as u64,
                    ))
                } else {
                    None
                }
            };

            let Some((id, client, book, request, attempt, fence)) = row else {
                return Ok(None);
            };
            let attempt = attempt + 1;
            let drawn: u64 = tx
                .query_row(
                    "SELECT COALESCE((SELECT CAST(value AS INTEGER) FROM metadata WHERE key='fence_counter'), 0)",
                    [],
                    |r| Ok(r.get::<_, i64>(0)? as u64),
                )
                .map_err(internal)?;
            let highest: u64 = tx
                .query_row("SELECT COALESCE(MAX(fence), 0) FROM executions", [], |r| {
                    Ok(r.get::<_, i64>(0)? as u64)
                })
                .map_err(internal)?;
            let fence = drawn.max(highest).max(fence) + 1;
            tx.execute(
                "INSERT OR REPLACE INTO metadata(key, value) VALUES('fence_counter', ?1)",
                [fence.to_string()],
            )
            .map_err(internal)?;
            tx.execute(
                "UPDATE executions
                 SET status='running', revision=revision+1, attempt_next_sequence=0, attempt=?1, fence=?2, lease=?3
                 WHERE id=?4",
                params![attempt, fence as i64, (now_secs() + lease_secs) as i64, id],
            )
            .map_err(internal)?;
            tx.commit().map_err(internal)?;
            Ok(Some(Claim {
                id,
                client,
                book,
                request: dbjson(request),
                attempt,
                fence,
            }))
        })
        .await
    }

    async fn renew(&self, id: &str, fence: u64) -> Result<bool, ApiError> {
        let id = id.to_owned();
        let lease_secs = self.inner.config.lease_seconds;
        self.with_db_async(move |db| {
            let now = now_secs();
            Ok(db
                .execute(
                    "UPDATE executions SET lease=?1 WHERE id=?2 AND fence=?3 AND status='running' AND lease>?4",
                    params![(now + lease_secs) as i64, id, fence as i64, now as i64],
                )
                .map_err(internal)?
                == 1)
        })
        .await
    }

    async fn fail_attempt(
        &self,
        id: &str,
        fence: u64,
        code: &str,
        message: &str,
        retryable: bool,
    ) -> Result<(), ApiError> {
        let id_owned = id.to_owned();
        let code_owned = code.to_owned();
        let msg_owned = message.to_owned();
        let retained = self.inner.config.retained_events;

        let seq_opt: Option<u64> = self
            .with_db_async(move |db| {
                let tx = db.transaction().map_err(internal)?;
                let attempt: Option<(u32, String)> = tx
                    .query_row(
                        "SELECT attempt, client FROM executions WHERE id=?1 AND fence=?2 AND status='running'",
                        params![id_owned, fence as i64],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(internal)?;
                let Some((attempt, owner)) = attempt else {
                    return Ok(None);
                };
                let error = json!({
                    "code": portable_error(&code_owned),
                    "message": msg_owned,
                    "retryable": retryable,
                });
                tx.execute(
                    "UPDATE executions SET status=?1, revision=revision+1, error=?2, lease=0 WHERE id=?3",
                    params![
                        if code_owned == "worker_lost" {
                            "worker_lost"
                        } else {
                            "failed"
                        },
                        error.to_string(),
                        id_owned
                    ],
                )
                .map_err(internal)?;
                let public = public_id(&owner, &id_owned);
                let seq = append_event(
                    &tx,
                    &id_owned,
                    json!({
                        "execution_id": public,
                        "attempt_id": format!("{public}-attempt-{attempt}"),
                        "type": "failed",
                        "error": error,
                    }),
                    retained,
                )?;
                tx.commit().map_err(internal)?;
                Ok(Some(seq))
            })
            .await?;

        if let Some(seq) = seq_opt {
            self.notify_event(id, seq);
        }
        self.trigger_gc();
        Ok(())
    }

    async fn run_claim(&self, claim: Claim) {
        let id = claim.id.clone();
        let fence = claim.fence;
        let request = claim.request.clone();
        let attempt = claim.attempt;
        let started = Instant::now();
        let cancel = self.register_cancel(&id);

        if let Err(error) = self.execute(claim, cancel.clone()).await {
            let code = portable_error(error.code);
            let _ = self
                .fail_attempt(&id, fence, code, &error.message, code == "unavailable")
                .await;
        }
        self.clear_cancel(&id, &cancel);
        // Wake idle workers in case queued jobs for this adapter were waiting for a seat.
        self.inner.work_notify.notify_waiters();
        self.record_finish(&id, &request, attempt, started.elapsed())
            .await;
    }

    async fn record_finish(&self, key: &str, request: &Value, attempt: u32, elapsed: Duration) {
        let Some(t) = &self.inner.telemetry else {
            return;
        };
        let key_owned = key.to_owned();
        let row: Option<(String, Option<String>)> = self
            .with_db_async(move |db| {
                db.query_row(
                    "SELECT status, error FROM executions WHERE id=?1",
                    [&key_owned],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(internal)
            })
            .await
            .ok()
            .flatten();

        let Some((status, error)) = row else { return };
        let attributes = job_attributes(t, key, request);
        match status.as_str() {
            "completed" => {
                t.record(Record::log(
                    Name::JobCompleted,
                    Severity::Info,
                    attributes.clone(),
                ));
                t.record(Record::metric(
                    Name::JobDuration,
                    elapsed.as_secs_f64() * 1000.0,
                    attributes.clone(),
                ));
                t.record(Record::metric(
                    Name::JobAttempts,
                    attempt as f64,
                    attributes,
                ));
            }
            "failed" | "worker_lost" => {
                let code = error
                    .map(dbjson)
                    .and_then(|e| e["code"].as_str().and_then(ErrorCode::new));
                let failed = Attributes {
                    error_code: code,
                    ..attributes.clone()
                };
                t.record(Record::log(
                    Name::JobFailed,
                    Severity::Error,
                    failed.clone(),
                ));
                t.record(Record::metric(Name::JobFailures, 1.0, failed));
                t.record(Record::metric(
                    Name::JobAttempts,
                    attempt as f64,
                    attributes,
                ));
            }
            _ => {}
        }
    }

    #[doc(hidden)]
    pub async fn flush_telemetry(&self) {
        let Some(t) = &self.inner.telemetry else {
            return;
        };
        let queued: HashMap<String, i64> = self
            .with_db_async(|db| {
                let mut stmt = db
                    .prepare(
                        "SELECT adapter_id, COUNT(*) FROM executions WHERE status='queued' GROUP BY adapter_id",
                    )
                    .map_err(internal)?;
                let rows = stmt
                    .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
                    .map_err(internal)?
                    .collect::<Result<HashMap<_, _>, _>>()
                    .map_err(internal)?;
                Ok(rows)
            })
            .await
            .unwrap_or_default();

        for m in &self.inner.config.modules {
            let attributes = Attributes {
                component: Some(Component::of_adapter(&m.adapter_id)),
                ..Default::default()
            };
            let depth = queued.get(&m.adapter_id).copied().unwrap_or(0);
            t.record(Record::metric(Name::QueueDepth, depth as f64, attributes));
        }
        if let Err(e) = t.flush().await {
            eprintln!("telemetry export failed: {e}");
        }
    }

    // -------------------------------------------------------------------------
    // Execution Runners (Command & Streaming Library)
    // -------------------------------------------------------------------------

    async fn execute(&self, claim: Claim, cancel: CancellationToken) -> Result<(), ApiError> {
        let (_, _, _, adapter) = validate_request(&claim.request)?;
        let module = self
            .inner
            .config
            .modules
            .iter()
            .find(|m| m.adapter_id == adapter)
            .ok_or_else(|| bad("unsupported", "Configured module disappeared"))?
            .clone();
        self.check_module_unchanged(&module)?;

        let attempt_id = format!("{}-attempt-{}", claim.public(), claim.attempt);
        let invocation = json!({
            "execution_id": claim.public(),
            "attempt_id": attempt_id,
            "request": claim.request,
        });

        if module.kind == ModuleKind::Library {
            return self
                .execute_library(&module, claim, attempt_id, &invocation, cancel)
                .await;
        }

        let store = self.inner.config.data_dir.join("attempts").join(format!(
            "{}-{}",
            sha256_hex(claim.id.as_bytes()),
            claim.fence
        ));
        let host_link = self.clone();
        let mod_link = module.clone();
        let claim_link = claim.clone();
        let store_link = store.clone();
        tokio::task::spawn_blocking(move || -> Result<(), ApiError> {
            fs::create_dir_all(store_link.join("objects"))
                .map_err(|e| host_io("Could not create the attempt store", e))?;
            host_link.link_inputs(&mod_link, &claim_link, &store_link)
        })
        .await
        .map_err(internal)??;

        let mut state = AttemptState {
            claim,
            store: store.clone(),
            attempt_id,
            expected: 0,
            terminal: None,
        };
        match self
            .run_command(&module, &invocation, &mut state, cancel)
            .await?
        {
            Ran::LeaseLostOrCancelled => {
                let _ = tokio::fs::remove_dir_all(&store).await;
                Ok(())
            }
            Ran::Ended => {
                self.finish_events(state).await?;
                let _ = tokio::fs::remove_dir_all(&store).await;
                Ok(())
            }
        }
    }

    async fn execute_library(
        &self,
        module: &Module,
        claim: Claim,
        attempt_id: String,
        invocation: &Value,
        cancel: CancellationToken,
    ) -> Result<(), ApiError> {
        let pool = self
            .inner
            .pools
            .get(&module.adapter_id)
            .ok_or_else(|| internal("library module has no worker pool"))?;

        let Some((mut seat, store)) = self.ready_seat(pool, &claim, &cancel).await? else {
            return Ok(());
        };
        let host_link = self.clone();
        let mod_link = module.clone();
        let claim_link = claim.clone();
        let store_link = store.clone();
        tokio::task::spawn_blocking(move || {
            host_link.link_inputs(&mod_link, &claim_link, &store_link)
        })
        .await
        .map_err(internal)??;

        let state = AttemptState {
            claim,
            store,
            attempt_id,
            expected: 0,
            terminal: None,
        };
        let (ran, state) = self
            .run_library(pool, &mut seat, invocation, state, cancel)
            .await?;
        match ran {
            Ran::LeaseLostOrCancelled => Ok(()),
            Ran::Ended => self.finish_events(state).await,
        }
    }

    async fn ready_seat<'p>(
        &self,
        pool: &'p WorkerPool,
        claim: &Claim,
        cancel: &CancellationToken,
    ) -> Result<Option<(pool::Held<'p>, PathBuf)>, ApiError> {
        let ready = async {
            let mut seat = pool.seat().await?;
            let store = seat.prepare().await?;
            Ok::<_, ApiError>((seat, store))
        };
        tokio::pin!(ready);
        let renew_every = Duration::from_secs((self.inner.config.lease_seconds / 3).clamp(1, 10));
        let mut renew = tokio::time::interval(renew_every);
        renew.tick().await;
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(None),
                _ = renew.tick() => {
                    if !self.renew(&claim.id, claim.fence).await? {
                        self.fail_attempt(&claim.id, claim.fence, "unavailable", "Attempt lease expired; worker lost", true).await?;
                        return Ok(None);
                    }
                }
                res = &mut ready => return res.map(Some),
            }
        }
    }

    fn link_inputs(&self, module: &Module, claim: &Claim, store: &Path) -> Result<(), ApiError> {
        let refs: Vec<ArtifactRef> =
            serde_json::from_value(claim.request["input_artifacts"].clone()).map_err(internal)?;
        let resident = self.resident_model_assets(&claim.request)?;
        for reference in &refs {
            let to = store.join("objects").join(&reference.sha256);
            if resident.contains(reference) {
                let owner = module.store.as_ref().ok_or_else(|| internal("no store"))?;
                pool::keep_or_link(&owner.join("objects").join(&reference.sha256), &to)?;
            } else {
                self.validate_stored(reference)?;
                link_or_copy(&self.object_path(&reference.sha256), &to)?;
            }
        }
        Ok(())
    }

    async fn run_command(
        &self,
        module: &Module,
        invocation: &Value,
        state: &mut AttemptState,
        cancel: CancellationToken,
    ) -> Result<Ran, ApiError> {
        let mut child = Command::new(&module.binary)
            .args(&module.args)
            .arg("execute")
            .arg("--store")
            .arg(&state.store)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| host_io("Could not start the processor", e))?;

        let mut stdin = child.stdin.take().unwrap();
        let input = canonical_json_bytes(invocation)?;
        tokio::spawn(async move {
            let _ = stdin.write_all(&input).await;
            let _ = stdin.shutdown().await;
        });

        let mut stderr = child.stderr.take().unwrap();
        let diagnostic_path = state.store.join("diagnostics.log");
        tokio::spawn(async move {
            let mut retained = Vec::new();
            let mut buffer = [0u8; 4096];
            loop {
                match stderr.read(&mut buffer).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let keep = n.min((64 * 1024usize).saturating_sub(retained.len()));
                        retained.extend_from_slice(&buffer[..keep]);
                    }
                }
            }
            let _ = atomic_file(&diagnostic_path, &retained);
        });

        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut line = Vec::new();
        let renew_every = Duration::from_secs((self.inner.config.lease_seconds / 3).clamp(1, 10));
        let mut renew = tokio::time::interval(renew_every);
        renew.tick().await;
        let deadline = tokio::time::sleep(self.wall_limit());
        tokio::pin!(deadline);

        loop {
            let limit = (MAX_EVENT_LINE + 1).saturating_sub(line.len()) as u64;
            let next = async {
                (&mut stdout)
                    .take(limit)
                    .read_until(b'\n', &mut line)
                    .await
                    .map_err(|e| host_io("Could not read processor output", e))
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    let _ = child.kill().await;
                    return Ok(Ran::LeaseLostOrCancelled);
                }
                _ = &mut deadline => {
                    let _ = child.kill().await;
                    return Err(wall_limit_exceeded());
                }
                _ = renew.tick() => {
                    if !self.renew(&state.claim.id, state.claim.fence).await? {
                        let _ = child.kill().await;
                        self.fail_attempt(&state.claim.id, state.claim.fence, "unavailable", "Attempt lease expired; worker lost", true).await?;
                        return Ok(Ran::LeaseLostOrCancelled);
                    }
                }
                read = next => {
                    let n = read?;
                    if line.len() > MAX_EVENT_LINE {
                        let _ = child.kill().await;
                        return Err(oversized_event());
                    }
                    if n == 0 && line.is_empty() {
                        break;
                    }
                    let event: Value = whisperbook_wire::from_slice_strict(&line).map_err(|_| {
                        bad("integrity_failure", "Processor stdout must contain strict JSON Lines events")
                    })?;
                    line.clear();
                    if let Err(e) = self.accept_event(state, event).await {
                        let _ = child.kill().await;
                        return Err(e);
                    }
                }
            }
        }

        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .map_err(|_| bad("unavailable", "Processor did not exit after closing stdout"))?
            .map_err(|e| host_io("Could not wait for processor", e))?;
        if !status.success()
            && state
                .terminal
                .as_ref()
                .is_some_and(|e| e["type"] == "completed")
        {
            return Err(bad(
                "unavailable",
                "Processor claimed completion but exited unsuccessfully",
            ));
        }
        Ok(Ran::Ended)
    }

    /// Streaming `library` execution: publishes every `{"event": ...}` line live as the C callback
    /// emits it, renews the lease every 10s, and cancels cooperatively via `{"cmd":"cancel"}`!
    async fn run_library(
        &self,
        pool: &WorkerPool,
        seat: &mut pool::Held<'_>,
        invocation: &Value,
        state: AttemptState,
        cancel: CancellationToken,
    ) -> Result<(Ran, AttemptState), ApiError> {
        let claim_id = state.claim.id.clone();
        let fence = state.claim.fence;
        let store = state.store.clone();
        let lease_cancel = cancel.child_token();

        // Background lease renewer for this in-flight attempt (10s interval; cancels attempt if lease lost).
        let host_lease = self.clone();
        let lease_token = lease_cancel.clone();
        let renew_every = Duration::from_secs((self.inner.config.lease_seconds / 3).clamp(1, 10));
        let lease_lost = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let lease_lost_bg = lease_lost.clone();
        let lease_task = tokio::spawn(async move {
            let mut tick = tokio::time::interval(renew_every);
            tick.tick().await;
            loop {
                tokio::select! {
                    _ = lease_token.cancelled() => break,
                    _ = tick.tick() => {
                        match host_lease.renew(&claim_id, fence).await {
                            Ok(true) => {}
                            Ok(false) => {
                                lease_lost_bg.store(true, std::sync::atomic::Ordering::SeqCst);
                                lease_token.cancel();
                                break;
                            }
                            Err(_) => {}
                        }
                    }
                }
            }
        });

        let wall = self.wall_limit();
        let state_lock = tokio::sync::Mutex::new(state);
        let call_res = seat
            .call_streaming(invocation, wall, lease_cancel.clone(), |event| async {
                let mut guard = state_lock.lock().await;
                self.accept_event(&mut guard, event).await
            })
            .await;
        let state = state_lock.into_inner();

        lease_task.abort();
        let _ = lease_task.await;

        if lease_lost.load(std::sync::atomic::Ordering::SeqCst) {
            pool.kill_busy(&store);
            self.fail_attempt(
                &state.claim.id,
                state.claim.fence,
                "unavailable",
                "Attempt lease expired; worker lost",
                true,
            )
            .await?;
            return Ok((Ran::LeaseLostOrCancelled, state));
        }

        if cancel.is_cancelled() {
            return Ok((Ran::LeaseLostOrCancelled, state));
        }

        match call_res {
            Ok(true) => Ok((Ran::Ended, state)),
            Ok(false) => Ok((Ran::LeaseLostOrCancelled, state)),
            Err(e) => Err(e),
        }
    }

    async fn accept_event(&self, state: &mut AttemptState, event: Value) -> Result<(), ApiError> {
        let parsed = validate_event(
            &event,
            state.claim.public(),
            &state.attempt_id,
            state.expected,
        )?;
        state.expected += 1;
        if state.terminal.is_some() {
            return Err(bad(
                "integrity_failure",
                "Events emitted after terminal processor event",
            ));
        }
        if parsed.is_terminal() {
            state.terminal = Some(event);
            Ok(())
        } else {
            self.publish_event(&state.claim, &state.store, event).await
        }
    }

    async fn finish_events(&self, state: AttemptState) -> Result<(), ApiError> {
        let event = state.terminal.ok_or_else(|| {
            bad(
                "integrity_failure",
                "Processor exited without emitting a terminal event",
            )
        })?;
        self.publish_event(&state.claim, &state.store, event).await
    }

    /// Stage & verify all output artifacts OUTSIDE the SQLite lock, then commit event + grants
    /// in a fast metadata-only SQLite transaction and broadcast live to SSE/long-poll subscribers!
    async fn publish_event(
        &self,
        claim: &Claim,
        store: &Path,
        event: Value,
    ) -> Result<(), ApiError> {
        let parsed_req: Request =
            serde_json::from_value(claim.request.clone()).map_err(internal)?;
        let granted: HashSet<ArtifactRef> = parsed_req.input_artifacts.iter().cloned().collect();
        let resident = self.resident_model_assets(&claim.request)?;
        let module_assets = self.module_resident_assets(&claim.request);
        let kind = event["type"].as_str().unwrap_or("").to_owned();

        if kind == "completed" {
            let result: ExecutionResult =
                serde_json::from_value(event["result"].clone()).map_err(|e| {
                    bad(
                        "integrity_failure",
                        format!("Invalid completed result object: {e}"),
                    )
                })?;
            let installed = self
                .inner
                .config
                .modules
                .iter()
                .find(|m| m.adapter_id == parsed_req.execution_profile.adapter_id)
                .map(|m| m.adapter_version.as_str());
            validate_result(&result, &parsed_req, &granted, installed, &module_assets)?;
        }

        // 1. Collect, verify, and atomically stage all new outputs into `data/objects/` OUTSIDE SQLite!
        let host_stage = self.clone();
        let store_stage = store.to_path_buf();
        let event_stage = event.clone();
        let granted_stage = granted.clone();
        let resident_stage = resident.clone();
        let module_assets_stage = module_assets.clone();
        let staged_outputs: Vec<ArtifactRef> = tokio::task::spawn_blocking(move || {
            host_stage.stage_event_outputs(
                &store_stage,
                &event_stage,
                &granted_stage,
                &resident_stage,
                &module_assets_stage,
            )
        })
        .await
        .map_err(internal)??;

        // 2. Short metadata-only SQLite publish transaction (ZERO disk I/O inside lock!).
        let claim_id = claim.id.clone();
        let claim_client = claim.client.clone();
        let claim_book = claim.book.clone();
        let claim_fence = claim.fence;
        let retained = self.inner.config.retained_events;
        let event_db = event.clone();
        let kind_db = kind.clone();

        let next_seq = self
            .with_db_async(move |db| {
                let tx = db.transaction().map_err(internal)?;
                let current: Option<(u64, String, u64)> = tx
                    .query_row(
                        "SELECT fence, status, lease FROM executions WHERE id=?1",
                        [&claim_id],
                        |r| {
                            Ok((
                                r.get::<_, i64>(0)? as u64,
                                r.get(1)?,
                                r.get::<_, i64>(2)? as u64,
                            ))
                        },
                    )
                    .optional()
                    .map_err(internal)?;
                if !current
                    .is_some_and(|(f, s, l)| f == claim_fence && s == "running" && l > now_secs())
                {
                    return Err(conflict(
                        "stale_fence",
                        "Attempt no longer owns a live lease",
                    ));
                }

                let now = now_secs() as i64;
                for reference in &staged_outputs {
                    let prior: Option<String> = tx
                        .query_row(
                            "SELECT reference FROM artifacts WHERE hash=?1",
                            [&reference.sha256],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(internal)?;
                    if let Some(prior) = prior {
                        if serde_json::from_str::<ArtifactRef>(&prior).map_err(internal)?
                            != *reference
                        {
                            return Err(bad(
                                "integrity_failure",
                                "Output conflicts with registered reference metadata",
                            ));
                        }
                    } else {
                        tx.execute(
                            "INSERT INTO artifacts(hash, reference, byte_length) VALUES(?1, ?2, ?3)",
                            params![
                                reference.sha256,
                                serde_json::to_string(reference).map_err(internal)?,
                                reference.byte_length as i64
                            ],
                        )
                        .map_err(internal)?;
                    }
                    tx.execute(
                        "INSERT INTO grants(client, book, hash, uploaded, granted) VALUES(?1, ?2, ?3, 0, ?4)
                         ON CONFLICT(client, book, hash) DO UPDATE SET granted=excluded.granted",
                        params![claim_client, claim_book, reference.sha256, now],
                    )
                    .map_err(internal)?;
                    tx.execute(
                        "INSERT OR IGNORE INTO execution_artifacts(execution, hash) VALUES(?1, ?2)",
                        params![claim_id, reference.sha256],
                    )
                    .map_err(internal)?;
                }

                match kind_db.as_str() {
                    "completed" => {
                        tx.execute(
                            "UPDATE executions SET status='completed', revision=revision+1, result=?1, error=NULL, lease=0 WHERE id=?2",
                            params![event_db["result"].to_string(), claim_id],
                        )
                        .map_err(internal)?;
                    }
                    "failed" | "cancelled" => {
                        tx.execute(
                            "UPDATE executions SET status=?1, revision=revision+1, error=?2, lease=0 WHERE id=?3",
                            params![kind_db, event_db["error"].to_string(), claim_id],
                        )
                        .map_err(internal)?;
                    }
                    _ => {}
                }

                let seq = append_event(&tx, &claim_id, event_db, retained)?;
                tx.commit().map_err(internal)?;
                Ok(seq)
            })
            .await?;

        self.notify_event(&claim.id, next_seq);
        if matches!(kind.as_str(), "completed" | "failed" | "cancelled") {
            self.trigger_gc();
        }
        Ok(())
    }

    fn stage_event_outputs(
        &self,
        store: &Path,
        event: &Value,
        granted: &HashSet<ArtifactRef>,
        resident: &HashSet<ArtifactRef>,
        module_assets: &[ArtifactRef],
    ) -> Result<Vec<ArtifactRef>, ApiError> {
        let mut refs = Vec::new();
        collect_refs(event, &mut refs)?;
        let mut seen = HashSet::new();
        let mut staged = Vec::new();
        for r in refs {
            self.stage_one_ref(
                store,
                &r,
                granted,
                resident,
                module_assets,
                &mut seen,
                &mut staged,
                0,
            )?;
        }
        Ok(staged)
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_one_ref(
        &self,
        store: &Path,
        reference: &ArtifactRef,
        granted: &HashSet<ArtifactRef>,
        resident: &HashSet<ArtifactRef>,
        module_assets: &[ArtifactRef],
        seen: &mut HashSet<ArtifactRef>,
        staged: &mut Vec<ArtifactRef>,
        depth: usize,
    ) -> Result<(), ApiError> {
        reference
            .validate_format()
            .map_err(|e| bad("integrity_failure", e.to_string()))?;
        if depth > 64 || seen.len() > 10_000 {
            return Err(bad(
                "resource_exhausted",
                "Artifact dependency graph exceeds host limits",
            ));
        }
        if !seen.insert(reference.clone()) {
            return Ok(());
        }

        let server_held = module_assets.iter().any(|a| a.sha256 == reference.sha256);
        if server_held {
            if resident.contains(reference) {
                return Ok(());
            }
            return Err(bad(
                "integrity_failure",
                "Reference names a server-held model file not declared in model_assets",
            ));
        }
        if granted.contains(reference) {
            return Ok(());
        }

        let path = store.join("objects").join(&reference.sha256);
        let metadata = fs::symlink_metadata(&path).map_err(|_| {
            bad(
                "integrity_failure",
                "Processor referenced missing output bytes",
            )
        })?;
        if !metadata.file_type().is_file()
            || metadata.len() > self.inner.config.max_artifact_bytes as u64
        {
            return Err(bad(
                "integrity_failure",
                "Output must be a bounded regular file",
            ));
        }
        let bytes = fs::read(&path)
            .map_err(|_| bad("integrity_failure", "Processor output is unreadable"))?;
        if bytes.len() as u64 != reference.byte_length || sha256_hex(&bytes) != reference.sha256 {
            return Err(bad(
                "integrity_failure",
                "Processor output digest/size mismatch",
            ));
        }
        validate_json_artifact(reference, &bytes)?;

        if reference.media_type == "application/json" || reference.media_type.ends_with("+json") {
            let value: Value = serde_json::from_slice(&bytes)
                .map_err(|_| bad("integrity_failure", "Processor output is not valid JSON"))?;
            let mut nested = Vec::new();
            collect_refs(&value, &mut nested)?;
            for child in nested {
                self.stage_one_ref(
                    store,
                    &child,
                    granted,
                    resident,
                    module_assets,
                    seen,
                    staged,
                    depth + 1,
                )?;
            }
        }

        let dest = self.object_path(&reference.sha256);
        if !dest.exists() {
            atomic_object(&dest, &bytes)
                .map_err(|e| host_io("Could not store processor output", e.message))?;
        }
        staged.push(reference.clone());
        Ok(())
    }
}

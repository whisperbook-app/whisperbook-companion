//! Streaming content-addressed artifact store and HTTP handlers (ADR 0028).
//!
//! - `PUT /v2/artifacts/{sha256}`: streams chunks straight to a temp file while hashing SHA-256
//!   incrementally; ZERO disk I/O or `fsync` ever happens under the SQLite lock.
//! - `GET /v2/artifacts/{sha256}`: streams directly from disk via `AsyncSeekExt` + `ReaderStream`,
//!   supporting RFC 9110 `Range:` via `http-range-header` without whole-file RAM buffering.
//! - `POST /v2/artifacts/exists`: batch presence & grant check for client UploadJournal dedup.
//! - Background GC sweep unlinks orphaned objects asynchronously outside HTTP request paths.

use crate::Host;
use crate::config::Client;
use crate::db::{now_secs, release_unused};
use crate::error::{ApiError, bad, conflict, host_io, internal, missing};
use axum::{
    Extension, Json,
    body::{Body, Bytes},
    extract::{Path as AxumPath, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use futures_util::StreamExt;
use http_range_header::parse_range_header;
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, SeekFrom};
use tokio_util::io::ReaderStream;
use whisperbook_wire::{ArtifactRef, is_valid_sha256};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ArtifactQuery {
    pub book_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExistsRequest {
    book_id: String,
    sha256: Vec<String>,
}

fn hstr<'a>(headers: &'a HeaderMap, key: &str) -> Result<&'a str, ApiError> {
    headers
        .get(key)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| bad("artifact_metadata", format!("Missing {key}")))
}

pub(crate) fn atomic_file(path: &Path, bytes: &[u8]) -> Result<(), ApiError> {
    atomic_file_mode(path, bytes, 0o600)
}

pub(crate) fn atomic_object(path: &Path, bytes: &[u8]) -> Result<(), ApiError> {
    atomic_file_mode(path, bytes, 0o400)
}

fn atomic_file_mode(path: &Path, bytes: &[u8], mode: u32) -> Result<(), ApiError> {
    let tmp = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(mode);
    }
    let mut file = options.open(&tmp).map_err(internal)?;
    if let Err(e) = file.write_all(bytes).and_then(|_| file.sync_all()) {
        drop(file);
        let _ = fs::remove_file(&tmp);
        return Err(internal(e));
    }
    drop(file);
    if let Err(e) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(internal(e));
    }
    if let Some(parent) = path.parent() {
        let _ = fs::File::open(parent).and_then(|f| f.sync_all());
    }
    Ok(())
}

pub(crate) fn hash_file(path: &Path) -> std::io::Result<(u64, String)> {
    let mut file = std::io::BufReader::with_capacity(1 << 20, fs::File::open(path)?);
    let mut hasher = Sha256::new();
    let length = std::io::copy(&mut file, &mut hasher)?;
    Ok((length, hex::encode(hasher.finalize())))
}

pub(crate) fn link_strict(from: &Path, to: &Path) -> Result<(), ApiError> {
    match fs::remove_file(to) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            return Err(host_io("Could not replace a stale link", e));
        }
        _ => {}
    }
    fs::hard_link(from, to).map_err(|e| {
        if matches!(
            e.kind(),
            std::io::ErrorKind::CrossesDevices | std::io::ErrorKind::Unsupported
        ) {
            bad("link_crosses_devices", e.to_string())
        } else {
            bad(
                "unavailable",
                format!("Could not link {}: {e}", from.display()),
            )
        }
    })
}

pub(crate) fn link_or_copy(from: &Path, to: &Path) -> Result<(), ApiError> {
    match link_strict(from, to) {
        Err(e) if e.code == "link_crosses_devices" => {
            let bytes = fs::read(from).map_err(|e| host_io("Could not read an input", e))?;
            atomic_file(to, &bytes).map_err(|e| host_io("Could not copy an input", e.message))
        }
        other => other,
    }
}

pub(crate) fn validate_json_artifact(
    reference: &ArtifactRef,
    bytes: &[u8],
) -> Result<(), ApiError> {
    if reference.media_type == "application/json" || reference.media_type.ends_with("+json") {
        let value = whisperbook_wire::verify_canonical_json(bytes).map_err(|e| {
            bad(
                "artifact_canonical",
                format!("JSON artifact must be valid strict RFC 8785 canonical JSON: {e}"),
            )
        })?;
        if value["schema_id"] != reference.schema_id
            || value["schema_version"] != reference.schema_version
        {
            return Err(bad(
                "artifact_schema",
                "JSON schema identity must match reference",
            ));
        }
    }
    Ok(())
}

/// `POST /v2/artifacts/exists`: batch check which digests are already held and granted for `(client, book_id)`.
pub(crate) async fn artifacts_exists(
    State(host): State<Host>,
    Extension(client): Extension<Client>,
    bytes: Bytes,
) -> Result<Json<Value>, ApiError> {
    let req: ExistsRequest = whisperbook_wire::from_slice_strict(&bytes)
        .map_err(|e| bad("invalid_input", e.to_string()))?;
    if req.sha256.len() > 1024 {
        return Err(bad(
            "invalid_request",
            "at most 1024 digests per exists query",
        ));
    }
    for h in &req.sha256 {
        if !is_valid_sha256(h) {
            return Err(bad("invalid_artifact_ref", format!("invalid sha256 {h}")));
        }
    }
    host.book_scope(&client, &req.book_id).await?;
    let objects_dir = host.inner.config.data_dir.join("objects");
    let client_id = client.client_id.clone();
    let book_id = req.book_id.clone();
    let queries = req.sha256;

    let granted: Vec<String> = host
        .with_db_async(move |db| {
            let mut present = Vec::new();
            let mut stmt = db
                .prepare("SELECT 1 FROM grants WHERE client=?1 AND book=?2 AND hash=?3")
                .map_err(internal)?;
            for hash in &queries {
                let exists_in_db = stmt
                    .query_row(params![client_id, book_id, hash], |_| Ok(()))
                    .optional()
                    .map_err(internal)?
                    .is_some();
                if exists_in_db {
                    present.push(hash.clone());
                }
            }
            Ok(present)
        })
        .await?;

    // Check file existence outside the SQLite lock!
    let mut existing = Vec::with_capacity(granted.len());
    for hash in granted {
        if tokio::fs::metadata(objects_dir.join(&hash)).await.is_ok() {
            existing.push(hash);
        }
    }
    Ok(Json(json!({ "existing": existing })))
}

/// Streaming `PUT /v2/artifacts/{sha256}?book_id=...` (ADR 0028):
/// Streams chunks straight into a temporary file while computing SHA-256 incrementally,
/// validates size, hash, and canonical JSON BEFORE opening a tiny SQLite metadata transaction!
pub(crate) async fn put_artifact(
    State(host): State<Host>,
    AxumPath(hash): AxumPath<String>,
    Query(q): Query<ArtifactQuery>,
    Extension(client): Extension<Client>,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<Value>, ApiError> {
    host.book_scope(&client, &q.book_id).await?;
    let reference = ArtifactRef {
        schema_id: hstr(&headers, "x-artifact-schema-id")?.into(),
        schema_version: hstr(&headers, "x-artifact-schema-version")?
            .parse()
            .map_err(|_| bad("artifact_metadata", "Invalid version"))?,
        sha256: hash,
        media_type: hstr(&headers, "x-artifact-media-type")?.into(),
        byte_length: hstr(&headers, "x-artifact-byte-length")?
            .parse()
            .map_err(|_| bad("artifact_metadata", "Invalid byte length"))?,
    };
    reference
        .validate_format()
        .map_err(|e| bad("invalid_artifact_ref", e.to_string()))?;

    let max_bytes = host.inner.config.max_artifact_bytes as u64;
    if reference.byte_length > max_bytes {
        return Err(ApiError {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            code: "resource_exhausted",
            message: format!("Artifact exceeds max_artifact_bytes ({max_bytes})"),
            retryable: false,
        });
    }

    // 1. Stream body directly to temporary file while hashing (ZERO SQLite lock held!).
    let objects_dir = host.inner.config.data_dir.join("objects");
    let tmp_path = objects_dir.join(format!("upload-{}.tmp", uuid::Uuid::new_v4()));
    let is_json =
        reference.media_type == "application/json" || reference.media_type.ends_with("+json");

    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp_path)
        .await
        .map_err(internal)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = tokio::fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o400)).await;
    }

    let mut stream = body.into_data_stream();
    let mut hasher = Sha256::new();
    let mut total: u64 = 0;
    let mut json_buf: Vec<u8> = if is_json {
        Vec::with_capacity(reference.byte_length.min(1024 * 1024) as usize)
    } else {
        Vec::new()
    };

    let write_res: Result<(), ApiError> = async {
        while let Some(chunk) = stream.next().await {
            let chunk =
                chunk.map_err(|e| bad("invalid_input", format!("upload stream error: {e}")))?;
            total = total.saturating_add(chunk.len() as u64);
            if total > max_bytes || total > reference.byte_length {
                return Err(bad(
                    "artifact_integrity",
                    "Upload exceeds declared byte_length or host limit",
                ));
            }
            hasher.update(&chunk);
            if is_json {
                json_buf.extend_from_slice(&chunk);
            }
            file.write_all(&chunk).await.map_err(internal)?;
        }
        file.sync_all().await.map_err(internal)?;
        Ok(())
    }
    .await;

    drop(file);
    if let Err(err) = write_res {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(err);
    }

    let actual_sha = hex::encode(hasher.finalize());
    if total != reference.byte_length || actual_sha != reference.sha256 {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(bad("artifact_integrity", "Upload size or SHA-256 mismatch"));
    }

    if is_json && let Err(err) = validate_json_artifact(&reference, &json_buf) {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(err);
    }

    // Move temp file into content-addressed destination BEFORE touching SQLite (idempotent by digest).
    let dest = objects_dir.join(&reference.sha256);
    if tokio::fs::metadata(&dest).await.is_ok() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
    } else if let Err(e) = tokio::fs::rename(&tmp_path, &dest).await {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        if tokio::fs::metadata(&dest).await.is_err() {
            return Err(internal(e));
        }
    }

    // 2. Short metadata-only SQLite transaction (ZERO disk I/O inside lock!).
    let host_clone = host.clone();
    let client_clone = client.clone();
    let book_id = q.book_id.clone();
    let ref_clone = reference.clone();
    host.with_db_async(move |db| {
        let tx = db.transaction().map_err(internal)?;
        host_clone.book_scope_db(&tx, &client_clone, &book_id)?;
        let created_book = !client_clone.book_ids.contains(&book_id);
        let granted_here = tx
            .query_row(
                "SELECT 1 FROM grants WHERE client=?1 AND book=?2 AND hash=?3",
                params![client_clone.client_id, book_id, ref_clone.sha256],
                |_| Ok(()),
            )
            .optional()
            .map_err(internal)?
            .is_some();
        let counted = tx
            .query_row(
                "SELECT 1 FROM grants g WHERE g.client=?1 AND g.hash=?2 AND g.uploaded=1
                 AND g.book IN (SELECT book FROM client_books WHERE client=?1)",
                params![client_clone.client_id, ref_clone.sha256],
                |_| Ok(()),
            )
            .optional()
            .map_err(internal)?
            .is_some();
        if created_book && !granted_here && !counted {
            let used: u64 = tx
                .query_row(
                    "SELECT COALESCE(SUM(a.byte_length), 0) FROM artifacts a
                     WHERE a.hash IN (
                         SELECT g.hash FROM grants g
                         WHERE g.client=?1 AND g.uploaded=1
                           AND g.book IN (SELECT book FROM client_books WHERE client=?1)
                     )",
                    [&client_clone.client_id],
                    |r| Ok(r.get::<_, i64>(0)? as u64),
                )
                .map_err(internal)?;
            if used.saturating_add(ref_clone.byte_length)
                > host_clone.inner.config.max_bytes_per_client
            {
                return Err(conflict(
                    "quota_exceeded",
                    "This client's stored bytes would exceed its limit",
                ));
            }
        }
        let existing: Option<String> = tx
            .query_row(
                "SELECT reference FROM artifacts WHERE hash=?1",
                [&ref_clone.sha256],
                |r| r.get(0),
            )
            .optional()
            .map_err(internal)?;
        if let Some(existing) = existing {
            if serde_json::from_str::<ArtifactRef>(&existing).map_err(internal)? != ref_clone {
                return Err(conflict(
                    "artifact_metadata_conflict",
                    "Bytes already registered under a different reference",
                ));
            }
        } else {
            tx.execute(
                "INSERT INTO artifacts(hash, reference, byte_length) VALUES(?1, ?2, ?3)",
                params![
                    ref_clone.sha256,
                    serde_json::to_string(&ref_clone).map_err(internal)?,
                    ref_clone.byte_length as i64
                ],
            )
            .map_err(internal)?;
        }
        tx.execute(
            "INSERT INTO grants(client, book, hash, uploaded, granted) VALUES(?1, ?2, ?3, 1, ?4)
             ON CONFLICT(client, book, hash) DO UPDATE SET granted=excluded.granted",
            params![
                client_clone.client_id,
                book_id,
                ref_clone.sha256,
                now_secs() as i64
            ],
        )
        .map_err(internal)?;
        tx.commit().map_err(internal)?;
        Ok(())
    })
    .await?;

    Ok(Json(json!({ "artifact": reference })))
}

/// Streaming `GET /v2/artifacts/{sha256}?book_id=...` with RFC 9110 `Range:` support (ADR 0028).
pub(crate) async fn get_artifact(
    State(host): State<Host>,
    AxumPath(hash): AxumPath<String>,
    Query(q): Query<ArtifactQuery>,
    Extension(client): Extension<Client>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    host.book_scope(&client, &q.book_id).await?;
    if !is_valid_sha256(&hash) {
        return Err(missing());
    }
    let client_id = client.client_id.clone();
    let book_id = q.book_id.clone();
    let hash_q = hash.clone();
    let reference: ArtifactRef = host
        .with_db_async(move |db| {
            let value: Option<String> = db
                .query_row(
                    "SELECT a.reference FROM artifacts a
                     JOIN grants g ON a.hash = g.hash
                     WHERE g.client=?1 AND g.book=?2 AND a.hash=?3",
                    params![client_id, book_id, hash_q],
                    |r| r.get(0),
                )
                .optional()
                .map_err(internal)?;
            let raw = value.ok_or_else(missing)?;
            serde_json::from_str(&raw).map_err(internal)
        })
        .await?;

    let path = host.object_path(&hash);
    let meta = tokio::fs::metadata(&path).await.map_err(|_| missing())?;
    let total_len = meta.len();
    if total_len != reference.byte_length {
        return Err(bad(
            "artifact_integrity",
            "Stored object length disagrees with registered artifact reference",
        ));
    }

    let range_hdr = headers
        .get(header::RANGE)
        .map(|v| {
            v.to_str()
                .map_err(|_| bad("invalid_range", "Invalid Range header"))
        })
        .transpose()?;

    let mut file = tokio::fs::File::open(&path).await.map_err(internal)?;

    let mut response = if let Some(range_str) = range_hdr {
        let parsed = parse_range_header(range_str)
            .and_then(|r| r.validate(total_len))
            .map_err(|_| ApiError {
                status: StatusCode::RANGE_NOT_SATISFIABLE,
                code: "invalid_range",
                message: "Unsatisfiable byte range".into(),
                retryable: false,
            })?;
        if parsed.len() != 1 {
            return Err(ApiError {
                status: StatusCode::RANGE_NOT_SATISFIABLE,
                code: "invalid_range",
                message: "Only single byte ranges are supported".into(),
                retryable: false,
            });
        }
        let start = *parsed[0].start();
        let end = *parsed[0].end();
        let span = end - start + 1;
        file.seek(SeekFrom::Start(start)).await.map_err(internal)?;
        let limited = file.take(span);
        let stream = ReaderStream::with_capacity(limited, 64 * 1024);
        let mut r = (StatusCode::PARTIAL_CONTENT, Body::from_stream(stream)).into_response();
        r.headers_mut().insert(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total_len}")
                .parse()
                .map_err(internal)?,
        );
        r.headers_mut().insert(
            header::CONTENT_LENGTH,
            span.to_string().parse().map_err(internal)?,
        );
        r
    } else {
        let stream = ReaderStream::with_capacity(file, 64 * 1024);
        let mut r = Body::from_stream(stream).into_response();
        r.headers_mut().insert(
            header::CONTENT_LENGTH,
            total_len.to_string().parse().map_err(internal)?,
        );
        r
    };

    response.headers_mut().insert(
        header::CONTENT_TYPE,
        reference.media_type.parse().map_err(internal)?,
    );
    response
        .headers_mut()
        .insert(header::ACCEPT_RANGES, "bytes".parse().unwrap());
    response
        .headers_mut()
        .insert(header::ETAG, format!("\"{hash}\"").parse().unwrap());
    Ok(response)
}

impl Host {
    pub(crate) fn object_path(&self, hash: &str) -> PathBuf {
        self.inner.config.data_dir.join("objects").join(hash)
    }

    pub(crate) fn validate_stored(&self, reference: &ArtifactRef) -> Result<(), ApiError> {
        reference
            .validate_format()
            .map_err(|e| bad("invalid_artifact_ref", e.to_string()))?;
        let (length, sha256) = hash_file(&self.object_path(&reference.sha256))
            .map_err(|_| bad("artifact_unavailable", "Referenced bytes are unavailable"))?;
        if length != reference.byte_length || sha256 != reference.sha256 {
            return Err(bad(
                "artifact_integrity",
                "Referenced size or digest mismatch",
            ));
        }
        Ok(())
    }

    /// Trigger asynchronous background garbage collection without blocking the caller.
    pub(crate) fn trigger_gc(&self) {
        self.inner.gc_notify.notify_one();
    }

    /// Background GC sweep: unlinks orphaned CAS objects & old attempt dirs OUTSIDE the SQLite lock.
    pub(crate) async fn run_gc_sweep(&self, at: u64) -> Result<(), ApiError> {
        let retention = self.inner.config.job_retention_seconds;
        let grace = self.inner.config.upload_grace_seconds;
        let data_dir = self.inner.config.data_dir.clone();

        let (expired_keys, known_hashes): (Vec<String>, HashSet<String>) = self
            .with_db_async(move |db| {
                let tx = db.transaction().map_err(internal)?;
                let mut deleted_keys = Vec::new();

                // 1. Settle deleting books that have zero running executions
                let ready_books: Vec<(String, String)> = {
                    let mut stmt = tx
                        .prepare(
                            "SELECT client, book FROM client_books
                             WHERE state='deleting'
                               AND NOT EXISTS (
                                   SELECT 1 FROM executions e
                                   WHERE e.client=client_books.client
                                     AND e.book=client_books.book
                                     AND e.status='running'
                               )",
                        )
                        .map_err(internal)?;
                    stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                        .map_err(internal)?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(internal)?
                };
                for (client, book) in &ready_books {
                    let ids: Vec<String> = {
                        let mut stmt = tx
                            .prepare("SELECT id FROM executions WHERE client=?1 AND book=?2")
                            .map_err(internal)?;
                        stmt.query_map(params![client, book], |r| r.get(0))
                            .map_err(internal)?
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(internal)?
                    };
                    crate::db::forget_executions(&tx, &ids)?;
                    deleted_keys.extend(ids);
                    tx.execute(
                        "DELETE FROM grants WHERE client=?1 AND book=?2",
                        params![client, book],
                    )
                    .map_err(internal)?;
                    tx.execute(
                        "DELETE FROM client_books WHERE client=?1 AND book=?2",
                        params![client, book],
                    )
                    .map_err(internal)?;
                }

                // 2. Forget expired finished executions
                let expired: Vec<String> = {
                    let mut stmt = tx
                        .prepare(&format!(
                            "SELECT id FROM executions
                             WHERE status IN {} AND finished IS NOT NULL AND finished <= ?1",
                            crate::db::FINISHED_SQL
                        ))
                        .map_err(internal)?;
                    stmt.query_map([at.saturating_sub(retention) as i64], |r| r.get(0))
                        .map_err(internal)?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(internal)?
                };
                crate::db::forget_executions(&tx, &expired)?;
                deleted_keys.extend(expired);

                // 3. Release unused grants & orphaned artifact rows
                release_unused(&tx, at.saturating_sub(grace))?;
                tx.commit().map_err(internal)?;

                let known: HashSet<String> = {
                    let mut stmt = db.prepare("SELECT hash FROM artifacts").map_err(internal)?;
                    stmt.query_map([], |r| r.get::<_, String>(0))
                        .map_err(internal)?
                        .collect::<Result<HashSet<_>, _>>()
                        .map_err(internal)?
                };
                let _ = db.execute_batch("PRAGMA incremental_vacuum(64);");
                Ok((deleted_keys, known))
            })
            .await?;

        // 4. Unlink dead files on blocking pool WITHOUT holding SQLite lock!
        // Skip files modified within the last 5 seconds so an in-flight upload isn't raced.
        tokio::task::spawn_blocking(move || {
            let attempts = data_dir.join("attempts");
            for key in &expired_keys {
                let prefix = format!("{}-", crate::auth::sha256_hex(key.as_bytes()));
                if let Ok(entries) = fs::read_dir(&attempts) {
                    for entry in entries.flatten() {
                        if entry.file_name().to_string_lossy().starts_with(&prefix) {
                            let _ = fs::remove_dir_all(entry.path());
                        }
                    }
                }
            }
            let objects = data_dir.join("objects");
            if let Ok(entries) = fs::read_dir(&objects) {
                for entry in entries.flatten() {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    if is_valid_sha256(&name) && !known_hashes.contains(&name) {
                        let too_fresh = entry
                            .metadata()
                            .ok()
                            .and_then(|m| m.modified().ok())
                            .and_then(|t| t.elapsed().ok())
                            .is_some_and(|age| age.as_secs() < 5);
                        if !too_fresh {
                            let _ = fs::remove_file(entry.path());
                        }
                    }
                }
            }
        })
        .await
        .map_err(internal)?;

        Ok(())
    }
}

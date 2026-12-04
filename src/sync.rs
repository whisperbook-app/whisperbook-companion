//! Opt-in Blind End-to-End Encrypted (E2EE) Multi-Device Sync Plane (ADR 0028).
//!
//! - **Disabled by default** (`sync.enabled = false`). Returns `404 sync_disabled` unless explicitly
//!   enabled by server config or `--enable-sync`.
//! - **Completely content-blind:** Companion stores only opaque base64-encoded AEAD ciphertexts
//!   (`ciphertext_b64`, `nonce_b64`), monotonic vault cursors, and client-supplied idempotency keys
//!   (`delta_id`). Plaintext book titles, text, character names, notes, and keys NEVER reach Companion.
//! - **Endpoints:**
//!   - `GET    /v2/sync/{vault_id}/deltas?since=CURSOR&limit=N`
//!   - `POST   /v2/sync/{vault_id}/deltas`
//!   - `DELETE /v2/sync/{vault_id}`

use crate::Host;
use crate::config::{Client, valid_vault_id};
use crate::db::now_ms;
use crate::error::{ApiError, bad, conflict, internal, not_found};
use axum::{
    Extension, Json,
    body::Bytes,
    extract::{Path, Query, State},
    http::StatusCode,
};
use base64::Engine;
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};

const DEFAULT_SYNC_LIMIT: usize = 256;
const MAX_SYNC_LIMIT: usize = 1024;
const MAX_NONCE_BYTES: usize = 64;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SyncQuery {
    #[serde(default)]
    pub since: u64,
    #[serde(default = "default_limit")]
    pub limit: usize,
}

fn default_limit() -> usize {
    DEFAULT_SYNC_LIMIT
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PushDeltaRequest {
    delta_id: String,
    device_id: String,
    expected_cursor: u64,
    ciphertext_b64: String,
    nonce_b64: String,
}

fn require_sync_enabled(host: &Host) -> Result<(), ApiError> {
    if !host.inner.config.sync.enabled {
        return Err(not_found(
            "sync_disabled",
            "Encrypted sync plane is disabled on this Companion host (enable with --enable-sync or sync.enabled=true)",
        ));
    }
    Ok(())
}

fn check_vault_id(vault_id: &str) -> Result<(), ApiError> {
    if !valid_vault_id(vault_id) {
        return Err(bad(
            "invalid_vault_id",
            "vault_id must be 1..128 characters from [A-Za-z0-9._-]",
        ));
    }
    Ok(())
}

/// `GET /v2/sync/{vault_id}/deltas?since=CURSOR&limit=N`
pub(crate) async fn get_deltas(
    State(host): State<Host>,
    Path(vault_id): Path<String>,
    Query(q): Query<SyncQuery>,
    Extension(client): Extension<Client>,
) -> Result<Json<Value>, ApiError> {
    require_sync_enabled(&host)?;
    check_vault_id(&vault_id)?;
    let limit = q.limit.clamp(1, MAX_SYNC_LIMIT);
    let client_id = client.client_id;
    let since = q.since;

    let res = host
        .with_db_async(move |db| {
            let head_cursor: u64 = db
                .query_row(
                    "SELECT head_cursor FROM sync_vaults WHERE client=?1 AND vault_id=?2",
                    params![client_id, vault_id],
                    |r| r.get::<_, i64>(0),
                )
                .optional()
                .map_err(internal)?
                .unwrap_or(0) as u64;

            let mut stmt = db
                .prepare(
                    "SELECT cursor, delta_id, device_id, ciphertext_b64, nonce_b64, created_at_ms
                     FROM sync_deltas
                     WHERE client=?1 AND vault_id=?2 AND cursor > ?3
                     ORDER BY cursor ASC
                     LIMIT ?4",
                )
                .map_err(internal)?;

            let deltas: Vec<Value> = stmt
                .query_map(
                    params![client_id, vault_id, since as i64, limit as i64],
                    |r| {
                        Ok(json!({
                            "cursor": r.get::<_, i64>(0)? as u64,
                            "delta_id": r.get::<_, String>(1)?,
                            "device_id": r.get::<_, String>(2)?,
                            "ciphertext_b64": r.get::<_, String>(3)?,
                            "nonce_b64": r.get::<_, String>(4)?,
                            "created_at_ms": r.get::<_, i64>(5)? as u64,
                        }))
                    },
                )
                .map_err(internal)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(internal)?;

            let next_cursor = deltas
                .last()
                .and_then(|d| d["cursor"].as_u64())
                .unwrap_or(since.min(head_cursor));
            let has_more = next_cursor < head_cursor;

            Ok(json!({
                "vault_id": vault_id,
                "head_cursor": head_cursor,
                "next_cursor": next_cursor,
                "has_more": has_more,
                "deltas": deltas,
            }))
        })
        .await?;

    Ok(Json(res))
}

/// `POST /v2/sync/{vault_id}/deltas`
pub(crate) async fn push_delta(
    State(host): State<Host>,
    Path(vault_id): Path<String>,
    Extension(client): Extension<Client>,
    bytes: Bytes,
) -> Result<Json<Value>, ApiError> {
    require_sync_enabled(&host)?;
    check_vault_id(&vault_id)?;
    let req: PushDeltaRequest = whisperbook_wire::from_slice_strict(&bytes)
        .map_err(|e| bad("invalid_input", e.to_string()))?;

    if req.delta_id.is_empty() || req.delta_id.len() > 128 {
        return Err(bad("invalid_input", "delta_id length must be 1..128"));
    }
    if req.device_id.is_empty() || req.device_id.len() > 128 {
        return Err(bad("invalid_input", "device_id length must be 1..128"));
    }

    let b64 = base64::engine::general_purpose::STANDARD;
    let decoded_ct = b64.decode(&req.ciphertext_b64).map_err(|_| {
        bad(
            "invalid_input",
            "ciphertext_b64 must be valid standard base64",
        )
    })?;
    let decoded_nonce = b64
        .decode(&req.nonce_b64)
        .map_err(|_| bad("invalid_input", "nonce_b64 must be valid standard base64"))?;

    if decoded_ct.is_empty() || decoded_ct.len() > host.inner.config.sync.max_delta_bytes {
        return Err(ApiError {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            code: "resource_exhausted",
            message: format!(
                "ciphertext must be 1..={} bytes",
                host.inner.config.sync.max_delta_bytes
            ),
            retryable: false,
        });
    }
    if decoded_nonce.is_empty() || decoded_nonce.len() > MAX_NONCE_BYTES {
        return Err(bad(
            "invalid_input",
            format!("nonce must be 1..={MAX_NONCE_BYTES} bytes"),
        ));
    }

    let byte_len = (decoded_ct.len() + decoded_nonce.len()) as u64;
    let sync_cfg = host.inner.config.sync.clone();
    let client_id = client.client_id;

    let res = host
        .with_db_async(move |db| {
            let tx = db
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(internal)?;

            // Check idempotency first by (client, vault_id, delta_id)
            let existing: Option<(i64, String, String)> = tx
                .query_row(
                    "SELECT cursor, ciphertext_b64, nonce_b64
                     FROM sync_deltas
                     WHERE client=?1 AND vault_id=?2 AND delta_id=?3",
                    params![client_id, vault_id, req.delta_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .map_err(internal)?;
            if let Some((cursor, old_ct, old_nonce)) = existing {
                if old_ct != req.ciphertext_b64 || old_nonce != req.nonce_b64 {
                    return Err(conflict(
                        "delta_conflict",
                        "delta_id already bound to different ciphertext/nonce",
                    ));
                }
                let head_cursor: i64 = tx
                    .query_row(
                        "SELECT head_cursor FROM sync_vaults WHERE client=?1 AND vault_id=?2",
                        params![client_id, vault_id],
                        |r| r.get(0),
                    )
                    .map_err(internal)?;
                return Ok(json!({
                    "vault_id": vault_id,
                    "delta_id": req.delta_id,
                    "cursor": cursor as u64,
                    "head_cursor": head_cursor as u64,
                    "idempotent_replay": true,
                }));
            }

            let vault_row: Option<(i64, i64)> = tx
                .query_row(
                    "SELECT head_cursor, total_bytes FROM sync_vaults WHERE client=?1 AND vault_id=?2",
                    params![client_id, vault_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(internal)?;

            let (head_cursor, total_bytes) = match vault_row {
                Some((hc, tb)) => (hc as u64, tb as u64),
                None => {
                    let count: usize = tx
                        .query_row(
                            "SELECT COUNT(*) FROM sync_vaults WHERE client=?1",
                            [&client_id],
                            |r| Ok(r.get::<_, i64>(0)? as usize),
                        )
                        .map_err(internal)?;
                    if count >= sync_cfg.max_vaults_per_client {
                        return Err(conflict(
                            "vault_limit",
                            "Client reached max_vaults_per_client limit",
                        ));
                    }
                    tx.execute(
                        "INSERT INTO sync_vaults(client, vault_id, head_cursor, total_bytes, created_at_ms)
                         VALUES(?1, ?2, 0, 0, ?3)",
                        params![client_id, vault_id, now_ms() as i64],
                    )
                    .map_err(internal)?;
                    (0, 0)
                }
            };

            if req.expected_cursor != head_cursor {
                return Err(conflict(
                    "sync_cursor_conflict",
                    format!(
                        "expected_cursor {} does not match vault head_cursor {}; pull deltas first",
                        req.expected_cursor, head_cursor
                    ),
                ));
            }
            if head_cursor as usize >= sync_cfg.max_deltas_per_vault {
                return Err(conflict(
                    "vault_quota_exceeded",
                    "Vault reached max_deltas_per_vault",
                ));
            }
            if total_bytes.saturating_add(byte_len) > sync_cfg.max_vault_bytes {
                return Err(conflict(
                    "vault_quota_exceeded",
                    "Vault would exceed max_vault_bytes",
                ));
            }

            let new_cursor = head_cursor + 1;
            let now = now_ms() as i64;
            tx.execute(
                "INSERT INTO sync_deltas(client, vault_id, cursor, delta_id, device_id, ciphertext_b64, nonce_b64, byte_length, created_at_ms)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    client_id,
                    vault_id,
                    new_cursor as i64,
                    req.delta_id,
                    req.device_id,
                    req.ciphertext_b64,
                    req.nonce_b64,
                    byte_len as i64,
                    now
                ],
            )
            .map_err(internal)?;
            tx.execute(
                "UPDATE sync_vaults SET head_cursor=?1, total_bytes=total_bytes+?2
                 WHERE client=?3 AND vault_id=?4",
                params![new_cursor as i64, byte_len as i64, client_id, vault_id],
            )
            .map_err(internal)?;
            tx.commit().map_err(internal)?;

            Ok(json!({
                "vault_id": vault_id,
                "delta_id": req.delta_id,
                "cursor": new_cursor,
                "head_cursor": new_cursor,
                "idempotent_replay": false,
            }))
        })
        .await?;

    Ok(Json(res))
}

/// `DELETE /v2/sync/{vault_id}`
pub(crate) async fn delete_vault(
    State(host): State<Host>,
    Path(vault_id): Path<String>,
    Extension(client): Extension<Client>,
) -> Result<Json<Value>, ApiError> {
    require_sync_enabled(&host)?;
    check_vault_id(&vault_id)?;
    let client_id = client.client_id;

    let deleted = host
        .with_db_async(move |db| {
            let tx = db.transaction().map_err(internal)?;
            let deltas = tx
                .execute(
                    "DELETE FROM sync_deltas WHERE client=?1 AND vault_id=?2",
                    params![client_id, vault_id],
                )
                .map_err(internal)?;
            let vaults = tx
                .execute(
                    "DELETE FROM sync_vaults WHERE client=?1 AND vault_id=?2",
                    params![client_id, vault_id],
                )
                .map_err(internal)?;
            tx.commit().map_err(internal)?;
            Ok(json!({
                "vault_id": vault_id,
                "deleted": vaults > 0 || deltas > 0,
                "deleted_deltas": deltas,
            }))
        })
        .await?;

    Ok(Json(deleted))
}

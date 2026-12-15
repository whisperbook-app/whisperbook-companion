//! Authentication, constant-time bearer verification (indexed by `token_sha256`),
//! sliding-window pairing throttle, one-time pairing, QR/URI invites, and revocation (ADR 0028).

use crate::Host;
use crate::config::{Client, Config, normalized_base_path, valid_client_id};
use crate::db::{begin_deleting_book, ensure_private_dir, now_secs, open_ledger};
use crate::error::{ApiError, bad, conflict, forbidden, internal, rate_limited, unauthorized};
use crate::qr::QrMatrix;
use crate::tls::{CertPlan, pem_fingerprints};
use axum::{
    Json,
    body::Bytes,
    extract::{ConnectInfo, FromRequestParts, State},
    http::{HeaderMap, header, request::Parts},
    response::Response,
};
use rusqlite::{OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};

const PAIR_WINDOW: Duration = Duration::from_secs(60);
const PAIR_MAX_FAILURES_PER_IP: usize = 5;
const PAIR_MAX_FAILURES_GLOBAL: usize = 20;
const MAX_PAIR_TRACKED_IPS: usize = 1024;

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

pub(crate) fn constant_eq(a: &[u8], b: &[u8]) -> bool {
    let mut v = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        v |= (*a.get(i).unwrap_or(&0) ^ *b.get(i).unwrap_or(&0)) as usize;
    }
    v == 0
}

#[derive(Default)]
pub(crate) struct PairThrottle {
    by_ip: HashMap<Option<IpAddr>, VecDeque<Instant>>,
    global: VecDeque<Instant>,
}

impl PairThrottle {
    fn prune_queue(q: &mut VecDeque<Instant>, cutoff: Instant) {
        while q.front().is_some_and(|&t| t <= cutoff) {
            q.pop_front();
        }
    }

    pub(crate) fn check_at(&mut self, ip: Option<IpAddr>, now: Instant) -> Result<(), ApiError> {
        let cutoff = now.checked_sub(PAIR_WINDOW);
        if let Some(cutoff) = cutoff {
            Self::prune_queue(&mut self.global, cutoff);
        }
        if self.global.len() >= PAIR_MAX_FAILURES_GLOBAL {
            return Err(rate_limited());
        }
        if let Some(entries) = self.by_ip.get_mut(&ip) {
            if let Some(cutoff) = cutoff {
                Self::prune_queue(entries, cutoff);
            }
            if entries.len() >= PAIR_MAX_FAILURES_PER_IP {
                return Err(rate_limited());
            }
            if entries.is_empty() {
                self.by_ip.remove(&ip);
            }
        }
        Ok(())
    }

    pub(crate) fn record_failure_at(&mut self, ip: Option<IpAddr>, now: Instant) {
        let cutoff = now.checked_sub(PAIR_WINDOW);
        if let Some(cutoff) = cutoff {
            Self::prune_queue(&mut self.global, cutoff);
        }
        self.global.push_back(now);

        if !self.by_ip.contains_key(&ip) && self.by_ip.len() >= MAX_PAIR_TRACKED_IPS {
            if let Some(cutoff) = cutoff {
                self.by_ip.retain(|_, q| {
                    Self::prune_queue(q, cutoff);
                    !q.is_empty()
                });
            }
            if self.by_ip.len() >= MAX_PAIR_TRACKED_IPS
                && let Some(oldest_key) = self
                    .by_ip
                    .iter()
                    .min_by_key(|(_, q)| q.back().copied())
                    .map(|(k, _)| *k)
            {
                self.by_ip.remove(&oldest_key);
            }
        }
        let entries = self.by_ip.entry(ip).or_default();
        if let Some(cutoff) = cutoff {
            Self::prune_queue(entries, cutoff);
        }
        entries.push_back(now);
    }
}

pub(crate) struct PeerIp(pub Option<IpAddr>);

impl<S> FromRequestParts<S> for PeerIp
where
    S: Send + Sync,
{
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Self(
            parts
                .extensions
                .get::<ConnectInfo<SocketAddr>>()
                .map(|ci| ci.0.ip()),
        ))
    }
}

pub(crate) async fn authorize(
    State(host): State<Host>,
    mut request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Result<Response, ApiError> {
    let client = host.authenticate(request.headers()).await?;
    request.extensions_mut().insert(client);
    Ok(next.run(request).await)
}

impl Host {
    /// Authenticate a bearer token via constant-time config check or O(1) indexed
    /// `WHERE token_sha256 = ?1` SQLite lookup (no full-table scan).
    pub(crate) async fn authenticate(&self, headers: &HeaderMap) -> Result<Client, ApiError> {
        let supplied = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .ok_or_else(|| unauthorized("Bearer token required"))?
            .to_owned();

        for c in &self.inner.config.clients {
            if constant_eq(c.token.as_bytes(), supplied.as_bytes()) {
                return Ok(c.clone());
            }
        }
        let supplied_sha256 = sha256_hex(supplied.as_bytes());
        let found: Option<(String, String, String)> = self
            .with_db_async(move |db| {
                db.query_row(
                    "SELECT client, token_sha256, books FROM paired_clients WHERE token_sha256=?1",
                    [&supplied_sha256],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .map_err(internal)
            })
            .await?;

        if let Some((id, stored_sha, books)) = found
            && constant_eq(
                stored_sha.as_bytes(),
                sha256_hex(supplied.as_bytes()).as_bytes(),
            )
        {
            return Ok(Client {
                client_id: id,
                token: String::new(),
                book_ids: serde_json::from_str(&books).map_err(internal)?,
            });
        }
        Err(unauthorized("Invalid bearer token"))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PairRequest {
    pairing_token: String,
    client_id: String,
}

pub(crate) async fn pair(
    State(host): State<Host>,
    PeerIp(ip): PeerIp,
    bytes: Bytes,
) -> Result<Json<Value>, ApiError> {
    host.inner
        .pair_throttle
        .lock()
        .unwrap()
        .check_at(ip, Instant::now())?;

    let req_bytes = bytes.to_vec();
    let res = host
        .with_db_async({
            let host = host.clone();
            move |db| pair_inner(&host, db, &req_bytes)
        })
        .await;

    match res {
        Ok(val) => Ok(Json(val)),
        Err(err) => {
            if err.status.is_client_error() {
                host.inner
                    .pair_throttle
                    .lock()
                    .unwrap()
                    .record_failure_at(ip, Instant::now());
            }
            Err(err)
        }
    }
}

fn pair_inner(host: &Host, db: &mut rusqlite::Connection, bytes: &[u8]) -> Result<Value, ApiError> {
    let request: PairRequest = whisperbook_wire::from_slice_strict(bytes)
        .map_err(|e| bad("invalid_input", e.to_string()))?;
    let token_sha256 = sha256_hex(request.pairing_token.as_bytes());

    let invited = db
        .query_row(
            "SELECT 1 FROM invites WHERE token_sha256=?1 AND client=?2 AND consumed IS NULL",
            params![token_sha256, request.client_id],
            |_| Ok(()),
        )
        .optional()
        .map_err(internal)?
        .is_some();

    if !invited {
        let expected = host
            .inner
            .config
            .pairing_token
            .as_ref()
            .ok_or_else(forbidden)?;
        if !constant_eq(expected.as_bytes(), request.pairing_token.as_bytes()) {
            return Err(forbidden());
        }
    }
    if !valid_client_id(&request.client_id) {
        return Err(bad(
            "invalid_client_id",
            "client_id must be 1..64 characters from [A-Za-z0-9._-]",
        ));
    }

    let token = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let tx = db.transaction().map_err(internal)?;
    let (books, rotated): (Vec<String>, bool) = if invited {
        let used = tx
            .execute(
                "UPDATE invites SET consumed=?1 WHERE token_sha256=?2 AND client=?3 AND consumed IS NULL",
                params![now_secs() as i64, token_sha256, request.client_id],
            )
            .map_err(internal)?;
        if used != 1 {
            return Err(forbidden());
        }
        if host
            .inner
            .config
            .clients
            .iter()
            .any(|c| c.client_id == request.client_id)
        {
            return Err(conflict("client_exists", "Client ID already configured"));
        }
        let held: Option<String> = tx
            .query_row(
                "SELECT books FROM paired_clients WHERE client=?1",
                [&request.client_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(internal)?;
        match held {
            Some(books) => (serde_json::from_str(&books).map_err(internal)?, true),
            None => (Vec::new(), false),
        }
    } else {
        if tx
            .query_row(
                "SELECT value FROM metadata WHERE key='pairing_consumed'",
                [],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map_err(internal)?
            .is_some()
        {
            return Err(conflict(
                "pairing_consumed",
                "One-time token has already been consumed",
            ));
        }
        if host
            .inner
            .config
            .clients
            .iter()
            .any(|c| c.client_id == request.client_id)
        {
            return Err(conflict("client_exists", "Client ID already configured"));
        }
        (host.inner.config.pairing_book_ids.clone(), false)
    };

    let bearer_sha256 = sha256_hex(token.as_bytes());
    if rotated {
        tx.execute(
            "UPDATE paired_clients SET token_sha256=?1 WHERE client=?2",
            params![bearer_sha256, request.client_id],
        )
        .map_err(internal)?;
    } else {
        tx.execute(
            "INSERT INTO paired_clients(client, token_sha256, books) VALUES(?1, ?2, ?3)",
            params![
                request.client_id,
                bearer_sha256,
                serde_json::to_string(&books).map_err(internal)?
            ],
        )
        .map_err(internal)?;
    }
    if !invited {
        tx.execute(
            "INSERT INTO metadata VALUES('pairing_consumed', 'true')",
            [],
        )
        .map_err(internal)?;
    }
    tx.commit().map_err(internal)?;
    Ok(json!({
        "client_id": request.client_id,
        "token": token,
        "book_ids": books,
    }))
}

/// Percent-encode a URI query parameter value (RFC 3986 unreserved characters preserved).
fn url_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Create a one-time invite for `client`, optionally embedding a `whisperbook://pair?...` URI
/// and a scannable UTF-8 QR code when `endpoint` / `render_qr` are supplied (ADR 0028).
pub fn create_invite(
    config: &Config,
    client: &str,
    endpoint: Option<&str>,
    render_qr: bool,
) -> Result<Value, Box<dyn std::error::Error>> {
    if !valid_client_id(client) {
        return Err("client must be 1..64 characters from [A-Za-z0-9._-]".into());
    }
    if config.clients.iter().any(|c| c.client_id == client) {
        return Err("client is already configured".into());
    }
    ensure_private_dir(&config.data_dir)?;
    let db = open_ledger(&config.data_dir.join("ledger.sqlite3"))?;

    let plan = CertPlan::of(config)?;
    let mut cert_fp = Value::Null;
    let mut spki_fp = Value::Null;
    let mut spki_str: Option<String> = None;
    let mut note = None;
    match &plan.dev {
        None => {
            let fps = pem_fingerprints(&plan.cert)?;
            cert_fp = json!(fps.cert_sha256);
            spki_fp = json!(fps.spki_sha256);
            spki_str = Some(fps.spki_sha256);
        }
        Some((_, wanted, recorded)) => {
            if !plan.cert.exists() || !plan.key.exists() {
                note = Some(
                    "no certificate exists yet; the server creates one at first start and prints its fingerprint",
                );
            } else if wanted != recorded {
                note = Some(
                    "dev_cert_names changed; restart serve (it regenerates the certificate), then run invite again",
                );
            } else {
                let fps = pem_fingerprints(&plan.cert)?;
                cert_fp = json!(fps.cert_sha256);
                spki_fp = json!(fps.spki_sha256);
                spki_str = Some(fps.spki_sha256);
            }
        }
    }

    let token = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let now = now_secs() as i64;
    db.execute(
        "INSERT INTO invites(token_sha256, client, created, consumed) VALUES(?1, ?2, ?3, NULL)
         ON CONFLICT(client) DO UPDATE SET token_sha256=excluded.token_sha256, created=excluded.created, consumed=NULL",
        params![sha256_hex(token.as_bytes()), client, now],
    )?;

    let mut out = json!({
        "client_id": client,
        "pairing_token": token,
        "certificate_sha256": cert_fp,
        "spki_sha256": spki_fp,
    });

    if let Some(ep) = endpoint {
        let base = normalized_base_path(config.base_path.as_deref())?.unwrap_or_default();
        let full_url = format!("{}{}", ep.trim_end_matches('/'), base);
        let mut pair_uri = format!(
            "whisperbook://pair?url={}&client={}&token={}",
            url_encode(&full_url),
            url_encode(client),
            url_encode(&token)
        );
        if let Some(spki) = &spki_str {
            pair_uri.push_str(&format!("&spki={}", url_encode(spki)));
        }
        if config.sync.enabled {
            pair_uri.push_str("&sync=1");
        }
        out["pair_uri"] = json!(pair_uri);
        if render_qr {
            let qr = QrMatrix::encode(pair_uri.as_bytes())?;
            out["qr_ascii"] = json!(qr.to_utf8_blocks());
        }
    } else if render_qr {
        let compact = json!({
            "client_id": client,
            "pairing_token": token,
            "spki_sha256": spki_fp,
        })
        .to_string();
        let qr = QrMatrix::encode(compact.as_bytes())?;
        out["qr_ascii"] = json!(qr.to_utf8_blocks());
    }

    if let Some(note) = note {
        out["certificate_note"] = json!(note);
    }
    Ok(out)
}

/// Revoke a paired client: drop its bearer token, cancel pending invites, delete its sync vaults,
/// and begin deleting every book it created.
pub fn revoke_client(config: &Config, client: &str) -> Result<Value, Box<dyn std::error::Error>> {
    if !valid_client_id(client) {
        return Err("client must be 1..64 characters from [A-Za-z0-9._-]".into());
    }
    if config.clients.iter().any(|c| c.client_id == client) {
        return Err(
            "client is configured; remove it from the configuration file to revoke it".into(),
        );
    }
    let ledger = config.data_dir.join("ledger.sqlite3");
    if !ledger.is_file() {
        return Err(format!("no ledger at {}", ledger.display()).into());
    }
    let mut db = open_ledger(&ledger)?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let token_dropped = tx.execute("DELETE FROM paired_clients WHERE client=?1", [client])? > 0;
    let invite_cancelled = tx.execute(
        "DELETE FROM invites WHERE client=?1 AND consumed IS NULL",
        [client],
    )? > 0;
    tx.execute("DELETE FROM invites WHERE client=?1", [client])?;
    tx.execute("DELETE FROM sync_deltas WHERE client=?1", [client])?;
    let vaults_deleted = tx.execute("DELETE FROM sync_vaults WHERE client=?1", [client])?;
    let books: Vec<String> = {
        let mut stmt = tx.prepare("SELECT book FROM client_books WHERE client=?1")?;
        stmt.query_map([client], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for book in &books {
        begin_deleting_book(&tx, client, book, config.retained_events)?;
    }
    tx.commit()?;
    Ok(json!({
        "client_id": client,
        "token_dropped": token_dropped,
        "invite_cancelled": invite_cancelled,
        "books_deleting": books.len(),
        "vaults_deleted": vaults_deleted,
    }))
}

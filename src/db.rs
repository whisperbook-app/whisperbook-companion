//! Normalized v2 SQLite ledger with secondary indexes and non-blocking `spawn_blocking` access (ADR 0028).
//!
//! Invariants:
//! - WAL mode, `synchronous = NORMAL`, `foreign_keys = ON`, `auto_vacuum = INCREMENTAL`, `busy_timeout = 5000`.
//! - ZERO file/disk I/O or `fsync` ever happens while holding the SQLite connection lock.
//! - Secondary indexes eliminate full-table scans on `authenticate`, `claim_next`, GC, and E2EE sync.

use crate::error::{ApiError, internal};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub(crate) const FINISHED_SQL: &str = "('completed','failed','cancelled','worker_lost')";

pub(crate) fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) fn ensure_private_dir(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(dir)?;
    }
    Ok(())
}

pub(crate) fn open_ledger(path: &Path) -> Result<Connection, Box<dyn std::error::Error>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
        {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
            }
            Err(e) => return Err(e.into()),
        }
    }
    let db = Connection::open(path)?;
    db.busy_timeout(Duration::from_secs(5))?;
    db.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA synchronous=NORMAL;
         PRAGMA foreign_keys=ON;
         PRAGMA auto_vacuum=INCREMENTAL;
         PRAGMA temp_store=MEMORY;",
    )?;
    init_schema(&db)?;
    Ok(db)
}

pub(crate) fn init_schema(db: &Connection) -> Result<(), rusqlite::Error> {
    db.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS artifacts (
            hash TEXT PRIMARY KEY,
            reference TEXT NOT NULL,
            byte_length INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS grants (
            client TEXT NOT NULL,
            book TEXT NOT NULL,
            hash TEXT NOT NULL,
            uploaded INTEGER NOT NULL DEFAULT 0,
            granted INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(client, book, hash)
        );
        CREATE TABLE IF NOT EXISTS executions (
            id TEXT PRIMARY KEY,
            client TEXT NOT NULL,
            book TEXT NOT NULL,
            adapter_id TEXT NOT NULL,
            request TEXT NOT NULL,
            status TEXT NOT NULL,
            revision INTEGER NOT NULL DEFAULT 0,
            attempt INTEGER NOT NULL DEFAULT 0,
            fence INTEGER NOT NULL DEFAULT 0,
            lease INTEGER NOT NULL DEFAULT 0,
            next_sequence INTEGER NOT NULL DEFAULT 0,
            attempt_next_sequence INTEGER NOT NULL DEFAULT 0,
            result TEXT,
            error TEXT,
            finished INTEGER
        );
        CREATE TABLE IF NOT EXISTS execution_artifacts (
            execution TEXT NOT NULL,
            hash TEXT NOT NULL,
            PRIMARY KEY(execution, hash)
        );
        CREATE TABLE IF NOT EXISTS events (
            execution TEXT NOT NULL,
            sequence INTEGER NOT NULL,
            event TEXT NOT NULL,
            PRIMARY KEY(execution, sequence)
        );
        CREATE TABLE IF NOT EXISTS commands (
            execution TEXT NOT NULL,
            command_id TEXT NOT NULL,
            request TEXT NOT NULL,
            response TEXT NOT NULL,
            PRIMARY KEY(execution, command_id)
        );
        CREATE TABLE IF NOT EXISTS paired_clients (
            client TEXT PRIMARY KEY,
            token_sha256 TEXT UNIQUE NOT NULL,
            books TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS client_books (
            client TEXT NOT NULL,
            book TEXT NOT NULL,
            state TEXT NOT NULL,
            created INTEGER NOT NULL,
            PRIMARY KEY(client, book)
        );
        CREATE TABLE IF NOT EXISTS metadata (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS invites (
            token_sha256 TEXT PRIMARY KEY,
            client TEXT NOT NULL UNIQUE,
            created INTEGER NOT NULL,
            consumed INTEGER
        );
        -- Opt-in blind E2EE sync plane (ADR 0028); completely opaque AEAD blobs.
        CREATE TABLE IF NOT EXISTS sync_vaults (
            client TEXT NOT NULL,
            vault_id TEXT NOT NULL,
            head_cursor INTEGER NOT NULL DEFAULT 0,
            total_bytes INTEGER NOT NULL DEFAULT 0,
            created_at_ms INTEGER NOT NULL,
            PRIMARY KEY(client, vault_id)
        );
        CREATE TABLE IF NOT EXISTS sync_deltas (
            client TEXT NOT NULL,
            vault_id TEXT NOT NULL,
            cursor INTEGER NOT NULL,
            delta_id TEXT NOT NULL,
            device_id TEXT NOT NULL,
            ciphertext_b64 TEXT NOT NULL,
            nonce_b64 TEXT NOT NULL,
            byte_length INTEGER NOT NULL,
            created_at_ms INTEGER NOT NULL,
            PRIMARY KEY(client, vault_id, cursor),
            UNIQUE(client, vault_id, delta_id)
        );

        -- ADR 0028 secondary indexes eliminating full-table scans:
        CREATE INDEX IF NOT EXISTS idx_executions_status_adapter
            ON executions(status, adapter_id);
        CREATE INDEX IF NOT EXISTS idx_executions_client_book
            ON executions(client, book, status);
        CREATE INDEX IF NOT EXISTS idx_execution_artifacts_hash
            ON execution_artifacts(hash);
        CREATE INDEX IF NOT EXISTS idx_grants_client_book
            ON grants(client, book);
        CREATE INDEX IF NOT EXISTS idx_grants_hash
            ON grants(hash);
        CREATE INDEX IF NOT EXISTS idx_paired_clients_token
            ON paired_clients(token_sha256);
        CREATE INDEX IF NOT EXISTS idx_sync_deltas_vault_cursor
            ON sync_deltas(client, vault_id, cursor);

        CREATE TRIGGER IF NOT EXISTS execution_finished
        AFTER UPDATE OF status ON executions
        WHEN NEW.status IS NOT OLD.status
        BEGIN
            UPDATE executions
            SET finished = CASE WHEN NEW.status IN {FINISHED_SQL}
                THEN CAST(strftime('%s','now') AS INTEGER) ELSE NULL END
            WHERE id = NEW.id;
        END;

        PRAGMA user_version = 200;"
    ))
}

pub(crate) fn exec_key(client: &str, execution_id: &str) -> String {
    format!("{client}/{execution_id}")
}

pub(crate) fn public_id<'a>(client: &str, key: &'a str) -> &'a str {
    key.strip_prefix(client)
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or(key)
}

pub(crate) fn dbjson(s: String) -> Value {
    serde_json::from_str(&s).unwrap_or(Value::Null)
}

pub(crate) fn book_state(
    db: &Connection,
    client: &str,
    book: &str,
) -> Result<Option<String>, ApiError> {
    db.query_row(
        "SELECT state FROM client_books WHERE client=?1 AND book=?2",
        params![client, book],
        |r| r.get(0),
    )
    .optional()
    .map_err(internal)
}

pub(crate) fn forget_executions(tx: &Connection, keys: &[String]) -> Result<(), ApiError> {
    for key in keys {
        for sql in [
            "DELETE FROM events WHERE execution=?1",
            "DELETE FROM commands WHERE execution=?1",
            "DELETE FROM execution_artifacts WHERE execution=?1",
            "DELETE FROM executions WHERE id=?1",
        ] {
            tx.execute(sql, [key]).map_err(internal)?;
        }
    }
    Ok(())
}

pub(crate) fn release_unused(tx: &Connection, cutoff: u64) -> Result<(), ApiError> {
    tx.execute(
        "DELETE FROM grants WHERE granted<=?1 AND NOT EXISTS (
            SELECT 1 FROM execution_artifacts a
            JOIN executions e ON e.id = a.execution
            WHERE e.client = grants.client AND e.book = grants.book AND a.hash = grants.hash
         )",
        [cutoff as i64],
    )
    .map_err(internal)?;
    tx.execute(
        "DELETE FROM artifacts WHERE NOT EXISTS (SELECT 1 FROM grants g WHERE g.hash = artifacts.hash)",
        [],
    )
    .map_err(internal)?;
    Ok(())
}

pub(crate) fn append_event(
    db: &Connection,
    id: &str,
    mut event: Value,
    retained: usize,
) -> Result<u64, ApiError> {
    let (seq, attempt_seq): (u64, u64) = db
        .query_row(
            "SELECT next_sequence, attempt_next_sequence FROM executions WHERE id=?1",
            [id],
            |r| Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64)),
        )
        .map_err(internal)?;
    if let Some(received) = event.get("sequence") {
        if received.as_u64() != Some(attempt_seq) {
            return Err(crate::error::bad(
                "integrity_failure",
                "Event sequence must remain attempt-local and monotonic",
            ));
        }
    } else {
        event["sequence"] = json!(attempt_seq);
    }
    db.execute(
        "INSERT INTO events(execution, sequence, event) VALUES(?1, ?2, ?3)",
        params![id, seq as i64, event.to_string()],
    )
    .map_err(internal)?;
    db.execute(
        "UPDATE executions SET next_sequence=next_sequence+1, attempt_next_sequence=attempt_next_sequence+1 WHERE id=?1",
        [id],
    )
    .map_err(internal)?;
    db.execute(
        "DELETE FROM events WHERE execution=?1 AND sequence < ?2",
        params![
            id,
            seq.saturating_add(1).saturating_sub(retained as u64) as i64
        ],
    )
    .map_err(internal)?;
    Ok(seq + 1)
}

pub(crate) fn begin_deleting_book(
    db: &Connection,
    client: &str,
    book: &str,
    retained: usize,
) -> Result<Vec<String>, ApiError> {
    db.execute(
        "UPDATE client_books SET state='deleting' WHERE client=?1 AND book=?2",
        params![client, book],
    )
    .map_err(internal)?;
    let error = json!({"code":"cancelled","message":"The book is being deleted","retryable":false});
    let queued: Vec<(String, u32)> = {
        let mut stmt = db
            .prepare("SELECT id, attempt FROM executions WHERE client=?1 AND book=?2 AND status='queued'")
            .map_err(internal)?;
        stmt.query_map(params![client, book], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(internal)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(internal)?
    };
    let mut cancelled_keys = Vec::with_capacity(queued.len());
    for (id, attempt) in queued {
        let public = public_id(client, &id).to_string();
        db.execute(
            "UPDATE executions SET status='cancelled', revision=revision+1, fence=fence+1, lease=0, error=?1 WHERE id=?2",
            params![error.to_string(), id],
        )
        .map_err(internal)?;
        append_event(
            db,
            &id,
            json!({
                "execution_id": public,
                "attempt_id": format!("{public}-attempt-{}", attempt.max(1)),
                "type": "cancelled",
                "error": error
            }),
            retained,
        )?;
        cancelled_keys.push(id);
    }
    Ok(cancelled_keys)
}

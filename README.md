# Whisperbook Companion

Private HTTPS job host that runs independently released Whisperbook processor CLIs or C libraries and keeps their jobs and artifacts in its own durable ledger.

**About.** This is a personal, experimental project, built with substantial help from AI coding agents (Claude Code and Codex); commits made with Claude Code carry `Co-Authored-By` trailers. Where the docs mention "the owner", they mean the maintainer.

```mermaid
flowchart LR
  client["Client (phone)"] -- "HTTPS + bearer token" --> api["/v1 API (axum)"]
  api --> ledger[("SQLite ledger (WAL, FULL sync)")]
  api --> store[("data/objects/SHA256")]
  ledger --> pool["Worker pool (leases + fence)"]
  pool -- "read-only input links" --> attempt["Attempt store"]
  attempt --> cmd["Command module: execute --store PATH"]
  attempt --> lib["Library module: warm worker loads C library"]
  cmd & lib -- "NDJSON events" --> pool
  pool -- "verified outputs" --> store
  api -. "optional telemetry relay" .-> otlp["OTLP/HTTP JSON collector"]
  pool -. "content-free logs + metrics" .-> otlp
```

```mermaid
stateDiagram-v2
  [*] --> queued
  queued --> running: worker claims, fence +1
  running --> completed
  running --> failed
  running --> cancelled
  queued --> cancelled
  failed --> queued: CAS retry (retryable, under max_attempts)
```

| Endpoint | Purpose |
|---|---|
| `GET /v1/capabilities` | Host version, limits, features, processor capabilities |
| `PUT` / `GET /v1/artifacts/SHA256?book_id=BOOK` | Upload or fetch content-addressed bytes (single byte range) |
| `POST /v1/books`, `DELETE /v1/books/ID` | Client-created books (when `client_books` is on) |
| `POST /v1/executions` | Submit a job; identical repeat is idempotent, changed request is 409 |
| `GET` / `DELETE /v1/executions/ID`, `.../events?cursor=N` | Snapshot, collect a finished job, event stream |
| `POST /v1/executions/ID/control` | `cancel` or `retry` with `expected_revision` |
| `POST /v1/telemetry` | Relay a phone's records (409 `telemetry_off` unless configured) |
| `POST /v1/pair` | One-time pairing; returns a bearer token |

| Limit or default | Value |
|---|---|
| Processor wall time / event size / diagnostics | 300 s / 1 MiB / 64 KiB |
| `max_workers` per library module | 1 to 8 (default 1) |
| Finished-job retention / upload grace / books / bytes per client | 86400 s / 600 s / 64 / 4 GiB |

## Run and verify

```sh
cargo build --locked --release
./target/release/whisperbook-companion serve --config config.local.json
cargo fmt --check && cargo test --locked && cargo clippy --locked --all-targets -- -D warnings
python3 tests/https_smoke.py target/debug/whisperbook-companion
```

Version 0.5.0. A book's files are kept only while a job needs them; finished jobs go on `DELETE` or after the retention time. Phones are added with `invite --client NAME` and removed with `revoke --client NAME`. Processors are trusted local programs; the adapter is not an OS sandbox.

Without `tls_cert`/`tls_key` the host creates a self-signed certificate (localhost plus `dev_cert_names`) and prints its SHA-256 fingerprint; verify it before pairing. Ledger migrations are one-way: see the journal before downgrading. A `Dockerfile` is included. Telemetry records follow whisperbook-contracts' `telemetry-record`.

**Bearer tokens at rest.** A paired client's bearer token is stored in plaintext in the ledger (`DATA_DIR/ledger.sqlite3`, table `paired_clients`), and tokens of clients listed in the config file are plaintext in that file; only invite tokens are stored as SHA-256. Protect the data directory and config file as secrets.

**Voice licences when hosting.** The host itself bundles no models. If it runs Whisperbook Voice with the French Piper voice Tom, that voice is AGPL-3.0: serving its speech to users over a network requires offering them the corresponding source (ADR 0017 in rune-whisperbook). The same Piper runtime includes eSpeak-ng (GPL-3.0-or-later); see [whisperbook-voice](https://github.com/whisperbook-app/whisperbook-voice).

License: [MIT](LICENSE).

History and detailed notes: [docs/journal.md](docs/journal.md)

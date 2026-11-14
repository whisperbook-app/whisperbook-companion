# Whisperbook Companion

Private HTTPS job host for independently released Whisperbook processor CLIs. Version 0.1.0. Rust, MIT. This repository owns its SQLite ledger, artifact store, validation and subprocess adapter. It does not link sibling implementations or ship a shared SDK.

## Run

```sh
cargo build --locked --release
./target/release/whisperbook-companion serve --config config.local.json
```

Example startup-owned configuration (replace executable paths and tokens):

```json
{
  "bind": "127.0.0.1:9443",
  "data_dir": "./data",
  "workers": 2,
  "lease_seconds": 30,
  "max_attempts": 3,
  "max_artifact_bytes": 67108864,
  "retained_events": 1000,
  "clients": [
    {"client_id":"phone", "token":"REPLACE_WITH_A_RANDOM_SECRET_AT_LEAST_16_CHARACTERS", "book_ids":["my-book"]}
  ],
  "modules": [
    {"adapter_id":"whisperbook-document", "adapter_version":"0.1.0", "binary":"/opt/whisperbook/whisperbook-document", "args":[], "operations":["document.capture","document.extract","document.prepare","document.reconcile"]}
  ]
}
```

All module paths must be existing absolute paths. The configured executable/arguments allowlist is never accepted in a request. Each binary must support `describe` (one JSON document) and `execute --store PATH` (one JSON Invocation on stdin; NDJSON events on stdout; diagnostics on stderr). Descriptions are checked on startup; module failure stops startup. Actual feature/model support remains the exact processor's responsibility: adapter IDs/versions must match, no features or adapters are silently substituted, and nonempty `required_features` are rejected until this host negotiates them.

HTTPS is the default. Set both `tls_cert` and `tls_key` to use a provisioned PEM certificate/key. Without them, the host persists a development self-signed certificate for localhost/127.0.0.1 and prints its **DER certificate SHA-256** fingerprint to stderr. Verify the fingerprint out of band before pairing and pin that certificate. Never transmit the pairing/bearer token to an unverified server. Phone connections require an appropriate provisioned certificate or explicit fingerprint pinning. Native UI/Android Keystore handling is outside this host.

Optional one-time pairing: configure `pairing_token` (random, at least 16 characters) and `pairing_book_ids`. `POST /v1/pair` with `{"pairing_token":"...","client_id":"phone"}` returns a newly generated bearer token. Consumption and the new client survive restart; the same token cannot be reused. Pairing grants only the explicitly configured books. Protect configuration and data files; the host makes its data directory private on Unix. Book IDs have no wildcard interpretation.

For isolated automated tests only, `serve --config config.local.json --http-loopback` permits plain HTTP on a loopback bind. Any non-loopback bind with this flag is rejected.

## HTTPS API

Every endpoint except the one-time pairing exchange requires `Authorization: Bearer TOKEN`. An authenticated client can read only its own executions and its grants for explicitly permitted books. Hash knowledge does not grant access. There is no global-store listing or automatic synchronization.

- `GET /v1/capabilities`: host protocol/version/limits, configured operations, and processor capability documents.
- `PUT /v1/artifacts/SHA256?book_id=BOOK`: exact raw body bytes plus headers `x-artifact-schema-id`, `x-artifact-schema-version`, `x-artifact-media-type`, `x-artifact-byte-length`. SHA-256, length, metadata, and canonical JSON envelope identity are checked before granting access. Returns `{"artifact":ArtifactRef}`. Repeating identical bytes/reference is idempotent.
- `GET /v1/artifacts/SHA256?book_id=BOOK`: verifies stored bytes before returning them; supports a single RFC byte range (`bytes=start-end`, `bytes=start-`, or `bytes=-count`). Invalid/unsatisfiable ranges return 416. Unauthorized hash probes reveal no existence information. ETag is the quoted content digest.
- `POST /v1/executions`: `{"execution_id":"capture-1","book_id":"my-book","request":Request}`. Rejects duplicate JSON keys and unsafe integers before computing SHA-256 of RFC 8785 request bytes. A repeated owner/book/ID/request returns the existing execution; a changed request returns 409. The complete tuple for each payload/model/transitive artifact reference must be in `request.input_artifacts` and already granted to this client/book.
- `GET /v1/executions/ID`, `GET /v1/executions/ID/events?cursor=N`, and `POST /v1/executions/ID/control` observe/control a job. Control body is `{"command_id":"cancel-1","expected_revision":1,"action":"cancel"}` or action `retry`. Command IDs bind immutable controls; retries return their saved response. Stale revisions return 409.

Execution responses are HTTP host envelopes:

```json
{
  "revision": 1,
  "cursor_expired": false,
  "next_cursor": 0,
  "snapshot": {
    "execution_id": "capture-1",
    "request_digest": "64-lowercase-hex-characters",
    "state": "running",
    "last_sequence": -1,
    "fence": 1,
    "attempt_id": "capture-1-attempt-1",
    "lease_expires_at_ms": 0,
    "events": []
  }
}
```

`snapshot` follows the transport-independent v1 execution snapshot; the shown digest and timestamp are explanatory placeholders. Optional `result`/`error` are included only when present. Cursor is the **next sequence to fetch**, starts at 0, and is returned as `next_cursor`. The HTTP cursor is independent of portable event identity. Portable event sequences restart at 0 for each attempt and are preserved unchanged; `snapshot.last_sequence` describes the current attempt. If retention expired a cursor, `cursor_expired:true` returns the current durable snapshot plus remaining events so the client can resume without assuming lost incremental history. Snapshots include the terminal result independently of retained events. Polling does not hold job ownership: jobs continue when a client disconnects.

Example request for inline capture:

```json
{
  "execution_id":"capture-1",
  "book_id":"my-book",
  "request":{
    "operation_id":"document.capture",
    "operation_version":1,
    "payload":{"content_utf8":"Hello world.","media_type":"text/plain","source_name":"example.txt","language":"en"},
    "input_artifacts":[],
    "required_features":[],
    "execution_profile":{"profile_id":"default","adapter_id":"whisperbook-document","adapter_version":"0.1.0","model_assets":[],"settings":{}}
  }
}
```

```sh
curl --cacert data/dev-cert.pem -H "Authorization: Bearer $COMPANION_TOKEN" \
  -H 'Content-Type: application/json' --data-binary @capture.json \
  https://localhost:9443/v1/executions
```

## Durability and execution boundaries

SQLite uses WAL and FULL synchronization. Content is SHA-256 addressed under `data/objects/SHA256`; atomic file writes are flushed before reference/grant/event transactions commit. Full reference tuples are immutable. A completion or committed audio chunk cannot become observable before all referenced/transitive output bytes have been verified and committed. Missing, corrupt, noncanonical, oversized or symlink output files fail the attempt. Malformed/out-of-order/cross-attempt events and provenance/profile mismatches also fail.

A fixed worker pool claims jobs transactionally, increments the fence on every attempt, renews leases, and checks the live fence before publishing. Each processor receives an isolated directory containing copies of the declared inputs, never the global artifact store. Configured processor binaries are trusted local programs; this adapter is **not an operating-system sandbox**. Each processor has a 300-second wall limit, 1 MiB event limit, bounded retained diagnostics (64 KiB), and the configured individual artifact-size limit. Worker count is bounded; aggregate disk quotas and memory isolation require deployment-level controls.

Cancellation and completion compete in one SQLite transaction; exactly one terminal state wins. Cancellation increments the fence immediately; the live subprocess is killed on the next 250 ms supervisor check. A late/stale completion cannot adopt output. Control retry requires a retryable failure and is bounded by `max_attempts`. There is no automatic retry loop. On restart, queued jobs resume; interrupted running jobs become `failed` with `unavailable`, `retryable:true` and an explicit worker-lost message. The client must issue a CAS retry, which gets a new attempt and higher fence. An exclusive data-directory lock prevents two live hosts from recovering each other's jobs. Ctrl-C stops admission and aborts this host's workers; abrupt OS/process termination can leave an externally spawned subprocess running, but it cannot publish into the ledger.

The ledger is host-private. Logical book adoption, accepted IDs, render selection, and conductor state are separate. This host exposes execution results; it does not adopt them into a book.

## Verify

```sh
cargo fmt --check
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

Tests exercise simultaneous duplicate submits, immutable request conflicts, cancel/complete races, stale fences, missing/corrupt output rejection, partial NDJSON lines across supervisor ticks, bearer/book/execution scopes, upload digest/length verification, range bounds, cursor expiry, bounded workers, queued restart recovery, explicit interrupted-worker retry, one-time pairing persistence, and exact adapter-version matching. Processor fixtures are synthetic protocol probes and make no narration-quality claim.

# Journal

Dated project notes; older material moved here from the README.

## 2026-11-27: former README

### Whisperbook Companion

Private HTTPS job host for independently released Whisperbook processor CLIs or C libraries. Version 0.5.0. Rust, MIT. This repository owns its SQLite ledger, artifact store, validation and subprocess adapter. It does not link sibling implementations or ship a shared SDK.

#### Run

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

All module paths must be existing absolute paths. The configured executable/arguments allowlist is never accepted in a request. Each binary must support `describe` (one JSON document). A command module's binary must also support `execute --store PATH` (one JSON Invocation on stdin; NDJSON events on stdout; diagnostics on stderr); a library module's binary needs only `describe`, since its jobs run in `worker` processes that load its `library`. Descriptions are checked on startup; module failure stops startup. Actual feature/model support remains the exact processor's responsibility: adapter IDs must match and no features or adapters are silently substituted. A request's `adapter_version` is accepted when it equals the module's configured `adapter_version` (which `describe` must report at startup) or when the module's held `describe` document lists the request's `profile_id` at that `adapter_version` among the operation's profile entries; the processor receives the request unchanged (the version is never rewritten). Its result's `implementation_provenance.execution_profile` must still equal the request exactly, while `implementation_provenance.adapter_version` may name either the requested version or the installed one (the implementation that ran). Any other version is refused as `unsupported_profile` with a message naming it, and with no description held only the configured version is accepted. Nonempty `required_features` are accepted only when the module's `describe` document advertises every one for the operation (operation entry or matching profile entry); anything else is refused as `unsupported`, and with no description held all are refused.

HTTPS is the default. Set both `tls_cert` and `tls_key` to use a provisioned PEM certificate/key. Without them, the host persists a development self-signed certificate for localhost/127.0.0.1 plus any `dev_cert_names` and prints its **DER certificate SHA-256** fingerprint to stderr. Verify the fingerprint out of band before pairing and pin that certificate. Never transmit the pairing/bearer token to an unverified server. Phone connections require an appropriate provisioned certificate or explicit fingerprint pinning. Native UI/Android Keystore handling is outside this host.

`dev_cert_names` (default `[]`) lists extra names for the self-signed certificate, so a phone on the LAN can reach the host by its LAN name or address: entries that parse as IP addresses become IP SANs, the rest DNS names (for example `["192.168.1.20","mac-studio.local"]`). The set of names is recorded in `data_dir/dev-cert-names.txt`; the names are compared as a sorted set (order does not matter); changing the set regenerates the certificate and key at the next start, which prints "dev certificate regenerated; previously pinned phones must pair again" and the new fingerprint. Until `serve` has restarted, `invite` prints `certificate_sha256: null` with a note instead of the old fingerprint; restart `serve` and run `invite` again. A provisioned `tls_cert`/`tls_key` ignores it. Settle `dev_cert_names` before inviting phones: every phone pinned to the old certificate must be invited and paired again after a change.

Optional one-time pairing: configure `pairing_token` (random, at least 16 characters) and `pairing_book_ids`. `POST /v1/pair` with `{"pairing_token":"...","client_id":"phone"}` returns a newly generated bearer token. Consumption and the new client survive restart; the same token cannot be reused. Pairing grants only the explicitly configured books. Protect configuration and data files; the host makes its data directory private on Unix. Book IDs have no wildcard interpretation.

Per-phone invites: while `serve` is running (or stopped), `whisperbook-companion invite --config config.local.json --client NAME` prints `{"client_id":"NAME","pairing_token":"...","certificate_sha256":"HEX"}`. The token is random, valid once and only for that client ID; the ledger keeps only its SHA-256 (the token is shown once, on that stdout, and never logged). `certificate_sha256` is the DER SHA-256 of the certificate the server will present (the provisioned `tls_cert`, else the development certificate); if none exists yet it is `null` with a `certificate_note`, and the fingerprint is printed when `serve` first starts. Pairing with an invite (`POST /v1/pair` as above, with that `client_id`) grants no fixed books (`book_ids` is `[]`): with `client_books` on, the phone creates its own. A wrong client ID or token gives 403 and does not consume the invite. Reissuing for a client replaces its earlier invite, used or not. The single `pairing_token` configuration path is unchanged and independent. The `invite` command opens the ledger directly (5 s busy timeout), so it never contends for the data-directory lock.

Re-pairing a phone (a new phone, a reinstalled app, a new certificate): run `invite --client NAME` for the client that is already paired. Pairing with that new one-time token replaces the client's bearer token, so the old token stops working at that moment, and keeps its books, grants and executions; the response has the same `client_id` and the client's existing `book_ids`.

Revoking a phone: `whisperbook-companion revoke --config config.local.json --client NAME` drops the client's bearer token (every request is 401 from then on) and its unused invite, and marks every book it created `deleting`, as `DELETE /v1/books` does: queued jobs there are cancelled, running ones finish, and the serving host's sweep (every 2 s, and at startup) then removes the books' data. It prints `{"client_id":"NAME","token_dropped":true,"invite_cancelled":false,"books_deleting":N}`; running it again is harmless (`"token_dropped":false`). Like `invite`, it opens the ledger directly and works while `serve` runs. A configured `clients` entry is revoked by removing it from the configuration file. A revoked client can be invited again and pairs as a new client with no books; its executions in configured books stay in the ledger.

##### Modules, libraries and own books

Each `modules` entry takes `adapter_id`, `adapter_version`, `binary`, `args`, `operations` and:

- `kind`: `"command"` (default; one `binary execute --store ATTEMPT` process per job) or `"library"` (jobs share warm `worker` processes that keep a C library loaded).
- `library`: absolute path of the processor's C library (`library` kind only).
- `symbol_prefix`: the library's C symbol prefix, matching `^wb_[a-z]+$`.
- `store`: the module's host store directory; `resident_assets` live in `<store>/objects/<sha256>`.
- `resident_assets`: model files (artifact references) the module keeps in its store. Jobs may name them in `model_assets` without a client grant; they are hard-linked into the attempt, never copied, imported or granted. The store must be on the same filesystem as `data_dir`. Startup refuses a resident asset whose file is missing, differs from its length or digest, lies on another filesystem, or is writable by anyone, since a processor could change it in place: run `chmod a-w` on it. Permissions belong to the file (the inode), so this also makes every other hard link to it read-only. Files in `<store>/profiles/` are linked into every worker store as they are; their permissions are not checked, so keep them read-only too if a processor must not change them. Since every resident asset is linked into every worker store, a result's `output_refs` may never name one, and any other reference whose bytes are one of the module's resident assets (in an event, or nested in an output) fails the attempt with `integrity_failure`, unless the request's `model_assets` names exactly that reference, which is then skipped.
- `max_workers`: worker processes that may run at once for the module, 1 to 8 (default 1). Each worker seat `n` owns one attempt store, `data_dir/attempts/<adapter_id>-worker-<n>`, given to every job it runs, so a processor that keys warm state by its store path stays warm. Between jobs the store keeps only its hard links to the module's resident model assets (`objects/<sha256>` for every `resident_assets` entry) and `profiles/*`: each is made once per seat and kept while it is the module store's own file (same inode), so its ctime does not change from job to job; a missing or different one is linked again. Everything else a job leaves (its inputs and outputs in `objects/`, `engine-work/`, any other file or directory) is removed when the job ends and again before the next one, which then gets its inputs linked in. After a worker dies or is killed, the next job first waits for it to exit, then the store is emptied completely, kept links included, and linked afresh. Worker stores are also cleared at startup. A library module's `adapter_id` must be 1..64 characters from `[A-Za-z0-9._-]`, since it names these stores. Command modules keep a fresh attempt store per job.

Top-level: `worker_binary` is the executable run as `worker` for library modules (default: this binary; the `worker --library PATH --prefix PREFIX` subcommand serves a library over stdin/stdout). `client_books` (default `false`) lets paired clients create and delete their own books; `max_books_per_client` (default 64) and `max_bytes_per_client` (default 4 GiB) limit only client-created books, not the configured `book_ids`. Capability `features` lists `invites` always and `client_books` only when enabled, alongside `library_workers`, `resident_model_assets`, `listed_versions` (listed adapter versions are accepted) and `worker_stores` (one store per library worker).

- `POST /v1/books` with `{"book_id":"..."}` (IDs of 1..128 characters from `[A-Za-z0-9._:-]`) creates a book owned by the caller; repeating it is idempotent. 403 `client_books_disabled` when off; 409 `book_limit` past the limit; 409 `book_deleting` while that book is being deleted.
- `DELETE /v1/books/ID` deletes a client-created book. It cancels the book's queued jobs at once; running jobs, including a claimed library job still waiting for a worker seat, are not cancelled and run to their end (each processor run is limited to 300 s). Meanwhile the book is `deleting`: uploads, downloads, submissions, retries and `POST /v1/books` for it return 409 `book_deleting`, while its executions can still be observed and cancelled. Once no job of the book runs, its executions, events, grants, attempt stores and the host objects no other grant holds are removed. The response state is `deleting` (a job still runs) or `deleted`; repeating it is harmless. 403 `client_books_disabled` when `client_books` is off; 403 `forbidden` for a configured book, which clients cannot delete.

For isolated automated tests only, `serve --config config.local.json --http-loopback` permits plain HTTP on a loopback bind. Any non-loopback bind with this flag is rejected.

#### HTTPS API

Every endpoint except the one-time pairing exchange requires `Authorization: Bearer TOKEN`. An authenticated client can read only its own executions and its grants for explicitly permitted books. Hash knowledge does not grant access. There is no global-store listing or automatic synchronization.

- `GET /v1/capabilities`: host protocol/version/limits, configured operations, and processor capability documents.
- `PUT /v1/artifacts/SHA256?book_id=BOOK`: exact raw body bytes plus headers `x-artifact-schema-id`, `x-artifact-schema-version`, `x-artifact-media-type`, `x-artifact-byte-length`. SHA-256, length, metadata, and canonical JSON envelope identity are checked before granting access. A reference's `schema_version` (header or JSON) may be any integer from 1 up, since Companion does not interpret schemas; 0, negative, non-integer or missing versions are refused. A JSON artifact's envelope `schema_id`/`schema_version` must equal its reference exactly, for uploads and processor outputs alike (no version substitution). Returns `{"artifact":ArtifactRef}`. Repeating identical bytes/reference is idempotent.
- Past `max_bytes_per_client`, an upload to a client-created book returns 409 `quota_exceeded`. The limit counts the distinct objects the client uploaded (`PUT /v1/artifacts`) into its created books, each once by its `byte_length`. Job outputs never count, not even when the client later sends the same bytes again (a grant keeps the origin it was made with), and configured `book_ids` are not counted. Grants that existed before 0.2.5 count as not uploaded, since the ledger cannot tell which ones were. `GET /v1/capabilities` lists `max_books_per_client` and `max_bytes_per_client` under `limits`.
- `GET /v1/artifacts/SHA256?book_id=BOOK`: verifies stored bytes before returning them; supports a single RFC byte range (`bytes=start-end`, `bytes=start-`, or `bytes=-count`). Invalid/unsatisfiable ranges return 416. Unauthorized hash probes reveal no existence information. ETag is the quoted content digest.
- `POST /v1/executions`: `{"execution_id":"capture-1","book_id":"my-book","request":Request}`. Rejects duplicate JSON keys and unsafe integers before computing SHA-256 of RFC 8785 request bytes. A repeated owner/book/ID/request returns the existing execution; a changed request returns 409. The complete tuple for each payload/model/transitive artifact reference must be in `request.input_artifacts`, and each must already be granted to this client/book, except a resident model asset of the request's module named exactly in `execution_profile.model_assets`: it is server-held and needs no grant.
- `GET /v1/executions/ID`, `GET /v1/executions/ID/events?cursor=N`, and `POST /v1/executions/ID/control` observe/control a job.
- `DELETE /v1/executions/ID` tells the host the client has collected a finished job (completed, failed, cancelled or worker lost): the execution, its events and commands are forgotten, and every file of its book that no remaining job of that client and book uses, and that was granted more than `upload_grace_seconds` ago, is released at once. Returns `{"execution_id":"ID","state":"deleted"}`. 409 `execution_active` for a queued or running job (cancel it first); 404 for an unknown or another client's job, or one already deleted. A later submission naming a released input gets 403 `forbidden`, the answer on which a client sends that input again. Control body is `{"command_id":"cancel-1","expected_revision":1,"action":"cancel"}` or action `retry`. Command IDs bind immutable controls; retries return their saved response. Stale revisions return 409.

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

#### Telemetry

Optional, off unless configured: `"telemetry":{"endpoint":"http://127.0.0.1:4318","interval_seconds":10}` sends logs and metrics as OTLP/HTTP JSON to a collector, for example one `grafana/otel-lgtm` container (`docker run -p 3000:3000 -p 4318:4318 grafana/otel-lgtm`, dashboards on port 3000). The endpoint is plain `http://HOST:PORT` with an optional base path; a bad one stops startup. Every `interval_seconds` (default 10) the host samples each module's queue and sends what it holds; a collector that is down only loses those records (at most 10,000 are kept between exports), never delays a job.

A paired phone whose listener turned sending on posts its own records to `POST /v1/telemetry` as `{"records":[...]}` (1 to 500), each a `telemetry-record` with `host` `phone`. The host parses every record strictly against the contract (closed fields, the fixed names, units and attribute list, typed values); one record that breaks a rule refuses the whole batch with 400 `invalid_record` and a message naming only its position and the rule, never its content. Accepted records join this host's own and go to the same collector; the client is not named in them. Without `telemetry` configured the endpoint answers 409 `telemetry_off`, and `GET /v1/capabilities` lists `telemetry_relay` only when it is.

Records follow whisperbook-contracts' `telemetry-record` (1.2.0 proposal, `docs/telemetry.md`) and carry no book content. Names: `job.submitted`, `job.completed`, `job.failed`, `job.retried` (logs); `job.duration` (ms), `job.attempts`, `job.failures`, `queue.depth` (metrics, as gauges). Attributes, all typed in `src/telemetry.rs`: `host` (`server`), `component` (document, cast, voice, else companion), `operation_id`, `adapter_version` and `error_code` only when they match the contract's patterns, and `job_hash`, the SHA-256 of a random per-installation salt (`data_dir/telemetry-salt`, 0600, never sent) and the job's ledger key. Book ids, client names, execution ids, error messages and paths have no field to go in. The exporter is this repository's own (OTLP/HTTP JSON over `hyper`), not the OpenTelemetry SDK, which would add a large dependency tree for four logs and four gauges.

#### Retention: no book state

The host keeps a book's files only while a job needs them (ADR 0021 in rune-whisperbook). Each job records the files it uses: its request's `input_artifacts` and every output it published. A file stays while any remaining job of its client and book uses it. A job is removed when its client deletes it, or `job_retention_seconds` (default 86400, 24 hours) after it finished, whether or not it was collected; queued and running jobs never expire. An upload that no job uses yet is kept `upload_grace_seconds` (default 600), so it outlives the gap before its job is submitted; uploading the same bytes again restarts that clock. A sweep runs every 60 s while `serve` runs. Server-held model files (`resident_assets`) are not grants and are never touched. The book scope a phone created stays until it deletes it; it holds no files once its jobs are gone. Configured `book_ids` follow the same rule. `GET /v1/capabilities` lists both durations under `limits`.

#### Durability and execution boundaries

SQLite uses WAL and FULL synchronization. Content is SHA-256 addressed under `data/objects/SHA256`; atomic file writes are flushed before reference/grant/event transactions commit. Full reference tuples are immutable. A completion or committed audio chunk cannot become observable before all referenced/transitive output bytes have been verified and committed. Missing, corrupt, noncanonical, oversized or symlink output files fail the attempt. Malformed/out-of-order/cross-attempt events and provenance/profile mismatches also fail. Those failures, caused by the processor, are `integrity_failure` and not retryable. A failure of the host itself is `unavailable` with `retryable:true`, so a CAS retry can run the job again: an attempt or worker store that cannot be made or emptied, an input or model link that cannot be made or replaced, an input that cannot be read, an output that cannot be stored (a full disk, for example), a processor that cannot be started, or a ledger error.

One version per pool: at startup the host records the identity (device, inode, length, modification time) of every file whose code a module's jobs run: a library module's `library`, a command module's `binary` and each argument that names a file. Before every job it checks them again. When one changed (a newer build copied over it, for example), every job of that module fails as `unavailable` (retryable) with a message naming the file, until the host restarts and reads `describe` again. Otherwise a worker started after the change would load other code than the warm workers beside it and than the description the host advertises.

A fixed worker pool claims jobs transactionally, increments the fence on every attempt, renews leases, and checks the live fence before publishing. Each command processor receives a fresh attempt directory per attempt, and each library worker a fixed one that keeps between jobs only its read-only links to the module's resident assets and profiles, everything else being removed after and before every job; in either, the declared inputs are hard-linked read-only host objects (resident model assets are likewise linked from the module store), never the global artifact store itself; host objects are written read-only (0o400) so a processor cannot alter them. When a hard link is impossible (for example across file systems) an ordinary input falls back to a private copy (0o600) in the attempt directory; resident model assets are never copied. Fences are drawn from a host-wide counter, so a fence value is never reused, not even after a book or execution is deleted. Configured processor binaries are trusted local programs; this adapter is **not an operating-system sandbox**. Each processor has a 300-second wall limit, 1 MiB event limit, bounded retained diagnostics (64 KiB), and the configured individual artifact-size limit. Worker count is bounded; aggregate disk quotas and memory isolation require deployment-level controls.

Cancellation and completion compete in one SQLite transaction; exactly one terminal state wins. Cancellation increments the fence immediately; the live subprocess is killed on the next 250 ms supervisor check. A late/stale completion cannot adopt output. Control retry requires a retryable failure and is bounded by `max_attempts`. There is no automatic retry loop. On restart, queued jobs resume; interrupted running jobs become `failed` with `unavailable`, `retryable:true` and an explicit worker-lost message. The client must issue a CAS retry, which gets a new attempt and higher fence. An exclusive data-directory lock prevents two live hosts from recovering each other's jobs. Ctrl-C stops admission and aborts this host's workers; abrupt OS/process termination can leave an externally spawned subprocess running, but it cannot publish into the ledger.

Ledger migrations happen at startup and are one-way. 0.2.0 rewrote execution keys to `{client}/{id}`: a 0.1.0 binary no longer finds those executions, so do not go back to 0.1.0 after running 0.2.x. 0.2.5 adds the grant origin column `grants.uploaded`: an older binary cannot write grants into that ledger (its uploads and job imports fail). To go back to 0.2.4, stop `serve` and first run `sqlite3 data/ledger.sqlite3 'ALTER TABLE grants DROP COLUMN uploaded'` (SQLite 3.35 or later); 0.2.5 adds the column again at its next start, every existing grant then counting as not uploaded.

0.3.0 adds `grants.granted`, `executions.finished`, the table `execution_artifacts` and the trigger `execution_finished`. At the upgrade every clock starts: existing grants count as granted, and existing finished jobs as finished, at that moment; the files each existing job uses are read from its request, result and retained events. 0.2.5 runs on a 0.3.0 ledger, but its grants would carry no time and go at 0.3.0's next sweep unless a job holds them. To go back to 0.2.4 or earlier, stop `serve` and run `sqlite3 data/ledger.sqlite3 'DROP TRIGGER execution_finished; DROP TABLE execution_artifacts; ALTER TABLE executions DROP COLUMN finished; ALTER TABLE grants DROP COLUMN granted'` (SQLite 3.35 or later), then 0.2.5's step above.

The ledger is host-private. Logical book adoption, accepted IDs, render selection, and conductor state are separate. This host exposes execution results; it does not adopt them into a book.

#### Verify

```sh
cargo fmt --check
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
python3 tests/https_smoke.py target/debug/whisperbook-companion
```

Tests exercise simultaneous duplicate submits, immutable request conflicts, cancel/complete races, stale fences, missing/corrupt output rejection, partial NDJSON lines across supervisor ticks, bearer/book/execution scopes, upload digest/length verification, range bounds, cursor expiry, bounded workers, queued restart recovery, explicit interrupted-worker retry, one-time pairing persistence, exact adapter-version matching, listed adapter versions, one reused store per library worker, resident links kept between jobs, references at schema version 2 and above, a storage limit that counts only uploaded bytes, retryable host-side staging, seat and import failures, token rotation by re-pairing, revoking a phone, and outputs that cannot import a server-held model file the request did not name. Processor fixtures are synthetic protocol probes and make no narration-quality claim.

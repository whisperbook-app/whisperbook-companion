<img src="docs/assets/repository-icon.png" width="112" height="112" alt="" align="right">

# Whisperbook Companion

A private HTTPS job host for Whisperbook. A paired phone can send selected book-preparation work to a server. Companion runs configured processor CLIs or C libraries and returns job events and verified artifacts.

## From submission to results

![Companion workflow from client pairing and submission through a queued job and processor execution to verified results.](docs/assets/workflow.webp)

<details>
<summary>Workflow in text</summary>

1. **Pair the client.** Connect the phone to the host over HTTPS.
2. **Send the inputs.** Upload granted artifacts and submit a job.
3. **Queue the request.** Validate it and record it in the SQLite ledger.
4. **Claim a job lease.** A worker prepares the job’s input store.
5. **Run the processor.** Use a configured CLI or warm C library worker.
6. **Verify and return.** Check outputs and expose events for collection.

</details>

A client can observe, cancel or retry jobs within its grants. Companion uses a durable ledger for job state and a content-addressed store for artifact bytes. Identical submissions are idempotent. The host can optionally relay content-free diagnostics to its configured collector.

## Run and verify

```sh
cargo build --locked --release
./target/release/whisperbook-companion serve --config config.local.json
```

Use the [configuration and pairing guide](docs/journal.md#run) to register processors, configure HTTPS and create a one-time phone invite. The [HTTPS API](docs/journal.md#https-api) covers capabilities, artifact access, executions and job controls.

```sh
cargo test --locked
cargo build --locked
python3 tests/https_smoke.py target/debug/whisperbook-companion
```

Companion is part of the experimental Whisperbook project, built with help from Claude Code and Codex. Source is [MIT licensed](LICENSE). Hosted models and runtimes keep their terms. See [Voice](https://github.com/whisperbook-app/whisperbook-voice#licences) before serving synthesis.

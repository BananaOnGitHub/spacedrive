# Spacedrive Phase 1.1 Handoff: Reliable Resumable Peer Downloads

Status: Provisionally complete on Linux (`feat/phase1-1-resumable-downloads`, base `main` at `8d732054e`, implementation at `bb5c74c55`, validation script at `71c75b8a5`). Windows and iOS runtime validation remain pending.

## 1. Root Cause of the False-Success Condition

During Phase 0.1 two-node testing, killing a receiving daemon (`SIGKILL`) mid-way through a 128 MiB remote pull caused the restarted daemon to report the original job as `Completed` with progress `0.0` and no destination file on disk.

Tracing `FileCopyJob`, `JobExecutor`, and `JobManager` isolated four compounding defects:

1. **Completed-on-empty / failed-batch fallthrough (`core/src/ops/files/copy/job.rs`)**: When `RemoteTransferStrategy` failed or returned an interruption, `FileCopyJob::run` pushed an error into `failed_copies`, kept going through the item loop, emitted `CopyPhase::Complete`, and returned `Ok(...)` unless an unhandled error exited earlier. When a resumed job re-entered with a missing/uncommitted item or interrupted strategy, `completed_indices` / `copied_count` confusion and late error checks allowed `FileCopyJob::run` to exit `Ok` with `copied_count == 0`.
2. **Stray statement semicolon in executor (`core/src/infra/job/executor.rs`)**: `match result` inside `JobExecutor::execute` carried a stray `;` on pause/cancel handling, causing `Ok(ExecStatus::Paused)` and `Ok(ExecStatus::Canceled)` paths to fall through into the error/interrupted branch instead of returning cleanly.
3. **Post-terminal `0.0` progress overwrite and status subscription race (`core/src/infra/job/manager.rs`)**: An async `progress_rx` database flush could overwrite the final row after a terminal status landed, and `resume_interrupted_jobs` / `resume_job` subscribed to `status_rx` and overwrote DB status to `JobStatus::Running` after task dispatch, masking early failures. Additionally, `cancel_job` deleted the job row via `delete_by_id` instead of transitioning it to `JobStatus::Cancelled`, returning `null` to CLI callers.
4. **Additional recovery defects uncovered while validating Phase 1.1** (resolved in commits `848251c5d` and `bb5c74c55`):
   - `FileCopyJob` invoked `ctx.checkpoint()` (`save_checkpoint(job_id, None)`) at `copied_count % 20 == 0` (including `copied_count == 0` on first-file errors), overwriting `job_checkpoints.checkpoint_data` with empty bytes `b""` and breaking `FileCopyDownloadCheckpoints` deserialization on restart.
   - `JobManager::pause_job` left the exited task's handle inside `running_jobs` and omitted `latest_progress` DB persistence, so subsequent `resume_job` calls took a dead in-memory branch (hanging at `Running`) and paused jobs reported progress `0.0`.
   - `FileCopyJob::run` unconditionally adopted a checkpoint's `destination_path` before delegating, masking destination-mismatch checks.
   - `execute_resumable_pull` failed immediately on real-daemon restart if `library.resolve_device_slug` had not yet loaded the peer slug into the library cache before `init_networking()` populated `DeviceManager::resolve_by_slug`.

## 2. False-Success Regression Evidence (Before and After)

Committed independently in `2faa25642` (`fix(jobs): prevent failed or interrupted copy jobs from reporting completion`):

- **Before fix**: Added `core/tests/copy_false_success_test.rs` with `interrupted_remote_pull_restart_never_reports_false_success`. Running it against the pre-fix code reproduced the Phase 0.1 failure verbatim:
  `false success: interrupted pull reported Completed (progress=0, error=None)`
- **After fix (`2faa25642` and final validation pass)**: All 9 tests in `core/tests/copy_false_success_test.rs` pass (`single_file_copy_failure_never_reports_completed`, `direct_remote_pull_failure_never_reports_completed`, `intentional_skip_on_conflict_completes_without_overwriting`, `cancelled_stale_copy_job_records_cancelled_status`, `strategy_execution_failure_never_reports_completed`, `batch_partial_failure_keeps_committed_file_and_fails_job`, `interrupted_remote_pull_restart_never_reports_false_success`, plus 2 volume test-helper checks).

## 3. Selected Download Protocol Architecture

Phase 1.1 implements the identity-bound byte-range streaming contract over a dedicated versioned ALPN protocol `spacedrive/download/1` (`DOWNLOAD_ALPN`), keeping `spacedrive/filetransfer/1` (`FILE_TRANSFER_ALPN`) and `spacedrive/byterange/1` (`BYTERANGE_ALPN`) unchanged.

Wire flow (`core/src/service/network/protocol/download.rs`):

1. `DownloadRequest::OpenManifest { target }` (`Path` or `SourceRelative`): Sender opens a single contained handle beneath an attached registered source root or granted transfer root, verifies pairing state, computes `SourceFileManifest { protocol_version, source_device_id, source_id, rel_segments, file_len, source_version, blake3_full, modified_secs, modified_nanos }`, and confirms handle identity/metadata stayed unchanged across hashing.
2. `DownloadRequest::FetchRangeStream { source_id, rel_segments, expected_version, expected_len, expected_blake3, offset, prefix_blake3 }`: Sender opens a contained handle, validates identity, length, `source_version`, and prefix digest of `[0..offset]` against `prefix_blake3`, emits `DownloadResponse::StreamHeader { start_offset, total_len, chunk_size }`, streams `256 KiB` `DownloadStreamFrame::Chunk { offset, data, chunk_blake3 }` frames, re-checks `DeviceRegistry` pairing every 8 chunks (`AUTH_CHECK_INTERVAL_CHUNKS`) and at EOF, verifies the handle's `(len, mtime, dev/ino)` and full-file BLAKE3 still match the bound manifest, and emits `DownloadStreamFrame::EndOfStream { expected_blake3, total_len }` or `DownloadStreamFrame::Aborted { code, message }`.

Instead of duplicating large source files into full snapshots on the sender, `spacedrive/download/1` enforces single-handle identity, version, prefix digest, and full-file BLAKE3 binding without extra sender disk usage.

## 4. Wire Compatibility and Capability Negotiation

- `spacedrive/filetransfer/1` and `spacedrive/byterange/1` handlers and wire frames remain untouched for existing transfers and peers that predate `spacedrive/download/1`.
- Receiver dials `DOWNLOAD_ALPN` (`connect_download_alpn`). Only when `DOWNLOAD_ALPN` is rejected (or `FILE_TRANSFER_ALPN` succeeds during explicit capability probing) and `verified_bytes == 0` in any checkpoint does the receiver fall back to `RemoteTransferStrategy::execute_pull_legacy_v1`.
- Legacy `/1` fallback logs an explicit non-critical warning that transfers cannot resume across interruptions and still enforces mandatory checksum failure checking (removing legacy silent-skip when checksum verification fails).
- If a download has already persisted `verified_bytes > 0` under a `spacedrive/download/1` checkpoint, silent downgrade to legacy `/1` is refused and fails explicitly.

## 5. Durable Checkpoint Format and Ownership

- **Storage**: `FileCopyDownloadCheckpoints { entries: BTreeMap<usize, DownloadStagingCheckpoint> }` persisted in the existing library `jobs.db` `job_checkpoints` table via `JobContext::{load_state, save_state}` (no extra database or migration system added).
- **Fields per source entry (`DownloadStagingCheckpoint`)**: `staging_id`, `job_id`, `source_index`, `source_device_id`, `source_id`, `rel_segments`, `source_path_display`, `expected_version`, `expected_len`, `expected_blake3`, `modified_secs`, `modified_nanos`, `destination_path`, `partial_path`, `verified_bytes`, `verified_prefix_blake3`, `overwrite`, and `state: DownloadStageState` (`Downloading | VerifiedReadyToCommit | Committed`).
- **Staging separation**: Partial downloads write beside the target path on the destination filesystem as `.sd-dl-<job_id.simple()>-<source_index>.sdpart`, separate from push-transfer `receiving/` journals (`.sd-<uuid>.sdpart`) and `BlockCache`.
- **Ownership validation**: `execute_resumable_pull` verifies `job_id`, `source_index`, `source_device_id`, and `destination_path` match the active job before trusting any checkpoint data. Explicit cancellation (`cancel_job` and in-loop `InterruptionKind::Cancel`) deletes job-owned `.sdpart` files and clears the `job_checkpoints` row without modifying existing destinations.

## 6. Source Identity and Mutation Guarantees

- **Handle-contained reads**: All sender opens route through `common::contain::open_beneath` beneath attached source roots or allowed transfer directories, rejecting `..` components, out-of-root paths, and symlinks pointing outside the root (`AccessDenied` / `InvalidRequest`).
- **Mutation detection**: Binding `(source_version, file_len, blake3_full, prefix_blake3)` detects both between-attempt file replacements (`SourceChanged`) and concurrent in-place overwrites (even when length and `mtime` are preserved).
- **Authorization**: `DeviceRegistry` pairing state is verified on `OpenManifest`, on every `FetchRangeStream`, before retry attempts, every 8 streamed chunks, and before `EndOfStream`. Revoked or unpaired peers receive `DownloadErrorCode::Unauthorized` and cannot resume partial downloads.
- **No mixed-version commits**: Any `SourceChanged` or `NotFound` abort deletes obsolete staged `.sdpart` data without modifying any pre-existing destination file.

## 7. Crash Recovery and Commit Semantics

1. **Checkpoint cadence**: Every `1 MiB` (`CHECKPOINT_INTERVAL_BYTES`) of verified streamed chunks (and on transient stream interruption or pause), `flush_and_checkpoint_partial` flushes and `sync_data()`s the `.sdpart` handle, then persists `verified_bytes` and `verified_prefix_blake3` via `save_checkpoints`.
2. **Recovery inspection (`repair_or_reset_partial`)**: On resume or restart, missing, non-regular, truncated (`len < verified_bytes`), or prefix-corrupted `.sdpart` files are deleted and reset to offset `0`. Oversized partials whose verified `[0..verified_bytes]` prefix passes BLAKE3 are truncated back to `verified_bytes` via `set_len` + `sync_data()` and resumed from `verified_bytes`.
3. **Mandatory verification & atomic publication**: Once all `expected_len` bytes arrive and match `EndOfStream.expected_blake3` and the streaming BLAKE3 digest, `stream_into_staging` independently re-reads and hashes the staged `.sdpart` on disk (`verify_partial_file_prefix_sync`), marks `DownloadStageState::VerifiedReadyToCommit` in `job_checkpoints`, and only then publishes via atomic `rename` (when `overwrite == true`) or `rename_noreplace` (when `overwrite == false`), followed by parent directory `sync_all`.
4. **Pre-existing destination safety**: `FileCopyJob` defers remote `Overwrite` replacement until verified atomic commit rather than trashing existing destination files beforehand, preserving user data if an interruption or failure occurs.
5. **Post-commit recovery (`try_recover_verified_commit`)**: If a crash occurs at `BeforeAtomicCommit`, restart commits directly from the verified `.sdpart` without contacting the peer. If a crash occurs at `AfterAtomicCommitBeforeCleanup`, restart detects the absent `.sdpart` paired with the already-committed verified destination, removes the checkpoint idempotently without `EEXIST` or re-downloading, and completes the job.

## 8. Production Files Modified and Added

From `git diff --stat main..HEAD` (19 files total; 12 core production files, 2 test suites, 1 validation script, 4 docs/status files including Phase 0/0.1/1.1 handoffs):

- `core/src/lib.rs`: Pass `allowed_paths` into `DownloadProtocolHandler` wiring.
- `core/src/service/network/core/mod.rs` and `core/src/service/network/core/event_loop.rs`: Register `DOWNLOAD_ALPN` (`spacedrive/download/1`) and helper `configured_relay_url()`.
- `core/src/service/network/protocol/mod.rs` and `core/src/service/network/protocol/file_transfer.rs`: Export `DownloadProtocolHandler` and shared `allowed_paths_handle()`.
- `core/src/service/network/protocol/download.rs`: New `spacedrive/download/1` protocol implementation.
- `core/src/infra/job/context.rs`: `check_interrupt_kind` and `wait_interrupt_kind` for non-blocking select cancellation/pause.
- `core/src/infra/job/executor.rs`: Pause/cancel executor return fix and pause progress persistence.
- `core/src/infra/job/manager.rs`: Terminal progress/status race fixes, cancelled job status transition with `.sdpart` cleanup, and paused job lifecycle/resume re-dispatch fixes.
- `core/src/ops/files/copy/mod.rs`, `core/src/ops/files/copy/strategy.rs`, `core/src/ops/files/copy/job.rs`, and `core/src/ops/files/copy/resumable_download.rs`: Durable staging, recovery, verification, atomic commit, pause/resume/cancel handling, deferred overwrite, and startup slug resolution.
- `core/tests/copy_false_success_test.rs`: 9 false-success and batch copy regression tests.
- `core/tests/resumable_download_test.rs`: 14 test functions covering all 18 Phase 1.1 regression scenarios.
- `development/two_node_resumable_validation.py`: Maintained isolated two-node CLI/daemon validation script.
- `development/PHASE1_1_HANDOFF.md` and `PROJECT_STATUS.md`: Phase 1.1 handoff and status register update.

## 9. Test Coverage and Exact Results

All checks below ran `--locked --offline` with `$HOME/.cargo/bin` (`rustc 1.97.1`, `cargo 1.97.1`) after the final production code edit (`bb5c74c55`):

### Regression Scenario Matrix (18/18 Covered and Passing)

1. Interrupted jobs never report false success: `copy_false_success_test` (9 passed; 0 failed) + `t01_interrupted_resumable_pull_never_reports_false_success` in `resumable_download_test`.
2. Normal verified remote file download: `t01_t02_t03_t04_verified_normal_zero_and_large_downloads`.
3. Zero-length file download: `t01_t02_t03_t04_verified_normal_zero_and_large_downloads`.
4. Large-file download (multi-MiB multi-checkpoint + 256 MiB two-node test): `t01_t02_t03_t04_verified_normal_zero_and_large_downloads` + `development/two_node_resumable_validation.py`.
5. Network interruption followed by continuation from nonzero offset: `t05_network_interruption_resumes_from_nonzero_offset`.
6. Explicit pause and resume: `t06_t18_explicit_pause_and_resume_preserves_progress_and_staging`.
7. Forced receiver termination and daemon restart: `t07_t18_forced_receiver_termination_and_restart_resumes_nonzero` + `development/two_node_resumable_validation.py` (`SIGKILL`).
8. Corrupted, truncated, oversized, and mismatched partial recovery: `t08_corrupted_truncated_oversized_and_mismatched_partial_recovery`.
9. Source replacement between download attempts: `t09_source_replacement_between_attempts_fails_without_mixed_bytes`.
10. Concurrent in-place source modification (keeping size and mtime): `t10_concurrent_in_place_source_modification_aborts_cleanly`.
11. Missing (`[0u8; 32]`) or incorrect full-file checksum (manifest and EOS): `t11_t13_missing_or_incorrect_checksum_preserves_existing_destination`.
12. Explicit cancellation and staging cleanup (active mid-stream and while paused): `t12_t18_explicit_cancellation_and_staging_cleanup` + `development/two_node_resumable_validation.py`.
13. Existing destination preservation on failure: `t11_t13_missing_or_incorrect_checksum_preserves_existing_destination`, `t09_source_replacement_between_attempts_fails_without_mixed_bytes`, and `t12_t18_explicit_cancellation_and_staging_cleanup`.
14. Unauthorized peer and revoked access: `t14_unauthorized_peer_and_revoked_access_refused`.
15. Path traversal and symlink containment: `t15_path_traversal_and_symlink_containment_enforced`.
16. Older peer capability negotiation and refusal of silent downgrade with partial data: `t16_older_peer_capability_negotiation_and_no_silent_downgrade`.
17. Crash during final publication (`BeforeAtomicCommit` and `AfterAtomicCommitBeforeCleanup`) and repeated idempotent recovery: `t17_crash_during_final_publication_and_repeated_recovery`.
18. Accurate progress (non-zero persisted on pause and immediately on restart, `1.0` on complete) and terminal job states: verified across `t06`, `t07`, `t12`, and `t18` assertions.

### Executed Test Commands and Observed Counts

Sandboxed (`BypassSandbox: false`):
- `cargo fmt --check -p sd-core -p sd-cli`: exited 0.
- `cargo test --locked --offline -p sd-core-types -p sd-client`:
  - `sd-core-types`: `3 passed; 0 failed` unit + `1 passed; 0 failed` doctest.
  - `sd-client`: `8 passed; 0 failed` lib + `8 passed` (`broker`) + `4 passed` (`library_context`) + `4 passed` (`socket_addr`) + `0` doctests.
- `cargo test --locked --offline -p sd-core --lib`: **`979 passed; 0 failed; 3 ignored`** (53.45s; ignored: `a_million_record_store_rebuilds_in_seconds`, `snapshot_flush_bytes_per_hour`, `test_cloud_backend_s3`).
- `cargo test --locked --offline -p sd-core --test copy_false_success_test`: **`9 passed; 0 failed; 0 ignored`** (7.90s).
- `cargo test --locked --offline -p sd-core --test copy_progress_test`: **`1 passed; 0 failed; 0 ignored`** (18.95s).
- `cargo test --locked --offline -p sd-core --test job_registration_test`: **`6 passed; 0 failed; 0 ignored`** (0.00s).
- `cargo test --locked --offline -p sd-core --test job_shutdown_test`: **`2 passed; 0 failed; 0 ignored`** (3.15s).
- `cargo test --locked --offline -p sd-core --test relay_only_pairing_test`: **`1` + `1 passed; 0 failed; 2 ignored`** (`8.28s` / `8.36s`).
- `cargo test --locked --offline -p sd-core --test resumable_download_test`: **`14 passed; 0 failed; 0 ignored`** (81.62s).
- `cargo test --locked --offline -p sd-core --test rpc_security_test`: **`5 passed; 0 failed; 0 ignored`** (2.97s).
- Note: `cargo test --locked --offline -p sd-core --test copy_action_test --test cross_device_copy_test --test file_move_test` hit sandbox `Read-only file system (os error 30)` on `$HOME` (`5 passed; 2 failed`), so those three targets were re-run on the host below.

Unsandboxed host (`BypassSandbox: true`, where tests require host network sockets or writable `$HOME`):
- `cargo test --locked --offline -p sd-core --test copy_action_test --test cross_device_copy_test --test file_move_test`:
  - `copy_action_test`: **`7 passed; 0 failed; 0 ignored`** (6.77s).
  - `cross_device_copy_test`: **`1` + `1 passed; 0 failed; 2 ignored`** (`8.76s` / `8.84s`).
  - `file_move_test`: **`4 passed; 0 failed; 0 ignored`** (16.19s).
- `cargo test --locked --offline -p sd-fs-watcher --lib`: **`38 passed; 0 failed; 0 ignored`** (1.01s).
- `cargo test --locked --offline -p sd-cli --tests`: **`48 passed; 0 failed; 0 ignored`** (`sd-cli` bin `39`, `binding_json` `2`, `grant_test` `1`, `mcp_test` `1`, `mount_token_test` `5`).
- `cargo test --locked --offline -p sd-core --test device_pairing_test`: **`1` + `1 passed; 0 failed; 2 ignored`** (`8.70s` / `8.77s`).
- `cargo test --locked --offline -p sd-core --test file_transfer_test`: **`1` + `1 passed; 0 failed; 2 ignored`** (`8.66s` / `8.74s`).
- `cargo test --locked --offline -p sd-core --test file_copy_pull_test`: **`1 passed; 0 failed; 2 ignored`** (8.82s).
- `cargo test --locked --offline -p sd-core --test file_transfer_with_restart_test`: **`1 passed` (`5 filtered out`, `27.72s`) + `2 passed; 0 failed; 4 ignored` (`31.02s`)**.
- `cargo test --locked --offline -p sd-core --test source_replication_test`: **`1` + `1` + `1 passed; 0 failed; 2 ignored`** (`12.77s` / `20.95s` / `21.01s`).

## 10. Two-Node Interruption and Recovery Evidence

Reproducible script: `development/two_node_resumable_validation.py` (spawns two isolated `sd-daemon` processes inside a temporary directory via `--data-dir` and `--instance`, no secrets logged, cleaned on exit).

Observed host run (`python3 development/two_node_resumable_validation.py`, exit code `0` in 40s):
1. Started isolated `val_node_a` (`val-node-a`) and `val_node_b` (`val-node-b`), created libraries, paired devices, tracked a source directory with two deterministic 256 MiB (`268435456` bytes) fixtures, and replicated the catalog (`total_count=2`).
2. Dispatched a single `files.copy` pull (`job_id=44ae5f3b-162f-4b57-b265-aa109767e272`, `payload_large.bin`, SHA-256 `2dc98ee24cd73a576a2a70dac2715d7131c1399bb6238016bae9a4bb95177d7d`).
3. Waited until `.sd-dl-44ae5f3b162f4b57b265aa109767e272-0.sdpart` reached `2097152` bytes with a durable row in `job_checkpoints`, then terminated `val_node_b` with `SIGKILL`.
4. Verified immediately after `SIGKILL`: final destination absent (`dest_exists=False`) and `.sdpart` survived (`2097152` bytes).
5. Restarted `val_node_b` without dispatching any duplicate job. Original `job_id=44ae5f3b-162f-4b57-b265-aa109767e272` automatically resumed from `DOWNLOAD_RESUMED` offset `2097152` bytes, reached `status=completed` with `progress=1.0`, verified `sha256_match=True`, left only `['payload_large.bin']` in the destination directory, and cleared `.sdpart` and the `job_checkpoints` row.
6. Dispatched a second 256 MiB pull (`job_id=2305293f-a8a3-460f-883c-f6794ab51783`, `cancel_large.bin`) and ran `sd-cli job cancel`. Verified `status=cancelled`, no incomplete destination published, `.sdpart` removed, and `job_checkpoints` cleared.

## 11. Known Limitations

- Concurrent in-place edits or replacements of the source file abort the transfer with `DownloadErrorCode::SourceChanged` rather than cloning or snapshotting gigabyte-scale sources on the sender; the caller must start a fresh download against the new source version.
- Only individual remote file pulls are resumable in Phase 1.1; remote directory trees and multi-file/push transfers remain outside this contract.
- Fallback transfers to older peers lacking `spacedrive/download/1` use legacy `spacedrive/filetransfer/1` with mandatory checksum checking and cannot resume across interruptions.
- Conflict policies beyond `Overwrite` (`Skip`, `AutoModifyName`, `Abort`) rely on `FileCopyJob` single-file resolution; `Overwrite` defers destructive replacement until verified atomic commit, while push/local moves still follow existing conflict logic.

## 12. Remaining Windows and iOS Validation Requirements

Linux tests do not exercise Windows or iOS runtime behavior. Before declaring cross-platform acceptance complete, run native validation on both targets:

- **Windows**:
  - Verify `atomic` destination commit (`rename` / `rename_noreplace`) under Windows file sharing locks, read-only attributes, antivirus scanners, and open Explorer handles.
  - Verify long-path / UNC edge cases for `.sd-dl-*.sdpart` staging filenames and `common::contain::open_beneath` handle containment across Windows volume junctions.
  - Verify two-node daemon restart and forced termination recovery natively on Windows.
- **iOS**:
  - Verify `sd-core` embedded FFI compilation, pause/interruption behavior under iOS app backgrounding and network transitions (Wi-Fi to cellular), and APFS atomic rename semantics without desktop trash assumptions.
  - Verify checkpoint persistence and restart resumption within iOS sandbox container path relocation across app launches.

## 13. Recommended Scope for Phase 1.2

1. Native Windows and iOS runtime validation of `spacedrive/download/1` and `FileCopyDownloadCheckpoints`.
2. Recursive directory and multi-source resumable remote pull coordination (including deterministic per-source checkpoint pruning and batch progress totals).
3. Cross-network WAN/NAT/relay interruption testing between distinct machines.
4. Surface download pause, resume, progress, and fallback warnings in CLI / UI status outputs.

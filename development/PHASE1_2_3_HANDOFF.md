# Phase 1.2.3 Handoff: Persistent Transfer Planning

- Branch: `feat/phase1-2-recursive-downloads`
- Phase 1.2.2a Baseline Commit: `a78e2590f5990a380854cb0f519b56f20f147b07`
- Phase 1.2.3 Implementation Commit: `dd78276f1a082eafbc2c68b45ccbff37a78102f1`
- Previous Working Tree State: Clean on `feat/phase1-2-recursive-downloads` prior to Phase 1.2.3

## Scope and Boundaries

Phase 1.2.3 adds durable, restart-safe recursive transfer planning on top of `agent.enumerate_directory`. The planner turns live peer directory pages into persistent planned directories, files, exclusions, and conflicts inside `library.db` without executing any payload transfers.

Preserved boundaries:

- Zero modifications to `spacedrive/download/1` (`core/src/service/network/protocol/download.rs` has an empty diff).
- Zero payload bytes transferred or destination files written during planning.
- No bearer tokens persisted anywhere in SQLite, debug output, or error logs (`EnumerateTransferPlanInput` and `EnumerateTransferPlanAction` implement redacted `Debug`).
- Existing Phase 1.1 single-file downloads and restart checkpoints continue to pass unchanged.

## 1. Persistent Schema and Migration

Migration `m20261213_000001_create_transfer_plans` creates eight library-local SQLite tables registered in [core/src/infra/db/migration/mod.rs](../core/src/infra/db/migration/mod.rs) with SeaORM entities under `core/src/infra/db/entities/`:

1. `transfer_plans` (`transfer_plan.rs`): Stores stable plan `uuid` (`idx_transfer_plans_status`), `status`, `source_device_id`, `serving_library_id`, `source_id`, grant metadata (`grant_id`, `grant_space_id`, `grant_expires_at`, `grant_label`, `grant_token_format`, never tokens), destination context (`destination_device_id`, `destination_library_id`, `destination_source_id`, `destination_root_path`), `mapping_policy_json`, explicit limitation flags (`consistency = "LiveNonSnapshot"`, `snapshot_guaranteed = false`, `content_identity_guaranteed = false`, `payload_authorization_ready = false`, `payload_blocker`), `current_pass`, materialized counters (`total_roots`, `completed_dirs`, `pending_dirs`, `incomplete_dirs`, `planned_files`, `planned_dirs`, `planned_bytes`, `exclusion_count`, `blocking_exclusion_count`, `conflict_count`), `last_error_code`, `last_error_message`, and lifecycle timestamps.
2. `transfer_plan_roots` (`transfer_plan_root.rs`): Ordered selected roots (`order_index`, `source_rel_json`, `source_rel_key`, `dest_rel_json`, `dest_rel_key`, `dest_nfc_key`, `dest_folded_key`, `disposition`, `collapsed_into_root_id`, indexed by `(plan_id, order_index)`).
3. `transfer_plan_attempts` (`transfer_plan_attempt.rs`): Per-directory enumeration attempts scoped by `(plan_id, plan_pass, status)` and `(pending_dir_id, attempt_number)`. Stores `observed_directory_binding`, `last_page_number`, `pages_persisted`, `entries_observed`, `issues_observed`, `end_of_directory`, `incomplete`, and error info. Ephemeral cursors are never stored.
4. `transfer_plan_pages` (`transfer_plan_page.rs`): Accepted page receipts with unique index `idx_transfer_plan_pages_attempt_page` on `(attempt_id, page_number)`, storing `directory_binding`, `page_digest` (BLAKE3 hash of canonical page payload), `entry_count`, `issue_count`, `end_of_directory`, and `incomplete`.
5. `transfer_plan_pending_dirs` (`transfer_plan_pending_dir.rs`): Directory queue with unique `(plan_id, root_id, dir_rel_key, queue_slot)` isolation between staged child discoveries (`queue_slot = attempt_id`) and active queue rows (`queue_slot = Uuid::nil()`), ordered for BFS dequeue via `idx_transfer_plan_pending_dirs_queue` on `(plan_id, status, depth, id)`.
6. `transfer_plan_entries` (`transfer_plan_entry.rs`): Observed files and directories with unique `(attempt_id, source_rel_key)` deduplication, preserved exact source names (`source_rel_json`, `source_name`), destination segment mappings and folded keys (`dest_rel_key`, `dest_nfc_key`, `dest_folded_key`, `dest_parent_folded_key`), size, timestamps, non-identity `observed_object_hint`, `metadata_changed`, and lifecycle `state`.
7. `transfer_plan_exclusions` (`transfer_plan_exclusion.rs`): User exclusions and per-entry or directory-open issues (`reason`, `blocks_readiness`, `resolved_by_user`, `state`).
8. `transfer_plan_conflicts` (`transfer_plan_conflict.rs`): Explicit unresolved destination conflicts with unique `(plan_id, conflict_key)` (`idx_transfer_plan_conflicts_key`), preserving `original_name`, `conflicting_name`, both source paths, destination path/folded keys, and detail text.

`observed_object_hint` is stored purely as diagnostic observation data across passes and never treated as permanent file identity or dedupe key.

## 2. Plan Lifecycle

`TransferPlanStatus` defines eight explicit states kept independent from future `FileCopyJob` states:

- `created`: Initial persisted plan with normalized roots and pre-created exclusions.
- `enumerating`: Active in-memory enumeration run holding the coordinator guard for the plan.
- `awaiting_authorization`: Enumeration halted because the bearer token is missing, rejected/revoked (`Unauthorized`, root `AccessDenied`), or interrupted by daemon shutdown or crash recovery.
- `blocked_by_conflict`: Traversal completed without blocking gaps, but one or more destination conflicts remain unresolved.
- `enumeration_incomplete`: Traversal left pending directories, incomplete directories, `SourceUnavailable`, or unread/boundary blocking exclusions.
- `ready_for_execution`: Traversal complete with zero pending directories, zero incomplete directories, zero blocking exclusions, and zero unresolved conflicts. `payload_authorization_ready` remains `false` because Phase 1.2.4 authorization is not yet implemented.
- `cancelled`: Caller requested cancellation via `transfer_plans.cancel`. Completed unrelated directories remain preserved, active attempts are invalidated without corrupting rows, open cursors are closed, and future enumeration refuses cancelled plans. Calling cancel repeatedly is idempotent.
- `failed`: Remote owner returned terminal protocol errors (`Unsupported` or `InvalidRequest`).

When an owner revokes a grant while enumeration is in progress, the next owner call via `agent.enumerate_directory` fails with `Unauthorized`. Workers stop claiming new directories, close open cursors best-effort, invalidate any unfinished `in_progress` attempt (`end_of_directory = false`) and delete its staged rows, preserve already completed sibling directories, and transition the plan to `awaiting_authorization`. Supplying a new grant reference (`updated_grant`) and token resumes only unfinished work.

## 3. Enumeration Recovery Architecture

Traversal consumes `agent.enumerate_directory` using its Open/Next/Close protocol via `DirectoryEnumerator` (production `PeerDirectoryEnumerator` calls `agent_enumeration::enumerate_on_peer`), clamped to 1 or 2 concurrent directories (`PER_PEER = 4` cursor budget on owners).

Recovery invariants:

- Each page is verified against plan identity (`version`, device/library/source IDs, `dir_segments`), page sequence, and `directory_binding`. Duplicate deliveries with matching `(directory_binding, page_digest)` return `Deduplicated` without inserting duplicate rows; conflicting payloads mark the attempt `Incompatible`.
- Every accepted page is committed atomically into `transfer_plan_pages`, `transfer_plan_entries` (`state = staged`), `transfer_plan_pending_dirs` (`status = staged`), and `transfer_plan_exclusions` (`state = staged`).
- Cursors are closed immediately via `EnumerationCommand::Close` upon reaching `end_of_directory == true`, cancellation, shutdown, or error.
- Only when an attempt commits `end_of_directory == true` does `promote_attempt` transition staged items in bounded `PROMOTE_BATCH_SIZE = 256` SQLite transactions into active `pending` directories and `planned`/`conflicted` entries.
- `CursorExpired`, `InvalidCursor`, and `SourceChanged` mark the partial attempt `invalidated`, delete its unpromoted staged rows, increment `retry_count`, and re-queue that directory cleanly up to `max_dir_retries`. Partial observations from invalidated attempts never merge with subsequent attempts or completed sibling directories.
- Graceful daemon shutdown triggers `TransferPlanCoordinator::shutdown_library` from `Library::shutdown_inner`, signalling `shutting_down` so active attempts invalidate as `DaemonShutdown` and plans settle into `awaiting_authorization` (rather than `cancelled`) so they resume after restart.
- `LibraryManager::open_library` calls `reconcile_on_library_open`, finishing promotion for any attempt already at `promoting` (`end_of_directory == true`), invalidating interrupted `in_progress` attempts and purging their staged rows, keeping completed directories `completed`, and settling unfinished plans cleanly into `awaiting_authorization`.

## 4. Destination Mapping Semantics and Conflict Policy

Paths use `PortableRelPath` segment arrays rather than host separator strings. Selected roots are sorted shortest-source-first in `normalize_selected_roots`: exact duplicates matching source and destination collapse as `CollapsedDuplicate`, and strict descendants whose destination equals the ancestor prefix plus relative suffix collapse as `CoveredByAncestor`. Roots explicitly mapped to distinct destination subtrees stay `Active`.

`DestinationPlatformProfile::PortableStrict` (default) enforces:

- Canonical folding (`fold_segment`) using `sd_store::normalize_nfc`, lowercase conversion, HFS+ ignorable stripping, and trailing period/space trimming to detect `CaseInsensitiveCollision` and `UnicodeNormalizationCollision`.
- `WindowsReservedName` detection (`CON`, `PRN`, `AUX`, `NUL`, `CONIN$`, `CONOUT$`, `COM1`..`COM9`, `LPT1`..`LPT9`, with or without extensions).
- `TrailingSpaceOrPeriod` and `InvalidDestinationChar` checks (`< > : " / \ | ? *` and ASCII control bytes).
- `ComponentTooLong` (>255 UTF-8 bytes or >255 UTF-16 code units).
- `FileVsDirectory` and `DuplicateDestinationPath` checks within batches, against existing active entries in SQLite (`dest_folded_key` / ancestor/descendant queries), and against existing items on the destination filesystem via streaming read-only `read_dir` probing (`ExistingDestinationEntry`).

Conflict policy `BlockForReview` never silently renames, merges, or overwrites entries and preserves exact `source_name` strings even when unrepresentable at the destination. On Linux, `agent.enumerate_directory` rejects forbidden destination names on the owner side as `EnumerationEntry::Issue { code: UnsupportedName, name: Some(exact) }`. Under `portable_strict`, `persist_page` keeps that directory walk complete rather than incomplete when structural validation passes and `validate_destination_segments` flags a violation, converting the issue during `promote_attempt` into a non-blocking exclusion plus an explicit `TransferPlanConflict` (`BlockedByConflict`). Excluding conflicting paths via `transfer_plans.exclude_path` updates exclusions/entries and reconciles remaining partners via `reconcile_conflicts_after_changes`, transitioning the plan cleanly to `ready_for_execution` when zero conflicts remain.

## 5. Authorization Handling and Wire Security

- Calling `agent.enumerate_directory` continues to enforce owner-side bearer token verification and containment (`openat2`/`statx` on Linux).
- Missing or empty tokens set plans directly to `awaiting_authorization` without opening owner sessions.
- `"transfer_plans."` is added to `PEER_CLOSED_PREFIXES` in `core/src/service/network/protocol/remote_ops.rs`, and `ops.rs` also rejects non-local `Caller` sessions in actions and queries.
- Successful planning leaves `payload_authorization_ready = false` and `payload_blocker = Some("spacedrive/download/1 lacks grant-scoped payload authorization (Phase 1.2.4)")`.

## 6. Consistency Limitations

The planner records `consistency = "LiveNonSnapshot"`, `snapshot_guaranteed = false`, and `content_identity_guaranteed = false` on plans, entries, and attempts. Re-running enumeration with `re_enumerate = true` increments `current_pass` (`plan_pass`), keeping pass 1 and pass 2 attempts distinct in `transfer_plan_attempts`, superseding deleted/renamed prior-pass entries and disappearing child subtrees (filtering `plan_pass <= dir.plan_pass` in `finalize_pass_stale_dirs` so a file replacing a directory keeps its pass 2 entry), flagging `metadata_changed = true` when size/mtime/kind/`observed_object_hint` changes, and recording `NotDirectory` or `DirectoryNotFound` exclusions cleanly.

## 7. Production and Test Files Modified or Created

Modified workspace files:

- [core/src/ops/mod.rs](../core/src/ops/mod.rs)
- [core/src/context.rs](../core/src/context.rs)
- [core/src/library/mod.rs](../core/src/library/mod.rs)
- [core/src/library/manager.rs](../core/src/library/manager.rs)
- [core/src/service/network/protocol/remote_ops.rs](../core/src/service/network/protocol/remote_ops.rs)
- [core/src/infra/db/migration/mod.rs](../core/src/infra/db/migration/mod.rs)
- [core/src/infra/db/entities/mod.rs](../core/src/infra/db/entities/mod.rs)
- [crates/store/src/tags.rs](../crates/store/src/tags.rs) (`normalize_nfc`)
- [crates/store/src/lib.rs](../crates/store/src/lib.rs) (re-export `normalize_nfc`)
- [packages/ts-client/src/generated/types.ts](../packages/ts-client/src/generated/types.ts) (regenerated via `generate_typescript_types`)
- [PROJECT_STATUS.md](../PROJECT_STATUS.md)

New production and test files:

- [core/src/infra/db/migration/m20261213_000001_create_transfer_plans.rs](../core/src/infra/db/migration/m20261213_000001_create_transfer_plans.rs)
- [core/src/infra/db/entities/transfer_plan.rs](../core/src/infra/db/entities/transfer_plan.rs)
- [core/src/infra/db/entities/transfer_plan_root.rs](../core/src/infra/db/entities/transfer_plan_root.rs)
- [core/src/infra/db/entities/transfer_plan_attempt.rs](../core/src/infra/db/entities/transfer_plan_attempt.rs)
- [core/src/infra/db/entities/transfer_plan_page.rs](../core/src/infra/db/entities/transfer_plan_page.rs)
- [core/src/infra/db/entities/transfer_plan_pending_dir.rs](../core/src/infra/db/entities/transfer_plan_pending_dir.rs)
- [core/src/infra/db/entities/transfer_plan_entry.rs](../core/src/infra/db/entities/transfer_plan_entry.rs)
- [core/src/infra/db/entities/transfer_plan_exclusion.rs](../core/src/infra/db/entities/transfer_plan_exclusion.rs)
- [core/src/infra/db/entities/transfer_plan_conflict.rs](../core/src/infra/db/entities/transfer_plan_conflict.rs)
- [core/src/ops/transfer_plans/mod.rs](../core/src/ops/transfer_plans/mod.rs)
- [core/src/ops/transfer_plans/mapping.rs](../core/src/ops/transfer_plans/mapping.rs)
- [core/src/ops/transfer_plans/store.rs](../core/src/ops/transfer_plans/store.rs)
- [core/src/ops/transfer_plans/enumerator.rs](../core/src/ops/transfer_plans/enumerator.rs)
- [core/src/ops/transfer_plans/engine.rs](../core/src/ops/transfer_plans/engine.rs)
- [core/src/ops/transfer_plans/ops.rs](../core/src/ops/transfer_plans/ops.rs)
- [core/tests/transfer_plan_test.rs](../core/tests/transfer_plan_test.rs)

## 8. Exact Test Results

All commands below ran sequentially after the final code edit, reusing Cargo incremental build artifacts with `--locked --offline`.

Passed inside Standard Sandbox Mode:

- `cargo fmt --all`: exited `0`.
- `cargo test -p sd-store -p sd-core --locked --offline --lib -- --test-threads=4`: `sd-core` `992 passed; 0 failed; 3 ignored` (includes the 5 `transfer_plans` unit tests); `sd-store` `54 passed; 0 failed`.
- `cargo test -p sd-core --locked --offline --test transfer_plan_test -- --nocapture`: `9 passed; 0 failed` in `17.33s`. Covers plan creation/peer isolation/token non-persistence, multi/overlapping roots & duplicate pages, 3,500-file multi-page bounded memory, simulated crash & graceful daemon shutdown + idempotent restart recovery, `CursorExpired`/`InvalidCursor` recovery, live source mutations & directory replacement across pass 1 / pass 2, source detachment & mid-enumeration grant revocation, all portable destination conflict classes (`CaseInsensitiveCollision`, `UnicodeNormalizationCollision`, `WindowsReservedName`, `TrailingSpaceOrPeriod`, `InvalidDestinationChar`, `ComponentTooLong`, `FileVsDirectory`, `DuplicateDestinationPath`, `ExistingDestinationEntry`) plus user-exclusion resolution, and active cancellation.
- `cargo test -p sd-core --locked --offline --test copy_false_success_test --test copy_progress_test --test database_migration_test`: `11 passed`, `1 passed`, `1 passed` (zero failures).
- `cargo test -p sd-core --locked --offline --test job_registration_test --test job_shutdown_test --test resumable_download_test --test rpc_security_test -- --test-threads=4`: `6 passed`, `2 passed`, `16 passed`, `5 passed` (zero failures).
- `cargo clippy -p sd-store -p sd-core --lib --locked --offline`: exited `0` (zero errors or new warnings).
- `cargo build --locked --offline --bin sd-daemon --bin sd-cli --bin generate_typescript_types` + `target/debug/generate_typescript_types`: exited `0` (`153 operations and 127 queries` exported).

Passed with `BypassSandbox: true` (required because `IndexingHarnessBuilder` writes under `$HOME/.spacedrive_test_*` and P2P daemons require local socket/mDNS/loopback transport blocked inside the sandbox):

- `python3 -u development/two_node_enumeration_validation.py`: exited `0` (`PASS: 603 exact entries, pages=[256, 256, 91], grant revocation enforced`). (`development/phase1_2_2a_demo.json` was restored with `git checkout` afterward so previous artifacts stayed unchanged.)
- `cargo test -p sd-core --locked --offline --test agent_enumeration_test --test agent_containment_test --test agent_grants_acceptance_test --test agent_audit_test --test peer_policy_test -- --test-threads=4`: `agent_enumeration_test` `5 passed`, `agent_containment_test` `4 passed`, `agent_grants_acceptance_test` `3 passed`, `agent_audit_test` `3 passed`, `peer_policy_test` `3 passed` (zero failures).

Tests failing strictly due to sandbox restrictions that were not re-run outside sandbox (already observed failing with `os error 30` or P2P mDNS `Elapsed(())` inside sandbox): `device_pairing_test`, `file_transfer_with_restart_test`, and `typescript_bridge_test` (with `file_copy_pull_test` skipped once `device_pairing_test` and `file_transfer_with_restart_test` hit the mDNS sandbox block).

## 9. Memory and Scaling Measurements

Observed during `multipage_large_tree_and_bounded_memory` (`transfer_plan_test`, exclusive `TEST_ISOLATION` write lock so concurrent `Core` startups did not inflate process RSS):

- Tree size: `3,500` files across `11` directories (`600` files in `big/` producing 3 pages of 256/256/88 plus `10` subdirectories of `290` files each producing 2 pages of 256/34 each), promoted in bounded chunks of `PROMOTE_BATCH_SIZE = 256`.
- Output telemetry: `LARGE_TREE_METRICS files=3500 dirs=11 elapsed_ms=1159 rss_before_kib=768544 rss_after_kib=785044 delta_kib=16500 delta_mib=16`.
- Query pagination: iterated all `3,511` planned file and directory rows across pages of `limit = 250` with zero duplicates or dropped entries.

## 10. Remaining Blockers for Phase 1.2.4

- `spacedrive/download/1` (`core/src/service/network/protocol/download.rs`) still accepts only pair-trust / local authorization context and has no grant-scoped payload authorization or grant-subtree read validation for remote recursive execution.
- Recursive transfer job execution (consuming `transfer_plan_entries` with per-file `FileCopyDownloadCheckpoints` resume, retry, conflict-free preflight gating, and re-verification against `LiveNonSnapshot` source drift) belongs to Phase 1.2.4 and is not implemented.
- Resolution actions beyond `transfer_plans.exclude_path` (such as user-selected target renaming workflows for unresolved conflicts) remain open.
- Native Windows and iOS/macOS strict enumeration implementations remain `Unsupported` until implemented and tested on those platforms.

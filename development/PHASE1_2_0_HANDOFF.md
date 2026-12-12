# Phase 1.2.0: Lifecycle reconciliation

Status: Linux suites passed. Two of three two-node runs passed; one failed
on peer reconnection after restart. Windows and iOS validation has not been
performed.

## Branches and upstream review

- Initial branch: `feat/phase1-1-resumable-downloads` at
  `2b2f215207e8c9535151394ddc01c09fb13c7e97`, clean.
- Reconciliation branch: `feat/phase1-2-recursive-downloads`, created at the
  Phase 1.1 head. The handoff commit follows reconciliation commit `1dd0545e0`.
- Reconciliation commit: `1dd0545e0` (`fix(jobs): reconcile terminal progress
  with resumable copies`).
- PR #3442 is open against `main` at
  `cc9ab4ccea537f1f03d01baaf0a18a506eaade83`. Its contribution branch remains
  separate.
- PR #3083 is open. It resumes the same in-memory task after persistence.
  Phase 1.1 instead removes an exited paused handle and re-dispatches from
  persisted state. The PR was not imported.

## Reconciliation

Phase 1.1 already includes the copy failure and interruption propagation,
copy/skip accounting, early status subscriptions, removal of post-dispatch
Running writes, and executor interruption result handling found in PR #3442.
Its additional checkpoint, cancellation, progress, publication, and slug
resolution behavior must remain intact.

This branch adds the SQL terminal-status condition and unsettled-outcome
fast path to `JobDb::update_progress`, adds progress-watch fast paths, and
clears `paused_at` when the executor starts a job. The database test covers
all three terminal statuses, concurrent progress writes, and a deferred
failed outcome.

Legacy receive journals and `.sd-*.sdpart` files are swept on restart and
retry from zero. Phase 1.1 `.sd-dl-*.sdpart` files instead belong to durable
download checkpoints and must survive an interruption. The upstream
non-resumable kill test cannot be transplanted without adapting its contract.

Production files changed: `core/src/infra/job/database.rs`,
`core/src/infra/job/executor.rs`, and `core/src/infra/job/manager.rs`.
Regression coverage changed: `core/tests/copy_false_success_test.rs`.

## Validation and remaining work

On Linux,
`cargo test --locked --offline -p sd-core --lib --test copy_false_success_test --test resumable_download_test --test file_transfer_with_restart_test --test file_copy_pull_test --test copy_progress_test --test job_shutdown_test`
passed:

- Core unit tests: 979 passed, 3 ignored.
- `copy_false_success_test`: 11 passed.
- `resumable_download_test`: 14 passed.
- `file_transfer_with_restart_test`: 2 passed, 4 ignored.
- `file_copy_pull_test`: 1 passed, 2 ignored.
- `copy_progress_test`: 1 passed.
- `job_shutdown_test`: 2 passed.

The final copy suite rerun with `--test-threads=1` also passed all 11 tests,
including the persistence-boundary and deferred-outcome regression. The initial offline binary
build lacked cached dependencies; `cargo build --locked --bin sd-daemon --bin sd-cli`
subsequently downloaded them and passed. Native
Windows and iOS build and runtime validation remain outstanding.

The initial `python3 development/two_node_resumable_validation.py` run passed
with 256 MiB fixtures. It killed the receiver with 2,097,152 staged bytes and
a persisted checkpoint. The original job
`4199f44d-f353-4bca-aab8-c75873a2d884` resumed at offset 2,097,152, completed
at progress 1.0, matched the source SHA-256, removed its checkpoint and left
only the intended destination. A separate cancellation left no destination,
partial or checkpoint. The script then gained an explicit job-row count
assertion.

The first run with the duplicate-job assertion failed before reaching it:
the resumed job `b92fb84b-e0ae-43f2-9466-1d4fbf0114b8` settled as failed
because its peer download connection timed out after restart. This intermittent
startup connectivity issue remains open; the failure was not hidden by the
successful initial run. Its cause has not been established as a reconciliation
regression.

The next run of the strengthened script passed. Receiver termination left a
2,359,296-byte partial. Original job
`edb63967-ae05-4580-951d-dbdd08313094` resumed at verified offset 2,097,152,
completed at progress 1.0, matched SHA-256
`2dc98ee24cd73a576a2a70dac2715d7131c1399bb6238016bae9a4bb95177d7d`,
left only the destination, and produced exactly one new `file_copy` row.
Cancellation of `5fae13f9-d501-4234-a81a-0e7ca8b2053a` left no destination,
staging file or checkpoint.

The Linux tests cover legacy partial cleanup, durable partial recovery, pause
progress and cancellation. They do not resolve the intermittent peer timeout.
No recursive download or protocol changes were made.

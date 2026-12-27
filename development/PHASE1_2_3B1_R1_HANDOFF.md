# Phase 1.2.3b1-R1: Upstream integration

## State

Upstream is merged and the initial targeted tests pass. Phase R1a redacted
machine identifiers and published both branches to the fork (see Publication).
PR #3442 was not touched.

| Item | Value |
| --- | --- |
| Original development branch | `feat/phase1-2-recursive-downloads` |
| Original development SHA | `dd7371b6365a1f2bc742778eb18548a4642489ef` |
| Integrated upstream SHA | `0f01b60068f0164775300fe0eab9132fc26888ef` |
| Integration branch | `integrate/phase1-2-3b1-upstream` |
| Merge commit | `ed548d5cfd01ded7c7a8ed9f3d88b331b2f01d06` (two parents, no rebase) |

Upstream `main` advanced to `2bdea0f17` during this phase: one commit,
`.gitignore` only (#3529). It is not merged.

## Publication (R1a, December 27)

The history from the first fork commit to this branch's tip was rewritten before
it was pushed. Every commit ID in these documents is the published one. Authors,
dates, parents and messages are the same apart from those IDs. Only files under
`development/` and `PROJECT_STATUS.md` differ from the pre-rewrite commits, so
code, test and benchmark results still apply. The benchmark binaries were built
from the pre-rewrite form of `cded604ea`, which has the same source.

| Removed | Replacement |
| --- | --- |
| Machine hostname | `<host>` |
| Absolute repository path | `<repo>`, or a relative link |
| Parent directory of the repository | `<workspace>` |
| Home directory, including the account name | `$HOME` |

Hardware, OS, kernel, filesystem and benchmark data are unchanged. Throwaway
test IDs, `/tmp` paths and commit time zones are also unchanged.

A pattern scan of every object reachable from the published branches, upstream
history included, found no private keys, service tokens or JWTs. The matches for
grant tokens and cloud keys are test fixtures and documentation examples. No
dedicated secret scanner was installed, so this is not a guarantee.

The 22 commits, the merge and the documentation commits are authored as
`Spacedrive Developer <dev@spacedrive.com>`, the configured Git identity.

## Conflict resolutions

### `core/src/ops/files/copy/job.rs` (6 hunks)

| Point | Resolution | Reason |
| --- | --- | --- |
| Destination, local copy and push | Upstream `landing()` | Preview uses the same function, so preview and job agree |
| Destination, remote pull | New `pull_landing()`: one source aimed at an existing file keeps that file, otherwise `landing()` | Resume and atomic commit need the same target on each attempt. Preview plans local sources only, so this cannot diverge from it |
| Checkpointed auto-rename target | Unchanged | Still reused only under the computed parent |
| Merge results | Kept the `Conflict` arm that records a failure | Upstream drops conflicts silently |
| Existing destination | Kept the `VerifiedReadyToCommit`/`Committed` bypass; added upstream `skipped_indices` inside it | Keeps destination identity after verification, and resumed jobs count skips correctly |
| Strategy execution | Link move, else resumable pull, else strategy | A link move needs two local paths, so it cannot take over a remote pull |
| Completion log and output | Fork log line; upstream `skipped_count`; `failed_count: 0` | This point is reached only when nothing failed |

`skipped_count` already existed as a local in the fork. Upstream adds it to the
job output.

### Other files

| File | Resolution |
| --- | --- |
| `copy/action.rs` | Both checks, peer data access first, then `refuse_cycle`. An untrusted peer is refused before any filesystem probe |
| `infra/wire/registry.rs` | Both `enforce_wire_peer_policy` and `output_to_json`. All six handlers gate, then serialize on the blocking pool |
| `PROJECT_STATUS.md` | Added upstream's package publishing row |

### One semantic conflict outside the markers

`core/tests/rpc_encode_stall_test.rs` (new upstream) registers a handler with a
bare input type. Fork handlers require `Q::Input: Wire` to name the operation
for the peer gate, and only `sd-core` can implement `Wire` (a downstream impl
hits E0119 against the projection impls). The test now uses
`ListExtensionsInput` as its input type. Production bounds are unchanged.
The test still measures: 1.6 s encode, worst ping under 1 ms.

## Automatically merged areas reviewed

| Area | Finding |
| --- | --- |
| Generated `types.ts` | Regenerated: identical to the text merge. 154 operations, 128 queries |
| Upstream network use | No new peer calls or registered operations found in `core/src` |
| `files.createFolder` (now dispatches copy jobs differently) | Gated as `LegacyTrusted` at the wire |
| Test fixtures (5 files) | `LegacyTrusted` opt-ins intact, no assertions removed |
| Upstream `wait.rs` staging filter | Matches our `.sd-dl-*.sdpart` names |
| `crates/store/src/tags.rs` | Upstream tag rebind guard and fork `normalize_nfc` coexist |
| `service/mounts/mod.rs`, `copy/mod.rs` | Module declarations only |

`AGENTS.md` changed with the merge: the Swift type generator is gone.

## Behavioral changes against the fork

1. A local copy onto an existing file now lands **beside** it under the source
   name, even with `overwrite` or an explicit conflict policy. The fork used to
   treat that file as the target. Only a differing file name is affected. The
   old rule would have let a job overwrite a file the preview showed as
   untouched.
2. A remote pull of several sources onto an existing file now lands beside it.
   It used to fail on each item. One source behaves as before.
3. A skipped file stays counted as skipped after a job resumes.
4. Upstream behavior now applies: copy-into-self is refused, moved links stay
   links, Windows path spellings are normalized, unmounted roots are not swept,
   and large RPC responses encode off the async workers.

## Validation

Linux/WSL2, `--locked`, throwaway `HOME`, on the content of the merge commit.

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Pass |
| `cargo check --all-targets` for `sd-core`, `sd-store`, `sd-task-system`, `sd-cli`, `sd-server`, `xtask`, `sd-mobile-core` | Pass, after the test fix above |
| `sd-core --lib`, filtered to `ops::files`, `infra::wire`, `infra::job`, `service::network`, `ops::agent_enumeration`, `ops::transfer_plans` | 256 passed |
| `sd-store --lib` | 54 passed |
| `copy_false_success_test` | 12 passed |
| `copy_progress_test` | 1 passed on rerun (see below) |
| `copy_action_test` | 8 passed |
| `file_move_test` | 5 passed |
| `job_shutdown_test` | 2 passed |
| `resumable_download_test` | 16 passed |
| `peer_data_access_policy_test` | 20 passed |
| `peer_policy_test` | 4 passed |
| `rpc_security_test` | 5 passed |
| `rpc_encode_stall_test` | 1 passed |
| `native_wire_test` | 1 and 24 passed |
| `agent_enumeration_test` | 6 passed |
| `file_copy_pull_test` | 2 passed, 2 ignored (child scenarios) |

Integration suites ran with `--test-threads=1`. Counts include shared helper
tests. One unit test was added:
`a_remote_pull_keeps_a_named_file_a_local_copy_lands_beside`.

### Failure recorded

`copy_progress_test` failed on the first run with `No space left on device`.
It copies about 5 GB inside the temp directory, and `/tmp` is a 12 GB tmpfs
that was about half full. The job reported failure, as it should. It passed
with `TMPDIR` on the main disk. No code changed between the runs.

### Existing display bug noticed

During that test the file counter overshoots (`4/3`, `5/3`). The progress
aggregator is identical to the pre-merge fork, upstream did not change
`strategy.rs`, and the fork did not change its completion signals, so this is
not from the merge. It was not run against the older commits.

### Clippy under upstream CI flags

`cargo clippy -p sd-core -p sd-store -p sd-cli --all-targets -- -D warnings`
fails with 10 diagnostics, all in fork test files. No production diagnostics
in those packages.

| File | Count | Kind |
| --- | --- | --- |
| `resumable_download_test.rs` | 7 | Useless `Uuid` conversion |
| `peer_data_access_policy_test.rs` | 2 | Unit `let`, complex type |
| `transfer_plan_test.rs` | 1 | Complex type |

Left for R2. The full CI command (`--workspace`) was not run.

## Remaining validation gaps (R2)

- Full `sd-core --lib`, `sd-task-system`.
- `device_pairing_test`, `proxy_pairing_test`, `relay_pairing_test`,
  `relay_only_pairing_test`, `device_persistence_test`.
- `file_transfer_test`, `file_transfer_with_restart_test`,
  `cross_device_copy_test`, `source_replication_test`, `sync_setup_test`,
  `library_join_test`.
- `transfer_plan_test`, `agent_containment_test`, `database_migration_test`,
  remaining sync and grant suites, `typescript_bridge_test` (needs `bun`).
- Both two-node scripts and `transfer_benchmark.py` still lack the
  `LegacyTrusted` opt-in and were not run.
- Four fork suites are still unregistered in `xtask/src/test_core.rs`.
- The all-targets `--workspace` Clippy command.
- `apps/native` (separate workspace), Windows, iOS.

## Not in this phase

Vouched-pairing gap, grant payload authorization, discovery configuration, and
any change to PR #3442, which still conflicts with upstream. The gap is
described in `development/RECONCILIATION_2026_12_25.md`, which is left
untracked.

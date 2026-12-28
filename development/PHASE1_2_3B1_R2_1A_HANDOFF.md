# Phase 1.2.3b1-R2.1a: Validation infrastructure

## State

- Branch: `publish/integrate/phase1-2-3b1-upstream`, published as
  `origin/integrate/phase1-2-3b1-upstream`.
- Started from `5989a48a63bd9b03be940eacead24dd4f07adb99`.
- No product code changed. No new transfer behavior, grant protocol change or
  authorization change. PR #3442 is untouched. No branches were deleted and no
  history was rewritten.
- The full regression campaign (R2.1b) has not run. Everything below is focused
  or smoke-level.

| Commit | Content |
|---|---|
| `a73b53e77` | Clippy corrections in three fork tests |
| `ab2ed1824` | Four suites registered in the core test runner |
| `413f3ff7c` | `development/setup_bun.sh` |
| `aa6cbc069` | Two-node harnesses and the loopback relay example |

This handoff and the `PROJECT_STATUS.md` update follow in their own commit.

## 1. Upstream preflight

`upstream/main` is at `0222ac62ff7e785abd31645272362f2107ea4956`, one commit
past the merged baseline `4c2d8349c`. That commit (#3544) covers demo library
CI, the native preview and scripts. It touches no `core/`, `xtask/` or
`core_tests.yml`, but it does touch `PROJECT_STATUS.md`, so expect a conflict
there. It is not integrated.

| PR | State | Effect on this phase |
|---|---|---|
| #3543 | Draft, `7420b1f47` | One new commit in backup restore. No overlap. |
| #3083 | Open, conflicting, `7ec0201a6` | Unchanged. |
| #3467 | Draft, `6c1dad7b7` | Adds one line to `xtask/src/test_core.rs`, in a different place. |
| #3442 | Open, conflicting, `cc9ab4cce` | Unchanged. |

## 2. Test registration and CI coverage

All four suites are in the Acceptance group of `xtask/src/test_core.rs`, which
`core_tests.yml` runs as `test-core --acceptance`. The integration job already
sits near its limit, and `resumable_download_test` alone takes over 4 minutes.

| Suite | Result | Time with build |
|---|---|---|
| `agent_enumeration_test` (Linux only) | 6 passed | 80 s |
| `transfer_plan_test` (Unix only) | 9 passed | 97 s |
| `copy_false_success_test` | 12 passed | 57 s |
| `resumable_download_test` | 16 passed | 265 s |

The counts include tests from the shared helpers module.

How this was verified: `cargo run -p xtask -- test-core --acceptance` ran with a
temporary name filter in `run_tests`, so the real runner built the commands and
executed these four. The filter was removed before committing. The rest of the
Acceptance group did not run.

GitHub Actions has not run them. The fork's workflows trigger on `main` pushes
and pull requests, so pushing this branch starts nothing.

`peer_data_access_policy_test` was already registered. It passes (20 tests,
248 s) after its Clippy correction.

## 3. Clippy

The ten diagnostics reproduced under CI's command:

| File | Count | Correction |
|---|---|---|
| `resumable_download_test.rs` | 7 | Removed redundant `.into()` on job ids |
| `peer_data_access_policy_test.rs` | 2 | `ActiveConnections` alias; `server_task.await?` without `let _` |
| `transfer_plan_test.rs` | 1 | `Intercept` alias |

No assertion changed and no warning was suppressed.

`cargo clippy --workspace --locked --all-targets -- -D warnings` still exits 101
on this host because system libraries are missing. It reports no code
diagnostics. With `--exclude sd-ffmpeg --exclude spacedrive`, the other 43 of 45
packages pass with exit 0. `sd-ffmpeg` and the Tauri app are not linted here.

## 4. Bun and TypeScript

`development/setup_bun.sh` downloads Bun 1.3.4, the version in `package.json`
and the workflows, verifies its SHA-256 and prints the directory to add to
`PATH`.

- `bun install --frozen-lockfile` succeeds. Where the shell exports
  `npm_config_user_agent`, the `only-allow bun` preinstall fails, so run it
  through `env -u npm_config_user_agent`.
- `typescript_bridge_test` (7), `typescript_search_bridge_test` (4) and
  `browse_streaming_bridge_test` (4) pass with their Bun assertions.
- `generate_typescript_types` leaves
  `packages/ts-client/src/generated` unchanged.
- `bun run typecheck` in `apps/tauri` passes.

## 5. Two-node harnesses

All three were written for a newly paired device having legacy access, which it
no longer gets.

| Script | Peer access |
|---|---|
| `two_node_resumable_validation.py` | Confirms `grant_only`, then each owner opts the other into `legacy_trusted` |
| `transfer_benchmark.py` | Same |
| `two_node_enumeration_validation.py` | Stays `grant_only` for the whole run |

The enumeration run no longer replicates a baseline catalog. It asserts that
`mounts.sync_peers` yields nothing and that the reader has no replica of the
owner's path, before and after the grant-backed enumeration.

Shared behavior now lives in `development/two_node_common.py`:

- Each run has its own workspace, `HOME` and XDG directories, with inherited
  `SD_*` variables removed.
- A free space check. The default root is `TMPDIR`, else `/var/tmp`.
- Children die with the script, including when it is killed with `SIGKILL`.
  Interrupting with `SIGTERM` also removes the workspace. `SIGKILL` leaves the
  workspace, which holds test keys.
- A loopback relay (`core/examples/local_relay.rs`). `--public-relay` opts out.
- Pairing codes are removed from error messages. The benchmark no longer records
  the hostname, and it redacts workspace, repository and home paths.
- Linux only.

Other fixes: library databases are found through `library.json` (the old lookup
matched an id against a directory named after the library and fell back to the
wrong database), and the enumeration script no longer overwrites
`phase1_2_2a_demo.json` by default.

Smoke results, debug build, after the final edits:

| Script | Result |
|---|---|
| Resumable | Passed: SIGKILL, resume with matching SHA-256, cancel cleanup |
| Enumeration | Passed: 603 exact entries in pages of 256, 256, 91; revocation enforced |
| Benchmark, `small,resume`, one run each | 3 of 3 samples completed and verified |
| `test_transfer_benchmark.py` | 3 passed |

The benchmark numbers come from a debug build and mean nothing as performance
data. Its legacy scenarios were not run.

## 6. Copy progress `5/3`

Verdict: duplicate accounting. The totals are right.

A streamed copy sends the file-finished signal (`u64::MAX`) twice per file.
`stream_into` sends it at `core/src/ops/files/copy/strategy.rs:1069`. Its callers
send it again, at line 921 for a single file and line 1177 for a directory.
`ProgressAggregator` (`job.rs:1177`) adds one file and its bytes each time.

Reproduction: copy three 8 MiB files with `copy_method: "Streaming"` through
`sd-cli op files.copy` and read the job log. It goes from `1/3` to `6/3`, and
ends at 50331648 bytes for 25165824 bytes of source. A single directory source
does the same. `Auto` did too, when it chose streaming.

Confirmation: with the signal at line 1069 removed temporarily, all three cases
reported `1/3`, `2/3`, `3/3` and exact byte totals. The change was reverted.

Effect: progress during the copy reaches 100% before the copy is done, and file
and byte counts run to twice their value. The final output (`3 copied`) is
correct, which is why `copy_progress_test` passes. Upstream `main` has the same
signals, so this is not from the fork.

Suggested fix, not applied: delete the signal in `stream_into` and add a test
that asserts the count never exceeds the total.

## 7. R2.1b commands

Run from the repository root.

```sh
export PATH="$HOME/.cargo/bin:$PATH"
export PATH="$(development/setup_bun.sh):$PATH"
env -u npm_config_user_agent bun install --frozen-lockfile
export SD_AUTH=disabled
# Any directory on a disk with at least 10 GB free, not tmpfs.
export TMPDIR=/var/tmp

cargo fmt --all -- --check
cargo clippy --workspace --locked --all-targets -- -D warnings
# Without the system libraries, add: --exclude sd-ffmpeg --exclude spacedrive
# The workspace build rewrites these tracked files.
git checkout -- apps/tauri/src-tauri/gen/schemas

cargo run -p xtask -- test-core --unit --verbose
cargo test -p sd-fs-watcher --lib
cargo run -p xtask -- test-core --integration --verbose
cargo run -p xtask -- test-core --acceptance --verbose
cargo run -p xtask -- test-core --hosted --verbose
cargo run --locked --bin generate_typescript_types
git diff --exit-code -- packages/ts-client/src/generated
(cd apps/tauri && env -u npm_config_user_agent bun run typecheck)

# Build after every workspace-wide cargo command (see section 8).
cargo build --locked -p sd-cli -p sd-core --bin sd-cli --bin sd-daemon
cargo build --locked -p sd-core --example local_relay
python3 development/two_node_resumable_validation.py
python3 development/two_node_enumeration_validation.py
(cd development && python3 -B -m unittest test_transfer_benchmark)

cargo build --release --locked -p sd-cli -p sd-core --bin sd-cli --bin sd-daemon
cargo build --release --locked -p sd-core --example local_relay
python3 development/transfer_benchmark.py \
  --relay-bin target/release/examples/local_relay \
  --output-json "$TMPDIR/transfer_benchmark.json" \
  --summary-md "$TMPDIR/transfer_benchmark.md"
```

The release builds were not tried in this phase. For the legacy comparison, build commit `8d732054e` with its own
`CARGO_TARGET_DIR` and pass `--legacy-daemon-bin` and `--legacy-cli-bin`.

## 8. Environment requirements and open items

**Workspace builds overwrite debug binaries.** The Tauri app lists
`target/release` binaries as sidecars. A workspace-wide Clippy run in this phase
replaced `target/debug/sd-cli` with an older release build, byte for byte. The
harnesses then failed because the old CLI dropped `dataAccessMode`. Rebuild
before running them. This is upstream behavior.

**Version strings do not identify a build.** A daemon built from `5989a48a6`
reported `8d732054e`. Do not rely on `--version`, or on the `daemon_version`
field in benchmark results, to tell builds apart.

Missing on the validation host, with no passwordless sudo:

| Requirement | Affects |
|---|---|
| `pkg-config`, `cmake`, `clang`, `nasm`, libav and GTK/WebKit headers | Full workspace Clippy, `sd-ffmpeg`, Tauri |
| Docker or another S3 server (`scripts/dev-s3.sh`) | Bucket and backup suites |
| ZFS, sudo, loop devices | Locked volume, disk full and hosted suites |

Suites that need these are expected to skip or fail to build here. R2.1b should
record which did. CI runs the bucket suites with `SD_TEST_S3_*` set.

Other items:

- The loopback relay does not make runs offline. The endpoint still publishes to
  and resolves from `dns.iroh.link`
  (`core/src/service/network/core/mod.rs`), and no setting turns that off.
- Debug test runs print `TaskHandle done channel dropped before sending a
  result` panics during teardown while passing. This is an upstream debug
  assertion in `crates/task-system/src/task.rs`.
- `copy_progress_test` copies several GB and was not rerun in this phase.
- The copy counter fix in section 6 is open.

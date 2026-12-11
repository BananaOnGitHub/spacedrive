# Phase 0.1: Executable baseline and transfer handoff

Baseline: `main`, commit `8d732054e`. This report supplements, and corrects the dependency assumptions in, `development/PHASE0_HANDOFF.md`. No production code, manifests, or lockfiles were changed. Evidence is labeled execution, source inspection, or unverified. Logs and the diagnostic script are temporary artifacts, not a durable test suite.

## Environment and build

Execution: Ubuntu 26.04.1 WSL2 x86-64, host `<host>`, 24 logical CPUs, 23 GiB RAM, 7 GiB swap, and about 925 GiB free on the repository filesystem at initial inspection. The restricted sandbox had no DNS or mDNS; the host reached `sh.rustup.rs`, crates.io, and Git dependencies. The original tool inventory had GCC/G++, make, Perl, Python, curl, git and `libssl-dev`, but no Rust, CMake, pkg-config, clang, nasm, SQLite development headers, or Bun. Rustup installed user-space Rust 1.97.1 with rustfmt and clippy under `~/.cargo`; use `export PATH="$HOME/.cargo/bin:$PATH"`. Initial Cargo and target caches were absent; builds populated both.

Execution: scoped builds and tests succeeded with the installed tools. Vendored OpenSSL and AWS-LC produced static libraries; `ldd` on both binaries showed libc, libm and libgcc rather than dynamic OpenSSL or SQLite. CMake, pkg-config, clang, nasm and FFmpeg development packages were **not required for this Linux feature set**, correcting Phase 0. This does not establish requirements for other targets or optional features. On a similarly minimal Ubuntu host missing the observed compiler tools, the candidate system command is `sudo apt-get install build-essential perl`; no elevated installation was needed here. Do not run the full setup script.

The initial scoped build used `cargo build --locked -p sd-core-types -p sd-client -p sd-core --lib --bin sd-daemon -p sd-cli`; `--lib --bin` did not produce the CLI binary. Both binaries and libraries were subsequently built with:

```sh
cargo build --locked --offline -p sd-core-types -p sd-client -p sd-core --bin sd-daemon
cargo build --locked --offline -p sd-cli
```

The online build fetched crates and workspace Git dependencies. Offline use depends on those caches. The build warned that Swift client API generation was skipped and that `num-bigint-dig` and `proc-macro-error2` have future incompatibilities. These were warnings, not build failures. Bare workspace builds can include FFmpeg and are outside this baseline.

## Tests

Execution: `cargo test --locked --no-run -p sd-fs-watcher --lib` and the same command for `-p sd-core --lib` with each integration target below fetched missing test dependencies and compiled their binaries. The following tests then used `--locked --offline`. Counts are top-level test harness results; ignored subprocess roles run under their orchestrator and are not additional independent tests.

| Command suffix | Passed | Failed | Ignored | Environment |
|---|---:|---:|---:|---|
| `-p sd-core --lib` | 977 | 0 | 3 | restricted sandbox |
| `-p sd-cli --tests`, binary unit tests | 39 | 0 | 0 | host |
| `-p sd-cli --tests`, integration targets | 9 | 0 | 0 | host |
| `-p sd-client` unit / integration | 8 / 16 | 0 | 0 | sandbox, repeated in final session |
| `-p sd-core-types` unit / doctest | 3 / 1 | 0 | 0 | sandbox, repeated in final session |
| `-p sd-fs-watcher --lib` | 38 | 0 | 0 | host |
| `-p sd-core --test rpc_security_test` | 5 | 0 | 0 | sandbox |
| `-p sd-core --test device_pairing_test` | 1 | 0 | 2 | host |
| `-p sd-core --test relay_only_pairing_test` | 1 | 0 | 2 | sandbox, in-process local relay |
| `-p sd-core --test file_transfer_test` | 1 | 0 | 2 | host |
| `-p sd-core --test file_copy_pull_test` | 1 | 0 | 2 | host |
| `-p sd-core --test file_transfer_with_restart_test` | 2 | 0 | 4 | host |
| `-p sd-core --test source_replication_test` | 1 | 0 | 2 | host |
| `-p sd-core --test job_shutdown_test` | 2 | 0 | 0 | sandbox |

For integration tests the executed command pattern was `cargo test --locked --offline -p sd-core --test <target> -- --test-threads=1 --nocapture`, except `rpc_security_test` and `job_shutdown_test`, which omitted `--nocapture`. `cargo test --locked --offline -p sd-core-types -p sd-client` was repeated successfully in this session. `cargo test -p sd-cli --lib` fails because `sd-cli` has no library target; use `--bin sd-cli` or `--tests`.

Sandbox-only failures: watcher tests `test_file_deletion_events` and `test_file_modify_then_delete` write fixed paths under `$HOME` (`crates/fs-watcher/src/watcher.rs:996,1118`), which was read-only: 36 passed, 2 failed there, versus 38 passed on the host. `binding_json` similarly encountered read-only storage: 1 passed, 1 failed there, versus 2 passed on the host. The normal pairing, push, pull and source-replication orchestrators failed waiting for the endpoint to come online without sandbox mDNS/public relay access; their host runs passed. The sandbox restart suite was terminated before a final harness result after its subprocesses timed out. These are environment observations, not proven upstream defects.

The relay test uses a local in-process relay with mDNS disabled and checks relay counters. It demonstrates relay routing on one host, not connectivity between physical networks.

## Two-node demonstration

Execution: `python3 -u /tmp/opencode/phase01-demo.py > /tmp/opencode/phase01-demo-sixth.log 2>&1`. The script uses a newly created `mkdtemp` directory under `/tmp/opencode`, two named instances, separate data directories and `--no-default-sources`. The instances had identical default host-derived slugs, so `device.update` assigned distinct names/slugs and both were restarted before pairing. The script selected each created library explicitly. Commands executed by the script include `sd-daemon --data-dir <base> --instance node_a|node_b --no-default-sources`, `sd-cli ... library create`, `library switch --library-id`, `network pair generate`, `network pair join <QR JSON>`, `sources track`, `op mounts.sync_peers`, `op mounts.status`, `op --library <id> files.directory_listing`, `op --library <id> files.copy`, `job info`, and `stop`. See the script for exact arguments and JSON.

1. Both daemons started independently and paired; each reported one connected peer.
2. Node A tracked a test source containing a 2 MiB file. Node B did not show a replica within the first eight seconds; explicit `mounts.sync_peers` reported one source. Node B browsed root and subdirectory from its local replica.
3. Node B dispatched a verified pull. Its 2,097,152 destination bytes matched the source SHA-256.
4. A newly created file appeared in Node A's listing. It was not observed in Node B's replica during a ten-second observation window, but appeared after explicit `mounts.sync_peers`. These short windows do not establish a propagation SLA or failure of eventual automatic sync.
5. Both daemons stopped and restarted; pairing, the source, a completed job, and the remote listing including the new file remained visible. This was same-host only.
6. During a 128 MiB pull, Node B was killed after a 1,310,720-byte `.sdpart` and journal entry appeared. The final destination did not exist. On restart the partial and journal were gone. The old job was reported `completed` with progress `0.0`, despite no destination; this is an observed **false-success risk**, not a verified root cause. A separately dispatched verified pull then completed and its SHA-256 matched.

The script's final cancellation probe ended with a `TypeError`: `job info` returned null after cancellation, and the script tried to index it. A destination named `large_cancel.bin` existed after shutdown. The script did not print or retain the cancellation command response, so its timing and cancellation semantics cannot be concluded. The earlier ordinary tests verify staged cleanup on stream end and drop, not this specific live cancellation. Retained fixture and job logs: `/tmp/opencode/phase01-vl68_khb/`; these contain test device credentials and should not be published. The demo script exited 1 because of the probe error, not because the completed steps above failed. Its fixed instance names can collide with existing daemon ports; check before rerunning.

## Transfer behavior and issues

Execution: `test_file_transfer_kill_mid_receive` killed a push receiver, asserted its old destination was untouched, observed one partial, and asserted startup removed it. A second, newly dispatched 256 MiB send completed with the expected full BLAKE3. Its log starts the second send at chunk zero. This proves re-send behavior in that test, not automatic byte resume. The pull kill experiment above separately confirms partial removal on restart.

Source inspection: `core/src/service/network/protocol/staged_receive.rs` removes uncommitted partials on drop and sweeps journaled partials at startup after process death. Cleanup is asynchronous and failed unlinks can remain for the next sweep. `FileCopyJob` persists `completed_indices` at whole-source granularity (`core/src/ops/files/copy/job.rs:153-175,365-388,694-695`); in-memory protocol sessions and byte positions are not durable checkpoints. `job_shutdown_test` verifies a running indexing job is paused on graceful shutdown, not successful transfer recovery.

Pull always verifies individual chunk hashes, but full-file BLAKE3 comparison is opt-in (`strategy.rs:637-640,685-696,727-744`; `input.rs:68-80`). An empty remote checksum logs a warning rather than failing even when verification was requested. Push computes a full-stream checksum and the receiving handler checks it by default, but also accepts an empty checksum with a warning (`file_transfer.rs:458-475`). A successful full-file hash does not by itself guarantee the source remained unchanged during the transfer.

Source catalog replication is different: `core/src/service/mounts/peer.rs:872-977,998-1086,1098-1177` retains `.part` files and resumes at their length when artifact generation and checksum identity match; it hashes the existing prefix and received tail and checks the full advertised hash. Core unit tests for interrupted artifact resume, changed generations, corruption and pause passed. Ordinary `ByteRangeRequest::Read`, however, returns only a length, not a stable full-file identity (`byterange.rs:726-756`). It is not already a safe durable file-download protocol.

Other observed or source-inspected gaps: CLI `job list --format json` emits separate JSON documents when multiple libraries exist (`apps/cli/src/domains/job/mod.rs:47-72`), which broke the first diagnostic; use library-scoped `op jobs.list`. The old interrupted pull's completed status needs a focused regression test, including job output and error reporting; do not infer its exact cause from this run. Pull's loop does not explicitly call `check_interrupt` (`strategy.rs:652-763`); cancellation behavior remains unverified. Remote folder transfer, iOS overwrite/trash, and the lack of live-list fallback remain as described in Phase 0.

## Phase 1.1 recommendation

Prefer **an identity-bound, versioned byte-range download contract**, integrated into the existing registered copy operation and persistent job lifecycle, for selective pull only. This is a recommendation for design review, not an assertion that today's range reads are sufficient. Reuse the authenticated peer and handle-contained read path and the replication receiver's proven ideas, but give user downloads their own durable staging ownership and correctness contract.

| Concern | Extend file transfer and staged receiver | Identity-bound byte-range download |
|---|---|---|
| Existing peers | Preserve `/1`; negotiate a new version for offset semantics and explicit unsupported-peer behavior. Both push and pull can eventually share it. | Existing `/1` range reads lack identity. Add an explicitly negotiated/versioned request or protocol; older peers must reject or use an explicitly non-resumable verified fallback. Do not silently reinterpret existing frames. |
| Source mutation | Must bind the initial source identity and each resumed transfer to the same immutable bytes, including changes during streaming. | Same requirement; a fresh path-based range open is insufficient. Use an immutable snapshot or server-held version/validated full digest contract, reject changed sources and protect against in-place mutation while reading. |
| Authorization | Retain paired-peer checks and strengthen path containment on the opened handle, not only canonicalize then reopen. | Reuse `open_beneath` containment and paired-peer authorization, and test source detach, symlink swaps and revoked peers. |
| Ownership and integrity | Replace ephemeral staging/drop/sweep with a durable job-owned checkpoint, partial length and verified prefix; coordinate receiver and sender. | Job owns destination sibling, source/device identity, offset and durable checkpoint; validate existing prefix and full digest before commit. Snapshot replication's checksum prefix is a lookup aid, not sufficient proof by itself. |
| Commit and lifecycle | Preserve existing push ACK behavior; define pause, cancellation, crashes and idempotent commit explicitly. | Define pause/interruption as retained partial and explicit cancel as cleanup; flush and checkpoint in an ordered crash-safe sequence, verify full BLAKE3, then atomic same-filesystem commit without exposing incomplete data. |
| Platforms / upstream | Broad push and pull protocol change, greater compatibility surface. Windows rename/locking and iOS sandbox/trash require validation. | Smaller pull-focused upstream contribution, but requires new identity/version semantics and the same Windows/iOS filesystem validation. Neither approach should rely on iOS system trash. |

Open design questions: stable source snapshots versus digest-and-revalidation under concurrent in-place writes; capability negotiation and user-visible fallback for old peers; checkpoint durability and directory fsync guarantees on each platform; collision policy and permissions for security-scoped iOS destinations; whether a separately persisted job output must expose verified/failed state. The observed false-success case must be resolved before claiming reliable recovery.

Likely implementation touchpoints: `core/src/service/network/protocol/byterange.rs`, protocol registration in `core/src/service/network/core/`, `core/src/service/network/protocol/staged_receive.rs`, `core/src/ops/files/copy/{job,strategy,routing,input}.rs`, and `core/src/infra/job/{manager,executor}.rs` as required by the chosen ownership design. Keep source-store durability separate from disposable byte caches.

Regression tests should exercise nonzero-offset continuation after stream loss, pause and process kill; intact checkpoint reload; no success without a committed destination; source replacement and in-place change; truncated or corrupted partial; wrong or absent full checksum; zero-length and large files; authorization and symlink escape; cancel versus pause; old-peer negotiation; atomic conflict behavior and destination preservation; repeated restart and idempotent completion. Run the end-to-end matrix on Windows and iOS, not Linux alone.

## Remaining gates

Native Windows x86-64 builds, watcher/integration tests, file locking and rename behavior remain unverified. iOS ARM64 device and simulator compilation and on-device lifecycle, local-network permissions, suspension, storage protection and export remain blocked on macOS/Xcode and hardware. Phase 1.1 acceptance requires those platform runs plus verified offset recovery, source-change refusal, full-file integrity, durable job outcome, safe cancellation, peer compatibility and atomic destination publication. No cross-network Windows-to-iPhone demonstration has been performed.

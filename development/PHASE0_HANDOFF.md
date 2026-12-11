# Spacedrive Phase 0: Architecture Audit and Baseline Validation

> Scope: Investigation and baseline validation for extending Spacedrive V2 into a cross-platform P2P file browsing, transfer, and folder synchronization system targeting Windows x86-64 and iOS ARM64. No production source files, dependency manifests, or lockfiles were modified during this phase.

## Classification Legend

Every technical claim in this document uses one of five evidence labels:

- **Verified by execution**: Directly observed from running commands, tools, or tests in this session.
- **Verified by source inspection**: Directly observed in repository source files, manifests, workflows, or git history during this session.
- **Documented but unverified**: Recorded in upstream design docs, plans, or release notes, without execution verification in this session.
- **Missing or incomplete**: Confirmed absent, stubbed, or unimplemented in the current codebase.
- **Blocked by environment**: Could not be compiled or executed because required toolchains, network access, operating systems, or hardware are absent in this WSL sandbox.

---

## 1. Repository Baseline and History

### 1.1 Git State and Toolchain Pins (Verified by execution)

| Item | Observed Value |
|---|---|
| Repository root | `<repo>` |
| Active branch | `main` (tracking `origin/main`, working tree clean prior to adding this handoff) |
| Current `HEAD` commit | `8d732054e` (`deps: weekly safe bumps 2026-12-07 (#3439)`) |
| Upstream relationship | `HEAD` equals `upstream/main`, `upstream/HEAD`, `origin/main`, `origin/HEAD`, tagged `nightly` and `native-latest` |
| Remotes | `origin`: `https://github.com/BananaOnGitHub/spacedrive`; `upstream`: `https://github.com/spacedriveapp/spacedrive.git` |
| Rust toolchain (`rust-toolchain.toml`) | `channel = "1.97.1"`, components `rustfmt`, `clippy` |
| Rust workspace MSRV (`Cargo.toml`) | `rust-version = "1.95"`, `edition = "2021"`, `license = "Apache-2.0"` |
| JS runtime (`package.json`) | `packageManager = "bun@1.3.4"`, `engines.node = ">=18.18 <19 || >=20.1"` |

### 1.2 Workspace Structure and Frontend Transition (Verified by source inspection)

`Cargo.toml` defines three distinct workspace zones:

- **Default members** (`cargo build` / `cargo test` with no `-p` flag): `apps/server`, `apps/cli`, `core`, `core/benchmarks`, `crates/*`, `xtask`. Note that `crates/*` includes `crates/ffmpeg`, which forces host `libav*-dev`, `clang`, `cmake`, and `pkg-config` on a bare workspace build even though `core/Cargo.toml` itself sets `default = []`.
- **Non-default workspace members**: `apps/mobile/modules/sd-mobile-core/core`, `apps/native`, `apps/native/crates/*`, `apps/native/preview`, `apps/tauri/sd-tauri-core`, `apps/tauri/src-tauri`.
- **Excluded trees**: `archive` (`archive/native-photos`), `crates/json-sample-derive`, `extensions/*`.

Upstream frontend architecture is mid-transition:

- **React extraction (in progress)**: Commits `#3406` (`33dfaa1f6`) and `#3405` (`79546d7c2`) split daemon wire envelopes into `crates/sd-core-types` and RPC client logic into `crates/sd-client`, decoupling desktop UI clients from linking `sd-core`. `upstream/split/remove-react` (`6866f28be`) remains unmerged. On `main`, `apps/tauri`, `apps/web`, `apps/mobile`, `packages/interface`, `packages/ts-client`, and `packages/swift-client` are still present.
- **GPUI desktop rewrite (active)**: Commit `#3419` (`efcb47ad8`) archived the earlier native prototype into `archive/native-photos` and started a fresh GPUI client skeleton in `apps/native`. Commit `#3426` (`e4289aa3b`) added the React parity reference under `docs/native/ui-reference/` pinning `spacedrive-interface@5bb883a` / `723724b`. `apps/native` uses `crates/sd-client` and mirrored wire types checked against `sd-core` by `core/tests/native_wire_test.rs`.
- **Server / CLI (active)**: `apps/cli` (`sd-cli`) and `core/src/bin/daemon.rs` (`sd-daemon`) are the actively tested Rust host interfaces.
- **Expo Mobile (`apps/mobile`) (transitional / unvalidated in CI)**: Not built in `ci.yml` or `core_tests.yml`; only manual `workflow_dispatch` exists in `.github/workflows/mobile.yml`.
- **Swift client (`packages/swift-client`) (proposed for removal)**: Unmerged PR `#3421` (`upstream/react-split-drop-swift-client`, head `7257f5181`) deletes `packages/swift-client`, `core/src/bin/generate_swift_types.rs`, `specta-swift`, and the Swift generation hook in `core/build.rs`.

### 1.3 Upstream PR and Branch Reconciliation (Verified by source inspection)

| PR / Branch | Status on `main` (`8d732054e`) | Superseding Work & Reconciliation Notes |
|---|---|---|
| PR `#3037` (`4d87617a3`, merged 2026-03-22) | Merged (`upstream/pr-3037` `b64b30a2a` is an empty ancestor) | Brought early Windows fixes. Superseded architecturally by the October 2026 entries-to-sources teardown (`location`/`entry` tables dropped in favor of per-source `crates/store` record DBs + snapshots) and by `#3148`, `b6cd7fbb7`, and `#3420`. |
| PR `#3010` (`9f7edb508`, merged 2026-02-05) | Merged | Unified `apps/mobile/modules/sd-mobile-core/core` into the root Cargo workspace and lockfile, updating `xtask/src/config.rs` and `xtask/src/main.rs`. Still builds against `sd-core` directly; no Expo-less SwiftUI target exists. |
| PR `#2980` (`9846fcdd8`, merged 2026-01-17) | Merged | Added `core/src/volume/platform/ios.rs` (`objc2` + `NSFileManager` + `UIDevice`), iOS volume classification, and `VolumeManager::refresh_on_lifecycle_event`. Still present and active for `target_os = "ios"`. |
| PR `#3148` (`15d7df180`, merged 2026-10-08) | Merged | Added Windows CI unit job, `.exe` naming in `sd_client::daemon_binary_name`, rename-to-`.bak` update flow in `apps/cli`, `PackedMetadata` hidden bit in arena, `GetVolumePathNameW` mount detection, post-move source deletion check in `FileCopyJob`, and `docs/plans/2026-10-09-windows-gap.md`. |
| PR `#3420` (`f8a0ee1ac`, merged 2026-12-05) | Merged | Added static CRT linking (`+crt-static`) and `scripts/ci/check-pe-imports.py` in CI, fixed live Windows `ReadDirectoryChangesW` rename pairing in `crates/fs-watcher/src/platform/windows.rs`, and paired/filtered rename ends in `crates/fs-watcher/src/watcher.rs`. |
| PR `#3421` (`upstream/react-split-drop-swift-client`, `7257f5181`) | **Unmerged** (branch on `upstream`) | Deletes `packages/swift-client`, `generate_swift_types.rs`, `specta-swift`, and `core/build.rs` Swift generation. Because we target native SwiftUI on iOS, this project must decide whether to resurrect typegen or hand-maintain thin Swift Codable models aligned with `sd-core-types` / wire JSON. |
| PR `#3426` (`e4289aa3b`) | Merged | Established GPUI parity rules and UI reference under `docs/native/ui-reference/` and `apps/native/AGENTS.md`. |

### 1.4 Reconciliation of `docs/plans/2026-10-09-windows-gap.md`

Captured right after `#3148` (615 passed, 4 ignored on `windows-latest`), that document listed 11 gaps. Changes since 2026-10-09 reconcile as follows (Verified by source inspection):

| 2026-10-09 Gap Item | Current Status on `main` (`8d732054e`) | Evidence |
|---|---|---|
| Warm CI time & merge gating | **Resolved for unit job** | Commit `fc1798b05` gated `main` after green runs (40 min cold / 21 min warm reported in doc); commit `c91853b88` set 90-minute timeout in `.github/workflows/core_tests.yml`. |
| Verbatim `\\?\` volume prefix handling | **Resolved** | Commit `b6cd7fbb7` strips `\\?\` before matching Windows paths/roots (`core/src/volume/utils.rs:539-545`). |
| Live Windows rename events | **Resolved in code; CI-unverified** | `#3420` fixed `WindowsHandler` (`ReadDirectoryChangesW` old/new name pairing) and `watcher.rs` filtering, plus added `renames_with_a_filtered_end_do_not_pair_across_each_other`. |
| Dynamic CRT missing (`VCRUNTIME140.dll`) | **Resolved in nightly CI** | `#3420` links `+crt-static` and validates PE import tables with `scripts/ci/check-pe-imports.py`. |
| Store relative paths joined with `/` | **Open** | Mixed separators (`C:\root\a/b.txt`) remain noted in doc. |
| Trash restore (FDA F3, F5, F10) | **Open** | `core/src/ops/files/trash.rs:323-373` still uses `trash` crate's item ID shell parsing name; 2 acceptance tests remain ignored on Windows. |
| Integration (`--integration`) & FDA/R8 matrices | **Open** | `.github/workflows/core_tests.yml` still runs only `--unit` on Windows; integration, R8 (`source_replication_test.rs`), FDA, and `sd-fs-watcher --lib` have not run on Windows CI. |
| Locked volumes (`diskpart` VHD) | **Open** | Still unrun on Windows. |
| Daemon auto-start / Update timer | **Open** | Both `sd daemon install` (`apps/cli/src/domains/daemon/mod.rs:589-612`) and `sd update install-timer` (`apps/cli/src/domains/update/timer.rs:325-347`) return unsupported errors on Windows. |
| Code signing (Authenticode) | **Open** | Windows nightly binaries remain unsigned. |
| Desktop client on Windows | **Open / Transitional** | Tauri Windows build (`apps/tauri/src-tauri/tauri.windows.conf.json`) is outside `beta.1`; `apps/native/crates/platform/src/lib.rs` only has `macos` and fallback `other`, and `.github/workflows/client-ci.yml` has no Windows GPUI job. |

---

## 2. Shared Rust Core Architecture and Implementation Map

### 2.1 High-Level Architecture (Verified by source inspection)

Spacedrive V2 separates persistent state into two layers:

1. **Global & Library Metadata (`library.db`, `secrets.redb`, `DeviceConfig`)**: Holds device identity, paired device keys, libraries, source registry, devices, volumes, spaces, and HLC-ordered shared metadata (`PeerSync`).
2. **Per-Source Record Stores (`crates/store`, `sources.*`, `service::mounts`)**: Each tracked source owns an independent SQLite record database (`record` and assertion tables) plus compressed generation snapshots cached in an in-memory arena. Paired peers replicate those source snapshots/stores read-only into `RemoteShare` replicas over QUIC, and read remote file bytes lazily on demand via `ByteRangeProtocolHandler` (`ByteProvider` + 1 MiB L1/L2 `BlockCache`) exposed locally through loopback WebDAV/SMB (`mounts`).

Crucially, **Spacedrive V2 separates metadata replication, remote byte caching, and one-shot file copies from persistent folder content synchronization**.

### 2.2 Detailed Implementation Map

| Subsystem | Source Paths & Key Symbols | Status | Findings and Notes |
|---|---|---|---|
| **Core init & shutdown** | `core/src/lib.rs`: `Core::new_with_config`, `init_networking_with_logger`, `register_default_protocol_handlers`, `shutdown` | Verified by source inspection | Initializes `AppConfig`, `mark_own_data_dir`, `KeyManager::new_with_fallback(data_dir, Some(data_dir.join("device_key")))`, `DeviceManager::init`, `VolumeManager`, `LibraryManager`, `ProcessManager`, `Services` (watcher, sidecars, mounts). `shutdown` pauses active jobs and flushes stores. |
| **Daemon lifecycle & RPC** | `core/src/bin/daemon.rs`, `core/src/infra/daemon/bootstrap.rs` (`start_default_server`, `raise_fd_limit`), `rpc.rs` (`RpcServer`, `AUTH_TIMEOUT`, `execute_json_operation`, `execute_targeted_operation`), `auth.rs` (`RpcSecret`), `addr.rs`, `crates/sd-core-types`, `crates/sd-client` (`CoreClient`, `SubscriptionBroker`, `daemon_beside`, `spawn_daemon`) | Verified by source inspection | JSON-RPC over loopback TCP (`127.0.0.1:6969` default via `sd-core-types::addr`). Authenticated first line via `rpc.secret` (`ClientIdentity` / `sdc_` optional). Supports `device` forwarding to paired peers via `remote_ops`. `EventStream` emits `Refresh` on lag. |
| **Operation registry & Swift codegen** | `core/src/infra/wire/registry.rs` (`inventory` macros `register_core_query!`, `register_library_query!`, `register_core_action!`, `register_library_action!`, `register_validate!`, `register_preview!`), `core/src/infra/wire/type_extraction.rs`, `core/build.rs`, `core/src/bin/generate_swift_types.rs` | Verified by source inspection | Compile-time `inventory` collection auto-registers all operations. `core/build.rs:34-99` runs `generate_swift_types` if `packages/swift-client/Sources/SpacedriveClient` exists, then overwrites `SpacedriveAPI.swift` with a placeholder stub. |
| **Sources & indexing** | `core/src/ops/sources/track/action.rs` (`TrackSourceAction`, `track_and_index`), `core/src/ops/indexing/reconcile.rs`, `core/src/ops/indexing/content_identity.rs`, `core/src/ops/indexing/handlers/fs_events.rs` (`FsEventHandler`), `crates/store/` | Verified by source inspection | Local folders become sources (`sources.track`), tracked in `sd-store` with warm-start reconciliation (`reconcile.rs`), BLAKE3 content hashing, and live updates. `sources.sync` (`SourceSyncJob` in `core/src/ops/sources/sync/job.rs:84-95`) errors `"Source {id} has no adapter to sync"` for filesystem sources (archive adapters only). |
| **Filesystem watchers** | `core/src/service/watcher/service.rs` (`FsWatcherService`), `crates/fs-watcher/src/watcher.rs`, `crates/fs-watcher/src/platform/{mod.rs, linux.rs, macos.rs, windows.rs}` | Verified by source inspection | Runs `notify` per tracked root, flushes snapshots, retries refused watches, routes events via `FsEventHandler`. On non-Linux/macOS/Windows (including iOS), `PlatformHandler` falls back to `DefaultHandler`. |
| **Device identity, keys & pairing** | `core/src/device/manager.rs` (`DeviceManager`), `core/src/crypto/key_manager.rs` (`KeyManager`), `core/src/service/network/device/{registry.rs, persistence.rs}` (`DeviceRegistry`, `DevicePersistence`, `PersistedPairedDevice`), `core/src/service/network/protocol/pairing/{mod.rs, initiator.rs, joiner.rs, types.rs, persistence.rs}` (`PairingProtocolHandler`, `PairingCode`) | Verified by source inspection | Paired device list, Ed25519 identity, and HKDF session keys are encrypted via `XChaCha20Poly1305` in `secrets.redb` using `device_key` (`data_dir/device_key` fallback in `Core::new_with_config`). `PairingCode` v2 QR JSON embeds `node_id` for cross-network relay dialing; 12-word BIP39 alone assumes mDNS/local discovery (`relay_only_pairing_test.rs:89-90`). |
| **Iroh QUIC & relay networking** | `core/src/service/network/core/mod.rs` (`NetworkingService`, ALPNs `spacedrive/{pairing,filetransfer,messaging,sync,jobactivity,byterange,remoteops}/1`, `SD_RELAY_URL`, `SD_DISABLE_MDNS`), `core/src/service/network/core/{event_loop.rs, reconnect.rs}` | Verified by source inspection | Uses `iroh 0.95.1` (`discovery-local-network` + pkarr + default relay fallback). Periodic auto-reconnect loop reconnects paired devices. |
| **Remote source browsing** | `core/src/ops/files/query/directory_listing.rs` (`DirectoryListingQuery`, `list_remote_replica`), `core/src/service/mounts/replication.rs` (`RemoteShare`, `ReplicaManifest`), `core/src/service/mounts/peer.rs` | Verified by source inspection | Remote device paths (`device_slug != current`) answer from locally replicated `RemoteShare` stores (`list_remote_replica`). **Returns empty if no `RemoteShare` covers the path; never queries peers live via `remote_ops`**. `remote_ops.rs` exposes general forwarded RPC ops when permitted by `peer_access`. |
| **Remote file reads & streaming** | `core/src/service/network/protocol/byterange.rs` (`ByteRangeProtocolHandler`, `serve_file_with_identity`, `serve_database`, `open_beneath`), `core/src/service/mounts/{provider.rs, cache.rs, mod.rs}` (`PeerProvider`, `BlockCache`, WebDAV/SMB), `core/src/ops/files/query/stream_url.rs` | Verified by source inspection | Supports offset/length reads and `BlockCache` (1 MiB blocks, L1 memory + L2 disk cache, read-ahead) plus handle-contained path resolution (`common/contain.rs`). `serve_file_with_identity` already supports arbitrary byte offsets and snapshot/DB `.part` resume (`mounts/peer.rs:860-1178`). Ephemeral viewer cache, not user folder sync. |
| **File transfers & persistent jobs** | `core/src/ops/files/copy/{action.rs, input.rs, preflight.rs, routing.rs, strategy.rs, job.rs}`, `core/src/service/network/protocol/{file_transfer.rs, staged_receive.rs}` (`FileTransferProtocolHandler`, `StagedReceive`), `core/src/infra/job/{manager.rs, executor.rs}` | Verified by source inspection | `FileCopyJob` routes cross-device copies to `RemoteTransferStrategy` (Push or Pull over `spacedrive/filetransfer/1`). Transfers chunk at 64 KiB, verify per-chunk BLAKE3 unconditionally, stage in `.receiving` / `.sdpart`, and atomically `rename` (`StagedReceive::commit`). Resumable `JobManager` persists state in SQLite (`jobs` table) and marks interrupted jobs `Paused` on reload (`resume_interrupted_jobs_after_load`). |
| **Transfer interruption & resume** | `core/src/ops/files/copy/job.rs:163,366`, `strategy.rs:434-798`, `routing.rs:439-446`, `staged_receive.rs:11-17`, `core/tests/file_transfer_with_restart_test.rs` | **Partially implemented** | **Critical limitation**: `FileCopyJob` resumes at whole-file `completed_indices` granularity only. `RemoteTransferStrategy` and `StagedReceive` explicitly delete partial `.sdpart` files on failure/drop and restart an interrupted file from byte 0 (`test_file_transfer_kill_mid_receive`). `CopyStrategyRouter::estimate_performance` inaccurately reports `supports_resume: true`. |
| **Remote directory transfer & preflight** | `core/src/ops/files/copy/preflight.rs:67-86,117-154`, `job.rs:522-533,1216-1280`, `file_transfer.rs:1254-1275` | **Incomplete / Bug** | `validate_path_access` rejects `is_dir()` on Pull; `execute_push` calls `calculate_file_checksum(local_path)` assuming a regular file; `preflight.rs` and `FileCopyJob::collect_file_metadata` skip remote sources (`as_local_path() == None`). **Single-file Push/Pull works; remote folder recursive Push/Pull is not implemented in `RemoteTransferStrategy`.** |
| **Content verification & conflict policy** | `core/src/ops/files/copy/input.rs:76`, `strategy.rs:637,686,719-744`, `core/src/ops/files/trash.rs:36-52,139-165,455-461` | **Verified with caveats** | `FileCopyInput::new` defaults `verify_checksum: false`. Pull always checks 64 KiB chunk BLAKE3 hashes and exact byte count, but only verifies full-file `final_checksum` when `verify_checksum` is true. On conflict, `Overwrite` calls `trash::trash`, which fails on iOS sandbox (`"this platform has no trash"` followed by unpermitted `/.spacedrive/trash` mkdir). |
| **Library sync & Spacedrop** | `core/src/service/sync/{mod.rs, peer.rs, backfill.rs}`, `core/src/infra/sync/`, `core/src/ops/network/sync_setup/action.rs`, `core/src/ops/network/spacedrop/send/action.rs` (`SpacedropSendAction`), `core/src/service/file_sharing.rs` | Verified by source inspection / Stubs | `PeerSync` syncs library DB entities (devices, volumes, sources, spaces metadata) with HLC/watermarks. `LibrarySyncSetupAction::MergeLibraries` errors `"not yet implemented"`. `SpacedropSendAction` is a stub returning `job_id: None` with a random UUID `session_id`. |
| **Folder file synchronization (`file_sync`)** | `core/src/ops/file_sync/mod.rs:1-4`, `core/src/ops/mod.rs:11-54` | **Missing / Placeholder** | `core/src/ops/file_sync/mod.rs` contains only `// Placeholder for future API actions and queries` and is not even declared in `core/src/ops/mod.rs`. No folder mirroring, bi-directional sync policy, sync state ledger, or conflict resolution engine exists anywhere in `core`. |

---

## 3. Windows Compatibility Assessment

### 3.1 Resolved Upstream (Verified by source inspection & Documented)

- **Core, daemon, and CLI compilation**: Compiles cleanly on `windows-latest` with `rust-toolchain.toml` (`1.97.1`) using MSVC + static CRT (`+crt-static` verified by `scripts/ci/check-pe-imports.py` in `#3420`). `openssl-sys` is excluded on Windows (uses `schannel` via `reqwest`), and `libsqlite3-sys` compiles bundled.
- **Core unit test baseline**: After `#3148`, `docs/plans/2026-10-09-windows-gap.md` reports `cargo test -p sd-core --lib` green on `windows-latest` (**615 passed, 4 ignored**: 2 FDA trash rows and 2 Linux-only tests) and `cargo test -p sd-cli` green (**Documented but unverified** locally).
- **Volume detection & NTFS/ReFS**: `core/src/volume/platform/windows.rs` uses native Win32 APIs via `sysinfo` (`VolumeType`, `MountType::System` via `\Windows\System32`, drive fingerprint dotfiles/fallbacks) with zero PowerShell spawning. `core/src/volume/utils.rs:516-546` uses `GetVolumePathNameW` and strips `\\?\` verbatim prefixes (`b6cd7fbb7`). `core/src/volume/fs/ntfs.rs:19-29` compares volume GUIDs via `GetVolumeNameForVolumeMountPointW`. `core/src/volume/fs/refs.rs:35-99` queries `FSCTL_GET_REFS_VOLUME_DATA` via Win32 `DeviceIoControl` for ReFS v2+ block cloning.
- **Filesystem watcher rename handling**: `#3420` reworked `crates/fs-watcher/src/platform/windows.rs` (`WindowsHandler`) and `crates/fs-watcher/src/watcher.rs` so `ReadDirectoryChangesW` old-name/new-name events pair reliably within `RENAME_TIMEOUT_MS = 200`, avoid pairing filtered temporary-file ends, and emit `Remove` / `Create` on single-sided moves across watched boundaries.
- **File path containment, self-update & trash**: `core/src/common/contain.rs:763-815` opens Windows directory handles using `FILE_FLAG_BACKUP_SEMANTICS` and checks `GetFinalPathNameByHandleW` (`FILE_NAME_NORMALIZED`) plus Windows reserved filenames (`CON`, `PRN`, `COM1`, dots/spaces). `apps/cli/src/domains/update/mod.rs` moves the running `.exe` to `.bak` before replacing (`#3148`). `core/src/ops/files/trash.rs:323-373` sends deletes to the Recycle Bin via the `trash` crate.
- **RPC transport**: Loopback TCP (`127.0.0.1:6969`) with `rpc.secret` avoids Unix domain socket differences across Windows editions.

### 3.2 Remaining Windows Gaps and Risks (Verified by source inspection & Documented)

1. **No daemon service or auto-start in CLI (`Missing or incomplete`)**: `sd daemon install/uninstall/status` (`apps/cli/src/domains/daemon/mod.rs:589-612`) and `sd update install-timer` (`apps/cli/src/domains/update/timer.rs:325-347`) explicitly fail on Windows (`macOS and Linux` only). An earlier Tauri-only `schtasks` XML installer exists in `apps/tauri/src-tauri/src/main.rs:1253-1324`, not in `sd-cli` or `sd-client`.
2. **Unverified Windows integration, watcher, and multi-process replication suites (`Documented but unverified`)**: CI only runs `--lib` unit tests on Windows. `device_pairing_test`, `relay_only_pairing_test`, `file_transfer_test`, `file_transfer_with_restart_test`, `source_replication_test`, `entries_drop_acceptance_test`, and `sd-fs-watcher --lib` have never executed on Windows CI.
3. **Separator normalization (`Missing or incomplete`)**: `docs/plans/2026-10-09-windows-gap.md` notes ~20 call sites joining store `rel_path` (stored with `/`) onto Windows root paths directly (`C:\root\a/b.txt`). Note also `FileTransferProtocolHandler::handle_pull_request` (`file_transfer.rs:1289-1293`) replaces `/` with `MAIN_SEPARATOR` while `RemoteTransferStrategy::execute_pull` (`strategy.rs:526-527`) converts `\` to `/`; any Windows path actually containing POSIX edge characters or mapped drives needs integration test coverage.
4. **Trash restore & NTFS junctions (`Missing or incomplete`)**: Two FDA trash restore acceptance tests remain `#[ignore]` on Windows (`trash` crate item IDs are shell parsing names), and `NtfsHandler::contains_path` (`core/src/volume/fs/ntfs.rs:59-64`) contains an explicit TODO for NTFS mounted folders and junction points.
5. **Desktop UI and code signing (`Missing or incomplete`)**: `apps/native/crates/platform/src/lib.rs` only implements macOS (`macos.rs`) and a stub (`other.rs`); `client-ci.yml` does not build/test GPUI on Windows yet, Tauri desktop is unbuilt on `main`, and Windows executables are unsigned (triggering SmartScreen).

---

## 4. iOS Compatibility Assessment

### 4.1 Current Mobile Crate and Swift Interface State (Verified by source inspection)

- **FFI bridge (`apps/mobile/modules/sd-mobile-core/core/src/lib.rs`)**: Exposes five C ABI functions: `initialize_core`, `shutdown_core`, `handle_core_msg`, `spawn_core_event_listener`, and `spawn_core_log_listener`. It instantiates a `tokio::runtime::Runtime` and `Arc<Core>` inside `OnceCell` statics, dispatching JSON-RPC strings to `RpcServer::execute_json_operation`.
  - **Signature compatibility**: Matches `main`'s `Core::new_with_config(data_dir, None, device_name)` (`core/src/lib.rs:90`), `DaemonRequest::Action`/`Query` (with `device: None` already populated), and 4-arg `RpcServer::execute_json_operation` (`core/src/infra/daemon/rpc.rs:267`).
  - **FFI bugs / technical debt**:
    - `shutdown_core()` (`lib.rs:181-184`) is a **no-op** that only prints `"Shutting down..."` and never calls `Core::shutdown()`, leaving SQLite checkpoints, running jobs, and network sockets unclosed on iOS termination.
    - `handle_core_msg`, `spawn_core_event_listener`, and `spawn_core_log_listener` use `CString::new(...).unwrap()`, which panics if any serialized JSON or log payload contains an interior NUL byte.
    - `SDMobileCoreModule.swift` passes `Unmanaged.passUnretained(self).toOpaque()` to permanent Tokio listener loops without cancellation handles, and `handle_core_msg` invokes callbacks from Tokio worker threads rather than marshaling explicitly.
    - `apps/mobile/modules/sd-mobile-core/core/Cargo.toml` pulls `openssl-sys = { version = "0.9", features = ["vendored"] }` directly even though `sd-core` uses Apple `native-tls` (`Security.framework`) + `rustls` (`ring`) and restricts vendored `openssl-sys` to Linux (`core/Cargo.toml:317`). It also sets `sd-core = { default-features = false }` without enabling `mobile` (which itself is currently an empty feature in `core/Cargo.toml:21`).
- **Build scripts and toolchain gaps**:
  - `xtask/src/main.rs:430-575` (`cargo xtask build-ios`) is **broken**: it looks for `apps/ios/sd-ios-core`, a directory that no longer exists in the repository.
  - `xtask/src/main.rs:582-709` (`cargo xtask build-mobile`) builds `sd-mobile-core` only for `aarch64-apple-ios` and `aarch64-apple-ios-sim` (M-series simulator), omitting `x86_64-apple-ios` needed for simulator runs on an **Intel macOS VM**, and copies raw `.a` files into `apps/mobile/modules/sd-mobile-core/ios/libs/` (`SDMobileCore.podspec` depends on `ExpoModulesCore`).
  - `.cargo/config.toml.mustache` + `xtask/src/native_deps.rs` expect prebuilt mobile dependencies (for `heif`) if `apps/mobile/.deps` exists, while `apps/mobile/modules/sd-mobile-core/ios/build-rust.sh` sets `CFLAGS_aarch64_apple_ios="-fno-stack-check -fno-stack-protector"` for `libwebp-sys` and supports `CLEAN_AWS_LC=1`.
  - Neither `core_tests.yml` nor `ci.yml` compiles `sd-core` or `sd-mobile-core` for any `*-apple-ios` target. Actual iOS compilation is **Blocked by environment** until run on macOS + Xcode.
- **`packages/swift-client/`**:
  - Contains `Package.swift`, `JSONRPC.swift`, `PairingExtensions.swift`, `SpacedriveClient.swift` (macOS socket), `SpacedriveClientEmbedded.swift` (`IOSCoreBridge` protocol, already decoupled from Expo), and `SpacedriveShared.swift`.
  - **Out of date and unbuildable as-is**: `SpacedriveTypes.swift` and `SpacedriveAPI.swift` (which `SpacedriveClient*.swift` rely on and which `core/src/bin/generate_swift_types.rs` emits) are missing from disk, and both client files still construct `LocationsAPI` (removed in the October V2 rewrite). Moreover, `core/build.rs` overwrites `SpacedriveAPI.swift` with a placeholder, and unmerged PR `#3421` removes `packages/swift-client` and `specta-swift` completely.
  - No public native macOS/iOS SwiftUI app code exists in the repo (`apps/ios` and `apps/macos` do not exist; `archive/native-photos` is an archived Rust/GPUI prototype).

### 4.2 Core Runtime Behavior Under iOS Constraints (Verified by source inspection)

| iOS Requirement | Current State in `sd-core` / `apps/mobile/ios` | Gap / Risk |
|---|---|---|
| **Static library & XCFramework generation** | `sd-mobile-core` outputs `staticlib`; `xtask build-ios` targets nonexistent `apps/ios/sd-ios-core`; `build-mobile` skips `x86_64-apple-ios` | Create a standalone SwiftUI/SPM static library or XCFramework build target (`aarch64-apple-ios` device + `x86_64-apple-ios` Intel VM sim + `aarch64-apple-ios-sim` Apple Silicon sim) without `ExpoModulesCore`. |
| **Swift concurrency & callback ownership** | Raw C function pointers + `CStr`/`CString` JSON-RPC (`SDMobileCoreModule.swift` + `lib.rs`) | Safe to wrap via `IOSCoreBridge`-style Swift `actor` / `CheckedContinuation` and `AsyncStream`, provided `shutdown_core` is implemented, listener tasks have cancellation/token ownership, and `CString` `.unwrap()` panics are removed. |
| **Sandbox storage** | `core/src/config/mod.rs:26` uses `dirs::data_dir()/spacedrive`; `AppConfig::ensure_directories` (`app_config.rs:462-467`) intentionally skips `create_dir_all` on `target_os = "ios"` | Pass `Application Support/SpacedriveData` explicitly (as `SDMobileCoreModule.swift` does) or ensure `ensure_directories` creates subdirs safely under writable app container paths; watch `FileCopyJob` destination & staging paths stay inside container. |
| **Device identity & key storage** | `Core::new_with_config` (`core/src/lib.rs:119-123`) always passes `Some(data_dir.join("device_key"))` fallback (`KeyManager` skips OS Keychain) | Works across iOS restarts inside `Application Support` (no Keychain entitlement failure), but `device_key` sits in plaintext hex in the sandbox rather than iOS Keychain (`kSecAttrAccessibleAfterFirstUnlock`) and `secrets.redb` must not be placed in evictable `Caches/` or unintentionally iCloud-backed if excluded. |
| **Conflict overwrite & trash** | `FileConflictResolution::Overwrite` calls `trash::trash` -> `spacedrive_trash` attempts `create_dir_all(volume.mount_point.join(".spacedrive/trash"))` where iOS `volume.mount_point` is `/` | **Guaranteed runtime failure on iOS** when overwriting existing local files (returns `"this platform has no trash"` after EPERM on `/`). Needs an in-container trash dir or `Overwrite` fallback without failing at `/`. |
| **Mounts / background services launched by `Core`** | `Core::new_with_config` unconditionally initializes `mounts` WebDAV (`127.0.0.1:7764`), `smb::start` (`ixr-smb-server`), `ProcessManager`, and `FsWatcherService` (`DefaultHandler`) | Unneeded background servers/SMB sockets on iOS consume resources or may misbehave on suspension; needs an embedded/mobile config profile disabling SMB server and host-centric features while retaining `filetransfer`, `pairing`, `byterange`, and `mounts::peer`. |
| **Volume detection** | `core/src/volume/platform/ios.rs` queries `NSDocumentDirectory` (`NSURLVolumeTotalCapacityKey`, `NSURLVolumeAvailableCapacityForImportantUsageKey`) and `UIDevice.currentDevice.name` via `objc2`; `VolumeManager::refresh_on_lifecycle_event` exists | Ready for iOS UIKit lifecycle hooks, though never called anywhere from Swift today and untested against iOS 18+ `objc2` simulator/device compilation. |
| **Local network & mDNS (`Info.plist`)** | `apps/mobile/ios/Spacedrive/Info.plist` only declares `NSAppTransportSecurity` (`NSAllowsLocalNetworking`) | **Missing** `NSLocalNetworkUsageDescription` and `NSBonjourServices`. iOS 14+ blocks local peer discovery (`iroh` `discovery-local-network`) and direct LAN QUIC probing until declared and permitted. |
| **Files app & security-scoped access** | None configured in `Info.plist` or Rust FFI (`open`, `files.copy`) | **Missing**: needs `UIFileSharingEnabled` / `LSSupportsOpeningDocumentsInPlace` (for user-visible container folders) plus Swift `startAccessingSecurityScopedResource()` / security-scoped bookmark resolution + share sheet (`UIActivityViewController` / `ShareLink`) for exported/picked folders. |
| **Background execution, suspension & reconnect** | `NetworkingService` has periodic reconnect loops; iOS suspends apps aggressively | **Missing**: iOS suspends background sockets after ~30s unless using `BGAppRefreshTask` / `BGProcessingTask` (or foreground-only + `beginBackgroundTask` grace window), cleanly pausing/resuming QUIC endpoints and transfers across Wi-Fi/cellular switches (`if-watch` behavior on iOS requires real-device validation). |
| **Unneeded C/Rust deps check** | `core/Cargo.toml` pulls `sd-images` (`pdfium-render`, `resvg`, `libwebp-sys`) and `sd-supervisor`; `sd-mobile-core` pulls vendored `openssl-sys` | Remove unnecessary vendored `openssl-sys` from `sd-mobile-core`; test whether `if-watch`, `keyring`, `libwebp-sys`, `libsqlite3-sys`, `aws-lc-sys`, and `ring` cross-compile cleanly for `aarch64-apple-ios` and `x86_64-apple-ios`. |

---

## 5. Synchronization Capability Assessment

### 5.1 Four Distinct Mechanisms in the Codebase (Verified by source inspection)

To avoid conflating different features in V2, here is what each subsystem actually synchronizes:

| Mechanism | Primary Modules | What Transfers / Persists | Scope for MVP & Sync Goal |
|---|---|---|---|
| **1. Library Metadata Sync (`PeerSync`)** | `core/src/service/sync/`, `core/src/infra/sync/`, `core/src/ops/network/sync_setup/` | Paired device rows, volume metadata, source registry, space metadata via state watermarks + HLC logs | Keeps library topology aligned across paired devices; transfers zero file contents and does not browse directory trees by itself. |
| **2. Source Catalog Replication (`mounts::peer` / `RemoteShare`)** | `core/src/service/mounts/{peer.rs, replication.rs}`, `core/src/ops/files/query/directory_listing.rs` | Compressed per-source generation snapshots and `sd-store` SQLite databases over `spacedrive/byterange/1` (with `.part` resume) | **Enables Step 3 and Step 9 catalog visibility**: iPhone browses Windows folders locally from `RemoteShare` even when offline or after Windows creates new indexed files. Not automatic file download. |
| **3. On-Demand Byte Caching (`ByteRange` + `BlockCache`)** | `core/src/service/network/protocol/byterange.rs`, `core/src/service/mounts/{provider.rs, cache.rs}` | Fixed 1 MiB blocks in L1/L2 evictable cache, powering `files.stream_url` (WebDAV) and SMB reads | Useful for instant previewing/streaming of remote media or partial reads without full download; **not** durable user folder storage. |
| **4. Explicit P2P File Transfers (`FileCopyAction`)** | `core/src/ops/files/copy/`, `core/src/service/network/protocol/{file_transfer.rs, staged_receive.rs}` | Full files pushed/pulled via `spacedrive/filetransfer/1` into concrete destination paths, staged then atomically renamed | **Powers Step 4 download**, with major gaps: no byte-offset resume (`StagedReceive` deletes partials), no remote recursive directory Pull, `verify_checksum` off by default. |
| **5. Persistent Folder Content Synchronization** | `core/src/ops/file_sync/mod.rs` (uncompiled empty comment), `core/src/ops/sources/sync/` (archive adapters only) | Intended: automatic policy-driven folder content mirroring (one-way / bidirectional) | **Does not exist.** Must be designed and built using existing `sources`, `mounts::peer`, `FileCopyJob` / `ByteRangeProtocolHandler`, and `FsWatcherService` primitives. |

### 5.2 Minimum Viable Synchronization Workflow Evaluation

| MVP Step | Current Core Support | Specific Gaps / Blockers | Classification |
|---|---|---|---|
| **1. Register a folder on a Windows PC** | `sources.track` (`TrackSourceAction`) + `sd-store` + `WindowsHandler` (`ReadDirectoryChangesW`) | Core/CLI unit-tested on Windows; Windows integration/R8 watcher suites unrun; no `sd daemon install` service auto-start on Windows. | Verified by source inspection / Documented but unverified (Windows runtime) |
| **2. Pair an iPhone with that PC** | `PairingProtocolHandler` (`PairingCode::to_qr_json()` embeds `node_id` for relay/pkarr) + encrypted `DevicePersistence` | Relay-only pairing works in Linux core integration tests; iOS needs working Rust static lib build, Swift QR scanner/pair UI, `NSLocalNetworkUsageDescription` + `NSBonjourServices`. | Verified by source inspection / Blocked by environment (iOS) |
| **3. Browse the folder over a different network** | Iroh relay/hole-punch + `mounts::peer` replicates Windows source store/snapshot -> `DirectoryListingQuery` reads local `RemoteShare` | Initial browse depends on `RemoteShare` replica completing first (`list_remote_replica` returns empty until then; no live `remote_ops` fallback); Windows-created folder listings carry `/` rel_paths; Windows network-change/iOS suspension untested. | Verified by source inspection / Missing fallback |
| **4. Download an arbitrary file to the iPhone** | `FileCopyAction` -> `RemoteTransferStrategy::execute_pull` (`PullRequest`) + `handle_pull_request` validates file is within Windows source root -> `StagedReceive::commit` | **Single regular file Pull works in architecture**, provided `verify_checksum: true` is passed explicitly. Downloading an arbitrary **folder** fails (`is_dir()` rejected, remote paths skipped in `preflight`/`collect_file_metadata`). Overwriting existing local file on iOS fails in `trash::trash`. | Partially supported / Incomplete (folders & iOS overwrite) |
| **5. Interrupt the transfer** | `JobManager::pause_job`, `cancel_job`, connection drop, or app kill | `FileCopyJob` saves state to `jobs` SQLite table; on restart `resume_interrupted_jobs_after_load` marks interrupted jobs `Paused`. However, `sd-mobile-core`'s `shutdown_core()` is a no-op stub, and iOS background suspension kills/stalls sockets abruptly. | Verified by source inspection / Incomplete (iOS FFI) |
| **6. Reconnect and resume without corrupting or duplicating** | `StagedReceive` prevents corrupting destination (`rename` only after completion); `FileCopyJob` skips `completed_indices` on batch jobs | **Single-file byte-offset resume is missing**: `StagedReceive::drop` deletes `.sdpart` partials and restarts from byte 0 under a new `transfer_id` (`test_file_transfer_kill_mid_receive`), while `CopyStrategyRouter` falsely claims `supports_resume: true`. Re-issuing a new copy instead of resuming hits `Skip`/`Overwrite`/`AutoModifyName` (duplicate unless `Skip`/`Overwrite` handled cleanly). Note `byterange.rs` (`serve_file_with_identity`) already proves offset reads work in core. | Missing / Critical gap (byte-range resume) |
| **7. Verify the downloaded content** | Per-chunk 64 KiB BLAKE3 verification + `TransferComplete` byte count check; optional full-file BLAKE3 verification | **Default mismatch**: `FileCopyInput::new` sets `verify_checksum: false`, skipping final full-file BLAKE3 comparison unless caller overrides it (`strategy.rs:728`). Source-side `PullResponse`/`TransferComplete` always computes BLAKE3 (`file_transfer.rs:1410-1514`). | Verified by source inspection |
| **8. Export the file through the iOS share sheet** | Not a Rust responsibility once committed to a known local sandbox path | SwiftUI app must implement `ShareLink` / `UIActivityViewController` and optional `UIFileSharingEnabled` / Files.app integration. | Missing (iOS UI) |
| **9. Detect a newly created file on Windows and reflect it on iPhone** | `WindowsHandler` (`ReadDirectoryChangesW`) -> `FsEventHandler` -> `sd-store` generation bump -> `mounts::peer` announces & syncs new snapshot/store to iPhone's `RemoteShare` -> `ResourceChanged` event refreshes listing | Reflects **metadata availability** in remote catalog (live Windows watcher unverified in CI). Does **not** automatically mirror new file bytes into an iOS local folder (`ops/file_sync` is absent; `sources.sync` is archive-only). | Partially supported (catalog only, no content auto-sync) |

### 5.3 Scope Distinction: Remote Browse + Selective Pull vs. One-Way Mirror vs. Bidirectional Sync

1. **Remote Browse + Selective Download (Phase 1 Target)**: Uses existing `mounts::peer` replica + `FileCopyAction` (upgraded with resumable byte-range Pull + recursive remote folder transfer + default BLAKE3 full-file check). Zero conflict-resolution matrix needed; iPhone only stores user-requested files/folders explicitly.
2. **One-Way Folder Mirroring (Phase 2 Target)**: Adds a per-pair folder sync policy & state table (in assertion layer or library sync config) subscribing to `RemoteShare` generation advances + local reconcile/manifest diffing to enqueue verified resumable Pull transfers cleanly without deleting user-modified/orphaned files unless explicitly opted in. Non-destructive by default.
3. **Full Bidirectional Synchronization (Phase 3+ / Future)**: Requires stable per-file vector clocks/version history across peers, explicit conflict renaming (`conflict (<device>)` files rather than silent overwrite), tombstone retention with GC for deletion propagation, and two-way watcher + Files.app/security-scoped folder coordination on iOS.

---

## 6. Build and Test Baseline

### 6.1 WSL Sandbox Inspection and Executed Commands (Verified by execution)

Environment inspected: `Ubuntu 26.04` WSL2 container (`Linux 6.18.58.1-microsoft-standard-WSL2`, x86-64, `/mnt/c` absent, no Windows host filesystem mounted).

| Command Executed | Observed Result | Classification |
|---|---|---|
| `git status -sb`, `git rev-parse --short HEAD`, `git remote -v` | Branch `main...origin/main`, commit `8d732054e`, clean tree | Verified by execution |
| Tool check (`gcc g++ cc make perl python3 git curl sqlite3 cmake pkg-config clang nasm lld rustc cargo bun`) | Present: `gcc`, `g++`, `cc`, `make`, `perl`, `python3`, `git`, `curl`, `libssl-dev` (`3.5.5`). Missing: `rustc`, `cargo`, `rustup`, `bun`, `cmake`, `pkg-config`, `clang`, `nasm`, `lld`, `sqlite3`, `libsqlite3-dev`. Neither `~/.cargo`, `~/.rustup`, `/usr/local/*rust*`, nor `/opt/*cargo*` exist. | Verified by execution |
| `curl -sSI --connect-timeout 3 https://sh.rustup.rs` | `curl: (6) Could not resolve host: sh.rustup.rs` (Standard Sandbox disables outbound networking) | Blocked by environment |

Because neither a cached Rust `1.97.1` toolchain nor network access exists inside the sandbox, **no `cargo build` or `cargo test` commands could be executed here**.

### 6.2 Minimum Dependencies Without Frontend or Media Bloat (Verified by source inspection)

Full `scripts/setup.sh` installs Tauri WebKit/GTK, GStreamer, `llvm-dev`/`libclang-dev`, `libav*-dev`, `libvips42`, and `bun`. Those are **unnecessary** to build and test `sd-core`, `sd-daemon`, and `sd-cli` with default features (`core/Cargo.toml` sets `default = []`, disabling `ffmpeg`, `wasm`, `heif`, `whisper`, `ai-local`, `fuse`, `nfs`):

- **Note on root `Cargo.toml`**: Never run bare `cargo build` / `cargo test` at repo root without `-p`, because `default-members` includes `crates/*` -> `crates/ffmpeg` (`ffmpeg-sys-next`), which fails without `libav*-dev` and `libclang-dev`. Always scope commands with `-p sd-core -p sd-cli -p sd-client -p sd-core-types`.
- **Minimum Linux packages for `-p sd-core -p sd-cli` (`default-features`)**:
  - Rust toolchain pinned in `rust-toolchain.toml`: `1.97.1` (`rustup`).
  - System C/build tools observed in `Cargo.lock` & `core/Cargo.toml`: `gcc`/`g++`/`make`/`perl` (for `cc`, `libsqlite3-sys` bundled, `zstd-sys`, `ring`, vendored `openssl-sys`), **`cmake`** + **`pkg-config`** (required by `aws-lc-sys 0.47.0` and build scripts). `nasm` is needed only if `.cargo/config.toml` sets `OPENSSL_RUST_USE_NASM=1` (otherwise `openssl-src` builds without assembly optimization or uses `no-asm`).
  - **`bun` (`1.3.4`)**: Only required for the 2 TS bridge integration tests (`typescript_bridge_test`, `typescript_search_bridge_test`), NOT for core/daemon/CLI unit or P2P tests.

### 6.3 Exact Commands for Baseline Validation (Outside Offline Sandbox)

Run these commands once Rust `1.97.1`, `cmake`, and `pkg-config` are installed on the host WSL/Linux machine (with no lockfile or production changes):

1. **Minimal Linux build check (no `ffmpeg`, no Tauri, no `sd-native`)**:
   ```bash
   cargo build --locked -p sd-core --lib --bin sd-daemon -p sd-cli
   ```
2. **Core unit & protocol client suites**:
   ```bash
   cargo test --locked -p sd-core-types -p sd-client
   cargo test --locked -p sd-core --lib
   cargo test --locked -p sd-cli --lib
   ```
3. **Prioritized integration suites (pairing, relay-only, file transfer, interrupt/restart, source replication, daemon security)**:
   ```bash
   cargo test --locked -p sd-core --test rpc_security_test -- --test-threads=1 --nocapture
   cargo test --locked -p sd-core --test device_pairing_test -- --test-threads=1 --nocapture
   cargo test --locked -p sd-core --test relay_only_pairing_test -- --test-threads=1 --nocapture
   cargo test --locked -p sd-core --test file_transfer_test -- --test-threads=1 --nocapture
   cargo test --locked -p sd-core --test file_copy_pull_test -- --test-threads=1 --nocapture
   cargo test --locked -p sd-core --test file_transfer_with_restart_test -- --test-threads=1 --nocapture
   cargo test --locked -p sd-core --test source_replication_test -- --test-threads=1 --nocapture
   ```
4. **Optional Linux -> Windows cross-compile check** (requires `gcc-mingw-w64-x86-64` and `rustup target add x86_64-pc-windows-gnu`, verifies `cfg` compilation only, not runtime behavior):
   ```bash
   cargo check --locked --target x86_64-pc-windows-gnu -p sd-core --lib --bin sd-daemon -p sd-cli
   ```
5. **Native Windows validation (Windows PowerShell with MSVC build tools, Rust `1.97.1`, `cmake`, Strawberry Perl)**:
   ```powershell
   cargo build --locked -p sd-cli -p sd-core --bin sd-cli --bin sd-daemon
   cargo test --locked -p sd-core --lib
   cargo test --locked -p sd-cli
   cargo test --locked -p sd-fs-watcher --lib
   cargo test --locked -p sd-core --test device_pairing_test --test relay_only_pairing_test --test file_transfer_test --test file_copy_pull_test --test file_transfer_with_restart_test --test source_replication_test -- --test-threads=1 --nocapture
   ```
6. **Intel macOS VM / iOS baseline compile check** (Xcode installed, `rustup target add aarch64-apple-ios x86_64-apple-ios`):
   ```bash
   cargo check --locked -p sd-core --lib --no-default-features --target aarch64-apple-ios
   cargo check --locked -p sd-mobile-core --target aarch64-apple-ios
   cargo check --locked -p sd-mobile-core --target x86_64-apple-ios
   ```

---

## 7. Recommendations, Risks, and Phase 1 Acceptance Criteria

### 7.1 Existing Upstream Work to Reuse

- **Core P2P transport & pairing**: `NetworkingService`, `PairingProtocolHandler`, `PairingCode` (QR v2 + pkarr/relay), `DevicePersistence`, `SD_RELAY_URL` in-process relay testing.
- **Byte-range resume reference pattern**: `ByteRangeProtocolHandler` (`serve_file_with_identity`) + `mounts::peer::receive_artifact` (`.part` files + prefix BLAKE3 + offset continuation), which already solves interrupted byte resume cleanly for snapshots and stores.
- **Source indexing, replication & watcher**: `crates/store`, `sources.track`, `reconcile.rs`, `FsWatcherService` + `#3420` `WindowsHandler` rename pairing, `mounts::peer` replica sync.
- **Resumable Job Infrastructure & Thin Client Crates**: `JobManager` (`jobs` SQLite persistence, pause/cancel/resume, `JobOutput`), `crates/sd-core-types`, `crates/sd-client` (`CoreClient`, `daemon_beside`, `spawn_daemon`), and `IOSCoreBridge` trait concept from `SpacedriveClientEmbedded.swift`.

### 7.2 Missing Functionality (Summary)

1. **Byte-offset / chunk-bitmap resume for `filetransfer/1` (Push and Pull)** so large file transfers survive app suspension, Wi-Fi/cellular drops, or pauses without restarting at byte 0 (`StagedReceive` currently discards partials).
2. **Remote directory enumeration & recursive folder Pull** in `FileCopyAction` / `RemoteTransferStrategy` / `FileTransferProtocolHandler` (plus live `remote_ops` browse fallback or deterministic `RemoteShare` replication readiness telemetry).
3. **Default full-file BLAKE3 verification on Pull** (`FileCopyInput` currently defaults `verify_checksum: false`).
4. **Standalone iOS Rust FFI library + XCFramework build** (no `ExpoModulesCore` dependency, Intel + ARM64 simulator + ARM64 device slices, real `shutdown_core()`, thread-safe callbacks, clean `Info.plist` for Local Network/Bonjour/Files.app/BackgroundTasks, iOS-safe conflict overwrite without touching `/.spacedrive/trash`, Keychain-backed or protected `device_key`).
5. **Minimal native SwiftUI iOS client** supporting QR pairing, paired device status, remote source browsing, resumable download with progress/pause/cancel/checksum status, and iOS `ShareLink` / Share Sheet export.
6. **Persistent Windows daemon background startup** (`sd daemon install` using Windows Task Scheduler logon task or Windows Service) and Windows CI verification of pairing/transfer/replication/watcher integration tests.
7. **Persistent Folder Content Sync engine** (future Phase 2 after selective resumable Pull is proven): non-destructive one-way mirror policy & sync journal built on top of `RemoteShare` + resumable Pull + `FsWatcherService`.

### 7.3 Explicit Technical Risks and Unresolved Questions

1. **Cross-compile surprises in `sd-core` for `aarch64-apple-ios`**: `sd-core` pulls `if-watch`, `keyring`, `sd-images` (`pdfium-render` + `libwebp-sys`), `sd-supervisor`, `aws-lc-sys`, and `smb-server` unconditionally even with `default-features = false`. Removing vendored `openssl-sys` from `sd-mobile-core` and checking whether `aws-lc-sys` / `libwebp-sys` compile under modern Xcode (`Deployment Target 18.0`) on Intel macOS VM is an urgent first check.
2. **Swift type strategy vs PR `#3421`**: Upstream plans to remove `specta-swift` and `packages/swift-client` (`#3421`). Continuing to rely on `generate_swift_types` creates upstream merge friction unless isolated or replaced with either a narrow Specta exporter maintained cleanly in a separate tool/crate or thin handwritten `Codable` Swift DTOs covering only the required wire ops (following `apps/native`'s pattern of decoupled wire types checked by tests).
3. **iOS background execution limits**: QUIC streams inside an iOS app suspend quickly when backgrounded. We must decide whether Phase 1 transfers require foreground keep-alive + `beginBackgroundTask` (relying on resumable byte-offset resume upon foreground return) vs Apple `BGProcessingTask` scheduling, and avoid triggering watchdogs on socket teardown.
4. **Remote browsing consistency**: Because `DirectoryListingQuery` reads only local `RemoteShare` replicas, what latency and UX occur when Windows indexes large folders or freshly pairs before initial snapshot/store replication finishes? We need explicit replica sync state exposure in queries/events (or an optional `remote_ops` live-list query) so iOS UI never shows an unexplained empty folder.
5. **Windows store `rel_path` separators & locked files**: Mixed `\` / `/` display paths, Windows Defender / file locks during overwrite/rename, and `FileTransferProtocolHandler::is_path_allowed` canonicalization behavior on Windows mapped/UNC drives need real Windows execution tests before Phase 2 mirroring.

### 7.4 Recommended Implementation Sequence

1. **Baseline Toolchain & CI Check (Pre-Phase 1 Gate)**:
   - Install Rust `1.97.1`, `cmake`, `pkg-config` in WSL/host; run the Linux baseline suite (`file_transfer_test`, `file_transfer_with_restart_test`, `relay_only_pairing_test`, `source_replication_test`).
   - On Windows, run those same integration suites + `sd-fs-watcher --lib` natively.
   - On Intel macOS VM, verify `cargo check` for `aarch64-apple-ios` and `x86_64-apple-ios`, trimming broken/unused deps (`openssl-sys` in `sd-mobile-core`, optional desktop-only daemon servers when embedded on iOS).
2. **Phase 1: Reliable Selective P2P Browse, Resumable Download & Share Export (Windows <-> iPhone MVP)**:
   - **Core**: Add deterministic persistent `.sdpart` checkpointing and byte-offset resume to `filetransfer/1` / `RemoteTransferStrategy` + `StagedReceive`; enable full-file BLAKE3 verification by default on cross-device transfers; fix iOS `Overwrite` trash path (`/.spacedrive/trash` bug) and implement `shutdown_core()`; support remote folder enumeration/recursive Pull in `FileCopyJob`; fix Windows `/` vs `\` `join_rel` where needed and verify Windows integration tests + user startup/background daemon launch.
   - **Apple FFI & SwiftUI**: Build standalone C-FFI + XCFramework target (`aarch64-apple-ios` + `x86_64-apple-ios`) decoupling Expo; author clean Swift `actor`/async wrapper + minimal `Codable` API types for pairing/sources/files/jobs; build focused SwiftUI app (QR pairing via `PairingCode::to_qr_json()`, browse replicated Windows folders, start/pause/resume/cancel downloads with BLAKE3 check, export via `ShareLink` / `UIActivityViewController`); configure `Info.plist` (`NSLocalNetworkUsageDescription`, `NSBonjourServices`, `UIFileSharingEnabled`).
3. **Phase 2: Non-Destructive One-Way Folder Mirroring (Windows -> iPhone)**:
   - Design and implement `ops/file_sync` on top of `RemoteShare` generation diffs + resumable Pull + `FsWatcherService` live events, with per-folder sync state DB, conflict-safe naming (`keep-both` / timestamped sidecar copy instead of clobbering), and zero automatic deletion propagation by default.
4. **Phase 3: Desktop GPUI Windows Polish & Bidirectional Sync**:
   - Port/complete Windows platform backend for `apps/native` (`apps/native/crates/platform`) once upstream stabilizes GPUI parity, and evaluate tombstone/vector-clock rules for optional bidirectional sync.

### 7.5 Concrete Acceptance Criteria for Phase 1

Phase 1 is complete only when all criteria below are verified on real hardware/runtimes (Windows PC + physical iPhone, across both local LAN and cellular/different network via Iroh relay):

1. **Windows source & background operation**: A folder on Windows x86-64 containing nested directories and files >100 MB is tracked (`sources.track`) with live `ReadDirectoryChangesW` indexing; `sd-daemon.exe` runs reliably in the background and restarts cleanly without corrupting stores or job DB state.
2. **Cross-network QR pairing**: The iPhone SwiftUI app pairs with the Windows daemon using QR JSON (`PairingCode`) over two separate networks (relay fallback verified in logs), persists identity across app kills, and reconnects automatically.
3. **Remote browse & live creation reflection**: The iPhone lists the Windows folder contents remotely; creating a new file in the Windows folder reflects in the iPhone directory listing automatically (after replica update) without manual re-pairing or daemon restart.
4. **Resumable Pull without corruption or duplication**: Starting a download of a >=100 MB file (and a multi-file directory) to iPhone, forcibly interrupting it mid-transfer (pause, network drop, or app termination), reconnecting, and resuming completes without restarting from byte 0 (`resumed_offset > 0` verified in transfer logs), leaves no duplicate files, and removes `.sdpart` temp files after commit.
5. **End-to-end integrity & export**: Every downloaded file passes full-file BLAKE3 verification against the Windows source before atomic commit and can be exported cleanly to another iOS app or Files.app via the native iOS share sheet.
6. **Upstream compatibility**: Shared Rust changes pass `cargo test --locked -p sd-core --lib`, `sd-core` integration transfer/pairing/replication tests on both Linux and Windows, and `scripts/ci/check-pe-imports.py` (no dynamic MSVC CRT dependency); no JS/React Native dependencies are introduced.

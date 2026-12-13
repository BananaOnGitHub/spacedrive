# Phase 1.2.3b1 Handoff: Owner-Side Peer Data-Access Policy

- Branch: `feat/phase1-2-recursive-downloads`
- Phase 1.2.3a Design Baseline Commit: `dce3154a88a727363f280adae6314d5fd8e549dc` (`dce3154a8`)
- Phase 1.2.3b1 Implementation Commit: `edef1d9df4f469b24dfe790361958d976ad9c5d6` (`edef1d9df`)

## 1. Scope and Boundaries

Phase 1.2.3b1 enforces an owner-side security boundary between two peer data-access modes across both inbound peer requests and owner-initiated automatic data egress. Every newly paired device, existing upgraded pairing without a bound policy, corrupted or unreadable policy record, or re-paired device defaults strictly to `GrantOnly`.

Preserved boundaries from Phase 1.2.3a:

- No grant payload authorization protocol changes on `spacedrive/download/1`.
- No recipient approval workflow or grant-token format changes (`sdg_` and `sdg_s.` provisioning remain untouched).
- No new ALPN identifiers.
- No frontend UI changes (`packages/ts-client/src/generated/types.ts` was regenerated via `generate_typescript_types`).
- No recursive transfer execution (Phase 1.2.4 remains gated).

## 2. Data-Access Policy Model

`PeerDataAccessMode` in [core/src/service/network/device/policy.rs](../core/src/service/network/device/policy.rs) defines two modes:

- `GrantOnly` (`#[serde(rename = "grant_only")]`, default): Permits ordinary pairing/control traffic (`PAIRING_ALPN`, `MESSAGING_ALPN` `Ping`, `Pong`, `Ack`, `Goodbye`, `Data`) and grant-scoped `query:agent.enumerate_directory`. Denies all legacy tokenless data reads, file pushes/pulls, byte-range/artifact access, sync exchange, log streaming, job activity streaming, and automatic outbound egress.
- `LegacyTrusted` (`#[serde(rename = "legacy_trusted")]`): Explicitly opted in by the owner locally for a specific paired device UUID, canonical Iroh `EndpointId`, and current pairing incarnation. Preserves legacy transfer, byte-range, sync, and explicitly authorized remote-op behavior.

## 3. Persistence, Defaults, and Pairing-Incarnation Binding

`PersistedPairedDevice` in [core/src/service/network/device/persistence.rs](../core/src/service/network/device/persistence.rs) stores two additional encrypted fields inside each `paired_device_<uuid>` record managed by `KeyManager`:

- `pairing_incarnation: Uuid` (defaults to `Uuid::nil()` on pre-policy records; `DevicePersistence::add_paired_device_with_incarnation` assigns a fresh `Uuid::now_v7()` whenever a pairing completes).
- `data_access: Option<PersistedPeerDataAccess>` parsed through `deserialize_data_access_fail_closed` so corrupted, truncated, or schema-mismatched `data_access` subobjects fail closed to `None` (`GrantOnly`) without breaking unrelated pairing identity or `allow_remote_agent_writes` / `trust_level` metadata.

`PersistedPeerDataAccess` binds four fields together:

- `mode: PeerDataAccessMode`
- `endpoint_id: String` (canonical `iroh::EndpointId` string)
- `pairing_incarnation: Uuid`
- `updated_at: DateTime<Utc>`

`evaluate_persisted_status` grants `LegacyTrusted` only when all conditions hold simultaneously:

1. The `paired_device_<uuid>` secret decrypts and parses cleanly.
2. `trust_level != TrustLevel::Blocked`.
3. `device_info.network_fingerprint.node_id` parses as a valid `EndpointId`.
4. `data_access` is `Some(binding)` with `binding.mode == PeerDataAccessMode::LegacyTrusted`.
5. `binding.endpoint_id == device_info.network_fingerprint.node_id`.
6. `!persisted.pairing_incarnation.is_nil()` and `binding.pairing_incarnation == persisted.pairing_incarnation`.

If any condition fails (new pairing, upgraded record missing `data_access` or carrying `Uuid::nil()`, unreadable `KeyManager` secret, corrupted JSON, or post-re-pair stale incarnation), effective status evaluates to `GrantOnly` with `legacy_trusted_bound = false`.

On re-pairing (`complete_pairing` in [core/src/service/network/device/registry.rs](../core/src/service/network/device/registry.rs) and pairing completion in `protocol/pairing/{mod,initiator,joiner}.rs`), `add_paired_device_with_incarnation` clears `data_access` to `None`, mints a new `pairing_incarnation`, drains any prior active legacy leases outside registry locks, and leaves the re-paired peer at `GrantOnly`.

Owner-local inspection and opt-in use two core operations in [core/src/ops/network/data_access/](../core/src/ops/network/data_access/action.rs):

- `DeviceDataAccessAction` (`action:network.device.data_access.input`): Changes mode for `device_id`. Both `remote_ops::peer_access` (`PeerAccess::Refused`) and `DeviceDataAccessAction::execute` refuse `Caller::Peer`.
- `DeviceDataAccessQuery` (`query:network.device.data_access.get`): Returns `DeviceDataAccessOutput` (`mode`, `endpoint_id`, `pairing_incarnation`, `updated_at`, `legacy_trusted_bound`).
- `PairedDeviceInfo` in [core/src/ops/network/devices/output.rs](../core/src/ops/network/devices/output.rs) and `DevicesListQuery` surface `data_access_mode` and `pairing_incarnation`.

## 4. Central Enforcement Architecture

`PeerDataAccessController` ([core/src/service/network/device/policy.rs](../core/src/service/network/device/policy.rs)) is constructed once inside `CoreContext::peer_data_access` ([core/src/context.rs](../core/src/context.rs)) and shared across `DeviceRegistry::new_with_policy` and `NetworkingService::new_with_policy` ([core/src/service/mod.rs](../core/src/service/mod.rs), [core/src/service/network/core/mod.rs](../core/src/service/network/core/mod.rs)):

- `evaluate_for_node(registry, remote_node_id)`: Authenticates the peer from the Iroh connection's `EndpointId`, resolves the reverse `node_to_device` mapping inside `DeviceRegistry`, rejects `Discovered`/`Pairing` states, verifies exact `node_id` equality, and checks persistence plus runtime transition state. Client-supplied payload UUIDs or `requested_by` fields are never used for policy lookup.
- `begin_legacy_operation_for_node(registry, remote_node_id)` / `begin_legacy_operation_for_device(device_id)`: Returns a RAII `LegacyOperationLease` carrying `LegacyCancelToken` (`tokio::sync::watch::Receiver<bool>`), `device_id`, `endpoint_id`, `pairing_incarnation`, and an `ActiveOpGuard`.
- Admission uses an in-memory `std::sync::Mutex<RuntimePolicyState>` (`revoking_count`, `closed_for_legacy`, and `epoch` generation counter) so persistence reads never run under mutex locks and concurrent upgrades/downgrades retry cleanly without TOCTOU races.

Defense-in-depth Wire dispatch enforcement in `enforce_wire_peer_policy` ([core/src/infra/wire/registry.rs](../core/src/infra/wire/registry.rs)) checks `session.caller.peer().or_else(|| Caller::current().peer())` across all six handler entrypoints (`handle_library_query`, `handle_core_query`, `handle_library_action`, `handle_core_action`, `handle_library_validate`, `handle_library_preview`).

## 5. Complete Route Inventory

### ALPN Registry ([core/src/service/network/core/mod.rs](../core/src/service/network/core/mod.rs))

Every registered ALPN in `REGISTERED_ALPN_POLICIES` carries an explicit `AlpnPeerPolicy`:

| ALPN | `AlpnPeerPolicy` | `GrantOnly` Behavior | `LegacyTrusted` Behavior |
| --- | --- | --- | --- |
| `PAIRING_ALPN` (`spacedrive/pairing/1`) | `PairingAndControl` | Allowed (pairing/re-pairing/vouch) | Allowed |
| `MESSAGING_ALPN` (`spacedrive/messaging/1`) | `ControlAndLegacySubprotocol` | `Ping`, `Pong`, `Ack`, `Goodbye`, `Data` (paired, non-blocked) allowed; `Message::Library` denied | All `Message` variants allowed |
| `REMOTE_OPS_ALPN` (`spacedrive/remoteops/1`) | `GranularWireOps` | `query:agent.enumerate_directory` allowed; all other RPCs and `SubscribeLogs` denied | Explicitly listed `PEER_LEGACY_TRUSTED_OPS` (plus opt-in `AgentWrite`) and `SubscribeLogs` allowed; `PEER_CLOSED_PREFIXES` / `PEER_REFUSED` / unknown denied |
| `DOWNLOAD_ALPN` (`spacedrive/download/1`) | `LegacyTrustedOnly` | Denied (`DownloadErrorCode::Unauthorized`) | Manifest, range streaming, checkpoints allowed |
| `FILE_TRANSFER_ALPN` (`spacedrive/filetransfer/1`) | `LegacyTrustedOnly` | PULL & PUSH (type-0 framed & type-1 raw) & `handle_request` denied | Existing PULL/PUSH allowed |
| `BYTERANGE_ALPN` (`spacedrive/byterange/1`) | `LegacyTrustedOnly` | All `ByteRangeRequest` variants (`Stat`, `Read`, `ListSources`, `FetchSnapshot*`, `FetchDatabase*`, `DeviceSummary`, `DeviceFacts`, `FetchTiles`, `FetchSidecars`) denied | Existing artifact/tile/byte reads allowed |
| `SYNC_ALPN` (`spacedrive/sync/1`) | `LegacyTrustedOnly` | All `SyncMessage` variants denied (`SyncMessage::Error` / auth error) | Existing sync messages routed |
| `JOB_ACTIVITY_ALPN` (`spacedrive/jobactivity/1`) | `LegacyTrustedOnly` | `Subscribe` / broadcast push denied, stream closed | Active job event subscription allowed |

### Unregistered / Internal Handler & Wire Surface

- `FileDeleteProtocolHandler` ([core/src/service/network/protocol/file_delete.rs](../core/src/service/network/protocol/file_delete.rs)): Now holds `device_registry`, removes `Uuid::nil()` fallback, and fails closed unless `device_registry` is attached and admits a `LegacyTrusted` lease on both `handle_stream` and `handle_request`.
- `RemoteOpsProtocolHandler` ([core/src/service/network/protocol/remote_ops.rs](../core/src/service/network/protocol/remote_ops.rs)): Uses closed-world `PeerAccess` classification (`GrantEnumeration`, `LegacyTrusted`, `AgentWrite`, `Refused`). `agent.stat`, `grants.list`, `grants.audit`, `grants.setup`, `files.copy`, `files.delete`, `files.rename`, `validate:*`, and `preview:*` require `LegacyTrusted`; `agent.{write_file, make_dir, move, delete}` require `LegacyTrusted` plus `remote_agent_writes_allowed`; `clients.*`, `bindings.*`, `transfer_plans.*`, `grants.{create,extend,revoke}`, `files.undo`, `spaces.restore`, `network.device.agent_writes`, `network.device.data_access`, and any unlisted method return `PeerAccess::Refused`. `respond_call_verified` requires explicit `library_id` on `GrantEnumeration`.

### Outbound Egress & Owner-Initiated Routes

- [core/src/service/network/transports/sync.rs](../core/src/service/network/transports/sync.rs) & [core/src/infra/sync/transport.rs](../core/src/infra/sync/transport.rs): `send_sync_message` requires an active `LegacyOperationLease` targeting `target_device` and aborts if downgraded mid-send.
- [core/src/service/sync/peer.rs](../core/src/service/sync/peer.rs): `get_sync_partners` and partner send loops filter/enforce `LegacyTrusted` and honor `LegacyCancelToken`.
- [core/src/ops/tags/outbox.rs](../core/src/ops/tags/outbox.rs): `send_batch` refuses `GrantOnly` targets (`drain_for` retains un-delivered rows without contacting the peer).
- [core/src/service/mounts/mod.rs](../core/src/service/mounts/mod.rs), [core/src/service/mounts/peer.rs](../core/src/service/mounts/peer.rs), & [core/src/ops/mounts/sync_peers.rs](../core/src/ops/mounts/sync_peers.rs): Auto peer replication and manual peer sync require `LegacyTrusted` before replicating/pulling snapshots or databases.
- [core/src/lib.rs](../core/src/lib.rs): `JobActivityClient` checks `LegacyTrusted` before auto-subscribing when a peer connects and drops subscription streams on cancel.
- [core/src/service/file_sharing.rs](../core/src/service/file_sharing.rs) & [core/src/ops/files/copy/{action,strategy}.rs](../core/src/ops/files/copy/strategy.rs): Remote copies/pushes (`share_with_device`, `execute_push`, `execute_download`) check `LegacyTrusted` and cancel mid-PUSH on downgrade (`Local` copy strategy remains untouched).
- [core/src/ops/files/{delete,rename}/action.rs](../core/src/ops/files/delete/action.rs): Remote targets enforce `LegacyTrusted` (`Local` delete/rename remain untouched).
- [core/src/ops/network/sync_setup/{action.rs,discovery/query.rs}](../core/src/ops/network/sync_setup/action.rs) & [core/src/service/network/protocol/messaging.rs](../core/src/service/network/protocol/messaging.rs): `DiscoverRemoteLibrariesQuery`, `LibrarySyncSetupAction`, and `MessagingProtocolHandler::send_library_message` refuse `GrantOnly` targets.

## 6. Policy Transition Semantics

When an owner transitions a peer from `LegacyTrusted` to `GrantOnly` via `PeerDataAccessController::set_mode` (or revokes/re-pairs via `network.revoke` / `complete_pairing`):

1. Serialization lock (`transition_lock`) serializes concurrent transitions per controller.
2. Under the synchronous `runtime` mutex, admission flips closed immediately (`closed_for_legacy = true`, `revoking_count += 1`, `epoch += 1`), every existing active lease's `LegacyCancelToken` (`watch::Sender<bool>`) fires `true`, and all active-operation `done_rx` waiters plus associated `EndpointId`s are collected.
3. No global lock (`runtime` or `DeviceRegistry`) is held across `.await` points during teardown.
4. `close_and_drain` closes cached legacy-only QUIC connections (`DOWNLOAD_ALPN`, `FILE_TRANSFER_ALPN`, `BYTERANGE_ALPN`, `SYNC_ALPN`, `JOB_ACTIVITY_ALPN`) using `DOWNGRADE_CLOSE_CODE` / `DOWNGRADE_CLOSE_REASON` while keeping `PAIRING_ALPN` and control `MESSAGING_ALPN` connections intact.
5. `set_mode` persists the new `GrantOnly` binding and awaits all collected `done_rx` channels before acknowledging the settings update. Already-established stream handlers (`download`, `file_transfer` pull/push, `byterange`, `job_activity`, `remote_ops` `SubscribeLogs`, `sync/multiplexer`) race blocked reads/writes against `lease.cancelled()` or sample `is_cancelled()` per frame/chunk, aborting cleanly before sending further payload bytes.
6. Any subsequent return to `LegacyTrusted` requires explicit owner-local `network.device.data_access` invocation against the live `EndpointId` and `pairing_incarnation`.

## 7. Modified Production and Test Files

Production files in commit `edef1d9df`:

- Policy & persistence core: [policy.rs](../core/src/service/network/device/policy.rs), [mod.rs](../core/src/service/network/device/mod.rs), [persistence.rs](../core/src/service/network/device/persistence.rs), [registry.rs](../core/src/service/network/device/registry.rs), [context.rs](../core/src/context.rs), [service/mod.rs](../core/src/service/mod.rs), [network/core/mod.rs](../core/src/service/network/core/mod.rs), [lib.rs](../core/src/lib.rs).
- Owner API & TS bindings: [ops/network/data_access/](../core/src/ops/network/data_access/action.rs), [ops/network/mod.rs](../core/src/ops/network/mod.rs), [ops/network/devices/{output,query}.rs](../core/src/ops/network/devices/output.rs), [ops/network/revoke/action.rs](../core/src/ops/network/revoke/action.rs), [packages/ts-client/src/generated/types.ts](../packages/ts-client/src/generated/types.ts).
- Inbound protocol gates: [remote_ops.rs](../core/src/service/network/protocol/remote_ops.rs), [download.rs](../core/src/service/network/protocol/download.rs), [file_transfer.rs](../core/src/service/network/protocol/file_transfer.rs), [byterange.rs](../core/src/service/network/protocol/byterange.rs), [messaging.rs](../core/src/service/network/protocol/messaging.rs), [sync/multiplexer.rs](../core/src/service/network/protocol/sync/multiplexer.rs), [job_activity.rs](../core/src/service/network/protocol/job_activity.rs), [file_delete.rs](../core/src/service/network/protocol/file_delete.rs), [pairing/{mod,initiator,joiner}.rs](../core/src/service/network/protocol/pairing/mod.rs), [infra/wire/registry.rs](../core/src/infra/wire/registry.rs).
- Outbound egress gates: [transports/sync.rs](../core/src/service/network/transports/sync.rs), [infra/sync/transport.rs](../core/src/infra/sync/transport.rs), [service/sync/peer.rs](../core/src/service/sync/peer.rs), [ops/tags/outbox.rs](../core/src/ops/tags/outbox.rs), [service/mounts/{mod,peer}.rs](../core/src/service/mounts/mod.rs), [ops/mounts/sync_peers.rs](../core/src/ops/mounts/sync_peers.rs), [service/file_sharing.rs](../core/src/service/file_sharing.rs), [ops/files/copy/{action,strategy}.rs](../core/src/ops/files/copy/strategy.rs), [ops/files/delete/action.rs](../core/src/ops/files/delete/action.rs), [ops/files/rename/action.rs](../core/src/ops/files/rename/action.rs), [ops/network/sync_setup/{action.rs,discovery/query.rs}](../core/src/ops/network/sync_setup/action.rs).

Test & tooling files in commit `edef1d9df`:

- New 20-scenario policy regression suite: [core/tests/peer_data_access_policy_test.rs](../core/tests/peer_data_access_policy_test.rs) and [xtask/src/test_core.rs](../xtask/src/test_core.rs).
- Updated policy/enumeration assertions & legacy opt-in fixtures: `core/tests/{peer_policy_test,agent_enumeration_test,resumable_download_test,file_transfer_test,file_transfer_with_restart_test,file_copy_pull_test,cross_device_copy_test,source_replication_test,sync_setup_test,library_join_test}.rs`.

## 8. Regression Test Results

All checks below ran after the final edit (`edef1d9df`):

- `cargo fmt --all`: exited 0.
- `cargo clippy -p sd-core --lib`: exited 0.
- `cargo run --bin generate_typescript_types`: exited 0 (discovered 154 operations and 128 queries; updated `packages/ts-client/src/generated/types.ts`).
- `cargo check -p sd-core --tests -p xtask`: exited 0 across all integration test files and `xtask`.
- `cargo test -p sd-core --lib -- service::network ops::grants ops::agent_enumeration ops::transfer_plans infra::wire`: 132 passed, 0 failed (includes `every_registered_wire_method_is_explicitly_classified`, `every_listed_op_is_registered`, `every_registered_alpn_has_explicit_peer_policy`, `grant_and_write_ops_are_closed_to_peers`, `legacy_ops_require_legacy_trust_rather_than_open`, plus exhaustive variant checks on `Message`/`LibraryMessage`, `SyncMessage`, `JobActivityMessage`, and `FileTransferMessage`, and `download::tests`).
- `peer_data_access_policy_test`: 20 passed, 0 failed (`t01` through `t20` over real local-relay Iroh QUIC streams and encrypted `KeyManager` persistence).
- `peer_policy_test`: 3 passed, 0 failed.
- `agent_enumeration_test`: 5 passed, 0 failed.
- `resumable_download_test`: 16 passed, 0 failed (with explicit `LegacyTrusted` opt-in in fixture).
- `transfer_plan_test`: 9 passed, 0 failed (unchanged under default `GrantOnly`).
- `relay_only_pairing_test`: 1 passed, 0 failed (+ 2 child subprocesses 1/1 passed unmodified under default `GrantOnly`).
- `signed_grants_test`: 6 passed, 0 failed.
- `rpc_security_test`: 5 passed, 0 failed.
- `client_auth_test`: 1 passed, 0 failed.
- `client_consent_test`: 3 passed, 0 failed.
- `native_wire_test`: 1 + 16 passed, 0 failed.
- `sync_metrics_test`: 8 passed, 0 failed.
- `sync_catchup_test`: 4 passed, 0 failed.
- `sync_backfill_test`: 4 passed, 0 failed.
- `typescript_bridge_test`: 2 passed, 4 failed because `bun` is not installed in this container (`No such file or directory (os error 2)`).
- Multi-process suites that dial public Iroh discovery/relays (`file_transfer_test`, `file_transfer_with_restart_test`, `file_copy_pull_test`, `cross_device_copy_test`, `source_replication_test`, `sync_setup_test`, `library_join_test`) cannot reach public relays in this offline sandbox (`device_persistence_test` timed out earlier waiting for endpoint online), and all compile cleanly under `cargo check -p sd-core --tests` with explicit `LegacyTrusted` opt-in added after pairing.

## 9. Compatibility and Migration Implications

Existing installations upgrading to this build are NOT silently grandfathered into `LegacyTrusted`:

- Pre-existing `paired_device_<uuid>` entries without `data_access` or with `pairing_incarnation == Uuid::nil()` deserialize fail-closed to `GrantOnly`.
- Existing pairing identity, keys, `trust_level`, `relay_url`, and `allow_remote_agent_writes` flags stay intact.
- Owners who rely on legacy tokenless peer transfers, byte-range reads, remote `files.*` calls, mount replication, or library sync with a previously paired peer must run owner-local `network.device.data_access` (selecting `legacy_trusted`) for each trusted peer after upgrading (and again if that peer re-pairs).

## 10. Remaining Requirements for Phase 1.2.3b2

Phase 1.2.3b1 clears the legacy pair-trust bypass blocker identified in Phase 1.2.3a. Phase 1.2.3b2 must implement:

1. Recipient-bound grant validation for payload reads on `spacedrive/download/1` (`sdg_` and `sdg_s.` verified against authenticated peer UUID, serving library, registered source, granted subtree, and source-relative path without relying on `LegacyTrusted`).
2. Strict descriptor-pinned open/containment validation (`openat2` / `RESOLVE_BENEATH` + `RESOLVE_NO_SYMLINKS` + `RESOLVE_NO_XDEV` or platform-equivalent handle validation) and boundary checks on every payload read chunk, matching Phase 1.2.3a §3.
3. Mid-stream grant revocation interruption and resumable `awaiting_authorization` checkpoint recovery without persisting bearer credentials on disk or in logs.
4. End-to-end single-file Linux grant-pull proof over `spacedrive/download/1` before starting Phase 1.2.4 recursive execution.

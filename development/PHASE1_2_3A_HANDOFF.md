# Phase 1.2.3a: Grant-scoped payload authorization

This is a design handoff for `feat/phase1-2-recursive-downloads`, reviewed at
`90be3f329`. Phase 1.2.3b should prove one grant-required, resumable file pull
over `spacedrive/download/1`. Phase 1.2.4 remains gated on that proof. A
completed enumeration or a ready transfer plan does not authorize payload.

The owner must require both a current grant and an explicit binding to the
authenticated receiving device. This branch already has opaque and signed
grant verification. Both formats are bearer credentials without a recipient
claim. Pairing identifies a device; it does not assign that device a grant.
The owner also must deny its older, pair-trust read paths to grant-only peers.

## 1. Download architecture on this branch

| Stage | Current call chain and behavior | Enforcement required for a grant pull |
| --- | --- | --- |
| Dispatch | `files.copy` → `FileCopyAction::execute` → library `JobManager::dispatch(FileCopyJob)` → `FileCopyJob::run`. A remote source and local destination take `execute_resumable_pull` directly, with legacy fallback enabled. `RemoteTransferStrategy::execute_pull` also calls it. Local copies use their existing strategy. | Bind the grant-required mode and exact source locator at trusted local dispatch. Carry that mode through job deserialization. A remote `files.copy` call must not launch a local read and push on behalf of a grant-only peer. |
| Connect and route | `execute_resumable_pull` resolves the source slug against library/device caches, waits for networking when needed, and resolves the paired device UUID to an Iroh endpoint. `connect_download_alpn` dials `DOWNLOAD_ALPN`, optionally with the configured relay. `register_default_protocol_handlers` in `core/src/lib.rs` installs `DownloadProtocolHandler`; `core/src/service/network/core/event_loop.rs` takes `conn.remote_id()` and routes by ALPN. The handler is stream-only. | Admit the actual endpoint and current, non-blocked pairing. Check the reverse device/endpoint mapping and pairing incarnation. Treat missing identity or owner policy as denial, including on existing connections. |
| Manifest | `fetch_manifest` opens a bidirectional stream, sends `OpenManifest { target: Path }`, finishes its request side, and reads the reply. The handler checks registry pairing **before** reading the request. `locate_target` picks the longest component-matching attached root from the daemon-wide volume index or a static `allowed_paths` entry shared with `file_transfer`; static roots get synthetic UUIDs. `SourceRelative` also resolves through this combined list. There is no serving-library argument. `open_manifest` opens through `common::contain::open_beneath` in a blocking worker, checks regular-file metadata and hashes the whole file on that handle. It compares length and handle fingerprints before and after hashing. The receiver checks the returned serving device UUID. | Before target lookup or any file read, require the named owner library, registered source, grant, recipient and read scope. Recheck after open, during hashing and before releasing the manifest. A size, timestamp or digest is protected output too. Verify the full echoed tuple at the receiver. |
| Range setup | A separate bidirectional stream sends `FetchRangeStream { source_id, rel_segments, expected_version, expected_len, expected_blake3, offset, prefix_blake3 }`. `serve_range_stream` opens the file again, checks length/version, hashes the requested prefix from the same handle and checks the prefix digest. It rechecks pairing before `StreamHeader`, **after** open and prefix hashing. Manifest and range use bounded, length-prefixed MessagePack (64 KiB request, 4 MiB response frame limit). | Independently authorize this request, including every retry. An earlier manifest, digest or offset is integrity evidence only. Validate held namespace and file identity before prefix hashing and immediately before the header. |
| Stream | The owner sends offset-tagged chunks up to 256 KiB with BLAKE3. Pairing is sampled every eight chunks and before successful EOF. It probes for extra bytes, checks the final open-handle fingerprint, length/version and whole-file hash, and then emits `EndOfStream`; a detected mutation can emit `Aborted`. There is no grant check, active revocation signal, or reopening of the live namespace to catch a root swap. The ordinary `open_beneath` permits some links within a root and is not the strict no-cross-mount primitive. | Check authorization before bounded read work, again before each payload frame is admitted to transport, and before final completion. Race blocked reads and writes against cancellation; an open descriptor is never proof of ongoing authority. |
| Stage and checkpoint | `stream_into_staging` checks header offset/length, then offset order, length bounds and each chunk digest. It writes a job-owned sibling `.sd-dl-<job>-<index>.sdpart`. Every 1 MiB, and on some pause/disconnect paths, `flush_and_checkpoint_partial` flushes and syncs data before saving offset and prefix BLAKE3. `JobContext::save_state` writes `FileCopyDownloadCheckpoints` to `jobs.db` `job_checkpoints`. The checkpoint also binds job/index, peer, source/path, manifest and destination. | Persist only transfer intent, status and integrity evidence. Distinguish “authorization required” from stale content, cancellation and ordinary network errors. Checkpoint writes confer no read permission. |
| Retry, pause and shutdown | The receiver repairs the `.sdpart` against the saved prefix: reset a bad/missing prefix, truncate excess bytes, then seek to the verified offset. A checkpoint skips the manifest and reopens a range stream. Connections recheck pairing, with a cancellable 45 s initial reconnect budget and short transient retries. Confirmed unsupported download ALPN can fall back to verified `filetransfer/1` only when allowed and no bytes are checkpointed. The receiver races response/frame waits and retry sleeps against job interruption. `Core::shutdown` closes libraries before networking; `Library::shutdown_inner` pauses jobs through `JobManager::shutdown`. `LibraryManager::open_library` invokes `resume_interrupted_jobs_after_load`. Cancel removes job staging and checkpoint via the job/executor/manager, including when no task is live. The sender has no grant-specific shutdown hook. | Preserve pause, reconnect and restart without authorizing a new range from a checkpoint. End sender work when the stream or library closes. Route grant refusal to a resumable waiting state. The current `Aborted(Unauthorized)` path does not flush its new tail and the job normally records a failure, not a wait. Do not map this to bare `JobError::Interrupted`: the executor can classify it as cancellation and delete staging. |
| Verify and publish | On successful EOF the receiver checks length and the whole BLAKE3 against the manifest, independently rehashes the synced file on disk, and saves `VerifiedReadyToCommit`. `finish_verified_commit` uses sibling rename (explicit overwrite) or `rename_noreplace`, attempts parent sync on Unix, and clears the checkpoint. Remote overwrite is deferred, so an old destination survives an incomplete copy. `try_recover_verified_commit` can publish an already verified partial or recognize an already published, matching destination before dialing. `FileCopyJob` records the completed item and effects after the strategy succeeds. | Require authorized EOF as well as full on-disk verification. Local commit recovery may finish bytes already authorized and verified; it must never use that receipt to fetch more. Preserve non-overwrite, progress and idempotence guarantees. |

Code anchors: [copy action](../core/src/ops/files/copy/action.rs#L244),
[job dispatch and completion](../core/src/ops/files/copy/job.rs#L746),
[PULL strategies](../core/src/ops/files/copy/strategy.rs#L433),
[receiver](../core/src/ops/files/copy/resumable_download.rs#L237),
[sender](../core/src/service/network/protocol/download.rs#L187),
[job executor](../core/src/infra/job/executor.rs#L402), and
[job manager](../core/src/infra/job/manager.rs#L1445).

## 2. What grants authorize today

### Provisioning and token formats

- Owner-local [`grants.create`](../core/src/ops/grants/create.rs) canonicalizes
  the filesystem directory and selects its innermost registered source in the
  selected library. It stores source, subtree, caps, creator device, expiry
  and related metadata in `agent_grant` in the owner's `library.db`. The
  peer dispatcher refuses `grants.create`, `grants.extend` and `grants.revoke`
  actions. Tasks are read-only by default, last 5 minutes to 12 hours (default
  1 hour), and mint opaque tokens by default. Standing grants require a
  workspace, last up to 30 days and default to signed. An explicit signed task
  grant requires a space as well. `GrantCap::allows(Read)` accepts either
  `Read` or `ReadWrite`; the download requests only `Read`.
- An opaque [`sdg_` token](../core/src/ops/grants/token.rs) has 64 hex digits
  from 32 random bytes. Verification hashes the whole token with SHA-256 and
  looks it up in the named library. OAuth issues the same opaque access
  credential and a distinct `sdr_` refresh credential; refresh rotates hashes
  on the same grant, and replaying a spent refresh revokes it. The OAuth
  client ID is not an authenticated Iroh recipient. Download uses no refresh
  tokens or automatic OAuth exchange.
- The actual signed prefix is **`sdg_s.`**. The implementation is present
  and wired on this branch: `902c0a6e2` (#3321) added signed claims and store
  assertions, `db0e1aa12` (#3327) wired creation and verification, and
  `1e85c2d04` (#3343) added authority-epoch checks. The token contains
  base64url JSON and a domain-separated Ed25519 signature. The claims bind
  version, grant, space, space-relative subtree, caps, expiry, epoch and
  issuing device (`iss`). They contain no recipient, library or source UUID.
  The verifier searches the named library's sources for the live space,
  checks its issuer key, and uses that source and space to resolve scope.
  [`verify::verify`](../core/src/ops/grants/verify.rs#L63) dispatches both
  formats, including through the audited authorization used by enumeration.
  Neither format reaches `download/1` today.
- For grants in spaces the source store has `space_grant`,
  `grant_revocation` and, for signed issuers, `grant_issuer` assertions. These
  assertions contain neither bearer nor token hash. The minting library
  stores a SHA-256 token hash in `agent_grant` **for both formats**. Signed
  verification in the general agent path can succeed without that local
  issuance row. [`signed_grants_test.rs`](../core/tests/signed_grants_test.rs)
  exercises signed authorization, space/key checks, merged revocation and
  epoch retirement.

### `agent.enumerate_directory` authorization

1. The [remote-ops handler](../core/src/service/network/protocol/remote_ops.rs#L338)
   maps the Iroh endpoint to a paired device UUID and sets `Caller::Peer`. It
   requires an explicit library envelope. The
   [query](../core/src/ops/agent_enumeration.rs#L178) requires that it equal the
   request's `serving_library_id` and accepts no caller identity field.
   `check_peer` requires a persisted pairing that is not `Blocked`. The
   credential is bounded to 4,096 bytes and goes through shared verification.
2. `live_source` reads the named library's source row, requires the filesystem
   type and finds the attached, nonempty root in `VolumeIndex::sources_of`.
   `authorize_access_in` verifies in this library only and records the operation
   with the authenticated UUID in `RequestMeta.device`. The shared decision
   requires an active grant, a registered source, a matching space when named,
   a current signed authority epoch and the `Read` capability. Expiry is
   inclusive (`now >= expires_at`). Opaque verification checks local
   `revoked_at` and, when applicable and readable, the source-store revocation;
   signed verification checks both the local row if present and the store
   assertion. Initial authorization fails if an allowed decision cannot be
   audited.
3. Enumeration calls `verified` again, requires the verified source to match
   the request and requires a local issuance row for the grant UUID whose
   `created_by` equals this owner device. Owner issuance is therefore stricter
   than the general signed-token path. `RequestMeta.device` attributes the
   decision; it is not a recipient match. Any otherwise eligible paired peer
   holding the bearer can use it for enumeration today. The peer-bound cursor
   keeps another peer from using an existing session; it does not bind a grant
   at issuance.
4. [`scope::resolve`](../core/src/ops/grants/scope.rs#L39) rejects parent
   traversal, resolves filesystem paths and proves ancestry by canonical
   components or directory identity; `reachable` in
   [`authorize.rs`](../core/src/ops/grants/authorize.rs#L373) probes through a
   contained handle. Enumeration then applies its stricter native walk to the
   exact source-relative request, with no descendant links, nested-source
   crossings or mount crossings. It checks held identities against the
   namespace and rechecks peer, source, token and grant ID before returning
   pages, including replay. The cursor MAC binds peer, library, source and
   daemon epoch; Close can release a cursor without current grant authority.

[`grants.revoke`](../core/src/ops/grants/revoke.rs) first sets the local
revocation, then publishes the source-store assertion when there is a space.
An assertion-write failure does not roll back the local revocation. Source
deletion calls `revoke_for_source` before removal so adopting the same UUID
later does not revive its grant. A store assertion from another device is
effective on this owner once merged. The current download code observes none
of these grant changes; its checks read only pairing state.

## 3. Owner-side contract and reusable interface

Use one named-library grant decision with a peer policy and a strict read
opener. The transport passes an `AuthenticatedPeer` derived from Iroh (device
UUID, endpoint ID and current pairing incarnation) and a `GrantReadTarget`
(serving library UUID, source UUID, grant UUID and exact source-relative
segments). It passes a separate ephemeral `Bearer`. The owner sets the required
capability to `Read`; the caller cannot negotiate a lesser check. A successful
`authorize_peer_read` returns the audited scope and a cancellable guard bound to
that tuple and the live namespace. Only the guard can open or serve a payload
file. It never authorizes another path, connection or request by itself.

- **Grant decision.** Factor the existing `verify` and audited `decide` path
  used by `authorize_access_in` to return the verified record with the decision,
  so identity and scope come from the same verification. Share enumeration's
  named-library, live-source and local-issuer checks. Evaluate peer,
  recipient and grant policy before probing the requested path; record the
  combined decision with the existing audit. For signed payload
  requests, require the signature's issuer to be the local owner, use the
  live space in the exact registered source's store, and require the matching
  local issuance row (grant, source, space, format and token digest). A copied
  catalog or signature alone is insufficient. Detached, bucket and adapter
  sources cannot fall through to a static allowed root or remote replica.
  Scope/recipient refusals for known grants use the same bounded audit path;
  record safe operation and identity fields, bytes and outcome once per
  request, rather than writing a row on each liveness check.
- **Recipient.** Add a separate owner-local **payload approval** for an
  already-issued grant. Bind `(library, source, grant)` to one paired
  device/endpoint and its current pairing incarnation. An owner-local
  authenticated call creates the approval and observes the grant's source and
  subtree handles; it takes a grant ID, not a bearer. Require a fresh grant
  to change recipients. Approval alone cannot read anything. A `created_by`
  match, grant label, client-supplied UUID or first presentation cannot assign
  a recipient. Keep approvals bounded and process-local in 1.2.3b. Require
  explicit new approval after owner restart, library close, unpair or re-pair.
  Existing grant mint, revoke, extend, OAuth and bearer semantics on other
  surfaces stay intact. Share
  primitives with enumeration without making its cursor an approval.
- **Containment.** Bound the locator like enumeration (128 segments, 32 KiB,
  255 bytes per segment). Require one or more exact segments, rejecting
  absolute/drive/UNC syntax, empty or dot components, separators, NUL and
  invalid encoding. Never apply lossy conversion, normalization or case
  folding to select the owner file. An owner-resolved relative path identifies
  the grant directory under the registered root. Open that directory from the
  held source root; require its handle identity to match the authorized
  subtree. Compare validated components to get the part below that directory,
  then open that remainder relative to the **held grant-directory handle**.
  The component comparison selects the walk; the handles enforce it. Reuse
  the strict Linux `openat2`/`statx` primitives in
  [`common::contain::enumeration`](../core/src/common/contain/enumeration.rs),
  with `BENEATH`, `NO_SYMLINKS`, `NO_MAGICLINKS` and `NO_XDEV` below the
  registered root, including the leaf. Reject nested registered sources even
  on the same mount. Probe type with a metadata-only handle, then obtain the
  readable handle from that verified regular object without a second
  unconstrained path lookup. A type check after an ordinary pathname open
  would still allow opening a special file during a swap. Deny links even if
  they stay inside the grant, as well as special files. Fail closed on
  unsupported native primitives; do not fall back to the broader `open_beneath`.
- **Live namespace.** Pin root and subtree identities at owner approval and
  compare against strict reopens during each request. Retain the file handle
  used for hashing/streaming, and verify its identity and namespace binding
  after open and before release. Recheck the library registration,
  attachment, nested-source set, and mount-qualified root/subtree/file
  identity during the stream. Detach, relocation, remount, same-path
  replacement, or a new boundary invalidates the old binding; the owner must
  explicitly approve the current root again. Reuse a binding for a replacement
  credential only while the same source and subtree observation remains live
  and matches exactly. A new owner epoch or lost observation cannot prove old
  identity. Native identity and checksums detect different classes of change;
  a Phase 1.2.3 object hint is neither. These are bounded live observations:
  external filesystem changes can race a check or be restored between
  checks. The held handle prevents switching to a replacement target; the
  design makes no snapshot or historical identity claim before owner approval.

## 4. Wire integration and compatibility

- Keep the ALPN, stream routing and length-prefixed MessagePack. Add distinct
  request and response variants for a versioned grant capability probe,
  grant manifest and grant range. Probe without any credential; require a
  positive grant-version response from the expected endpoint before sending
  one. Add variants, leaving legacy enum representations alone. Never add an
  optional bearer to an old request shape: an old decoder could accept it
  and process a pair-trust request. A valid grant range is independently
  authorized by the sender whether or not it saw a probe.
- Both grant requests carry the explicit library, source, grant, exact path
  and bearer, with the same request bound and credential cap. Range also
  carries the accepted manifest's size, version, full digest, namespace/file
  binding, offset and prefix checksum. The manifest, header and successful
  EOF are distinct grant-mode responses binding the approved tuple and
  owner-issued non-secret namespace/file identity; the receiver checks
  certificate/endpoint identity through Iroh and verifies the echoed scope
  against its local intent before accepting output. No manifest or binding
  identifier is a reusable access credential.
- Use fixed typed `Unauthorized` for missing, bad, expired, revoked or
  misbound grants, with no detail about file existence. Use `InvalidRequest`
  for malformed framing/locators, `Unsupported` for unavailable protocol or
  strict filesystem capability, and source/identity errors after valid grant
  admission. Before a header, respond with a fixed error frame. After a
  header, send `Aborted` only if it can be written cleanly and promptly; reset
  an interrupted or blocked send, with a fixed stream reset code the receiver
  can distinguish from ordinary EOF. Never send successful EOF after
  authorization stops. Do not run a legacy ALPN probe or use fallback for a
  grant job, even with zero bytes, including on version mismatch, decode
  failure, missing affirmative capability, timeout or reconnect. Distinguish
  an explicit unsupported result from an unavailable peer with bounded retries.
- **Enforce the mode on the owner.** The client rule alone cannot protect
  a paired owner. Today legacy `download/1` accepts tokenless path and
  source-relative requests,
  [`filetransfer/1` PULL](../core/src/service/network/protocol/file_transfer.rs#L1256)
  authorizes roots and ignores `requested_by` in the path decision, and
  [`byterange/1` Read](../core/src/service/network/protocol/byterange.rs#L726)
  can serve raw file bytes to paired devices. Remote-op classification also
  leaves `files.copy` and related jobs open to peers. In 1.2.3b, give each peer
  an owner-local data-access mode in the existing device settings. Missing or
  unreadable mode defaults to grant-only; legacy-trusted access requires a
  deliberate owner opt-in bound to the pairing. Admit only the grant download
  variants and the explicit `agent.enumerate_directory` query for grant-only
  peer data ingress. Default-deny other peer data routes (including legacy
  download, file transfer, byte range/artifacts, sync, remote actions and
  alternate messaging dispatch), while retaining pairing/control traffic
  needed for connectivity. Gate both stream directions, matching the actual
  endpoint rather than a payload UUID, and gate owner-initiated automatic data
  egress to a grant-only peer too. Close or drain legacy sessions and work
  before a peer's restriction becomes effective; do not restore a legacy
  opt-in on re-pair or missing state. Other exposed services reachable by the
  restricted peer must not offer a separate path to the same bytes; in the
  pilot keep overlapping bearer-only HTTP/share endpoints inaccessible to it.
- Local transfers remain local. Existing Phase 1.1 remote jobs and old peers
  retain the current wire, fallback and recovery for **explicitly**
  legacy-trusted pairings. Existing paired devices have no such classification
  today; an upgrade cannot silently designate them as owner-trusted. An old
  owner cannot enforce grant-only mode. Keep restricted peers off old owner
  builds, including on rollback. A new client refusing downgrade protects its
  own job, but cannot make an old owner's other endpoints safe.

## 5. Credential, revocation and restart lifecycle

**Credentials.** Supply the bearer through a receiver-local, authorized
start or reauthorize operation, separate from the durable job input. Use a
redacted, nonpersistable secret holder scoped to `(receiver library, job,
item, attempt generation)`. Install it before releasing the worker for that
attempt; another job or a stale worker cannot pick it up. Encode it only
for transport. Do not pass the bearer through argv, URLs, job/action context,
RPC previews, progress, events, logs or error causes. Existing provisioning
outputs such as `CreateGrantOutput` carry the token and derive `Debug`; keep
them out of the payload job and its diagnostics. Use fixed wire errors and
safe audit fields; do not reflect arbitrary peer strings or codec payloads through
result/error formatting. Clear buffers where practical and drop the holder on
pause, cancellation, refusal, terminal result or shutdown. Owner-side active
requests may hold the bearer transiently for rechecks. The existing issuer
hash remains where it is; do not add a bearer, its digest, a bearer-equivalent
session ticket or an OAuth refresh token to any job, SQLite table or
checkpoint.

**Revocation.** Register in-flight manifest and range work with the serving
library, grant, peer and source before starting filesystem work. Recheck
after registration and after any blocked open, before reading/hashing,
before manifest/header, and before successful EOF. Check the fence and
freshness deadline on each payload-frame admission. Use bounded
cancellation-aware reads, writes and authorization rechecks. The
recommended acceptance bound for a freshness observation is one second
(start refreshes every 250 ms; expire each observation one second after its
check began, including time spent blocked). Cap it further at actual expiry
and check expiry on each send admission. Reuse the shared verifier,
signed-epoch check and source/peer observations; use no per-chunk audit
insert. An authorization or filesystem check that stalls must not leave
the stream running indefinitely. Apply per-peer and daemon-wide limits to
handshakes, hash workers, held handles and active range streams.

For local revoke, serialize send admission with grant invalidation: close
admission and signal active work as part of the local revocation path, before
acknowledging the durable update. Order the fence before a local revocation
becomes visible, including on the assertion-write failure path. Apply the
same fence to source revocation/deletion, recipient removal and peer blocking
and unpairing. Rechecks cover other state changes, including merged assertions,
token rotation, signed epoch retirement, expiry and unannounced filesystem
changes. Admission and each transport write poll must see the live fence; do
not hold a lock across a blocked read or write. Reset rather than finishing a
send after invalidation. This can use a small reset-capable adapter at the
existing Iroh handler boundary, where the current boxed `AsyncWrite` hides
stream reset. Allow only one pending application frame per stream and a
bounded transport send buffer. Already admitted transport bytes may reach
the peer after a cutoff; neither a reset nor revocation recalls them.

| Timing | Required behavior |
| --- | --- |
| Revoked before manifest or range | Refuse before touching the requested file or disclosing its metadata. |
| Revoked during open, manifest hash or prefix hash | Cancel promptly. Kernel work that cannot be interrupted keeps its worker permit until it actually exits. Discard its result even if a handle opens successfully. Emit no successful manifest/header or payload. |
| Revoked during a read/write, including between checkpoints | Close send admission, stop work, and abort/reset the stream. Receiver retains the last synced checkpoint and drops or truncates bytes after that offset on recovery. Already received full length without authorized EOF remains `Downloading` and cannot publish. |
| Reconnect or receiver offline/suspended | No owner-side authorization survives a disconnected stream. A new manifest or range is authorized from scratch. If the current bearer is absent or refused, stop retrying it; wait for explicit resupply. A paused/offline receiver needs no out-of-band revocation notice to be safe. |
| Explicit Cancel or library/daemon shutdown | Cancel stops reads and removes only job-owned staging. Shutdown/close stops owner admission, cancels streams and clears secrets; receiver checkpoints remain resumable. Keep these outcomes distinct under races, including Cancel while waiting for a renewed grant. |

**Resume.** Persist grant-required mode, source owner/library/source IDs,
grant reference, exact path, content/namespace binding and the existing
staging evidence. Use the existing `Paused` job state with a durable typed
`awaiting_authorization` reason for unfinished grant jobs without a bearer.
Teach startup reconciliation and manual resume about it; a generic restart
or `jobs.resume` cannot reclassify it as legacy. The local reauthorize
operation binds one fresh attempt to the same job/item. Serialize it with
cancel, pause and shutdown, and preserve last durable progress. Validate the
checkpoint and repair the prefix before sending a nonzero offset. The
owner rechecks authority on every request, including reconnects while the
same bearer is still in memory. Temporary source unavailability or library
closure retains the checkpoint. A replacement grant can continue an
existing item only after a fresh authorized manifest proves the same approved
scope, source binding, exact file identity, length, version and whole digest.
The owner must also verify the saved prefix. Keep the last prefix while there
is no authority. Once authorized, a changed binding or file is
`SourceChanged`, which invalidates the partial; restarting against a new
owner namespace requires an explicit fresh transfer. This is conservative
after owner restart, which loses the in-memory root approval as well as its
historical proof. Receiver-only restart can resume the original job at a
nonzero offset with resupply when the owner binding survives.

`VerifiedReadyToCommit` can still recover locally after a crash, provided
the job already received authorized EOF and successfully verified the whole
staged file. An already-landed destination can be reconciled locally as in
Phase 1.1. This is completion of already delivered bytes. A complete prefix
without that verified state is never enough to publish. Keep legacy
checkpoints decodable and tied to the legacy job kind/mode; old rows cannot
be used as grant checkpoints, and malformed new state cannot deserialize
into an implicitly legacy job.

## 6. Threat model and required Phase 1.2.3b regressions

Assume Iroh authenticates endpoints, the owner daemon and its local admin
boundary are trusted, filesystem contents and peers can be adversarial, and
the receiver can retain any bytes it has legitimately received.

| Threat | Enforcement point | Required regression |
| --- | --- | --- |
| Paired peer without authorization | Owner mode at every ingress/automatic egress, grant check before metadata or payload. | With synthetic data, verify missing grant and unpaired/blocked device yield no manifest or bytes. Exercise owner denial on old download, legacy PULL, byte range/artifact, remote copy/move, messaging/sync routes and automatic egress for a grant-only peer. Keep a separate explicitly legacy-trusted control working. |
| Another user's grant | Match the owner's recipient binding to the authenticated endpoint and pairing incarnation. Verify issuer and local issuance separately. | Valid token bound to peer A is denied to peer B, even when request IDs claim A. Cover both token formats, unbound grant, re-pair/key change, and peer attempts to set its own approval. |
| Wrong library, grant or source | Single named-library lookup and exact source/space/issuer checks; no global roots. | Cover another library/source/grant ID, overlapping source scopes, adapter/detached source, synthetic root, and a signed token verifiable generally from assertions but missing its local owner issuance. Assert no file probe for a rejected tuple. |
| Traversal, links or boundary escape | Exact segments, held subtree descriptor and strict opens. | Refuse parent forms and adjacent sibling names, symlinks and swapped parents, links even if in scope, non-regular leaves, nested roots and mount crossings (including same-device bind mounts). Test unsupported kernel behavior and valid exact Unicode names. |
| Replaced root, subtree or file | Approval-time root binding, strict namespace reopens and file/manifest checks. | Replace root or grant directory at the same spelling before range and during streaming; exercise detach/reattach or relocation, a late boundary change and a same-length/mtime mutation. Gate tests at open/read/send and assert no successful EOF on invalidation. |
| Revocation during transfer | Local send-admission fence, bounded recheck, reset and mandatory authorized EOF. | Deterministically revoke before open, during blocked open/hash/prefix, after header, during blocked send, between checkpoint writes, and before EOF. Assert no new frame is admitted after the local fence, bounded detection for merged revocation/signed epoch changes, no publication on abort, and no worker-slot leak. Include exact expiry, failed recheck, and a failed assertion write after local revocation. |
| Stale resume or downgrade | Fresh range authorization and immutable job mode; receipt only for local verified commit. | Drop the connection at a nonzero offset, revoke while disconnected, kill/restart the receiver, and require a new submission on the same job. Verify offset reuse only for the same identity under current authorization; reject stale credentials, old peers with or without download ALPN, missing/false capabilities and fallback even at offset zero. Cover owner restart, resupply vs. cancel and both commit-crash boundaries. |
| Secret leakage | Separate transient secret type, fixed diagnostics and no job serialization. | Check both formats with sentinel credentials across malformed input and peer errors, debug/trace, job logs/status, audit, progress and RPC output. Scan `library.db`, source stores, `jobs.db`, WALs and staged/job files for raw token bytes; check grant digests occur only in the existing issuer records. Verify logs streamed to peers contain no secret. |

Also rerun `resumable_download_test`, `copy_false_success_test`,
`copy_progress_test`, `file_copy_pull_test`, `job_shutdown_test`,
`signed_grants_test`, `agent_enumeration_test`, `agent_containment_test`,
`peer_policy_test`, and `rpc_security_test`. The 1.2.3b Linux two-node proof
should show one authorized file, a durable nonzero checkpoint, interruption
and renewed authorization on the same job, a matching final digest, one
publication, and staging cleanup on explicit cancel. Test at least zero-length
and multi-checkpoint files and pre-existing destinations. Run regressions
before Clippy, sequentially with the existing locked/offline artifacts.

## 7. Exact Phase 1.2.3b scope

1. Implement the shared, audited owner-side peer read decision for both
   existing bearer formats. Add peer mode and local-only in-memory payload
   approval, strict Linux file containment and the revocation fence. Close
   alternate paired-peer payload paths for grant-only peers.
2. Add the grant capability, manifest and range variants over the existing
   ALPN. Add a local-only start/resupply path for one grant-scoped file.
   Reuse Phase 1.1 receiver staging, verification and commit recovery. Persist
   non-secret job intent and waiting reason in existing job storage, using
   backward-compatible representation or a distinct job kind. For no-overwrite
   grant jobs, require the existing `rename_exclusive` on the destination
   filesystem. If unsupported, keep verified staging and report publication as
   blocked. The check-then-rename fallback remains legacy behavior.
3. Ship only after the regressions and two-node proof above. Keep
   `payload_authorization_ready` false on recursive plans and leave recursive
   scheduling, mapping execution, plan-to-job integration and multi-file
   orchestration for Phase 1.2.4. No new ALPN, minting format, SQLite schema,
   cloud/adapter payload serving or frontend is needed for the Linux proof.

## 8. Windows and iOS considerations

- **Windows:** The existing `common::contain` backend opens paths and compares
  final handle paths. It does not provide the strict no-reparse/no-cross-volume
  walk required here. Prove handle-relative traversal, volume/file identity
  and rejection of junctions, reparse points, mount points, alternate streams,
  drive-relative and UNC prefixes, long paths, alias/case collisions and
  rename races. Validate staging on NTFS with sharing locks, antivirus,
  read-only attributes and native forced termination. `rename_noreplace`
  currently has a check-then-rename fallback; prove a native exclusive publish
  primitive for this mode.
- **iOS:** Strict enumeration currently returns `Unsupported`. Prove
  sandbox/security-scoped URL and file-provider access, handle lifetime and
  mount identity, no unwanted placeholder hydration, and cancellation while
  native I/O stalls. Validate embedded core lifecycle, suspension/termination,
  network changes, clearing in-memory credentials, restoring container
  paths safely, and exclusive APFS publish/recovery on a device. macOS also
  needs a strict backend before serving; its existing firmlink-aware
  containment is not that backend.

Keep strict grant serving disabled on these platforms until the native
guarantees are verified. The architecture review itself used source
inspection; no runtime validation or production changes were made.

# Phase 1.2.2: Authoritative remote directory enumeration

Status: architecture investigation complete. This document proposes future
behavior, not an implemented API. No production code, wire definitions,
schemas, transfer checkpoints, frontend, or benchmark measurements changed.
Phase 1.2.3 has not started.

## 1. Housekeeping and evidence boundary

Work continued on `feat/phase1-2-recursive-downloads`. The initial working
tree was clean. Commit `c9500468bd309015c0b3e05c0285bc9926f2dc3f`
contains all seven Phase 1.2.1
deliverables: `PROJECT_STATUS.md`, the handoff, harness, sync tracer, helper
tests, results JSON, and summary. No intended benchmark deliverable was
uncommitted. The measured binaries were built from `cded604ea`, not the
later benchmark commit.

`git_dirty: true` records collection before the benchmark files were
committed. It is not evidence that production changes were left out of the
measured binary. Commit `ad0ee4b49` separately adds the benchmark commit ID
and this explanation to the Phase 1.2.1 handoff. The benchmark JSON and summary
are unchanged from `c9500468b`.

Code citations below refer to the implementation at that baseline. Git history
and GitHub PR metadata were inspected read-only. No upstream branches were
merged, no contribution branch was changed, and nothing was pushed.

## 2. Decision

Use live, handle-contained, nonrecursive directory enumeration on the owner,
with bounded pages. Let the planning side drive traversal and later persist
its work queue. Reuse the existing grant authorization and containment
primitives. Do not derive transfer membership from a local replica, mount
listing, or `files.directory_listing`, even when called on the owner.

An authoritative live mechanism already exists for individual directories:
the grant-backed agent HTTP/MCP `list_dir` and REST listing. It proves that
the owner can open the directory within the grant. Reuse its enforcement
and low-level directory handling, not a second authorization model.
It is not sufficient unchanged for transfer planning: it materializes all
names, has lossy name conversion, weak changing-directory cursors, and hides
some per-entry errors. There is no existing peer enumeration contract that
meets all the requested guarantees.

The smallest compatible extension is a typed, grant-required directory-page
operation over the existing remote-ops envelope, backed by a bounded iterator
extension of `common::contain::Directory`. No new ALPN, recursive server walk,
or change to `spacedrive/download/1` is needed for enumeration. Proposed
operation name: `agent.enumerate_directory`, explicitly classified as a
grant-required peer read. This name and the structures below are proposals.
An unknown operation on an older peer means `Unsupported`, never a fallback
to catalog membership.

There is a separate security blocker for future execution: current
download/1 does not enforce an agent grant. A scoped enumeration does not
make the existing byte protocol grant-scoped. Phase 1.2.3 must not claim that
it does or start executing recursive transfers.

## 3. Existing call chains

### Browser query: catalog-assisted, including on the owner

1. `packages/interface/src/routes/explorer/hooks/useExplorerFiles.ts:292-316`
   calls `files.directory_listing` with a physical `SdPath`, sorting,
   hidden-file filtering, and optionally an operation-preview overlay.
2. `packages/ts-client/src/generated/types.ts` maps it to
   `query:files.directory_listing`. The local client's authenticated daemon
   transport reaches the Wire registry and `DirectoryListingQuery::execute`.
3. `core/src/ops/files/query/directory_listing.rs:198-220` detects a different
   device slug and calls `list_remote_replica`, with no live-owner RPC.
4. `list_remote_replica` at lines 531-553 uses
   `service::mounts::peer::share_for`, then
   `share.index.read().await.list_directory(path)`.
5. `peer::share_for` (`core/src/service/mounts/peer.rs:62-78`) chooses the
   deepest replica root matching the device slug. It does not check the
   directory on the owner. `Arena::list_directory`
   (`core/src/ops/indexing/arena.rs:615-625`) returns stored child paths.

No matching replica or missing directory in that replica can produce
`files=[]`, `total_count=0`, `has_more=false`. This is not proof of an empty
remote directory. Sorting caps the result but the input has no continuation
cursor. The listing can assign missing arena UUIDs and decorate records,
hide files/bundle internals, and apply hypothetical overlays. None of those
are suitable transfer-membership semantics.

The local-owner branch is also not an authoritative enumeration API:
`directory_listing.rs:253-367` can answer cached, restored, detached, or
partially filling stores. Lines 395-461 can dispatch an asynchronous browse
walk and immediately return an empty list. Its permission-wait indicator
does not turn all those other empty results into completed reads.

### Replica refresh: current catalog artifact, not current filesystem

`core/src/service/mounts/mod.rs` restores replicas at startup, syncs on peer
connection, and refreshes connected owners at a 30-second interval.
`peer::sync_device` (`peer.rs:1404-1564`) uses:

- `peer::request` over `BYTERANGE_ALPN`;
- `ByteRangeRequest::ListSources`, then `FetchDatabase` for nested sources or
  `FetchSnapshot` for volume-root sources;
- checksum/length validation and publication of a local artifact, rebuilt
  into an arena when needed.

Previous artifacts remain readable when refresh fails. Persisted manifests
allow browsing with the owner offline; missing artifacts are separately
known as unavailable in inventory. That inventory distinction does not make
the directory query distinguish missing replicas from empty directories.
Dirty artifacts can be paced to 300 seconds (`peer.rs:822-835`), in addition
to watcher and replication delays.

`ByteRangeRequest` (`core/src/service/network/protocol/byterange.rs:55-101`)
has stat/read, inventory, artifact, facts and sidecar requests, but no live
directory-list request. `Stat` returns size/time, not a reliable entry type.
`RemoteSourceInfo` describes a source artifact, not its complete live tree.

### Mount browsing and byte reads are separate

`core/src/service/mounts/tree.rs` implements `LibraryTree`/`ArenaFs`:
`layout` maps local sources and peer shares; `arena` selects the local map or
replica; `list` at lines 303-343 reads arena children and omits symlinks.
`provider.rs::resolve_target` maps share paths to local/remote targets.
`PeerProvider` calls `peer::stat` and `peer::read_range` for live bytes.
WebDAV/SMB and daemon-side FUSE/NFS browsing therefore do not provide a
shortcut to authoritative membership. Thin grant-backed HTTP mounts use the
agent endpoint, a distinct path described next.

`SdPath::Physical` in `core/src/domain/addressing.rs` carries a device slug
and host `PathBuf`. Slugs and absolute display paths are routing/display
inputs, not durable authority or portable transfer identity.

### Explicit remote execution does not fix query semantics

`core/src/infra/daemon/rpc.rs:831-882` routes an explicit `--device` target
through `remote_ops::call`; registered local clients cannot forward their
client identity to a peer. The server in
`core/src/service/network/protocol/remote_ops.rs` authenticates the Iroh node
against `DeviceRegistry`, classifies the method with `peer_access`, and calls
`execute_json_operation_with_context` as `Caller::Peer(device_id)`.
The RPC dispatcher applies `clients::gate::admit` and the Wire registry.

Calling the existing browser query this way simply runs the same
cache-oriented query on the owner. It is not a synchronous filesystem walk.
Remote ops also resolves an omitted library to its first open library.
A planning operation must require an explicit serving library instead.

### Grant-scoped live filesystem reads already exist

`core/src/service/agent_mcp/http.rs` parses a bearer credential, builds
`ops::grants::Access`, and calls `authorize` before `tools::call`.
`tools.rs:639-642,1200-1231` implements live `list_dir`:

1. `common::contain::Directory::open(scope.root, scope.relative)`;
2. `Directory::names()` on the opened directory;
3. `Directory::stat(name)` without following each final symlink.

The same primitive backs REST `list` in
`core/src/service/agent_mcp/rest.rs:1046-1089`. These are authoritative
observations when served, but are not snapshots. MCP sorts all names and
uses an integer offset; REST sorts all names and uses a name cursor.
MCP maps failed entry stats to type `other`/missing metadata; REST omits
failed stats. Both render names with `to_string_lossy`. MCP also applies
hidden-space pruning. Repeated pages under mutation can miss or repeat
entries, and a capped response still allocates the whole directory.

`ops/grants/authorize.rs::authorize/decide` verifies tokens against the
owner's libraries, reads expiry/revocation and source presence, checks
capability and authority epoch, resolves the granted subtree, confirms
containment, and audits. An allowed request whose audit cannot be written
is refused. `scope.rs` resolves filesystem aliases and rejects traversal;
the actual read must still use contained handles to close the race after
that path-based authorization.

`agent.stat` is an existing Wire read that calls the same `authorize`
(`ops/agent_write/action.rs:85-108`, `ops.rs:93-100`), providing a precedent
for grant checks in remote ops. It is not a directory enumerator.

### Source catalog APIs are not filesystem enumeration

`ops/sources/registry.rs` owns library registrations. `sources.get` combines
the row with attachment information. `sources.list_items`, `list_records`,
`search`, and `media_listing` read source stores or adapter projections.
They do not open and enumerate each live filesystem directory.
`VolumeIndex::sources()` spans attached libraries;
`sources_of(library)` is the appropriate narrowed registration view.
Adapter sources share the store model but do not thereby support filesystem
enumeration. Return `UnsupportedOrigin` for non-filesystem origins until
their ingest/backend supplies an equivalent authoritative listing.

## 4. Security findings and required enforcement

Existing byte reads must not be described as source-grant authorization:

- `byterange.rs:1066-1090` checks pairing; `locate_path` selects attached
  source roots and `open_located` applies containment. It does not verify
  grant tokens or restrict inventory to a particular peer's grant.
- `download.rs::is_peer_authorized/allowed_roots/locate_target` similarly
  combines paired state with attached registered roots and legacy static
  `allowed_paths`. The latter get synthetic source UUIDs. It accepts
  source-relative file targets but no directory requests or grant credential.
  Its streaming authorization rechecks peer trust, not grant status.
- Most remote ops are open under pairing trust. Guarded `agent.*` and
  `grants.*` are closed unless classified. Pairing cannot lend or mint the
  owner's grant. This is documented in threat-model finding F9.

For the proposed listing, require all of the following:

| boundary | required check |
|---|---|
| Local public operation | Authenticate the existing local caller. Validate explicit device/library/source/selection limits; do not trust the browser's replica metadata. A grant reference is not a token. |
| Peer transport | Derive peer identity from the authenticated endpoint, never request fields. Check current paired/trusted state for every page, not just the initial connection. |
| Method dispatch | Explicitly classify the proposed `agent.*` method as a grant-required read. Preserve registered-client forwarding restrictions. No general registry or grant-minting bypass. |
| Grant | Use the existing owner-issued bearer token and `authorize` with `Read` for every Open/Next. Verify that its verified record names the requested source and serving library. Attribute audit to `Caller::Peer`; never log token-bearing inputs. |
| Registry/origin | Require `sources_of(serving_library)` plus matching registry row and a supported live filesystem origin. Reject detached, locked, deleted, relocated or changed-root bindings; no offline-store fallback. Static `allowed_paths` are not a grant or a durable registered source. |
| Path open | Validate source-relative segments, intersect the selected subtree with the authorized grant root, and open the real directory through containment. Prohibit descendant link traversal for this traversal policy. Never authorize by lexical prefix alone. |
| Entries | Stat relative to the held directory without following links; report errors explicitly. Treat peer responses as untrusted on the recipient too: validate names, relative ancestry, duplicates, types, lengths and budgets. |
| Continuation/reply | Bind cursors to authenticated peer, grant ID, library, source, root binding, directory and policy. Reauthorize and check origin binding before releasing each page. Close sessions on expiry, revocation or peer removal. |
| Future transfer | Reauthorize at point of use on the owner, not just in the plan. The current byte protocol cannot enforce this grant contract. Do not silently fall back to a broader path. |

`authorize` checks source registration, but alone does not prove that a
mounted directory still belongs to the same attached volume. A stale
mountpoint can become an ordinary empty folder. Enumeration needs the live
volume/source check and a handle-derived root binding, with revalidation on
continuation. Same-path replacement of an untracked root remains a limitation
if no stable object/volume identity is available; refuse a strict binding
request in that case rather than promise identity.

Existing grants are bearer capabilities, not generally device-bound grants.
Requiring both pairing and possession of a scoped grant does not change that
fact. Bind the temporary listing session to its actual peer and grant.
Recipient-specific durable grants would need a separate authorization design,
not an invented field or pairing-wide implicit grant in this phase.

Revocation stops new pages and discards prepared pages not yet released.
Bytes/names already delivered cannot be recalled; an in-flight reply can race
revocation. Describe the bounded recheck behavior, not instantaneous erasure.
An owner-controlled filesystem can still change between two checks.

## 5. Proposed bounded directory-page contract

This is a semantic sketch, not Rust definitions or a wire schema. Implement
it only after review in a later change, using registration macros and generated
public types. Reuse `RemoteOpRequest::Call`/`Ok`/`Err`; keep old protocol
enum variants and download/1 unchanged.

```text
EnumerateDirectoryRequest {
  serving_library_id: UUID,              required, never "first open library"
  source_id: UUID,
  credential: secret bearer token,       redacted, never persisted in a plan
  command:
    Open {
      source_relative_segments: [UTF8 segment],
      expected_directory: optional Observation,
      policy: { links: RejectTraversal, boundaries: Stop },
      max_entries: bounded integer,
      max_encoded_bytes: bounded integer
    }
    Next { cursor: opaque token, page_number: integer }
    Close { cursor: opaque token }
}

DirectoryPage {
  version: 1,
  authority: LiveFilesystem,
  source_device_id: UUID,
  serving_library_id: UUID,
  source_id: UUID,
  root_binding: opaque owner-derived descriptor,
  directory: Observation,
  entries: [EntryResult],
  next_cursor: optional opaque token,
  end_of_directory: boolean,
  completeness: CompleteSoFar | Incomplete,
  consistency: LiveNonSnapshot,
  observed_catalog_revision: optional diagnostic, not a filesystem fence
}

EntryResult =
  Observed {
    name: exact UTF8 segment,
    source_relative_segments: [UTF8 segment],
    kind: File | Directory | Symlink | Other,
    observation: Observation,
    traversal: Allowed | SymlinkBlocked | NestedSourceBoundary |
               FilesystemBoundary | BoundaryUnknown
  }
  Issue {
    name: optional exact UTF8 segment,
    diagnostic_name: optional display-only encoding,
    code: GoneDuringRead | PermissionDenied | InvalidNameEncoding |
          UnsupportedName | Io
  }

Observation {
  kind: File | Directory | Symlink | Other,
  size: optional u64,                     file bytes, not directory rollup
  modified: optional { signed_seconds, nanoseconds },
  object_hint: optional owner/platform/volume-qualified object identity,
  identity_strength: ObjectHint | PathAndMetadataOnly
}
```

For a directory root, an empty segment array means the registered root, not
an invalid filename. This differs intentionally from download/1's file-only
validation. The returned directory descriptor is required even for an empty
page. `end_of_directory=true` means the native iterator reached EOF
successfully, not that an error, cap or timeout occurred. A first empty page
with successful EOF proves a live observed empty directory, not a timeless
absence of children.

Top-level errors distinguish `Unauthorized`, `AccessDenied`, `SourceGone`,
`SourceUnavailable`, `NotFound`, `NotDirectory`, `SourceChanged`,
`CursorExpired`, `InvalidCursor`, `InvalidRequest`, `ResourceLimit`,
`Unsupported`, `UnsupportedOrigin`, `Cancelled`, `TimedOut`, and `Io`.
Transport failure or an old peer must never synthesize an empty page.
Per-entry errors make the traversal incomplete unless an explicit later
planning policy records their exclusion. Do not turn an unknown stat into
an ordinary transferable file.

### Pagination, resource bounds, and cancellation

Use an owner-side live native directory iterator held in a short-lived
session. Do not implement this by calling `Directory::names()` and slicing
the resulting vector. That public helper currently collects all names and
needs a bounded iterator sibling, preserving the existing callers' behavior.
Expose no host `DIR*`, handle, or raw directory cookie on the wire.

Proposed starting budgets, to validate rather than performance claims:
256 entries and 512 KiB encoded response per page; 64 KiB input; 128 path
segments and 32 KiB total UTF-8 path bytes; one active call per cursor.
Clamp requests server-side, count issues against both budgets, and report an
oversize entry rather than produce a non-progressing cursor. The existing
remote-ops 16 MiB frame limit is only a transport backstop, not a memory budget.

Use unguessable expiring tokens, for example a 60-second idle timeout,
and quotas such as four open directory sessions per peer and 64 daemon-wide.
Bound total buffered bytes and outstanding blocking operations separately.
Reject excess sessions; do not evict an active cursor silently. Retain at
most the last bounded page per session so a duplicate page number can replay
after a lost reply without consuming the next batch. A failed reply is not
proof the client received nothing. Expired/daemon-restarted sessions cannot
resume a native iterator; return `CursorExpired` and restart that directory.
Close must be idempotent for its owning peer and release resources even when
the grant has expired, without returning further names.

There is no global sort requirement. Use iterator order and local deduplication
when later persisting a plan. Integer offsets into a freshly sorted directory
and lexical "after name" rescans are rejected as the primary continuation
mechanism: they rescan large directories and can miss insertions or shifts.
A held native iterator also does not guarantee a stable set under mutation.

Each page checks cancellation between entries, a bounded deadline, peer
trust, source binding and grant status. Explicit Close and idle expiry handle
abandonment. Remote ops does not currently promise that closing the caller's
stream cancels a registry query. Do not rely on that as the only cancellation
signal. Blocking filesystem calls run off async workers; timing out a future
does not kill a blocked OS call. Keep its resource slot charged until it
actually exits, bound workers, and fail with a timeout rather than launch
unlimited retries. Native platform support must preserve handle containment.

## 6. Recursive traversal and selections

The owner enumerates one directory per cursor. The planner opens children
through separately authorized bounded requests, with bounded concurrency
(start with two active directories). Network round trips scale as the sum
of directory pages, not the number of files; a directory's many small files
share pages. Reuse the peer connection when the existing transport permits,
but connection-pool optimization is not part of this phase.

A remote recursive stream would reduce depth-related round trips but would
move the pending traversal, per-root error policy, restart semantics and
authorization state to the owner. It is a larger extension and risks a
second long-running-job system. Do not add it for this phase sequence.

The traversal consumer accepts a page at a time. Before Phase 1.2.3 has a
durable queue, cap any exploratory consumer's total pending work and stop
explicitly at the cap. Phase 1.2.3 should spill pending directories and
deduplication state into its persisted plan, not hold an unbounded DFS/BFS
tree. A million-entry directory must fit the same page-memory budget as a
small one. Total counts/bytes stay unknown until successful traversal ends.

- Nested directories produce explicit directory items before their children.
  Empty directories remain items; they are not inferred from absent files.
- Zero-byte files are regular file items with size zero, later using the
  existing verified file-manifest/commit path.
- Include hidden names and package contents unless excluded by explicit grant
  policy. Do not inherit browser lenses or overlays. Policy-hidden subtrees
  need an explicit exclusion record, or the selection is incomplete.
- Bound selected roots, for example 128 per request. Each root has its own
  immutable selection ID and explicit destination prefix; source roots with
  no basename require a caller-chosen destination name.
- Collapse exact duplicate roots only with the same authority and mapping.
  Ancestor/descendant selections collapse only if the descendant's destination
  is exactly what the ancestor mapping would produce. Different destinations
  are intentional separate copies. Compare segment ancestry, not string
  prefixes; `a` is not an ancestor of `ab`. Across source IDs do not merge
  merely because display paths look alike.
- Treat symlinks, junctions and other reparse points as explicit unsupported
  items; never descend or silently dereference them, including selected
  symlinks and an ancestor replaced by a symlink. A configured trusted source
  root may have an accepted canonical alias; that does not permit descendants
  to escape or change identity. Link-copy semantics are deferred.
- Stop at nested registered-source and filesystem/mount boundaries by
  default, with an explicit boundary item. An explicitly selected child
  source needs its own authorization. Existing containment permits mounts
  and internal links; it does not implement this stricter traversal policy.
  `st_dev` alone misses same-device bind mounts. If the platform cannot
  establish a required boundary, report `BoundaryUnknown`, do not pretend it
  stayed on the volume. Supporting cross-boundary traversal needs separate
  opt-in and tests.
- FIFOs, sockets and devices are `Other`, never opened for payload and never
  represented as zero-byte regular files. Cloud placeholders may require
  provider access to enumerate/hydrate later; blocking or unavailable
  providers are explicit errors, not empty directories.

## 7. Portable paths, identity and destination mapping

Persist locators as `(owner_device_uuid, serving_library_uuid, source_uuid,
source_relative_segments)`. Re-resolve the trusted source root on the owner;
do not persist its absolute path as authority or parse a Windows path on a
Linux receiver. A slug may be renamed. A source may move mounts without
changing UUID; detachment/re-attachment still needs binding revalidation.
Never substitute a different source at the old absolute path.

Segments preserve exact Unicode spelling, case and normalization. No
percent-decoding, slash-joining then reparsing, or lowercasing. Reject NUL,
empty elements, `.` and `..`, embedded `/` and `\\`, absolute/root/drive/UNC
forms, and platform-invalid prefixes before building a native path. Reuse
the existing file-target validation rules where applicable but add explicit
length/depth budgets and source-root handling.

Initial transfer interoperability is restricted to valid UTF-8 names that
can round-trip through the existing download target. Unix non-UTF-8 bytes,
Windows unpaired surrogates, and Unix names containing backslashes cannot
silently become replacement-character names. Emit a blocking name issue.
Display-only raw/base64 diagnostics must never become a locator. General
native-byte name transport requires a separately versioned design.

There are three different identities:

1. A future plan-item UUID is stable across planner restarts and identifies
   the intended copy and mapping. It is not filesystem identity.
2. A store record UUID is an optional catalog hint. `crates/store/src/file.rs`
   resolves identities using path/inode observations; browser arenas can
   assign missing UUIDs. Do not mint durable records just to enumerate and
   do not use a replica UUID as proof that the same live object exists.
3. A live object's optional platform/volume-qualified identity is an
   observation. Unix inode alone can be reused and aliases/hardlinks exist.
   Current `contain::Stat` exposes inode but not a full volume-qualified
   identity, and uses identity 0 on Windows. Native stronger file IDs need
   an internal extension and tests. Do not advertise the current value as
   a cross-platform restart-stable identity.

On restart, re-open the locator, compare kind and available object/root
binding and metadata, and fail or replan on mismatch. Do not chase a renamed
file by guessed inode or silently accept a file in place of a directory.
Hardlink paths remain separate destination items, not automatically deduped.
The minimum portable guarantee is a stable planned locator with explicit
weak-identity status, not stable physical-object identity across all reboots.
If strict object identity is requested but unavailable, return `Unsupported`.

Expected file metadata includes type, length, optional nanosecond mtime and
object hint. Directory length is not file bytes. Neither mtime/length nor
`infra::source_version::source_version` is a content identity. Equal metadata
can hide same-size replacement or restored timestamps.

Destination mapping is `selection.destination_prefix + suffix beneath the
selected root`, using segments, never the sender's absolute prefix. Validate
every component on the destination platform before marking a plan ready.
Detect file/directory conflicts and collisions across all selected roots,
including existing destination entries, according to that volume's actual
case and normalization behavior. A Unicode lowercase function alone is not
a portable collision detector. When destination semantics cannot be
established, use a conservative rejection policy rather than merge names.

Preserve NFC/NFD distinctions on the wire. Flag destination equivalences
without rewriting source identity. Windows device names, alternate data
stream colons, forbidden characters, trailing dots/spaces, component/path
length limits, and case aliases need explicit conflicts. Do not auto-sanitize,
overwrite, or normalize to resolve them. The first planner should reject
collisions for review; an explicit reversible rename policy can be designed
later. Existing path containment must also apply at destination creation;
a safe relative name alone does not prevent a destination symlink race.

## 8. Consistency and source changes

Contract: live, best-effort membership observed across a time interval, not
a snapshot. Opening a directory proves it existed at open; stat describes
the entry then observed. A held directory handle does not freeze its
contents or its later position in the namespace.

| change | required behavior and limitation |
|---|---|
| Added | May be seen if encountered by a live iterator; may be missed if added after it passed or after EOF. A plan does not automatically absorb later additions. |
| Removed | A failed child stat is `GoneDuringRead`; failure on descent invalidates that subtree. A later transfer reports missing, never successful empty content. |
| Renamed | May be observed under the old name, new name, both or neither. Deduplicate repeated locators, but do not infer a move from inode alone. A renamed planned path needs revalidation/replanning. |
| Modified | Compare observed metadata when binding a file manifest. Normal changes invalidate the observation. Same-metadata changes are not excluded by enumeration. |
| Directory replaced or moved | Check held-handle/root binding and, where available, directory identity/change indicators. Reopen validates the current namespace; mismatch fails the directory. Rename into another directory must not enable traversal outside the grant. |
| Permission error or disappearing subtree | Mark incomplete with a typed issue. Retry explicitly with bounds or record an approved exclusion later. Never declare the whole selection complete on a partial read. |

A mutation indicator changing during a directory session should produce
`SourceChanged` and invalidate that directory's planning attempt. Unchanged
directory mtime/object hints are not proof of no mutation, especially across
filesystems. A continuously changing directory can exhaust bounded retries;
return a legible failure instead of looping forever. Previously persisted
rows from an invalidated attempt cannot count toward successful completion.

Existing source generations cannot supply a filesystem planning boundary:

- Volume snapshot generation is derived from the artifact's size/mtime
  (`byterange.rs:764-795`), with a dirty arena flag.
- Nested-source generation folds `sd_store::Revision { store_id, value }`.
  `crates/store/src/revision.rs` advances tracked committed database changes,
  including assertions/facets, not every OS filesystem change synchronously.
- `VACUUM INTO` provides a consistent database read transaction
  (`byterange.rs:639-670`); that consistency is about catalog rows, not
  source filesystem bytes, recursive membership, or external writers.
- Watcher/reconcile delays, pending walks and detached catalogs remain.
  Equal generations before/after traversal are not a snapshot proof.

Keep catalog revision only as a diagnostic hint. Do not flush/reindex or
freeze the source merely to claim a snapshot. A true snapshot requires an
explicit backend snapshot capability with retained identity and lifetime;
no portable capability is established here.

Planning must state its content boundary too. Enumeration does not hash
files. Later manifest binding seals the file's then-current digest and
download/1 preserves that bound-content integrity through resume and commit.
It does not establish that those were the bytes at selection time. If
exact-content-at-plan time is required, a future sealing stage must bind and
persist each manifest before plan readiness; without a filesystem snapshot
even those per-file manifests are not a single tree snapshot. Do not remove
the Phase 1.1 verification or recovery checks to reduce this cost.

## 9. Platform considerations

Linux has `openat2` containment and the fallback handle walk. The current
`Directory` uses `fdopendir`/`readdir` and `stat` relative to its handle.
A future iterator must own its stream, preserve error-vs-EOF distinctions,
and avoid sharing an enumeration offset across concurrent cursors.

macOS uses the handle walk plus a macOS-only `F_GETPATH` check. iOS shares
some Unix code but is not covered by that macOS-only final-path branch.
Security-scoped access, sandbox entitlement, provider stalls, suspension,
and cursor expiry need native validation. No background enumeration lifetime
or availability guarantee follows from daemon behavior on Linux. Resumption
must reauthorize and restart expired directory attempts.

Windows `Directory` holds a directory handle and enumerates the final path;
its implementation assumes that handle prevents rename/replacement.
`stat` uses `symlink_metadata`. Reparse points, junctions, case aliases,
share modes, long paths, final-path spelling and volume/file identity must be
tested natively before claiming race-resistant enumeration parity. The
current `names()` still allocates the whole directory on Windows too.
Fail unsupported strict policies explicitly; do not fall back to path-only
enumeration when containment or boundary enforcement is unavailable.

## 10. Relevant history and existing PRs

Read-only GitHub metadata was checked during this phase. These changes
explain why a second listing/security stack is unnecessary:

- `960febb2b`: device-targeted CLI operations and remote-ops transport.
- `087199fc6`, `5f1fdd287`: store revisions and nested-source database
  replicas. They version the artifact, not a filesystem snapshot.
- [#3109](https://github.com/spacedriveapp/spacedrive/pull/3109),
  `10dbc18d0`: resumable replica artifacts, pacing and progress.
- [#3298](https://github.com/spacedriveapp/spacedrive/pull/3298),
  `185aa62d2`: handle-contained byterange reads.
- [#3311](https://github.com/spacedriveapp/spacedrive/pull/3311),
  `89cba5837`: reuse of that containment for authorized agent listing and
  stat, with Linux race tests. Its PR explicitly notes Windows listing was
  type-checked, not run.
- [#3356](https://github.com/spacedriveapp/spacedrive/pull/3356),
  `79c7010ec`: peer policy, guarded operations and caller/audit attribution.
  Its stated remaining scope includes ordinary operations under pairing trust.
- [#3362](https://github.com/spacedriveapp/spacedrive/pull/3362),
  `5e747920c`: registered-client admission, which must not be bypassed.
- [#3442](https://github.com/spacedriveapp/spacedrive/pull/3442) remains open
  on `fix/peer-copy-job-lifecycle` at `cc9ab4ccea537f1f03d01baaf0a18a506eaade83`
  when checked. It concerns lifecycle truth, not an authoritative tree API.
  Neither the PR nor its branch was changed.

Searches for remote-directory, peer-mount and recursive-download work did not
establish a competing implementation satisfying this contract. Search results
are not proof that no unpublished work exists. This investigation neither
fetches/rebases upstream nor claims remote `main` equals the checkout.
`docs/core/design/shares-and-remote-libraries.md` is explicitly a historical
pre-implementation design; its proposed recipient-specific shares and
deferred-Iroh language must not be mistaken for current deployed behavior.

## 11. Proposed regression and acceptance cases

No tests were added or run against production code in this documentation-only
phase. A future implementation should cover:

1. Live empty directory, nonexistent path, regular file used as directory,
   permission-denied directory, detached/locked source, missing/corrupt
   replica, and paused replication. Only live successful EOF means empty.
2. A stale replica missing newly created files; live enumeration sees the
   owner while ordinary browsing remains unchanged. Explicit remote execution
   of the old query must not be used as an authority fallback.
3. Multiple nested levels, empty subdirectories, zero-byte files, hidden files
   and package internals. Type and traversal status survive paging.
4. Unpaired peer, revoked pairing on a reused connection, invalid/expired/
   revoked/retired grant, wrong library/source and a valid token for a
   narrower subtree. Verify audit caller and fail-closed audit errors.
5. Absolute, drive-relative, UNC, traversal, NUL, empty/interior separators,
   overlong/deep paths and malicious cursor tokens. Refused before access;
   no outside names or paths leak in errors.
6. Directory swapped to an outside or inside symlink after authorization,
   ancestor rename races, selected symlinks, dangling links and loops.
   Junctions/reparse points and trusted root aliases on native Windows;
   firmlinks on macOS. No silent link traversal.
7. Unmount leaving an empty mountpoint, replacement medium at the same path,
   root relocation, nested sources, bind mounts and unknown boundary
   capability. Reauthorize the actual source, not a surviving directory.
8. NFC/NFD, non-Latin and emoji names, mixed case, Unix invalid UTF-8,
   Windows surrogate/name limits and Unix backslash names. Lossy conversion
   must never produce a transfer locator.
9. Huge fanout, deep trees, large root batches, hostile lengths and a slow
   consumer. Assert page/worker/descriptor budgets and no full-directory or
   full-tree allocation. Cancel, Close, timeout, idle expiry and quota limits.
10. Lost replies, duplicate Next requests, concurrent Next, reused tokens
    from another peer/grant, server restart and client restart. Replay only
    the bounded last page; no skipped page after retry.
11. Add/remove/rename/replace while paging; failed stats are explicit.
    Changing attempts do not become completed plans. Continuous churn
    terminates after bounded retries; no snapshot claim.
12. Multiple/overlapping roots with equal and unequal mappings, duplicate
    hardlink paths, file/directory conflicts and destination case/normalization/
    reserved-name collisions. No accidental merge, overwrite or double copy.
13. Old peer without the method or required capabilities returns unsupported.
    Single-file Phase 1.1/1.2.0a behavior, checkpoint ownership, mandatory
    hashes, cancellation and atomic publication remain unchanged.

## 12. Exact recommended Phase 1.2.3 scope and open gates

Phase 1.2.3 should implement persisted transfer planning, not transfers:

1. First obtain explicit review for the live-listing prerequisite above.
   Reuse grant enforcement and the contained-directory core. If that
   prerequisite cannot be included as a separately reviewable read-only
   slice, build against a contract fixture and leave live remote planning
   blocked. Do not substitute replicas to make the planner appear complete.
2. Persist bounded page consumption, selection IDs/mappings, explicit
   directory and file observations, errors/exclusions and a pending-directory
   queue. Use the repository's durable source/assertion ownership rules.
   Choose the actual storage/schema in that phase, not in this document.
   Store grant references, never raw tokens.
3. Define plan states such as enumerating, incomplete, conflicted, ready and
   cancelled. Ready requires successful EOF for every included directory,
   resolved name/mapping conflicts and explicit exclusions. It means observed
   membership, not a tree snapshot or manifest-sealed content unless a
   separate sealing contract is approved.
4. On restart, reauthorize and restart unfinished/expired directory attempts.
   Make repeated page insertion idempotent, distinguish invalidated attempt
   rows from accepted observations, and keep totals unknown until complete.
5. Add planner and read-only enumeration acceptance tests. Do not dispatch
   file copy jobs, create destination directories/files, alter file-transfer
   checkpoints, weaken integrity, or implement recursive execution.

Review gates still open:

- Owner-issued bearer grant provisioning for paired-device planning has no
  automatic recipient-bound grant flow today. The safe initial choice is an
  explicitly supplied existing owner-issued read grant; no implicit grant.
- The bounded native iterator, no-descendant-symlink traversal and reliable
  mount/root-binding checks are internal extensions, not current helper
  guarantees. Windows and iOS parity need native evidence.
- Decide whether future product semantics need metadata-observed membership
  or individually manifest-sealed content before plan readiness. Neither
  yields snapshot consistency without a backend snapshot.
- Grant-scoped future payload execution needs server-side authorization
  compatible with the byte plane. A scoped planner is not a repair for the
  broader paired-peer trust model. No recursive executor should ship with a
  claim of end-to-end grant confinement until this is resolved.

Stop here. No Phase 1.2.3 implementation is included.

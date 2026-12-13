# Phase 1.2.2a: Authoritative remote directory enumeration

Implementation and validation register. This phase does not execute downloads
or persist transfer plans.

## Architecture

`query:agent.enumerate_directory` is a registered library query carried by the
existing remote-ops protocol. It receives `Caller::Peer` from the authenticated
Iroh connection, not an identity supplied in its payload. The remote dispatcher
requires an explicit library envelope for this query; the payload must name
that same serving library.

The owner creates a read grant using the existing local `grants.create`
operation. Its returned bearer token, not its grant UUID, authorizes listing.
Peers remain unable to mint grants. The operation verifies the token in the
named library, calls the existing audited authorization decision, checks the
grant's source UUID and locally issued grant row, and requires a currently
attached filesystem source registered in that library. It rechecks the grant,
peer trust and source registration before releasing a page. Close releases
resources without requiring a still-live grant, but needs a cursor MAC bound
to the authenticated caller.

The iterator reads the live filesystem. It never queries the browser's arena,
source-record membership, replica artifact, hidden-space lens or plan overlay.
The browser query and download/1 are unchanged.

## Production changes

- `core/src/common/contain/enumeration.rs`: bounded strict native iterator and
  mount-qualified bindings, with a fail-closed shared interface.
- `core/src/common/contain.rs`: the additive `Directory::strict_iterator`
  entry point. Existing `names()`, open and stat behavior is unchanged.
- `core/src/ops/agent_enumeration.rs`: operation, response types, authorization,
  cursor manager, bounded page builder and optional peer-call helper.
- `core/src/context.rs`: per-context ephemeral enumeration manager.
- `core/src/ops/mod.rs`: module registration.
- `core/src/ops/grants/authorize.rs` and `mod.rs`: an internal named-library
  entry point to the existing authorization/audit decision, returning its
  audit receipt. No separate grant model or schema.
- `core/src/service/network/protocol/remote_ops.rs`: explicit peer-read
  classification, required library envelope, reply concurrency/size/deadline
  limits for this operation. No new ALPN or protocol enum variant.
- Generated TypeScript types expose the backend operation when regenerated;
  there are no frontend UI changes.

## Actual request and response

All requests name `serving_library_id`, `source_id`, `token` and `command`.
The token is redacted from Rust Debug output and is never stored in a cursor
or persisted. A missing token is treated as an unusable credential.

```json
{
  "serving_library_id": "<owner library UUID>",
  "source_id": "<registered source UUID>",
  "token": "<owner-issued bearer token>",
  "command": {"kind": "open", "source_relative_segments": ["photos"]}
}
```

Subsequent commands are
`{"kind":"next","cursor":"<opaque>","page_number":1}` and
`{"kind":"close","cursor":"<opaque>"}` with the same envelope. Open returns
page zero. Next with the last delivered page number replays that page.
Next with the following page number advances. Other page numbers are refused.

The output is a tagged object:

- `kind: "page"` carries `version`, `source_device_id`, serving library and
  source IDs, exact source-relative directory segments, `directory_binding`,
  `entries`, `cursor`, `page_number`, `end_of_directory`, `incomplete`, and
  `consistency: "LiveNonSnapshot"`.
- Observed entries carry `result: "observed"`, exact `name`, `entry_type`
  (`File`, `Directory`, `Symlink`, `Other`), `size`, signed mtime seconds and
  nanoseconds, `object_hint`, and `traversal`.
- Issues carry `result: "issue"`, an optional exact name and a typed code.
  Invalid encodings never become replacement-character transfer names.
  Valid UTF-8 names that cannot become portable locators retain their exact
  name on an `UnsupportedName` issue, not an observed transferable entry.
- `kind: "closed"` is an idempotent close acknowledgment.
- `kind: "error"` carries a typed code, not a successful empty listing.
  Peer transport/unavailability failures remain transport errors.

The traversal policy is fixed, not client-configurable: do not follow
descendant links and do not cross filesystem or nested-source boundaries.
Entries explicitly report `SymlinkBlocked`, `FilesystemBoundary`,
`NestedSourceBoundary`, or an unsupported boundary observation. Unsupported
native capability refuses strict enumeration. Empty directories return an
empty page with successful `end_of_directory: true`. A full page ending
exactly on its cap may require one more request to observe EOF.

## Cursor lifecycle and bounds

The manager is owned by `CoreContext`, not a process-global replica cache.
An epoch plus random cursor UUID and keyed MAC binds the token to the
authenticated peer, serving library and source. Its session binds the grant,
root, directory, native identity and fixed traversal policy.

- At most 256 entries and 512 KiB encoded response per page.
- At most 128 source-relative segments and 32 KiB of segment UTF-8 bytes.
- At most 64 KiB request, with an additional bearer-token length bound.
  This is an operation-input limit after decoding; existing remote-ops
  framing still admits at most 16 MiB before the operation is known.
- At most four directory sessions per peer and 64 per daemon.
- At most four outstanding authorization/filesystem workers per context.
- One outstanding operation per cursor. Concurrent Next returns `Busy`,
  rather than consuming two batches.
- Only the last bounded page and at most one overflow entry are retained.
- Idle cursors expire after 60 seconds and are reaped on a one-second sweep
  or admission. Active workers keep their slots; they are not silently evicted.
- A new context/daemon epoch returns `CursorExpired` for old cursors.
- A call has a 30-second deadline. Dropping or timing out its query signals
  cancellation; worker permits remain owned until blocked work actually exits.
  Close can signal a busy cursor without waiting for a filesystem-worker slot.
  Cancellation cannot interrupt a blocked kernel call. Its worker and session
  remain accounted for until that call returns.
- The peer transport allows eight outstanding non-Close enumeration replies,
  caps the encoded peer response, and bounds reply writes to 30 seconds.

Open failure, invalidation, cancellation or authorization failure closes the
affected session. Errors on unrelated malformed cursor tokens cannot evict
another cursor. Successful EOF retains the replay until Close or expiry.
Credential revocation invalidates the next page, including replay; it does
not recall names already delivered.

## Containment and consistency

The strict Linux backend requires `openat2` with `RESOLVE_BENEATH`,
`RESOLVE_NO_SYMLINKS`, `RESOLVE_NO_MAGICLINKS`, and `RESOLVE_NO_XDEV`.
It does not fall back to a weaker path-based walk. `statx` must provide
mount ID, inode, type, mtime and ctime information. Mount IDs detect
same-device mount boundaries that an inode/device pair alone misses.

The iterator owns its root and directory descriptors plus `DIR*`, closes them
through RAII, and reads one name at a time with `readdir`. EOF and errors are
separate outcomes. Children are described through the held directory with
`O_PATH | O_NOFOLLOW`; special files are not opened for payload. Neither raw
handles nor native directory cookies are transmitted.

Before/after page construction and before returning the page, the namespace
is reopened through the trusted source root and compared with the held
mount/inode identity and directory change indicators. Source attachment and
registration are rechecked too. A changed root, changed directory, replaced
mount, newly traversed link or crossed boundary does not become an empty page.

These are live observations, not an atomic filesystem snapshot or an
authorization lock over external filesystem writers. Changes can race the
last check or happen and be restored between checks. File contents are not
hashed. Object hints are observations, not permanent IDs or promises that
inode reuse cannot occur across later sessions.

The initial authority is the owner's registered current root and grant path.
Existing source and grant records do not store an immutable historical
filesystem-object identity. Replacement before the initial observation cannot
be distinguished from the owner's current path binding using those records.
Within a session, held descriptors and mount/inode comparisons detect
same-path replacement. Persistent planning must not claim stronger
historical identity from this API.

## Platform support

Strict enumeration is implemented for Linux with the required kernel
capabilities. macOS, iOS and Windows retain the same Rust API but return
`Unsupported` for strict native iteration. Their existing browser and
grant-read helpers keep their previous implementations.

No native Windows or iOS correctness claim follows from Linux results.
Native no-link traversal, mount/root identity, rename races, provider stalls,
sandbox access and descriptor lifetime must be validated before enabling
those backends.

## Validation

Validation ran on Linux/WSL2 with the existing Cargo target directory and
locked, offline dependencies. Only `x86_64-unknown-linux-gnu` is installed.

- `cargo build --locked --offline --bin sd-daemon --bin sd-cli --bin
  generate_typescript_types` passed.
- `target/debug/generate_typescript_types` passed. The generated diff adds
  enumeration types and its Wire method only.
- `cargo clippy -p sd-core --lib --locked --offline` passed with existing
  repository warnings and no diagnostics in the new enumeration modules.
- `cargo fmt --all`, `git diff --check` and the demonstration's Python syntax
  check passed.

The new native unit tests cover bounded iteration over 1,027 names, exact
Unicode and invalid native bytes, explicit EOF, empty/missing/non-directory
targets, link rejection, parent swaps, same-path replacement and the `/proc`
mount boundary. Cursor tests cover MAC scope and epoch, idle expiry,
busy-operation accounting, concurrent Next, Close under worker pressure,
cancellation and encoded-page overflow retention.

`core/tests/agent_enumeration_test.rs` exercises live multi-page reads through
the remote dispatcher, replay, peer-attributed audit, revocation, credentials,
source/library scope, subtree grants, expiry, detach, quotas, invalid names,
nested-source and link boundaries, and source replacement.

The real two-node demonstration passed using debug binaries:
`python3 development/two_node_enumeration_validation.py`. Credential-free
results are in `development/phase1_2_2a_demo.json`.

- Two isolated daemons paired through the existing network stack.
- The owner locally issued an actual read bearer token through `grants.create`.
  The script kept it in memory and sent it through authenticated local RPC,
  never through CLI arguments or an evidence file.
- Live enumeration returned 603 exact names and types in pages of
  `[256, 256, 91]`, including a hidden Unicode name. Nested and empty directory
  reads passed, as did byte-equivalent last-page replay.
- Revoking the grant made a subsequent replay return `Unauthorized`.
- A separately populated browser replica stayed at one entry before and
  after enumeration while its replication was paused.
- The script found no bearer token in its daemon logs. It dispatched no copy
  operation and created no transfer destination.

The demonstration initially failed in setup, before enumeration: the inherited
CLI readiness probe timed out, and the direct RPC replacement needed `null`
for the unit-input status query. The final script owns startup cleanup and uses
the correct status input. These failures did not bypass authorization.

The full scoped regression run passed: 987 library tests and 57 top-level
integration tests, with 11 existing ignored tests. Pairing and restart
orchestrators also ran their child scenarios successfully. Suites:

```text
cargo test -p sd-core --locked --offline --lib \
  --test agent_enumeration_test --test agent_containment_test \
  --test agent_grants_acceptance_test --test agent_audit_test \
  --test peer_policy_test --test rpc_security_test --test device_pairing_test \
  --test resumable_download_test --test copy_false_success_test \
  --test copy_progress_test --test file_copy_pull_test \
  --test file_transfer_with_restart_test --test job_shutdown_test
```

The last exact-name issue adjustment passed revalidation: 987 library tests
and five enumeration integration tests, followed sequentially by Clippy,
binary rebuild, type generation and the repeated two-node demonstration.
Keep future Cargo validation
sequential: regression tests first, Clippy afterward, reuse incremental
artifacts, and do not overlap checks or builds for the same package.

One default-parallel final library run hit the existing
`service::external_tools::tests::bounded_runner_captures_stdout_without_a_shell`
one-second `printf` timeout. Its other 986 tests passed, including all
enumeration tests. The final library and enumeration run passed with
`-- --test-threads=4` to reduce contention, without changing that timeout.

The Phase 1.2.1 measurement files, `Cargo.lock`, browser directory listing,
individual-file download implementation and download/1 protocol remain
unchanged. No persistent plan, recursive transfer or Phase 1.2.3 work was started.

## Remaining planning blockers

No persistent plan, destination mapping, recursive executor, transfer schema,
checkpoint migration or change to download/1 is included. Persistent planning
still needs durable attempt/page deduplication, explicit conflict/exclusion
policy and destination name validation. Expired cursors restart a directory
attempt; they are not durable planning checkpoints.

Scoped enumeration does not make download/1 grant-scoped. Server-side
grant authorization for a future payload executor remains a separate gate.
Do not infer tree snapshot consistency, content-at-selection identity, or
native-platform support from this listing capability.

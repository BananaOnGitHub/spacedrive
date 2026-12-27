# Phase 1.2.3b1-R2.0: Upstream synchronization and branch audit

## State

Fork `main` mirrors upstream `main` at `4c2d8349c20cdb85e576e515235b4de1508a0a80`.
The sanitized integration branch `publish/integrate/phase1-2-3b1-upstream`
merged that exact upstream commit without rebasing, rewriting published history,
deleting branches, or force-pushing. All R2.0 baseline validation checks pass.

| Item | Value |
| --- | --- |
| Pinned upstream `main` SHA | `4c2d8349c20cdb85e576e515235b4de1508a0a80` |
| Previous `origin/main` SHA | `8d732054e89a7db61c9bbb2e56bf37273eaa88d3` (0 ahead, 89 behind) |
| Synchronized `main` / `origin/main` SHA | `4c2d8349c20cdb85e576e515235b4de1508a0a80` (fast-forward only) |
| Starting integration SHA | `9c8526ea822882364a3f2bd85307f42c38729f4a` (`origin/integrate/phase1-2-3b1-upstream`) |
| Divergence before R2.0 merge | 25 ahead, 12 behind `upstream/main` |
| Integration merge commit | `63eb9fb2ea81e14fe83aa8890dfe009b32d514c2` |
| Merge parents | `9c8526ea822882364a3f2bd85307f42c38729f4a`, `4c2d8349c20cdb85e576e515235b4de1508a0a80` |
| Remote integration branch | `origin/integrate/phase1-2-3b1-upstream` (updated by non-force push with this handoff) |
| PR #3442 | Unchanged (`cc9ab4ccea537f1f03d01baaf0a18a506eaade83`, `CONFLICTING`/`DIRTY`) |

No new transfer functionality was added. No authorization rules were weakened.
No branches were deleted.

## 1. Branch audit

All ahead/behind counts and merge bases below are computed against pinned
`upstream/main` (`4c2d8349c`).

### Fork and local branches

| Branch | Local SHA | Remote (`origin`) SHA | Ahead / behind `upstream/main` | Merge base | Unique commits / purpose | Status and PR | Unsanitized / unpublished | Disposition |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `main` | `4c2d8349c` (was `8d732054e`) | `4c2d8349c` (was `8d732054e`) | 0 / 0 (was 0 / 89) | `4c2d8349c` | Clean upstream mirror; zero unique fork commits | Fast-forwarded and published | No | Active (mirror) |
| `publish/integrate/phase1-2-3b1-upstream` | `63eb9fb2e` + R2.0 docs commit (was `9c8526ea8`) | `9c8526ea8` before R2.0 push | 26 / 0 at merge (was 25 / 12) | `4c2d8349c` (was `0f01b6006`) | Sanitized Phase 0 through 1.2.3b1-R1a plus R2.0 merge of `4c2d8349c` | Published on `origin/integrate/phase1-2-3b1-upstream` | Sanitized; published | Active (canonical baseline) |
| `origin/feat/phase1-2-recursive-downloads` (`publish/feat/phase1-2-recursive-downloads`) | `dd7371b63` | `dd7371b63` | 22 / 89 | `8d732054e` | Sanitized pre-R1 Phase 0 through 1.2.3b1 history; ancestor of `publish/integrate/phase1-2-3b1-upstream` | Published; integrated into `origin/integrate/phase1-2-3b1-upstream` | Sanitized; published | Historical backup |
| `fix/peer-copy-job-lifecycle` | `cc9ab4cce` | `cc9ab4cce` | 2 / 89 | `8d732054e` | `c5ec1233e` (fix) and `cc9ab4cce` (tests) for interrupted peer copy false-success | Open upstream PR #3442 (`CONFLICTING`/`DIRTY`, zero checks run) | Already public on PR #3442 | Upstream contribution |
| `feat/phase1-1-resumable-downloads` | `f7965c9b0` | none | 10 / 89 | `8d732054e` | Phase 0 through 1.1 resumable downloads; ancestor of `feat/phase1-2-recursive-downloads` | Superseded by 1.2.x; local only | Contains original pre-R1a history; unpublished | Retirement candidate |
| `feat/phase1-2-recursive-downloads` (local) | `3a4e94725` | differs from `origin` (`dd7371b63`) | 22 / 89 | `8d732054e` | Original unsanitized Phase 0 through 1.2.3b1 history; tree differs from `dd7371b63` only in 12 redacted doc/JSON files | Replaced by sanitized `dd7371b63` | **Unsanitized history; never publish** | Historical backup / retirement candidate |
| `integrate/phase1-2-3b1-upstream` (local) | `0978260e9` | differs from `origin` (`9c8526ea8`) | 24 / 12 | `0f01b6006` | Original unsanitized R1 merge (`0d90429ec`) + R1 handoff; tree differs from `9c8526ea8` only in 13 redacted doc/JSON files | Replaced by sanitized `9c8526ea8` | **Unsanitized history; never publish** | Historical backup / retirement candidate |

Notes on local hygiene:

- `development/RECONCILIATION_2026_12_25.md` remains untracked and contains
  local paths. Do not commit or publish it without redaction.
- `.git/r1a-sha-map.json` remains local inside `.git/`.
- Git records a prunable worktree entry for `fix/peer-copy-job-lifecycle` whose
  temporary directory no longer exists. Its branch is safe on `origin`. It was
  not pruned during R2.0.
- Fork has zero open pull requests on `BananaOnGitHub/spacedrive`.

### Other `origin` mirror branches

Thirteen branches on `origin` point to the exact same commit SHAs as their
`upstream` counterparts:

- `capy/activity-feed` (`5cabbbc42`)
- `ci/move-from-blacksmith-to-github-hosted` (`33c7c7f9f`)
- `ci/publish-core-types` (`83242d9eb`)
- `pr-3037` (`b64b30a2a`)
- `react-split-assets` (`ef4f8b7b1`)
- `react-split-drop-swift-client` (`7257f5181`)
- `react-split-native-bundle` (`b6b4ee6d6`)
- `release/beta.1` (`a219e7495`)
- `sources` (`10dbc18d0`)
- `spacedrive-fumadocs` (`c471b5a3d`)
- `split/remove-react` (`6866f28be`)
- `v1` (`e6951ade1`)
- `v2` (`e44261d42`)

One mirror branch diverged because upstream force-updated it:

- `origin/previews` (`e5e6af8f3`) vs `upstream/previews` (`83a1f84e0`):
  1 behind, 1 ahead. No fork work is on `origin/previews`.

All 14 mirror branches carry no fork work and can be ignored or later pruned
from the fork once approved.

## 2. Recommended branch structure

Keep the fork to four clear roles:

1. `main` tracking `origin/main`: clean mirror of `upstream/main`.
2. `publish/integrate/phase1-2-3b1-upstream` tracking
   `origin/integrate/phase1-2-3b1-upstream`: single active integration baseline
   for R2.1 and subsequent phases.
3. `fix/peer-copy-job-lifecycle` tracking `origin/fix/peer-copy-job-lifecycle`:
   isolated PR #3442 branch until upstream resolves it.
4. `origin/feat/phase1-2-recursive-downloads` (`dd7371b63`): frozen historical
   snapshot of pre-merge Phase 1.2.3b1.

Later cleanup (requires explicit owner approval; not performed in R2.0):

- Retire local `feat/phase1-1-resumable-downloads` (`f7965c9b0`), which is an
  ancestor of `feat/phase1-2-recursive-downloads`.
- Archive locally (or retire) unsanitized local branches
  `feat/phase1-2-recursive-downloads` (`3a4e94725`) and
  `integrate/phase1-2-3b1-upstream` (`0978260e9`) so they cannot be pushed
  accidentally under a new name.
- Prune the stale worktree registration for `fix/peer-copy-job-lifecycle`.
- Optionally align `origin/previews` or drop unused upstream mirror branches.

## 3. Upstream changes and open PR review

### Commits merged (`0f01b6006..4c2d8349c`)

12 commits, 49 files, +5,569 / -369. Zero file paths overlapped with the fork's
changes against `0f01b6006`.

| Area | Commits | Summary and fork relevance |
| --- | --- | --- |
| CI | `4c2d8349c` (#3542), `cc4982fa7` (#3532), `b9e715f97` (#3538) | Pins `oven-sh/setup-bun` to v2.2.0 SHA (GitHub releases download); adds `core/build.rs` trigger to `wire-drift.yml`; adds `dep-skew-test.sh` to `client-ci.yml`; widens Windows native thumbs CI triggers. No conflict with fork CI plans. |
| Indexing and listing | `7275a5ca1` (#3535), `f68a0573e` (#3536), `937157f5b` (#3540) | Adds `FileNode.children_stamp` for per-directory listing order cache invalidation (size stays 80 bytes). Recounts lost rows on hydrate, unifies undated/pre-1970 sort rank (`PackedMetadata` uses 1s marker, presented as `None`), bumps `files.directory_listing` cursor v2 to v3 with 16-hex blake3 path binding. Bounds `stored_time` in `fill_arena_from_store` so extreme values never panic on Windows `SystemTime`. No change to `agent.enumerate_directory` or wire schema. |
| Caching (`pvcache`) | `c9f144c06` (#3533), `a5cc1d70f` (#3534), `02a3c5e4f` (#3539) | Adds release fence after seqlock odd bump; replaces reinit with `<path>.reinit-<uuid>` fsync + rename under `<path>.lock`; mmap reader re-checks file identity once/sec and swaps replacement atomically; native thumbs switches to positioned-read reader. Adds `windows-sys 0.52.0` (already in root lock) under Windows target deps of `crates/pvcache`. Does not touch peer transfer `.sdpart` staging, `crates/store`, or `library.db`. |
| Hygiene and docs | `2bdea0f17` (#3529), `3bbe1fbdb` (#3531), `6d583ebf2` (#3530) | Fixes macOS `Icon` rule in `.gitignore`; cleans up `scripts/bench-listing`; fixes broken `docs/native` reference tables. |

### Wire, dependency, and security review

- **Wire contracts**: No new registered ops, no changed op signatures, and no
  TypeScript schema change. Generated `types.ts` matches byte-for-byte.
- **Dependencies**: Only `crates/pvcache/Cargo.toml` gained a target-gated
  `windows-sys 0.52.0` dependency already present in `Cargo.lock`;
  `apps/native/crates/thumbs/Cargo.toml` moved `sd-pvcache` to
  `dev-dependencies`.
- **Transfer and security boundaries**: A diff scan across
  `0f01b6006..4c2d8349c -- core/src/` found zero hits for `register_`, `ALPN`,
  `download`, `grant`, `data_access`, `peer_policy`, `LegacyTrusted`,
  `GrantOnly`, `sdpart`, `transfer_plan`, or `PeerDataAccess`.
- **Storage**: `crates/store` and `core/src/infra/db/migration/` are untouched.

### Relevant open upstream PRs

| PR | State | Overlap / impact on fork |
| --- | --- | --- |
| #3442 | Open, `CONFLICTING`/`DIRTY`, 0 checks run | Our peer copy job lifecycle PR (`cc9ab4cce`). Unchanged in R2.0. Still needed upstream (`failed_copies` and `Conflict` handling plus job executor/progress guards remain absent on `upstream/main`). |
| #3543 | Draft, `MERGEABLE` (`task/sd-186/...`) | Touches `core/src/service/mounts/peer.rs`, `crates/store/src/lib.rs`, and `crates/store/src/tags.rs`, all modified on the fork. Expect conflicts when it merges upstream. |
| #3544 | Draft, `MERGEABLE` (`task/sd-193/...`) | Touches `PROJECT_STATUS.md`. Minor future conflict. |
| #3541 | Draft, `MERGEABLE` (`task/sd-182/...`) | Touches `indexing/{store,types,volume_index}.rs`, `directory_listing.rs`, `domain/file.rs`. No direct fork file overlap. |
| #3537 | Draft, `MERGEABLE` (`task/sd-178/...`) | Touches `indexing/{job,arena,volume_index,volume_index/adopt}.rs`, `directory_listing.rs`. No direct fork file overlap. |
| #3508 | Draft, `CONFLICTING` (`task/sd-140/...`) | Earlier `pvcache` atomic reinit PR; overlaps conceptually with landed #3534/#3539. |
| #3467 | Draft, `CONFLICTING` (`task/sd-40/...`) | Touches `packages/ts-client/src/generated/types.ts` and `xtask/src/test_core.rs`. Expect minor overlap if merged. |
| #3083 | Open, `CONFLICTING` (`fix/job-resume-task`) | Touches `core/src/infra/job/{executor,manager}.rs`, modified by the fork's copy lifecycle fixes. |

No unapproved upstream draft PR was merged.

## 4. Integration decisions and conflicts

- Started from the sanitized, published branch
  `origin/integrate/phase1-2-3b1-upstream` (`9c8526ea8`).
- Merged `4c2d8349c20cdb85e576e515235b4de1508a0a80` with `git merge --no-ff`
  (`63eb9fb2ea81e14fe83aa8890dfe009b32d514c2`).
- Textual conflicts: none.
- Semantic conflicts: none.
- Published history was preserved without rebasing or rewriting commits.

## 5. Baseline validation results

Validated on Linux against merge commit
`63eb9fb2ea81e14fe83aa8890dfe009b32d514c2` using `--locked`.

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Pass |
| `cargo check --locked --all-targets -p sd-core -p sd-store -p sd-pvcache -p sd-task-system -p sd-cli -p sd-server -p xtask -p sd-mobile-core` | Pass (`sd-server` warns `bun not found on PATH`, builds without web UI) |
| `cargo test --locked -p sd-pvcache` | Pass: 17 unit (1 ignored child helper), 18 integration, 0 failed |
| `generate_typescript_types --out <tmp>` vs `packages/ts-client/src/generated/types.ts` | Byte-for-byte identical (154 operations: 50 core, 104 library; 128 queries: 40 core, 88 library; 256,068 chars) |
| `sd-core --lib` filtered to `ops::files`, `ops::indexing`, `infra::wire`, `infra::job`, `service::network`, `ops::agent_enumeration`, `ops::transfer_plans` | Pass: 484 passed, 0 failed, 2 ignored (see sandbox note below) |
| `agent_enumeration_test` | Pass: 6 passed, 0 failed |
| `copy_action_test` | Pass: 8 passed, 0 failed |
| `copy_false_success_test` | Pass: 12 passed, 0 failed |
| `file_copy_pull_test` | Pass: 2 passed, 2 ignored (child scenarios), 0 failed |
| `job_shutdown_test` | Pass: 2 passed, 0 failed |
| `native_wire_test` | Pass: 1 passed (23 filtered) and 24 passed, 0 failed |
| `peer_data_access_policy_test` | Pass: 20 passed, 0 failed |
| `peer_policy_test` | Pass: 4 passed, 0 failed |
| `resumable_download_test` | Pass: 16 passed, 0 failed |
| `rpc_encode_stall_test` | Pass: 1 passed, 0 failed |
| `rpc_security_test` | Pass: 5 passed, 0 failed |

### Environment notes (not merge regressions)

- Inside the read-only sandbox, `agent_enumeration_test` failed 3 tests with
  `Read-only file system (os error 30)`, and
  `ops::indexing::reconcile::tests::a_refused_empty_root_removes_nothing`
  panicked at `the source is anchored to a volume` (neither the fork nor the
  12 upstream commits touched `reconcile.rs`). Both passed on immediate rerun
  outside the sandbox.
- `sd-server` emitted a build warning because `bun` is not installed in this
  environment; `git status` confirmed no untracked output remained.

### Pre-existing issues and deferred items (not fixed in R2.0)

- Clippy under upstream CI flags (`--all-targets -- -D warnings`) was not rerun
  in R2.0; R1 recorded 10 pre-existing diagnostics in fork test files
  (`resumable_download_test.rs`, `peer_data_access_policy_test.rs`,
  `transfer_plan_test.rs`) and zero production diagnostics.
- `typescript_bridge_test` requires `bun` (4 `bun`-dependent cases failed in
  earlier phases).
- `xtask/src/test_core.rs` registers `peer_data_access_policy_test` but does
  not yet register `resumable_download_test`, `copy_false_success_test`,
  `transfer_plan_test`, or `agent_enumeration_test`.
- `development/two_node_resumable_validation.py`,
  `development/two_node_enumeration_validation.py`, and
  `development/transfer_benchmark.py` still lack explicit `LegacyTrusted`
  opt-in.
- Existing `copy_progress_test` counter overshoot noted in R1 remains open.

## 6. Known risks and starting baseline for R2.1

Open risks carried into subsequent phases:

1. **Incomplete full regression coverage (R2.1)**: full `sd-core --lib`,
   `sd-store`, `sd-task-system`, `copy_progress_test`, `file_move_test`,
   `transfer_plan_test`, `agent_containment_test`, `database_migration_test`,
   multi-process pairing/transfer/sync suites, workspace Clippy, and updated
   two-node scripts remain for R2.1.
2. **Vouched pairing gap (1.2.3b1-V)**: `auto_accept_vouched` defaults to
   `true`, allowing a `GrantOnly` peer to vouch a third device into the paired
   list without explicit owner approval.
3. **Grant-scoped payload authorization (1.2.3b2)**: `spacedrive/download/1`
   still authorizes by pairing rather than grant scope, blocking Phase 1.2.4.
4. **Upstream draft PR #3543**: touches `peer.rs`, `crates/store/src/lib.rs`,
   and `crates/store/src/tags.rs`; monitor for conflicts on the next sync.
5. **Cross-platform gates**: Windows and iOS native builds and runtime checks
   have not run for the fork phases.
6. **Unsanitized local branches**: keep `feat/phase1-2-recursive-downloads`,
   `integrate/phase1-2-3b1-upstream`, and untracked
   `development/RECONCILIATION_2026_12_25.md` unpublished.

### Exact starting baseline for R2.1

- Branch: `publish/integrate/phase1-2-3b1-upstream` (remote
  `origin/integrate/phase1-2-3b1-upstream`).
- Code commit (upstream merge): `63eb9fb2ea81e14fe83aa8890dfe009b32d514c2`.
- Upstream mirror commit (`main` / `origin/main` / `upstream/main`):
  `4c2d8349c20cdb85e576e515235b4de1508a0a80`.
- Start R2.1 from the tip of `origin/integrate/phase1-2-3b1-upstream` (which
  adds only this handoff document and `PROJECT_STATUS.md` update on top of
  `63eb9fb2e`).

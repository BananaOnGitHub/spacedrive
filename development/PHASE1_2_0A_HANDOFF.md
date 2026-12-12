# Phase 1.2.0a: Restart recovery window

Status: Linux fix validated. Native Windows and iOS validation has not been
performed.

## Finding

Resumed peer downloads could settle `failed` when the receiver restarted while
its peer was still undiscoverable. The failure predates the Phase 1.2.0
reconciliation.

`Core::new` loads libraries before it starts networking.
`resume_interrupted_jobs_after_load` dispatches the restored job during that
load. The job waits for `ctx.networking` to appear, but `wait_for_networking`
only checks that the Iroh endpoint exists. It does not wait for peer discovery
or the reconnect policy.

The initial download dial used one retry: a 5-second dial, a 2-second legacy
probe, then another 5-second dial. A restarted receiver that is the deferring
side of a pair schedules its first reconnect dial after `DEFER_GRACE`, 15
seconds. Peer discovery on the fresh endpoint took 6 to 12 seconds in the
validation runs. The download budget could therefore expire just before the
peer became reachable.

Evidence:

- Five pre-fix runs: two passed, three failed.
- Failed jobs `46d5ecc2-fc2a-4f56-a4d3-b838b5cc98af`,
  `6769f55a-4537-4720-bf08-a1a93d1869d6`, and
  `96ac6167-4755-43f6-8c25-b62d97d8b700` each settled `failed` about 12.2
  seconds after start with `connect timed out after 5s`, at progress
  0.0078125 (2,097,152 of 268,435,456 bytes).
- The failed jobs kept their `.sd-dl-*` partials and checkpoints.
- A passing run showed the first dial timing out, then the second dial
  succeeding as soon as discovery resolved.
- Branch `feat/phase1-1-resumable-downloads` at `2b2f21520` has the same
  constants and the same load-before-networking order. The failure is not a
  Phase 1.2.0 reconciliation regression.

## Correction

`core/src/ops/files/copy/resumable_download.rs` now retries transient initial
connections until one full reconnect first-dial window elapses:
`DEFER_GRACE + reconnect::CONNECT_TIMEOUT`, 45 seconds. Backoff starts at 200
ms, doubles, and never exceeds 2 seconds. Each attempt re-checks peer
authorization. Pause and cancellation interrupt both the dial and the backoff
wait. A successful connection resets the budget.

The checkpoint and partial remain untouched on recoverable failures. The job
fails only after the bounded window expires. Unsupported protocol and revoked
authorization still fail immediately. The wire protocol, legacy fallback,
staging ownership, and commit rules are unchanged.

The initial connect no longer consumes the transient-retry slots used by
manifest and stream recovery.

## Regression coverage

`t19_resumed_download_survives_delayed_peer_availability` in
`core/tests/resumable_download_test.rs` covers a receiver restart with an
existing 2 MiB partial, keeps the peer offline for 15 seconds (longer than the
old budget), then restores it. It asserts the job is not terminal while the
peer is away and that its checkpoint survives, then completes with a matching
BLAKE3 hash, no staging file, and a resumed offset of at least 2 MiB.

`t20_cancel_while_waiting_for_unavailable_peer` covers cancellation during the
wait. It restarts the receiver with an existing partial, lets the first dial
fail, cancels while the job is retrying, and asserts `Cancelled` with no
destination, staging file, or checkpoint.

## Validation

Five consecutive two-node restarts passed after the correction. Each killed the
receiver with 2,359,296 staged bytes, restarted it, and observed the original
job continue from verified offset 2,097,152:

| Run | Job | Resume offset | SHA-256 | New copy rows | Cancellation |
| --- | --- | --- | --- | --- | --- |
| 1 | `6fa554da-b035-4310-93c3-58a1709bdccb` | 2,097,152 | match | 1 | `ea467499-cf4d-46e6-ae16-ab6b0aea0472` cancelled, staging cleaned |
| 2 | `22236e3b-41a5-4063-b3fd-a2a9c90059db` | 2,097,152 | match | 1 | `d2fd2c8f-c907-462b-b9fd-5a1491791ed4` cancelled, staging cleaned |
| 3 | `d243a77f-e702-463c-9ea0-ca4c00f03c29` | 2,097,152 | match | 1 | `a273f719-e4b8-4a02-ad73-33d43451a0b6` cancelled, staging cleaned |
| 4 | `78eeccc3-2324-4f45-a7f4-09fe86b2af91` | 2,097,152 | match | 1 | `f488212b-2a56-42a8-9776-2099512b1f6b` cancelled, staging cleaned |
| 5 | `3366e2c3-a105-47c8-9578-7067506c3b24` | 2,097,152 | match | 1 | `4a0754ca-1c5a-4f0e-904b-f4a99bd75d78` cancelled, staging cleaned |

The source SHA-256 in every run was
`2dc98ee24cd73a576a2a70dac2715d7131c1399bb6238016bae9a4bb95177d7d`. Each
run left only `payload_large.bin` in the destination and removed its durable
staging checkpoint.

The final Linux suites passed:

- `cargo test -p sd-core --lib`: 979 passed, 3 ignored.
- `copy_false_success_test`: 11 passed.
- `copy_progress_test`: 1 passed.
- `file_copy_pull_test`: 1 passed, 2 ignored.
- `file_transfer_with_restart_test`: 2 passed, 4 ignored.
- `job_shutdown_test`: 2 passed.
- `resumable_download_test`: 16 passed, including both new regressions.

## Remaining work

Native Windows and iOS validation remains pending. Recursive downloads are out
of scope and Phase 1.2.1 has not started. PR #3442 and
`fix/peer-copy-job-lifecycle` were not modified.

# Phase 1.2.1: Linux peer download baseline

## Outcome and scope

Benchmark deliverables were committed as
`c9500468b` (`Record peer download performance baseline`). All seven intended
files, including the project register, are in that commit. The recorded
`git_dirty: true` describes collection before those benchmark files were
committed, not uncommitted production changes. The Phase 1.2.2 housekeeping
check found a clean working tree and no missing benchmark deliverables.
Recorded measurements are unchanged by this clarification.

The release-build baseline is complete for the workloads below. This is a
same-host Linux/WSL2 measurement, not a WAN, native Windows, or iOS prediction.
No production code, protocol, recursive transfer implementation, dependencies,
or lockfile changed. Phase 1.2.2 has not started. Phase 1.2.0a is commit
`cded604eabeb0b3255f4209b9923e70ecbd7a7f6`; its native Windows and iOS
validation remains open.

All 51 jobs completed and each destination matched its fixture's SHA-256. This
includes three receiver SIGKILL/restart runs of the same job near 50%. There
were 31 download/1 and 20 legacy-fallback samples. Results are in
`development/phase1_2_1_results.json`; the full median and range tables are in
`development/phase1_2_1_summary.md`. The JSON retains individual samples.

The original matrix asked for both checksum-on and checksum-off legacy pulls.
The current receiver's fallback passes `true` to `execute_pull_legacy_v1`
regardless of the request. The eight requested-checksum-off samples are
therefore **verified**, not unverified. Their labels were corrected after
collection and retained separately. No unverified comparison was measured.
The future harness only schedules verified legacy samples.

## Environment and reproduction

- Intel Core Ultra 7 270K Plus, 24 logical CPUs, 24,152 MiB RAM; Ubuntu
  26.04.1 under WSL2, Linux `6.18.58.1-microsoft-standard-WSL2`.
- Source, destination, and daemon databases were on `/dev/sdd`, ext4
  `data=ordered`. Both nodes shared the host, filesystem, CPU, and page cache.
  Background daemon work and other host activity were not controlled.
- Current daemon and CLI were release builds from `cded604ea`. The legacy
  sender was a release build from an archive of
  `8d732054e89a7db61c9bbb2e56bf37273eaa88d3`; the archive has no git
  metadata, so its binary reports an unknown build stamp. The receiver was
  current in both pairs. Build tools were rustc and cargo 1.97.1, Python
  3.14.4. The JSON did not capture Rust tool versions because they were not
  on its PATH.
- Peers used iroh QUIC on one host. Pairing logs say discovery connected via
  relay, but the active payload route was not recorded. Do not assume either
  loopback/direct or relay for the payload.
- Fixtures are deterministic and position-dependent, but highly repetitive;
  storage compression, deduplication, and cache behavior can affect results.
  The mixed set contains twelve 64 KiB, six 1 MiB, one 16 MiB and one 64 MiB
  files. A single 6.25 MiB file provides a reference for the 100-file set.
- Each regular workload ran once after `POSIX_FADV_DONTNEED` on source files
  and three times warm. This is advisory source eviction, not a guaranteed
  cold cache. It does not evict destination or database pages, and no
  privileged global cache drop was used. Physical sender reads support the
  source-evicted label for the 256 MiB and 1 GiB samples, but do not establish
  a fully cold system.

To reproduce, build the current release daemon and CLI, and optionally build
the legacy sender from the stated commit in a separate checkout. Run, using
new empty workspace paths:

```sh
python3 development/transfer_benchmark.py \
  --daemon-bin target/release/sd-daemon --cli-bin target/release/sd-cli \
  --legacy-daemon-bin /path/to/legacy/sd-daemon \
  --legacy-cli-bin /path/to/legacy/sd-cli \
  --scenarios all --cold-runs 1 --warm-repeats 3 --resume-repeats 3 \
  --work-dir /path/to/empty/benchmark-work \
  --fixtures-dir /path/to/benchmark-fixtures \
  --output-json /path/to/results.json --summary-md /path/to/summary.md
```

An explicit work directory is retained. Use an isolated directory, not an
existing library. The harness refuses to overwrite an existing conflicting
fixture. It uses `cc` to build an optional `LD_PRELOAD` sync tracer. Use
`--no-io-trace` to omit it, but do not compare traced and untraced results
without accounting for instrumentation overhead. Run helper tests with
`python3 -m unittest discover -s development -p test_transfer_benchmark.py -v`.
The published run used the preceding harness revision; subsequent safety,
classification, labeling, and exit-status fixes do not change these samples.

## Results

Warm entries are medians with observed min–max across three runs. Source-evicted
entries are one observation, not a statistical cold-cache comparison. Wall time
is dispatch to observed publication. Payload throughput is size divided by the
observed first-to-last staged-byte window. At 1 MiB, that window is only a few
milliseconds and is highly sensitive to sampling, so its throughput is not a
network capacity measurement.

| workload | warm wall s | source-evicted wall s | warm TTFB s | warm payload MiB/s |
|---|---:|---:|---:|---:|
| 1 MiB | 0.171 [0.162, 0.172] | 0.183 | 0.111 | 244.9 |
| 64 MiB | 2.161 [2.119, 2.208] | 2.053 | 0.145 | 32.7 |
| 256 MiB | 8.996 [8.653, 9.006] | 8.764 | 0.212 | 29.5 |
| 1 GiB | 45.296 [43.965, 45.403] | 34.476 | 0.455 | 22.9 |
| 100 × 64 KiB | 14.030 [13.849, 15.082] | 17.330 | 0.149 | 0.45 |
| 1 × 6.25 MiB | 0.475 [0.411, 0.494] | 0.493 | 0.147 | 24.1 |
| mixed, 20 files | 7.431 [6.415, 7.735] | 6.084 | 0.170 | 12.1 |

The source-evicted 1 GiB run was faster than all warm runs. This shows
environment variation and means the data does not isolate cache effects.
Download/1 warm 64 MiB and 256 MiB walls were 4.05× and 4.87× their verified
legacy-fallback medians, respectively: legacy 0.533 [0.530, 0.535] and 1.847
[1.839, 1.869] seconds. This is not a pure protocol-only comparison: the
sender binaries differ, the runs occur sequentially, and the paths have
different durability and recovery semantics. Verified legacy 100-small-file
wall was 5.215 [4.838, 5.326] seconds.

The 100-small-file job took 13.555 seconds more than the equal-byte reference,
about 137 ms per additional file using the difference of medians divided by
99. This is a combined per-file effect, not an isolated connection setup
measurement. Warm inter-publication intervals had a median of per-run medians
of 130 ms, versus 47 ms for verified legacy. These include checkpoint writes,
verification, staging, publication, and scheduling.

## Durability, hashing, and resource observations

The tracer observes `fsync` and `fdatasync` call duration, not complete
checkpoint transactions. At warm 256 MiB, there were 257 staged-file syncs
per run, consistent with 256 one-MiB checkpoints plus final sync. Their median
sum was 2.531 s; receiver `jobs.db`-classified syncs totaled 4.202 s and
directory-classified syncs 1.373 s. These are sums of syscall durations,
can overlap, include unrelated daemon activity, and must not be added to infer
critical-path time. The original classifier also included other database WAL
and SHM paths in `jobs_db`; raw samples retain that limitation. For 1 GiB,
the corresponding staged count was 1,025 and median staged sync sum 14.302 s.
The original aggregate expected-checkpoint count was invalid for multi-file
jobs and has been cleared from the JSON.

The sender reads the entire source to bind the manifest, then reads it again
for streaming and verifies the final accumulated digest. For the
source-evicted 256 MiB run, sender `rchar` increased by about 512 MiB and
physical `read_bytes` by 256 MiB, consistent with those reads. Warm median
sender CPU before the first observed payload was 0.082 s at 256 MiB and
0.301 s at 1 GiB. This includes non-hashing work and is not a direct manifest
hash timer. Full-file pre-hashing contributes to first-byte delay, but its
individual wall time was not measured.

The receiver checks each chunk and the stream digest, syncs and rereads the
staged file, then publishes it atomically. Warm 256 MiB last-byte-to-publish
wall was 0.104 [0.099, 0.107] s, with receiver CPU in that window 0.052 s
median. At 1 GiB it was 0.321 [0.286, 0.433] s, with 0.261 s median receiver
CPU. These windows include sync, staged verification, state persistence and
rename. They do not separately measure staged-file hashing. Sender final
verification overlaps streaming, and its distinct cost was not measured.

Warm 256 MiB sender and receiver total CPU medians were 1.988 and 1.345 s;
at 1 GiB they were 8.171 and 5.799 s. Process CPU snapshots include background
threads and may miss threads that exit between snapshots. Receiver peak RSS
medians were 84.8 MiB at 1 MiB, 96.8 MiB at 256 MiB, and 99.4 MiB at 1 GiB.
These are whole-daemon peaks in sequential runs, not allocation deltas, but
they do not show memory growing in proportion to payload size.

## Resume

The three 256 MiB runs were killed at an observed 128 MiB partial. No final
destination existed at kill. All resumed the original job from a verified
127 MiB offset and matched the final SHA-256. Warm-independent resume wall
medians were 19.724 [19.631, 22.219] s, including restart and reconnect.
Restart-to-first-observed-resumed-write was 8.394 [8.385, 8.436] s. The
verified prefix was reread on both sides, but its cost cannot be separated
from startup, peer reconnection, and other work in this measurement. Receiver
CPU across the restart-to-first-write window had a median of 0.238 s. The
reported active payload rate excludes the interruption; end-to-end time does
not. Receiver `/proc/io` deltas across the process restart are invalid and
must not be used as whole-run totals.

## Recommendations and limits

1. Investigate checkpoint transaction and filesystem sync latency first. The
   staged sync count tracks the one-MiB threshold and database/directory sync
   totals are substantial on this host. Benchmark alternatives separately,
   preserving the durable verified-prefix ordering, recovery point guarantees,
   authorization, and atomic publication. Do not simply remove syncs or
   increase the interval without defining and testing the changed recovery
   guarantee.
2. Profile per-file checkpoint, staging, and publication work before designing
   recursive transfers. The equal-byte workload shows a large per-file cost,
   but does not establish how much is protocol setup versus durability.
3. Add phase-specific instrumentation in a separate measurement change for
   manifest hashing, sender final verification, receiver disk verification,
   checkpoint transaction time, and both prefix-verification passes. The
   current proxies do not isolate those costs. Retain the independent checks
   until an alternative proves equivalent under corruption, source mutation,
   authorization failure, and crashes.
4. Repeat with less compressible fixtures, tracing disabled and enabled,
   independent physical hosts, a recorded transport route, and native target
   filesystems before making network or mobile performance claims.

Polling at a target 1 ms and tracing perturb the measurement. Stage growth
observes writes, not actual network byte arrival. Peak RSS sampling can miss
short peaks; source eviction is advisory; process-level counters include
background work. The baseline supports prioritizing investigation, not a
guaranteed speedup or a cross-platform performance claim.

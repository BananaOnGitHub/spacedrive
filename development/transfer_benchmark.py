#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Two-node benchmark for `spacedrive/download/1` on one Linux host.

The harness starts two isolated daemons, pairs them, replicates a deterministic
source catalogue, and measures single-file and many-file downloads. It records
wall time, throughput, time to first payload byte, per-process CPU and memory,
filesystem sync call latency (through an optional LD_PRELOAD shim), and resume
behaviour after SIGKILL. It never changes production code or protocol state.

All timing is from the receiving host's monotonic clock. Daemons run from the
binaries passed with `--daemon-bin` and `--cli-bin`; use release builds for
representative numbers. Legacy comparisons need binaries from a commit before
`spacedrive/download/1` was added (for example 8d732054e); pass them with
`--legacy-daemon-bin` and `--legacy-cli-bin`.

Replica sync and tokenless downloads need `legacy_trusted`, so after pairing
each node opts the other in. Daemons use a local relay:

    cargo build --release -p sd-core --example local_relay
    python3 development/transfer_benchmark.py --relay-bin target/release/examples/local_relay
"""

from __future__ import annotations

import argparse
import atexit
import datetime as dt
import functools
import hashlib
import json
import os
import platform
import re
import shutil
import signal
import socket
import sqlite3
import statistics
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

import two_node_common as common

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DAEMON_BIN = ROOT / "target/release/sd-daemon"
DEFAULT_CLI_BIN = ROOT / "target/release/sd-cli"
DEFAULT_OUTPUT = ROOT / "development/transfer_benchmark_results.json"
SHIM_SOURCE = ROOT / "development/io_fsync_trace.c"

MIB = 1024 * 1024
KIB = 1024
TERMINAL = {"completed", "failed", "cancelled"}
CHECKPOINT_INTERVAL_BYTES = MIB
SAMPLE_INTERVAL_S = 0.001
RESUME_KILL_FRACTION = 0.50
ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", text)


# ---------------------------------------------------------------------------
# fixtures and local processes
# ---------------------------------------------------------------------------


@dataclass
class Fixture:
    name: str
    path: Path
    size: int
    sha256: str


@dataclass
class Node:
    role: str
    daemon_bin: Path
    cli_bin: Path
    base_dir: Path
    instance: str
    slug: str
    log_path: Path
    trace_path: Path
    proc: subprocess.Popen | None = None
    starts: int = 0

    @property
    def pid(self) -> int | None:
        return self.proc.pid if self.proc and self.proc.poll() is None else None


@dataclass
class Pair:
    name: str
    nodes: dict[str, Node]
    libraries: dict[str, str]
    jobs_db: Path
    source_count: int


@dataclass
class Scenario:
    name: str
    group: str
    fixtures: list[Fixture]
    label: str
    verify_checksum: bool = True
    legacy: bool = False


def deterministic_write(path: Path, total_bytes: int, seed: bytes) -> str:
    """Write a deterministic, position-dependent file and return SHA-256 hex."""
    path.parent.mkdir(parents=True, exist_ok=True)
    block = (seed * ((MIB // max(1, len(seed))) + 1))[:MIB]
    hasher = hashlib.sha256()
    written = 0
    index = 0
    with path.open("wb") as handle:
        while written < total_bytes:
            take = min(len(block), total_bytes - written)
            header = f"[{index:08x}]".encode()
            buf = bytearray(block[:take])
            if take >= len(header):
                buf[: len(header)] = header
            handle.write(buf)
            hasher.update(buf)
            written += take
            index += 1
        handle.flush()
        os.fsync(handle.fileno())
    return hasher.hexdigest()


def sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(MIB):
            hasher.update(chunk)
    return hasher.hexdigest()


def deterministic_digest(total_bytes: int, seed: bytes) -> str:
    block = (seed * ((MIB // max(1, len(seed))) + 1))[:MIB]
    hasher = hashlib.sha256()
    written = 0
    index = 0
    while written < total_bytes:
        take = min(len(block), total_bytes - written)
        buf = bytearray(block[:take])
        header = f"[{index:08x}]".encode()
        if take >= len(header):
            buf[: len(header)] = header
        hasher.update(buf)
        written += take
        index += 1
    return hasher.hexdigest()


def evict_from_page_cache(paths: list[Path]) -> None:
    """Drop clean source pages without system-wide cache manipulation."""
    for path in paths:
        try:
            fd = os.open(path, os.O_RDONLY)
            try:
                os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            finally:
                os.close(fd)
        except (OSError, AttributeError):
            pass


def read_proc_cpu_ns(pid: int | None) -> int | None:
    if not pid:
        return None
    total = 0
    found = False
    task_dir = Path(f"/proc/{pid}/task")
    try:
        tids = os.listdir(task_dir)
    except OSError:
        return None
    for tid in tids:
        try:
            fields = (task_dir / tid / "schedstat").read_text().split()
            total += int(fields[0])
            found = True
        except (OSError, IndexError, ValueError):
            continue
    if found:
        return total
    # Fallback with 10 ms accounting granularity.
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
        close = stat.rfind(")")
        parts = stat[close + 2 :].split()
        ticks = int(parts[11]) + int(parts[12])
        return int(ticks * (1_000_000_000 / os.sysconf("SC_CLK_TCK")))
    except (OSError, IndexError, ValueError):
        return None


def read_proc_rss_kib(pid: int | None) -> int | None:
    if not pid:
        return None
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
            if line.startswith("VmHWM:") and False:
                pass
    except OSError:
        return None
    return None


def read_proc_hwm_kib(pid: int | None) -> int | None:
    if not pid:
        return None
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except OSError:
        return None
    return None


def read_proc_io(pid: int | None) -> dict[str, int]:
    values = {"read_bytes": 0, "write_bytes": 0, "rchar": 0, "wchar": 0}
    if not pid:
        return values
    try:
        for line in Path(f"/proc/{pid}/io").read_text().splitlines():
            key, _, raw = line.partition(":")
            if key in values:
                values[key] = int(raw.strip())
    except OSError:
        pass
    return values


def proc_snapshot(pid: int | None) -> dict:
    return {
        "cpu_ns": read_proc_cpu_ns(pid),
        "rss_kib": read_proc_rss_kib(pid),
        "hwm_kib": read_proc_hwm_kib(pid),
        "io": read_proc_io(pid),
    }


def run_cli(
    cli_bin: Path,
    base_dir: Path,
    instance: str,
    args: list[str],
    fmt: str = "json",
    timeout: float = 60.0,
) -> tuple[int, str, str]:
    cmd = [
        str(cli_bin),
        "--data-dir",
        str(base_dir),
        "--instance",
        instance,
        "--format",
        fmt,
        *args,
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    return result.returncode, result.stdout.strip(), result.stderr.strip()


def cli_json(
    cli_bin: Path,
    base_dir: Path,
    instance: str,
    args: list[str],
    timeout: float = 60.0,
):
    rc, out, err = run_cli(cli_bin, base_dir, instance, args, "json", timeout)
    if rc != 0:
        raise RuntimeError(
            f"sd-cli ({instance}) {common.describe(args)} failed (rc={rc}):\n"
            f"stdout={out}\nstderr={err}"
        )
    return json.loads(out) if out else None


# ---------------------------------------------------------------------------
# stage poller
# ---------------------------------------------------------------------------


class StagePoller(threading.Thread):
    """Observe destination and `.sdpart` growth without touching the daemons."""

    def __init__(
        self,
        dest_dir: Path,
        expected: dict[str, int],
        sender_pid: int | None,
        receiver_pid: int | None,
        resume_baseline: bool = False,
    ) -> None:
        super().__init__(daemon=True)
        self.dest_dir = dest_dir
        self.expected = expected
        self.total_bytes = sum(expected.values())
        self.sender_pid = sender_pid
        self.receiver_pid = receiver_pid
        self.resume_baseline = resume_baseline
        self.stop_event = threading.Event()
        self.lock = threading.Lock()
        self.first_payload_ns: int | None = None
        self.last_payload_ns: int | None = None
        self.all_dest_ns: int | None = None
        self.resumed_write_ns: int | None = None
        self.recovery_touch_ns: int | None = None
        self.baseline_stage_bytes = 0
        self.minimum_stage_bytes = 0
        self.stage_shrank = False
        self.baseline_progress = 0
        self.max_progress = 0
        self.stage_at_stop = 0
        self.progress_events: list[tuple[int, int]] = []
        self.boundary_times_ns: list[tuple[int, int]] = []
        self.snapshots: dict[str, dict] = {}
        self.max_rss = {"sender": 0, "receiver": 0}
        self._resume_mtimes: dict[str, int] | None = None
        self._last_boundary = 0
        self._scan_count = 0
        self._baseline_taken = False
        self._dest_seen: set[str] = set()
        self.dest_events: list[tuple[int, str]] = []

    def _snapshot(self, label: str) -> None:
        with self.lock:
            self.snapshots[label] = {
                "mono_ns": time.monotonic_ns(),
                "wall_ns": time.time_ns(),
                "sender": proc_snapshot(self.sender_pid),
                "receiver": proc_snapshot(self.receiver_pid),
            }

    def _scan(self) -> tuple[int, dict[str, int], dict[str, int]]:
        try:
            entries = list(os.scandir(self.dest_dir))
        except FileNotFoundError:
            return 0, {}, {}
        stage_total = 0
        dest_total = 0
        stage_info: dict[str, int] = {}
        dest_info: dict[str, int] = {}
        for entry in entries:
            try:
                stat = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            if entry.name.endswith(".sdpart"):
                stage_total += stat.st_size
                stage_info[entry.name] = stat.st_size
                if self.resume_baseline:
                    if self._resume_mtimes is None:
                        self._resume_mtimes = {}
                    if entry.name not in self._resume_mtimes:
                        self._resume_mtimes[entry.name] = stat.st_mtime_ns
                    elif (
                        self.recovery_touch_ns is None
                        and stat.st_mtime_ns != self._resume_mtimes[entry.name]
                    ):
                        self.recovery_touch_ns = time.monotonic_ns()
                        self._snapshot("recovery_touch")
            elif entry.name in self.expected:
                expected_size = self.expected[entry.name]
                if stat.st_size >= expected_size:
                    dest_total += expected_size
                    dest_info[entry.name] = stat.st_size
                elif stat.st_size > 0:
                    # Some paths write straight into a fresh destination; count
                    # visible growth as payload so TTFB still has a witness.
                    stage_total += stat.st_size
                    stage_info[entry.name] = stat.st_size
        return stage_total, stage_info, dest_info

    def run(self) -> None:
        while not self.stop_event.is_set():
            now = time.monotonic_ns()
            stage_total, stage_info, dest_info = self._scan()
            progress = stage_total + sum(dest_info.values())
            self._scan_count += 1
            self.max_rss["sender"] = max(
                self.max_rss["sender"], read_proc_rss_kib(self.sender_pid) or 0
            )
            self.max_rss["receiver"] = max(
                self.max_rss["receiver"], read_proc_rss_kib(self.receiver_pid) or 0
            )
            if not self._baseline_taken:
                self._baseline_taken = True
                self.baseline_progress = progress if self.resume_baseline else 0
                self.baseline_stage_bytes = stage_total
                self.minimum_stage_bytes = stage_total
                self.max_progress = self.baseline_progress
                self._last_boundary = self.baseline_progress // CHECKPOINT_INTERVAL_BYTES
                self._snapshot("start")
                self._dest_seen.update(dest_info)
            for name in dest_info:
                if name not in self._dest_seen:
                    self._dest_seen.add(name)
                    self.dest_events.append((now, name))
            if stage_total < self.minimum_stage_bytes:
                self.minimum_stage_bytes = stage_total
                self.stage_shrank = True
            if self.resume_baseline:
                is_new_payload = stage_total > self.minimum_stage_bytes
            else:
                is_new_payload = progress > 0
            if is_new_payload and self.first_payload_ns is None:
                self.first_payload_ns = now
                self.resumed_write_ns = now
                self._snapshot("first_payload")
            if progress > self.max_progress:
                self.max_progress = progress
                self.progress_events.append((now, progress))
                boundary = progress // CHECKPOINT_INTERVAL_BYTES
                while self._last_boundary < boundary:
                    self._last_boundary += 1
                    self.boundary_times_ns.append((self._last_boundary, now))
                if self.last_payload_ns is None and progress >= self.total_bytes:
                    self.last_payload_ns = now
                    self._snapshot("last_payload")
            if (
                self.all_dest_ns is None
                and len(dest_info) == len(self.expected)
                and all(dest_info.get(name, 0) >= size for name, size in self.expected.items())
            ):
                self.all_dest_ns = now
                self._snapshot("all_dest")
            self.stage_at_stop = stage_total
            self.stop_event.wait(SAMPLE_INTERVAL_S)
        self._snapshot("stop")

    def stop(self) -> None:
        self.stop_event.set()
        self.join(timeout=5.0)


# ---------------------------------------------------------------------------
# trace parsing
# ---------------------------------------------------------------------------


def compile_shim(target: Path) -> Path | None:
    compiler = shutil.which("cc") or shutil.which("gcc")
    if compiler is None:
        print("warning: no C compiler; filesystem sync tracing disabled", file=sys.stderr)
        return None
    target.parent.mkdir(parents=True, exist_ok=True)
    result = subprocess.run(
        [compiler, "-O2", "-fPIC", "-shared", "-o", str(target), str(SHIM_SOURCE), "-ldl", "-pthread"],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        print(
            f"warning: failed to build fsync shim: {result.stderr.strip()}",
            file=sys.stderr,
        )
        return None
    return target


def read_trace(path: Path) -> list[dict]:
    calls: list[dict] = []
    if not path.exists():
        return calls
    try:
        with path.open("r", errors="replace") as handle:
            for line in handle:
                parts = line.rstrip("\n").split("\t")
                if len(parts) != 5:
                    continue
                try:
                    calls.append(
                        {
                            "ts_ns": int(parts[0]),
                            "op": parts[1],
                            "path": parts[2],
                            "duration_ns": int(parts[3]),
                            "result": int(parts[4]),
                        }
                    )
                except ValueError:
                    continue
    except OSError:
        pass
    return calls


def classify_trace_path(path: str) -> str:
    name = Path(path).name
    if name.endswith(".sdpart"):
        return "staged_file"
    if name in ("jobs.db", "jobs.db-journal", "jobs.db-wal", "jobs.db-shm"):
        return "jobs_db"
    if path.endswith("/") or not name:
        return "directory"
    try:
        if os.path.isdir(path):
            return "directory"
    except OSError:
        pass
    return "other"


def trace_stats(calls: list[dict]) -> dict:
    by_class: dict[str, list[int]] = {}
    for call in calls:
        if call["result"] != 0:
            continue
        by_class.setdefault(classify_trace_path(call["path"]), []).append(
            call["duration_ns"]
        )

    def stats(values: list[int]) -> dict:
        if not values:
            return {"count": 0, "total_ms": 0.0, "p50_ms": None, "p95_ms": None, "max_ms": None}
        ordered = sorted(values)
        pick = lambda q: ordered[min(len(ordered) - 1, int(round(q * (len(ordered) - 1))))]
        return {
            "count": len(values),
            "total_ms": sum(values) / 1e6,
            "p50_ms": pick(0.50) / 1e6,
            "p95_ms": pick(0.95) / 1e6,
            "max_ms": ordered[-1] / 1e6,
        }

    return {name: stats(values) for name, values in by_class.items()}


# ---------------------------------------------------------------------------
# benchmark
# ---------------------------------------------------------------------------


class Benchmark:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.started_at = dt.datetime.now(dt.timezone.utc)
        # Fixtures, one set of outputs and its staging files, plus daemon state.
        self.work_root = (
            args.work_dir
            if args.work_dir
            else common.make_workspace(args.tmp_root, "sd-transfer-bench-", 6144)
        )
        if args.work_dir:
            self.work_root.mkdir(parents=True, exist_ok=True)
            if any(self.work_root.iterdir()):
                raise ValueError(f"work directory must be empty: {self.work_root}")
        self.auto_work_root = args.work_dir is None
        self.fixtures_dir = args.fixtures_dir or (self.work_root / "src")
        self.src_dir = self.fixtures_dir
        self.dst_root = self.work_root / "dst"
        self.src_dir.mkdir(parents=True, exist_ok=True)
        self.dst_root.mkdir(parents=True, exist_ok=True)
        self.fixtures: dict[str, Fixture] = {}
        self.samples: list[dict] = []
        self.env: dict = {}
        self.shim_path: Path | None = None
        self._pair_seq = 0
        self._run_seq = 0
        self._live_nodes: list[Node] = []
        atexit.register(self._kill_live_nodes)

    def _kill_live_nodes(self) -> None:
        for node in list(self._live_nodes):
            proc = node.proc
            if proc is None or proc.poll() is not None:
                continue
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass

    def cleanup(self) -> None:
        self._kill_live_nodes()
        if not self.args.keep_tmp and self.auto_work_root:
            shutil.rmtree(self.work_root, ignore_errors=True)
        else:
            print(f"workspace kept: {self.work_root}")

    # -- fixtures ---------------------------------------------------------

    def make_fixtures(self) -> None:
        specs: list[tuple[str, int, bytes]] = [
            ("size_1mib.bin", 1 * MIB, b"SIZE-1MIB-"),
            ("size_64mib.bin", 64 * MIB, b"SIZE-64MIB-"),
            ("size_256mib.bin", 256 * MIB, b"SIZE-256MIB-"),
            ("size_1gib.bin", 1024 * MIB, b"SIZE-1GIB-"),
            ("ref_6_25mib.bin", 100 * 64 * KIB, b"REF-6.25MIB-"),
        ]
        for index in range(100):
            specs.append((f"many_{index:03d}.bin", 64 * KIB, f"MANY-{index:03d}-".encode()))
        for index in range(12):
            specs.append((f"mixed_small_{index:02d}.bin", 64 * KIB, f"MIX-S-{index:02d}-".encode()))
        for index in range(6):
            specs.append((f"mixed_mid_{index:02d}.bin", 1 * MIB, f"MIX-M-{index:02d}-".encode()))
        specs.append(("mixed_large_16mib.bin", 16 * MIB, b"MIX-L16-"))
        specs.append(("mixed_large_64mib.bin", 64 * MIB, b"MIX-L64-"))

        for name, size, seed in specs:
            path = self.src_dir / name
            reuse = self.args.reuse_fixtures or self.args.fixtures_dir is not None
            if path.exists() and (not reuse or path.stat().st_size != size):
                raise ValueError(f"refusing to overwrite existing fixture: {path}")
            if not path.exists():
                digest = deterministic_write(path, size, seed)
            else:
                digest = sha256_file(path)
                if digest != deterministic_digest(size, seed):
                    raise ValueError(f"fixture content does not match deterministic seed: {path}")
            self.fixtures[name] = Fixture(name, path, size, digest)
        print(f"fixtures ready in {self.src_dir} ({len(self.fixtures)} files)")

    def fixture(self, name: str) -> Fixture:
        return self.fixtures[name]

    # -- daemon lifecycle -------------------------------------------------

    def _node(
        self,
        pair_name: str,
        role: str,
        daemon_bin: Path,
        cli_bin: Path,
        instance: str,
        slug: str,
    ) -> Node:
        base_dir = self.work_root / pair_name / "base"
        trace_dir = base_dir / "trace"
        trace_dir.mkdir(parents=True, exist_ok=True)
        return Node(
            role=role,
            daemon_bin=daemon_bin,
            cli_bin=cli_bin,
            base_dir=base_dir,
            instance=instance,
            slug=slug,
            log_path=base_dir / f"{instance}_console.log",
            trace_path=trace_dir / f"{instance}.fsync.log",
        )

    def compile_trace_shim(self) -> None:
        if self.args.no_io_trace:
            return
        self.shim_path = compile_shim(self.work_root / "libsd-fsync-trace.so")

    def spawn_daemon(self, node: Node) -> subprocess.Popen:
        env = os.environ.copy()
        if self.shim_path is not None:
            env["LD_PRELOAD"] = str(self.shim_path)
            env["SD_IO_TRACE"] = str(node.trace_path)
        node.log_path.parent.mkdir(parents=True, exist_ok=True)
        log_handle = node.log_path.open("ab")
        proc = common.spawn(
            [
                str(node.daemon_bin),
                "--data-dir",
                str(node.base_dir),
                "--instance",
                node.instance,
                "--no-default-sources",
            ],
            stdout=log_handle,
            stderr=subprocess.STDOUT,
            env=env,
        )
        log_handle.close()
        node.proc = proc
        node.starts += 1
        if node not in self._live_nodes:
            self._live_nodes.append(node)
        return proc

    def wait_ready(self, node: Node, timeout: float = 60.0, on_tick=None) -> None:
        deadline = time.time() + timeout
        last_err = ""
        while time.time() < deadline:
            if node.proc is None or node.proc.poll() is not None:
                text = node.log_path.read_text(errors="replace")[-6000:] if node.log_path.exists() else ""
                raise RuntimeError(
                    f"daemon {node.instance} exited early ({node.proc.returncode if node.proc else '?'}):\n{text}"
                )
            if on_tick is not None:
                on_tick()
            rc, out, err = run_cli(
                node.cli_bin, node.base_dir, node.instance, ["status"], "json", timeout=8.0
            )
            if rc == 0 and out:
                return
            last_err = err or out
            time.sleep(0.2)
        raise RuntimeError(f"daemon {node.instance} not ready in {timeout}s: {last_err}")

    def start_daemon(self, node: Node, timeout: float = 60.0, on_tick=None) -> None:
        self.spawn_daemon(node)
        self.wait_ready(node, timeout=timeout, on_tick=on_tick)

    def stop_daemon(self, node: Node) -> None:
        proc = node.proc
        if proc is None or proc.poll() is not None:
            node.proc = None
            if node in self._live_nodes:
                self._live_nodes.remove(node)
            return
        try:
            run_cli(node.cli_bin, node.base_dir, node.instance, ["stop"], "human", timeout=15.0)
        except Exception:
            pass
        try:
            proc.wait(timeout=15.0)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait(timeout=5.0)
        node.proc = None
        if node in self._live_nodes:
            self._live_nodes.remove(node)

    def wait_peer_connected(self, pair: Pair, role: str, timeout: float = 60.0) -> None:
        node = pair.nodes[role]
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            last = cli_json(
                node.cli_bin, node.base_dir, node.instance, ["network", "devices"], timeout=20.0
            )
            devices = last.get("devices", [])
            if any(d.get("isConnected", d.get("is_connected")) for d in devices):
                return
            time.sleep(0.3)
        raise RuntimeError(f"{node.instance} did not connect within {timeout}s: {last}")

    # -- pair setup -------------------------------------------------------

    def setup_pair(
        self,
        pair_name: str,
        daemon_a: Path,
        cli_a: Path,
        daemon_b: Path,
        cli_b: Path,
        slug_a: str,
        slug_b: str,
    ) -> Pair:
        self._pair_seq += 1
        suffix = f"{self._pair_seq}"
        node_a = self._node(pair_name, "sender", daemon_a, cli_a, f"bench_a{suffix}", slug_a)
        node_b = self._node(pair_name, "receiver", daemon_b, cli_b, f"bench_b{suffix}", slug_b)

        print(f"starting pair {pair_name}: {node_a.instance} -> {node_b.instance}")
        self.start_daemon(node_a)
        self.start_daemon(node_b)
        for node, label in ((node_a, "Bench Sender"), (node_b, "Bench Receiver")):
            self._cli_json_node(
                node,
                [
                    "op",
                    "device.update",
                    "--json",
                    json.dumps({"name": label, "slug": node.slug}),
                ],
            )
        self.stop_daemon(node_a)
        self.stop_daemon(node_b)
        self.start_daemon(node_a)
        self.start_daemon(node_b)

        status_a = self._cli_json_node(node_a, ["status"])
        status_b = self._cli_json_node(node_b, ["status"])
        assert status_a["device_info"]["slug"] == slug_a, status_a
        assert status_b["device_info"]["slug"] == slug_b, status_b

        lib_a = self._cli_json_node(node_a, ["library", "create", f"BenchA{suffix}"])
        lib_b = self._cli_json_node(node_b, ["library", "create", f"BenchB{suffix}"])
        lib_a_id = lib_a["library_id"]
        lib_b_id = lib_b["library_id"]
        self._cli_plain_node(node_a, ["library", "switch", "--library-id", lib_a_id])
        self._cli_plain_node(node_b, ["library", "switch", "--library-id", lib_b_id])

        pair_code = self._cli_json_node(node_a, ["network", "pair", "generate"])
        self._cli_json_node(
            node_b, ["network", "pair", "join", pair_code["qr_json"]], timeout=60.0
        )
        self.wait_peer_connected(
            Pair(pair_name, {"sender": node_a, "receiver": node_b}, {}, Path(), 0), "sender"
        )
        self.wait_peer_connected(
            Pair(pair_name, {"sender": node_a, "receiver": node_b}, {}, Path(), 0), "receiver"
        )
        for node in (node_a, node_b):
            call = functools.partial(self._cli_json_node, node)
            is_legacy = node.daemon_bin == self.args.legacy_daemon_bin
            if is_legacy and "dataAccessMode" not in common.paired_peer(call):
                print(f"{node.instance} predates peer data access modes; nothing to opt in")
                continue
            common.trust_peer(call)
            print(f"{node.instance} opted its peer from grant_only into legacy_trusted")

        self._cli_json_node(
            node_a,
            ["sources", "track", str(self.src_dir), "--name", f"bench-src-{suffix}"],
            timeout=120.0,
        )
        self.wait_catalog(node_a, lib_a_id, len(self.fixtures), slug_a, timeout=180.0)
        self.wait_catalog(
            node_b,
            lib_b_id,
            len(self.fixtures),
            slug_a,
            timeout=180.0,
            sync_peers=True,
        )

        jobs_db = common.find_jobs_db(node_b.base_dir, node_b.instance, lib_b_id)
        pair = Pair(
            name=pair_name,
            nodes={"sender": node_a, "receiver": node_b},
            libraries={"sender": lib_a_id, "receiver": lib_b_id},
            jobs_db=jobs_db,
            source_count=len(self.fixtures),
        )
        print(f"pair {pair_name} ready; jobs db {jobs_db}")
        return pair

    def _cli_json_node(self, node: Node, args: list[str], timeout: float = 60.0):
        return cli_json(node.cli_bin, node.base_dir, node.instance, args, timeout)

    def _cli_plain_node(self, node: Node, args: list[str], timeout: float = 60.0):
        rc, out, err = run_cli(
            node.cli_bin, node.base_dir, node.instance, args, "human", timeout
        )
        if rc != 0:
            raise RuntimeError(f"sd-cli {common.describe(args)} failed: {out}\n{err}")
        return out

    def wait_catalog(
        self,
        node: Node,
        library_id: str,
        expected: int,
        device_slug: str,
        timeout: float = 180.0,
        sync_peers: bool = False,
    ) -> None:
        payload = json.dumps(
            {
                "path": {"Physical": {"device_slug": device_slug, "path": str(self.src_dir)}},
                "limit": 1000,
                "include_hidden": True,
                "sort_by": "name",
                "folders_first": False,
            }
        )
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            if sync_peers:
                try:
                    self._cli_json_node(node, ["op", "mounts.sync_peers"], timeout=30.0)
                except Exception:
                    pass
            try:
                listing = self._cli_json_node(
                    node,
                    ["op", "--library", library_id, "files.directory_listing", "--json", payload],
                    timeout=30.0,
                )
            except Exception as exc:
                last = exc
                time.sleep(0.5)
                continue
            last = listing
            if listing.get("total_count", 0) >= expected:
                return
            time.sleep(0.5)
        raise RuntimeError(f"catalogue on {node.instance} did not reach {expected}: {last}")

    # -- job polling ------------------------------------------------------

    def connect_jobs_db(self, path: Path) -> sqlite3.Connection:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=2.0)
        conn.row_factory = sqlite3.Row
        return conn

    def query_job(self, conn: sqlite3.Connection, job_id: str) -> dict | None:
        try:
            row = conn.execute(
                "SELECT id, status, started_at, completed_at, error_message "
                "FROM jobs WHERE id = ?",
                (job_id,),
            ).fetchone()
        except sqlite3.Error:
            return None
        return dict(row) if row else None

    def wait_job(
        self,
        conn: sqlite3.Connection,
        job_id: str,
        timeout: float,
        on_status=None,
    ) -> dict:
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            row = self.query_job(conn, job_id)
            if row:
                last = row
                if on_status is not None:
                    on_status(row)
                if row["status"] in TERMINAL:
                    return row
            time.sleep(0.005)
        raise RuntimeError(f"job {job_id} did not settle in {timeout}s: {last}")

    @staticmethod
    def parse_db_time(value: str | None) -> float | None:
        if not value:
            return None
        try:
            return dt.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None

    # -- dispatch ---------------------------------------------------------

    def dispatch(self, pair: Pair, scenario: Scenario, dest_dir: Path) -> tuple[str, float]:
        sender = pair.nodes["sender"]
        receiver = pair.nodes["receiver"]
        payload = {
            "sources": {
                "paths": [
                    {"Physical": {"device_slug": sender.slug, "path": str(fix.path)}}
                    for fix in scenario.fixtures
                ]
            },
            "destination": {"Physical": {"device_slug": receiver.slug, "path": str(dest_dir)}},
            "overwrite": False,
            "verify_checksum": scenario.verify_checksum,
            "preserve_timestamps": True,
            "move_files": False,
            "copy_method": "Auto",
            "on_conflict": None,
        }
        started = time.monotonic_ns()
        result = self._cli_json_node(
            receiver,
            [
                "op",
                "--library",
                pair.libraries["receiver"],
                "files.copy",
                "--json",
                json.dumps(payload),
            ],
            timeout=120.0,
        )
        job_id = result.get("id") or result.get("job_id")
        if not job_id:
            raise RuntimeError(f"files.copy returned no job id: {result!r}")
        return job_id, started

    # -- log inspection ---------------------------------------------------

    def job_log_text(self, node: Node, job_id: str) -> str:
        instance_dir = node.base_dir / "instances" / node.instance
        candidates = list(instance_dir.rglob(f"*{job_id}*.log"))
        if not candidates:
            candidates = list(node.base_dir.rglob(f"*{job_id}*.log"))
        return "\n".join(path.read_text(errors="replace") for path in candidates)

    def detect_path(self, node: Node, job_id: str) -> tuple[str, dict]:
        text = self.job_log_text(node, job_id)
        console = node.log_path.read_text(errors="replace") if node.log_path.exists() else ""
        job_console = "\n".join(line for line in console.splitlines() if job_id in line)
        combined = strip_ansi(text + "\n" + job_console)
        detected = (
            "legacy-v1"
            if "falling back to verified non-resumable" in combined
            else "download/1"
        )
        resume = re.search(
            r"DOWNLOAD_RESUMED source_index=\d+ offset=(\d+) total=(\d+)",
            combined,
        )
        info = {
            "transfer_path": detected,
            "resume_log_offset": int(resume.group(1)) if resume else None,
            "connect_retry_notices": combined.count("retrying in"),
            "fallback_notice_count": combined.count("falling back to verified non-resumable"),
        }
        return detected, info

    # -- one run ----------------------------------------------------------

    def reset_trace(self, node: Node) -> None:
        if self.shim_path is None:
            return
        try:
            node.trace_path.parent.mkdir(parents=True, exist_ok=True)
            node.trace_path.write_bytes(b"")
        except OSError:
            pass

    def collect_trace(self, node: Node, start_ns: int, end_ns: int) -> dict:
        if self.shim_path is None:
            return trace_stats([])
        calls = [
            call
            for call in read_trace(node.trace_path)
            if start_ns <= call["ts_ns"] <= end_ns + 200_000_000
        ]
        return trace_stats(calls)

    def verify_destination(self, dest_dir: Path, scenario: Scenario) -> dict:
        problems: list[str] = []
        seen = set()
        for fixture in scenario.fixtures:
            path = dest_dir / fixture.name
            seen.add(fixture.name)
            if not path.exists():
                problems.append(f"missing {fixture.name}")
                continue
            if path.stat().st_size != fixture.size:
                problems.append(
                    f"size {fixture.name}: {path.stat().st_size} != {fixture.size}"
                )
                continue
            digest = sha256_file(path)
            if digest != fixture.sha256:
                problems.append(f"sha256 {fixture.name}: {digest} != {fixture.sha256}")
        extras = [
            entry.name
            for entry in os.scandir(dest_dir)
            if entry.name not in seen and not entry.name.endswith(".sdpart")
        ]
        if extras:
            problems.append(f"unexpected files: {extras}")
        return {"ok": not problems, "problems": problems, "extra_files": extras}

    def run_regular(
        self, pair: Pair, scenario: Scenario, cache: str, repeat: int
    ) -> dict:
        receiver = pair.nodes["receiver"]
        sender = pair.nodes["sender"]
        expected = {fix.name: fix.size for fix in scenario.fixtures}
        total_bytes = sum(expected.values())
        dest_dir = self.dst_root / f"{pair.name}-{scenario.name}-{cache}-{repeat}-{self._next_run()}"
        dest_dir.mkdir(parents=True, exist_ok=True)

        if cache == "source-evicted":
            evict_from_page_cache([fix.path for fix in scenario.fixtures])

        self.reset_trace(sender)
        self.reset_trace(receiver)
        cpu_start_sender = read_proc_cpu_ns(sender.pid)
        cpu_start_receiver = read_proc_cpu_ns(receiver.pid)
        io_start_sender = read_proc_io(sender.pid)
        io_start_receiver = read_proc_io(receiver.pid)
        hwm_start_sender = read_proc_hwm_kib(sender.pid)
        hwm_start_receiver = read_proc_hwm_kib(receiver.pid)

        poller = StagePoller(dest_dir, expected, sender.pid, receiver.pid)
        poller.start()
        t_dispatch = time.monotonic_ns()
        job_id, t_cli_start = self.dispatch(pair, scenario, dest_dir)
        t_accept = time.monotonic_ns()

        conn = self.connect_jobs_db(pair.jobs_db)
        try:
            row = self.wait_job(conn, job_id, timeout=self.job_timeout(total_bytes))
        finally:
            conn.close()
        t_terminal = time.monotonic_ns()
        poller.stop()

        cpu_end_sender = read_proc_cpu_ns(sender.pid)
        cpu_end_receiver = read_proc_cpu_ns(receiver.pid)
        io_end_sender = read_proc_io(sender.pid)
        io_end_receiver = read_proc_io(receiver.pid)
        hwm_end_sender = read_proc_hwm_kib(sender.pid)
        hwm_end_receiver = read_proc_hwm_kib(receiver.pid)

        verification = self.verify_destination(dest_dir, scenario)
        detected, path_info = self.detect_path(receiver, job_id)
        sample = self.build_sample(
            pair=pair,
            scenario=scenario,
            cache=cache,
            repeat=repeat,
            job_id=job_id,
            row=row,
            dest_dir=dest_dir,
            total_bytes=total_bytes,
            poller=poller,
            t_dispatch=t_dispatch,
            t_accept=t_accept,
            t_terminal=t_terminal,
            cpu_start=(cpu_start_sender, cpu_start_receiver),
            cpu_end=(cpu_end_sender, cpu_end_receiver),
            io_start=(io_start_sender, io_start_receiver),
            io_end=(io_end_sender, io_end_receiver),
            hwm_start=(hwm_start_sender, hwm_start_receiver),
            hwm_end=(hwm_end_sender, hwm_end_receiver),
            verification=verification,
            path_info=path_info,
            detected=detected,
        )
        if not self.args.keep_outputs:
            shutil.rmtree(dest_dir, ignore_errors=True)
        return sample

    def _next_run(self) -> int:
        self._run_seq += 1
        return self._run_seq

    def job_timeout(self, total_bytes: int) -> float:
        # Generous enough for a cold 1 GiB transfer and hash verification.
        return max(120.0, total_bytes / MIB * 0.5 + 60.0)

    def build_sample(
        self,
        *,
        pair: Pair,
        scenario: Scenario,
        cache: str,
        repeat: int,
        job_id: str,
        row: dict,
        dest_dir: Path,
        total_bytes: int,
        poller: StagePoller,
        t_dispatch: int,
        t_accept: int,
        t_terminal: int,
        cpu_start: tuple[int | None, int | None],
        cpu_end: tuple[int | None, int | None],
        io_start: tuple[dict, dict],
        io_end: tuple[dict, dict],
        hwm_start: tuple[int | None, int | None],
        hwm_end: tuple[int | None, int | None],
        verification: dict,
        path_info: dict,
        detected: str,
    ) -> dict:
        sender, receiver = pair.nodes["sender"], pair.nodes["receiver"]

        def seconds(start: int | None, end: int | None) -> float | None:
            if start is None or end is None:
                return None
            return max(0.0, (end - start) / 1e9)

        snapshots = dict(poller.snapshots)
        first = snapshots.get("first_payload")
        last = snapshots.get("last_payload")
        all_dest = snapshots.get("all_dest")

        def snap_cpu(snapshot: dict | None, role: str) -> int | None:
            if not snapshot:
                return None
            return snapshot[role]["cpu_ns"]

        def delta(start_ns: int | None, end_ns: int | None) -> float | None:
            if start_ns is None or end_ns is None:
                return None
            return max(0.0, (end_ns - start_ns) / 1e9)

        sender_start_cpu, receiver_start_cpu = cpu_start
        sender_end_cpu, receiver_end_cpu = cpu_end
        sender_total_cpu = delta(sender_start_cpu, sender_end_cpu)
        receiver_total_cpu = delta(receiver_start_cpu, receiver_end_cpu)

        first_cpu_s = snap_cpu(first, "sender")
        first_cpu_r = snap_cpu(first, "receiver")
        last_cpu_s = snap_cpu(last, "sender")
        last_cpu_r = snap_cpu(last, "receiver")
        dest_cpu_s = snap_cpu(all_dest, "sender")
        dest_cpu_r = snap_cpu(all_dest, "receiver")

        pre_payload_s = delta(sender_start_cpu, first_cpu_s)
        pre_payload_r = delta(receiver_start_cpu, first_cpu_r)
        stream_s = delta(first_cpu_s, last_cpu_s)
        stream_r = delta(first_cpu_r, last_cpu_r)
        finalize_s = delta(last_cpu_s, dest_cpu_s)
        finalize_r = delta(last_cpu_r, dest_cpu_r)

        if poller.last_payload_ns is None and poller.all_dest_ns is not None:
            poller.last_payload_ns = poller.all_dest_ns

        started = self.parse_db_time(row.get("started_at"))
        completed = self.parse_db_time(row.get("completed_at"))
        job_elapsed = completed - started if started and completed else None

        first_ns = poller.first_payload_ns
        last_ns = poller.last_payload_ns
        dest_ns = poller.all_dest_ns
        wall_offset_ns = time.time_ns() - time.monotonic_ns()
        dispatch_wall_ns = t_dispatch + wall_offset_ns

        ttfb = seconds(t_dispatch, first_ns)
        ttfb_from_start = (
            (first_ns + wall_offset_ns) / 1e9 - started if first_ns and started else None
        )
        payload_window = seconds(first_ns, last_ns)
        finalize = seconds(last_ns, dest_ns)
        end_to_end = seconds(t_dispatch, dest_ns or t_terminal)
        accept_delay = seconds(t_dispatch, t_accept)
        job_queue = (started - dispatch_wall_ns / 1e9) if started else None

        boundary_deltas = []
        previous_ns = first_ns
        for _, when_ns in poller.boundary_times_ns:
            if previous_ns is not None and when_ns > previous_ns:
                boundary_deltas.append((when_ns - previous_ns) / 1e9)
            previous_ns = when_ns

        completion_intervals = [
            (b[0] - a[0]) / 1e9 for a, b in zip(poller.dest_events, poller.dest_events[1:])
        ]

        def distribution(values: list[float]) -> dict:
            if not values:
                return {"count": 0, "p50": None, "p95": None, "max": None}
            ordered = sorted(values)
            pick = lambda q: ordered[min(len(ordered) - 1, int(round(q * (len(ordered) - 1))))]
            return {
                "count": len(ordered),
                "min": ordered[0],
                "p50": pick(0.50),
                "p95": pick(0.95),
                "max": ordered[-1],
            }

        sender_io = {
            key: io_end[0].get(key, 0) - io_start[0].get(key, 0) for key in ("read_bytes", "write_bytes", "rchar", "wchar")
        }
        receiver_io = {
            key: io_end[1].get(key, 0) - io_start[1].get(key, 0) for key in ("read_bytes", "write_bytes", "rchar", "wchar")
        }
        sender_trace = self.collect_trace(sender, t_dispatch, t_terminal)
        receiver_trace = self.collect_trace(receiver, t_dispatch, t_terminal)

        sample = {
            "scenario": scenario.name,
            "label": scenario.label,
            "cache": cache,
            "repeat": repeat,
            "job_id": job_id,
            "status": row.get("status"),
            "error": row.get("error_message"),
            "file_count": len(scenario.fixtures),
            "payload_bytes": total_bytes,
            "transfer_path": detected,
            "timings_s": {
                "dispatch_to_accept": accept_delay,
                "dispatch_to_job_start": job_queue,
                "ttfb_from_dispatch": ttfb,
                "ttfb_from_job_start": ttfb_from_start,
                "payload_window": payload_window,
                "finalize_after_last_byte": finalize,
                "end_to_end_observed": end_to_end,
                "job_elapsed": job_elapsed,
            },
            "timestamps_ns": {
                "dispatch": t_dispatch,
                "accept": t_accept,
                "terminal": t_terminal,
                "first_payload": first_ns,
                "last_payload": last_ns,
                "all_dest": dest_ns,
            },
            "throughput_mib_s": {
                "payload": total_bytes / payload_window / MIB if payload_window and payload_window > 0 else None,
                "end_to_end": total_bytes / end_to_end / MIB if end_to_end and end_to_end > 0 else None,
                "job": total_bytes / job_elapsed / MIB if job_elapsed and job_elapsed > 0 else None,
            },
            "cpu_s": {
                "sender_total": sender_total_cpu,
                "receiver_total": receiver_total_cpu,
                "sender_pre_payload": pre_payload_s,
                "receiver_pre_payload": pre_payload_r,
                "sender_stream": stream_s,
                "receiver_stream": stream_r,
                "sender_finalize": finalize_s,
                "receiver_finalize": finalize_r,
                "sender_cpu_pct": (
                    sender_total_cpu / end_to_end * 100
                    if sender_total_cpu is not None and end_to_end
                    else None
                ),
                "receiver_cpu_pct": (
                    receiver_total_cpu / end_to_end * 100
                    if receiver_total_cpu is not None and end_to_end
                    else None
                ),
            },
            "memory_kib": {
                "sender_run_peak_rss": poller.max_rss["sender"] or None,
                "receiver_run_peak_rss": poller.max_rss["receiver"] or None,
                "sender_hwm_before": hwm_start[0],
                "receiver_hwm_before": hwm_start[1],
                "sender_hwm_after": hwm_end[0],
                "receiver_hwm_after": hwm_end[1],
            },
            "io_bytes": {"sender": sender_io, "receiver": receiver_io},
            "fsync": {
                "sender": sender_trace,
                "receiver": receiver_trace,
            },
            "checkpoint": {
                "interval_bytes": CHECKPOINT_INTERVAL_BYTES,
                "expected_for_payload": sum(
                    fixture.size // CHECKPOINT_INTERVAL_BYTES for fixture in scenario.fixtures
                ),
                "per_mib_seconds": distribution(boundary_deltas),
                "staged_sync_count": receiver_trace.get("staged_file", {}).get("count", 0),
            },
            "per_file": {
                "completed_files": len(poller.dest_events),
                "completion_interval_s": distribution(completion_intervals),
                "first_completion_from_first_payload_s": (
                    seconds(first_ns, poller.dest_events[0][0]) if poller.dest_events else None
                ),
            },
            "verification": verification,
            "path": path_info,
        }
        return sample

    # -- resume -----------------------------------------------------------

    def run_resume(self, pair: Pair, scenario: Scenario, repeat: int) -> dict:
        receiver = pair.nodes["receiver"]
        sender = pair.nodes["sender"]
        fixture = scenario.fixtures[0]
        total_bytes = fixture.size
        expected = {fixture.name: fixture.size}
        dest_dir = self.dst_root / f"{pair.name}-resume-{repeat}-{self._next_run()}"
        dest_dir.mkdir(parents=True, exist_ok=True)

        def seconds(start: int | None, end: int | None) -> float | None:
            if start is None or end is None:
                return None
            return max(0.0, (end - start) / 1e9)

        evict_from_page_cache([fixture.path])
        self.reset_trace(sender)
        self.reset_trace(receiver)

        cpu_start_sender = read_proc_cpu_ns(sender.pid)
        cpu_start_receiver = read_proc_cpu_ns(receiver.pid)
        io_start_sender = read_proc_io(sender.pid)
        io_start_receiver = read_proc_io(receiver.pid)

        pre_poller = StagePoller(dest_dir, expected, sender.pid, receiver.pid)
        pre_poller.start()
        t_dispatch = time.monotonic_ns()
        job_id, _ = self.dispatch(pair, scenario, dest_dir)
        t_accept = time.monotonic_ns()

        conn = self.connect_jobs_db(pair.jobs_db)
        kill_target = int(total_bytes * RESUME_KILL_FRACTION)
        deadline = time.time() + self.job_timeout(total_bytes)
        kill_stage = 0
        initial_started = None
        while time.time() < deadline:
            row = self.query_job(conn, job_id)
            if row and initial_started is None:
                initial_started = self.parse_db_time(row.get("started_at"))
            if pre_poller.max_progress >= kill_target:
                kill_stage = pre_poller.max_progress
                break
            time.sleep(0.001)
        if kill_stage < kill_target:
            raise RuntimeError(f"resume run never reached {kill_target} bytes before kill")
        try:
            checkpoint_row = conn.execute(
                "SELECT length(checkpoint_data) FROM job_checkpoints WHERE job_id = ?",
                (job_id,),
            ).fetchone()
        except sqlite3.Error:
            checkpoint_row = None
        cpu_at_kill_receiver = read_proc_cpu_ns(receiver.pid)
        t_kill = time.monotonic_ns()
        try:
            os.killpg(os.getpgid(receiver.proc.pid), signal.SIGKILL)
        except (ProcessLookupError, AttributeError):
            receiver.proc.kill()
        receiver.proc.wait(timeout=10.0)
        receiver.proc = None
        if receiver in self._live_nodes:
            self._live_nodes.remove(receiver)
        pre_poller.stop()

        surviving_stage = 0
        for entry in os.scandir(dest_dir):
            if entry.name.endswith(".sdpart"):
                surviving_stage += entry.stat().st_size
        dest_exists = (dest_dir / fixture.name).exists()

        # Restart the receiver. The job should resume during library load, and
        # its started_at resets, which is the only reliable "resumed" marker
        # because the killed process leaves status=running behind.
        t_restart = time.monotonic_ns()
        resume_running_holder = {"mono_ns": None}
        state = {"conn": conn, "job_id": job_id}

        def detect_running(row: dict | None) -> None:
            if resume_running_holder["mono_ns"] is not None or not row:
                return
            started_at = self.parse_db_time(row.get("started_at"))
            if started_at is not None and started_at != initial_started:
                resume_running_holder["mono_ns"] = time.monotonic_ns()

        def on_tick() -> None:
            detect_running(self.query_job(state["conn"], state["job_id"]))

        new_proc = self.spawn_daemon(receiver)
        cpu_restart_base = read_proc_cpu_ns(new_proc.pid)
        post_poller = StagePoller(
            dest_dir, expected, sender.pid, new_proc.pid, resume_baseline=True
        )
        post_poller.start()
        try:
            self.wait_ready(receiver, timeout=120.0, on_tick=on_tick)
            on_tick()
            row = self.wait_job(
                state["conn"],
                job_id,
                timeout=self.job_timeout(total_bytes),
                on_status=detect_running,
            )
        finally:
            post_poller.stop()
            state["conn"].close()

        t_terminal = time.monotonic_ns()
        cpu_end_sender = read_proc_cpu_ns(sender.pid)
        cpu_end_receiver = read_proc_cpu_ns(receiver.pid)
        io_end_sender = read_proc_io(sender.pid)
        io_end_receiver = read_proc_io(receiver.pid)

        verification = self.verify_destination(dest_dir, scenario)
        detected, path_info = self.detect_path(receiver, job_id)
        resumed_offset = path_info.get("resume_log_offset")

        sample = self.build_sample(
            pair=pair,
            scenario=scenario,
            cache="resume-after-sigkill",
            repeat=repeat,
            job_id=job_id,
            row=row,
            dest_dir=dest_dir,
            total_bytes=total_bytes,
            poller=post_poller,
            t_dispatch=t_dispatch,
            t_accept=t_accept,
            t_terminal=t_terminal,
            cpu_start=(cpu_start_sender, cpu_start_receiver),
            cpu_end=(cpu_end_sender, cpu_end_receiver),
            io_start=(io_start_sender, io_start_receiver),
            io_end=(io_end_sender, io_end_receiver),
            hwm_start=(None, None),
            hwm_end=(read_proc_hwm_kib(sender.pid), read_proc_hwm_kib(receiver.pid)),
            verification=verification,
            path_info=path_info,
            detected=detected,
        )

        # The initial payload phase belongs to the pre-kill process; the final
        # payload phase belongs to the restarted process.
        pre_first = pre_poller.first_payload_ns
        post_first = post_poller.resumed_write_ns or post_poller.first_payload_ns
        if pre_first is not None:
            wall_offset_ns = time.time_ns() - time.monotonic_ns()
            sample["timestamps_ns"]["first_payload"] = pre_first
            sample["timings_s"]["ttfb_from_dispatch"] = seconds(t_dispatch, pre_first)
            last_ns = sample["timestamps_ns"]["last_payload"]
            sample["timings_s"]["payload_window"] = seconds(pre_first, last_ns)
            if sample["timings_s"]["payload_window"]:
                sample["throughput_mib_s"]["payload_wall"] = (
                    total_bytes / sample["timings_s"]["payload_window"] / MIB
                )
            if initial_started is not None:
                dispatch_wall_s = (t_dispatch + wall_offset_ns) / 1e9
                sample["timings_s"]["dispatch_to_job_start"] = max(
                    0.0, initial_started - dispatch_wall_s
                )
                sample["timings_s"]["ttfb_from_job_start"] = (
                    (pre_first + wall_offset_ns) / 1e9 - initial_started
                )
            # Payload throughput excludes the dead window between the kill and
            # the first write after restart; end-to-end still includes it.
            if post_first is not None and last_ns is not None:
                payload_active = (seconds(pre_first, t_kill) or 0.0) + (
                    seconds(post_first, last_ns) or 0.0
                )
                sample["timings_s"]["payload_active"] = payload_active
                sample["timings_s"]["resume_downtime"] = seconds(t_kill, post_first)
                if payload_active > 0:
                    sample["throughput_mib_s"]["payload"] = (
                        total_bytes / payload_active / MIB
                    )

        receiver_cpu_total = None
        if cpu_start_receiver is not None and cpu_at_kill_receiver is not None:
            receiver_cpu_total = max(
                0.0, (cpu_at_kill_receiver - cpu_start_receiver) / 1e9
            )
        if cpu_restart_base is not None and cpu_end_receiver is not None:
            receiver_cpu_total = (receiver_cpu_total or 0.0) + max(
                0.0, (cpu_end_receiver - cpu_restart_base) / 1e9
            )
        if receiver_cpu_total is not None:
            sample["cpu_s"]["receiver_total"] = receiver_cpu_total
            end_to_end = sample["timings_s"]["end_to_end_observed"]
            sample["cpu_s"]["receiver_cpu_pct"] = (
                receiver_cpu_total / end_to_end * 100 if end_to_end else None
            )

        sample["memory_kib"]["receiver_run_peak_rss"] = max(
            pre_poller.max_rss["receiver"], post_poller.max_rss["receiver"]
        ) or sample["memory_kib"].get("receiver_hwm_after")
        sample["memory_kib"]["sender_run_peak_rss"] = max(
            pre_poller.max_rss["sender"], post_poller.max_rss["sender"]
        ) or sample["memory_kib"].get("sender_hwm_after")

        post_first = post_poller.resumed_write_ns or post_poller.first_payload_ns
        resume_running = resume_running_holder["mono_ns"]
        post_base = post_poller.snapshots.get("start")

        def window_cpu(role: str) -> float | None:
            if not post_base:
                return None
            base_cpu = post_base[role]["cpu_ns"]
            if base_cpu is None:
                return None
            candidates = [
                snap
                for snap in (
                    post_poller.snapshots.get("resumed_write"),
                    post_poller.snapshots.get("first_payload"),
                )
                if snap is not None
            ]
            if not candidates:
                return None
            end_cpu = candidates[0][role]["cpu_ns"]
            if end_cpu is None:
                return None
            return max(0.0, (end_cpu - base_cpu) / 1e9)

        sample["resume"] = {
            "kill_fraction": kill_stage / total_bytes,
            "kill_stage_bytes": kill_stage,
            "surviving_stage_bytes": surviving_stage,
            "destination_present_after_kill": dest_exists,
            "checkpoint_row_bytes": checkpoint_row[0] if checkpoint_row else 0,
            "resumed_offset_bytes": resumed_offset,
            "resumed_bytes": (total_bytes - resumed_offset) if resumed_offset is not None else None,
            "resumed_job_elapsed_s": sample["timings_s"].get("job_elapsed"),
            "pre_kill_payload_s": seconds(pre_first, t_kill),
            "post_resume_payload_s": seconds(post_first, sample["timestamps_ns"]["last_payload"]),
            "restart_to_running_s": seconds(t_restart, resume_running),
            "restart_to_first_resumed_write_s": seconds(t_restart, post_first),
            "running_to_first_resumed_write_s": seconds(resume_running, post_first),
            "receiver_resume_window_cpu_s": window_cpu("receiver"),
            "sender_resume_window_cpu_s": window_cpu("sender"),
            "kill_wall_ns": t_kill,
        }

        if not self.args.keep_outputs:
            shutil.rmtree(dest_dir, ignore_errors=True)
        return sample

    # -- scenarios --------------------------------------------------------

    def scenario_list(self) -> list[Scenario]:
        selected = set(self.args.scenarios.split(","))
        scenarios: list[Scenario] = []
        include_legacy = "legacy" in selected or "all" in selected

        def add(scenario: Scenario) -> None:
            if scenario.legacy and not include_legacy:
                return
            if not scenario.legacy and "all" not in selected and scenario.group not in selected:
                return
            only = self.args.only
            if only and not any(token in scenario.name for token in only.split(",")):
                return
            scenarios.append(scenario)

        if "all" in selected or selected & {"tiny", "sizes"}:
            for name, size in (
                ("1MiB", 1 * MIB),
                ("64MiB", 64 * MIB),
                ("256MiB", 256 * MIB),
                ("1GiB", 1024 * MIB),
            ):
                if (
                    "all" not in selected
                    and "sizes" not in selected
                    and "tiny" in selected
                    and name != "1MiB"
                ):
                    continue
                fixture = {
                    "1MiB": "size_1mib.bin",
                    "64MiB": "size_64mib.bin",
                    "256MiB": "size_256mib.bin",
                    "1GiB": "size_1gib.bin",
                }[name]
                add(
                    Scenario(
                        f"size-{name}",
                        (
                            "tiny"
                            if name == "1MiB"
                            and "tiny" in selected
                            and "sizes" not in selected
                            and "all" not in selected
                            else "sizes"
                        ),
                        [self.fixture(fixture)],
                        "download1-verified",
                    )
                )
        if "all" in selected or "small" in selected:
            many = [self.fixture(f"many_{i:03d}.bin") for i in range(100)]
            add(Scenario("many-small-100x64KiB", "small", many, "download1-verified"))
            add(
                Scenario(
                    "reference-6.25MiB",
                    "small",
                    [self.fixture("ref_6_25mib.bin")],
                    "download1-verified",
                )
            )
        if "all" in selected or "mixed" in selected:
            mixed = [
                *(self.fixture(f"mixed_small_{i:02d}.bin") for i in range(12)),
                *(self.fixture(f"mixed_mid_{i:02d}.bin") for i in range(6)),
                self.fixture("mixed_large_16mib.bin"),
                self.fixture("mixed_large_64mib.bin"),
            ]
            add(Scenario("mixed-20-files", "mixed", mixed, "download1-verified"))
        if "all" in selected or "resume" in selected:
            add(
                Scenario(
                    "resume-256MiB-50pct",
                    "resume",
                    [self.fixture("size_256mib.bin")],
                    "download1-verified",
                )
            )
        if include_legacy:
            for size_name, fixture_name in (
                ("64MiB", "size_64mib.bin"),
                ("256MiB", "size_256mib.bin"),
            ):
                # The current receiver forces verification on fallback even when
                # the request disables it.
                for verified in (True,):
                    mode = "verified"
                    add(
                        Scenario(
                            f"legacy-{size_name}-{mode}",
                            "legacy",
                            [self.fixture(fixture_name)],
                            f"legacy-v1-{mode}",
                            verify_checksum=verified,
                            legacy=True,
                        )
                    )
            many = [self.fixture(f"many_{i:03d}.bin") for i in range(100)]
            add(
                Scenario(
                    "legacy-many-small-100x64KiB",
                    "legacy",
                    many,
                    "legacy-v1-verified",
                    verify_checksum=True,
                    legacy=True,
                )
            )
        return scenarios

    def run_scenarios(self, pair: Pair, legacy: bool) -> None:
        scenarios = [s for s in self.scenario_list() if s.legacy == legacy]
        for scenario in scenarios:
            print(
                f"scenario {scenario.name} ({scenario.label}, {len(scenario.fixtures)} files, "
                f"{sum(f.size for f in scenario.fixtures) / MIB:.2f} MiB)"
            )
            if scenario.name.startswith("resume-"):
                for repeat in range(self.args.resume_repeats):
                    sample = self.run_resume(pair, scenario, repeat)
                    self.record(sample)
                continue
            for cache, repeat in self.iter_regular_runs(scenario):
                sample = self.run_regular(pair, scenario, cache, repeat)
                self.record(sample)

    def iter_regular_runs(self, scenario: Scenario):
        for cold in range(self.args.cold_runs):
            yield "source-evicted", cold
        for warm in range(self.args.warm_repeats):
            yield "warm", warm

    def record(self, sample: dict) -> None:
        self.samples.append(sample)
        checks = []
        if sample.get("status") != "completed":
            checks.append(f"status={sample.get('status')} error={sample.get('error')}")
        if not sample.get("verification", {}).get("ok", False):
            checks.append(f"verification={sample.get('verification')}")
        if sample.get("path", {}).get("transfer_path") == "legacy-v1" and sample.get("label", "").startswith("download1"):
            checks.append("unexpected legacy fallback")
        if sample.get("label", "").startswith("legacy") and sample.get("path", {}).get("transfer_path") != "legacy-v1":
            checks.append("legacy fallback not observed")
        state = "ok" if not checks else "; ".join(checks)
        timings = sample["timings_s"]
        tput = sample["throughput_mib_s"]["payload"]

        def fmt(value: float | None, digits: int = 3) -> str:
            return f"{value:.{digits}f}" if value is not None else "n/a"

        print(
            f"  {sample['cache']}#{sample['repeat']}: {state} "
            f"wall={fmt(timings['end_to_end_observed'])}s "
            f"ttfb={fmt(timings['ttfb_from_dispatch'])}s "
            f"payload={fmt(tput, 1)} MiB/s "
            f"rcv_cpu={fmt(sample['cpu_s']['receiver_total'])}s"
        )
        if self.args.output_json:
            self.write_results()

    def write_results(self) -> None:
        payload = {
            "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            "environment": self.env,
            "samples": self.samples,
            "summary": self.summarise(),
        }
        self.args.output_json.parent.mkdir(parents=True, exist_ok=True)
        text = json.dumps(payload, indent=2, sort_keys=True) + "\n"
        self.args.output_json.write_text(common.redact(text, self.work_root))

    # -- aggregation ------------------------------------------------------

    def summarise(self) -> list[dict]:
        groups: dict[tuple[str, str, str], list[dict]] = {}
        for sample in self.samples:
            if sample.get("status") != "completed":
                continue
            key = (sample["label"], sample["scenario"], sample["cache"])
            groups.setdefault(key, []).append(sample)
        rows = []
        for (label, scenario, cache), samples in sorted(groups.items()):
            med = statistics.median
            row = {
                "label": label,
                "scenario": scenario,
                "cache": cache,
                "runs": len(samples),
                "payload_mib": samples[0]["payload_bytes"] / MIB,
                "files": samples[0]["file_count"],
                "status": "ok" if all(s["verification"]["ok"] for s in samples) else "check",
            }
            for key, path, scale in (
                ("wall_s", ("timings_s", "end_to_end_observed"), 1.0),
                ("ttfb_s", ("timings_s", "ttfb_from_dispatch"), 1.0),
                ("payload_throughput_mib_s", ("throughput_mib_s", "payload"), 1.0),
                ("sender_cpu_s", ("cpu_s", "sender_total"), 1.0),
                ("receiver_cpu_s", ("cpu_s", "receiver_total"), 1.0),
                ("sender_pre_payload_s", ("cpu_s", "sender_pre_payload"), 1.0),
                ("receiver_finalize_s", ("cpu_s", "receiver_finalize"), 1.0),
                ("receiver_peak_rss_mib", ("memory_kib", "receiver_run_peak_rss"), 1 / 1024),
                ("sender_peak_rss_mib", ("memory_kib", "sender_run_peak_rss"), 1 / 1024),
                ("staged_sync_ms", ("fsync", "receiver"), 1.0),
            ):
                if key == "staged_sync_ms":
                    values = [
                        s["fsync"]["receiver"].get("staged_file", {}).get("total_ms", 0.0)
                        for s in samples
                    ]
                else:
                    values = []
                    for s in samples:
                        value = s
                        for part in path:
                            value = value.get(part) if isinstance(value, dict) else None
                        if value is not None:
                            values.append(value * scale)
                if values:
                    row[key] = {
                        "median": med(values),
                        "min": min(values),
                        "max": max(values),
                        "n": len(values),
                    }
            rows.append(row)
        return rows

    def summary_markdown(self) -> str:
        rows = self.summarise()
        lines = [
            "| label | scenario | cache | runs | MiB | files | wall s | TTFB s | payload MiB/s | sender CPU s | receiver CPU s | recv finalize CPU s | recv peak MiB |",
            "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
        for row in rows:
            def cell(key):
                value = row.get(key)
                if not value:
                    return "-"
                if isinstance(value, dict):
                    return f"{value['median']:.3f} [{value['min']:.3f}, {value['max']:.3f}]"
                return str(value)

            lines.append(
                "| {label} | {scenario} | {cache} | {runs} | {mib:.2f} | {files} | {wall} | {ttfb} | {tp} | {scpu} | {rcpu} | {rf} | {rss} |".format(
                    label=row["label"],
                    scenario=row["scenario"],
                    cache=row["cache"],
                    runs=row["runs"],
                    mib=row["payload_mib"],
                    files=row["files"],
                    wall=cell("wall_s"),
                    ttfb=cell("ttfb_s"),
                    tp=cell("payload_throughput_mib_s"),
                    scpu=cell("sender_cpu_s"),
                    rcpu=cell("receiver_cpu_s"),
                    rf=cell("receiver_finalize_s"),
                    rss=cell("receiver_peak_rss_mib"),
                )
            )

        per_file_groups: dict[tuple[str, str, str], list[dict]] = {}
        for sample in self.samples:
            inter = sample.get("per_file", {}).get("completion_interval_s") or {}
            if not inter.get("count"):
                continue
            key = (sample["label"], sample["scenario"], sample["cache"])
            per_file_groups.setdefault(key, []).append(sample)
        if per_file_groups:
            lines += [
                "",
                "| label | scenario | cache | runs | files | completion interval s (p50 [min, max]) |",
                "|---|---|---|---:|---:|---:|",
            ]
            for (label, scenario, cache), samples in sorted(per_file_groups.items()):
                p50 = statistics.median(
                    s["per_file"]["completion_interval_s"]["p50"] for s in samples
                )
                low = min(s["per_file"]["completion_interval_s"]["min"] for s in samples)
                high = max(s["per_file"]["completion_interval_s"]["max"] for s in samples)
                lines.append(
                    f"| {label} | {scenario} | {cache} | {len(samples)} | "
                    f"{max(s['per_file']['completed_files'] for s in samples)} | "
                    f"{p50:.3f} [{low:.3f}, {high:.3f}] |"
                )

        resume_samples = [s for s in self.samples if "resume" in s]
        if resume_samples:
            lines += [
                "",
                "| label | scenario | runs | kill % | resume offset MiB | restart-to-run s | restart-to-write s | down s | active payload s | active MiB/s | resumed CPU s |",
                "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
            ]
            groups: dict[tuple[str, str], list[dict]] = {}
            for sample in resume_samples:
                groups.setdefault((sample["label"], sample["scenario"]), []).append(sample)
            for (label, scenario), samples in sorted(groups.items()):
                def res_med(key: str, path: tuple[str, ...]) -> float | None:
                    values = []
                    for s in samples:
                        value = s
                        for part in path:
                            value = value.get(part) if isinstance(value, dict) else None
                        if value is not None:
                            values.append(float(value))
                    return statistics.median(values) if values else None

                kill = res_med("kill", ("resume", "kill_fraction"))
                offset = res_med("offset", ("resume", "resumed_offset_bytes"))
                running = res_med("running", ("resume", "restart_to_running_s"))
                first = res_med("first", ("resume", "restart_to_first_resumed_write_s"))
                down = res_med("down", ("timings_s", "resume_downtime"))
                active = res_med("active", ("timings_s", "payload_active"))
                active_tp = res_med("active_tp", ("throughput_mib_s", "payload"))
                cpu = res_med("cpu", ("resume", "receiver_resume_window_cpu_s"))

                def fmt(value: float | None, digits: int = 3) -> str:
                    return f"{value:.{digits}f}" if value is not None else "-"

                lines.append(
                    f"| {label} | {scenario} | {len(samples)} | "
                    f"{fmt((kill or 0) * 100, 1)} | {fmt((offset or 0) / MIB, 2)} | "
                    f"{fmt(running)} | {fmt(first)} | {fmt(down)} | {fmt(active)} | "
                    f"{fmt(active_tp, 2)} | {fmt(cpu)} |"
                )
        return "\n".join(lines)

    # -- environment ------------------------------------------------------

    def collect_environment(self) -> None:
        def read(path: str) -> str:
            try:
                return Path(path).read_text(errors="replace").strip()
            except OSError:
                return ""

        cpu_model = ""
        for line in read("/proc/cpuinfo").splitlines():
            if line.lower().startswith("model name"):
                cpu_model = line.split(":", 1)[1].strip()
                break
        mem_total = 0
        for line in read("/proc/meminfo").splitlines():
            if line.startswith("MemTotal:"):
                mem_total = int(line.split()[1]) // 1024
                break
        try:
            mount = subprocess.run(
                ["findmnt", "-no", "SOURCE,FSTYPE,OPTIONS", "--target", str(self.work_root)],
                capture_output=True,
                text=True,
            ).stdout.strip()
        except OSError:
            mount = ""
        try:
            git_sha = subprocess.run(
                ["git", "-C", str(ROOT), "rev-parse", "HEAD"], capture_output=True, text=True
            ).stdout.strip()
            git_dirty = subprocess.run(
                ["git", "-C", str(ROOT), "status", "--porcelain"],
                capture_output=True,
                text=True,
            ).stdout.strip()
        except OSError:
            git_sha = ""
            git_dirty = ""

        def version(binary: Path | None) -> str:
            if binary is None:
                return ""
            try:
                result = subprocess.run([str(binary), "--version"], capture_output=True, text=True)
                return result.stdout.strip() or result.stderr.strip()
            except OSError:
                return ""

        def command_version(name: str) -> str:
            try:
                result = subprocess.run([name, "--version"], capture_output=True, text=True)
                return result.stdout.strip()
            except OSError:
                return ""

        self.env = {
            "generated_at": self.started_at.isoformat(),
            "platform": platform.platform(),
            "kernel": platform.release(),
            "distro": read("/etc/os-release"),
            "cpu_model": cpu_model,
            "cpu_count": os.cpu_count(),
            "memory_total_mib": mem_total,
            "filesystem": mount,
            "work_root": str(self.work_root),
            "build": {
                "git_sha": git_sha,
                "git_dirty": bool(git_dirty),
                "daemon_bin": str(self.args.daemon_bin),
                "daemon_version": version(self.args.daemon_bin),
                "cli_bin": str(self.args.cli_bin),
                "release_build": "target/release" in str(self.args.daemon_bin),
                "legacy_daemon_bin": str(self.args.legacy_daemon_bin) if self.args.legacy_daemon_bin else None,
                "legacy_daemon_version": version(self.args.legacy_daemon_bin)
                if self.args.legacy_daemon_bin
                else None,
            },
            "rustc": command_version("rustc"),
            "cargo": command_version("cargo"),
            "poll_interval_ms": SAMPLE_INTERVAL_S * 1000,
            "cache_policy": (
                "cold runs use posix_fadvise(POSIX_FADV_DONTNEED) on source files only; "
                "warm runs follow immediately; no system-wide cache drop"
            ),
            "connection": "two daemons on one host; actual transport route may be unknown",
            "fsync_trace": not self.args.no_io_trace,
        }

    # -- orchestration ----------------------------------------------------

    def run(self) -> int:
        # Before isolating HOME, which rustc and cargo need to find their toolchain.
        self.collect_environment()
        common.isolate_environment(self.work_root)
        self.env["relay"] = common.start_relay(self.args.relay_bin, self.args.public_relay)
        self.make_fixtures()
        self.compile_trace_shim()
        current_has_legacy = bool(self.args.legacy_daemon_bin and self.args.legacy_cli_bin)
        if current_has_legacy:
            missing = [
                path
                for path in (self.args.legacy_daemon_bin, self.args.legacy_cli_bin)
                if not path.exists()
            ]
            if missing:
                print(f"warning: legacy binaries missing: {missing}; legacy scenarios skipped", file=sys.stderr)
                current_has_legacy = False

        pair = self.setup_pair(
            "current",
            self.args.daemon_bin,
            self.args.cli_bin,
            self.args.daemon_bin,
            self.args.cli_bin,
            "bench-node-a",
            "bench-node-b",
        )
        try:
            devices_a = self._cli_json_node(pair.nodes["sender"], ["network", "devices"])
            devices_b = self._cli_json_node(pair.nodes["receiver"], ["network", "devices"])
            self.env["connection"] = {
                "description": "two daemons on one host over iroh QUIC",
                "sender_view": devices_a,
                "receiver_view": devices_b,
            }
            self.run_scenarios(pair, legacy=False)
        finally:
            for node in pair.nodes.values():
                self.stop_daemon(node)

        if current_has_legacy:
            legacy_pair = self.setup_pair(
                "legacy",
                self.args.legacy_daemon_bin,
                self.args.legacy_cli_bin,
                self.args.daemon_bin,
                self.args.cli_bin,
                "bench-legacy-a",
                "bench-legacy-b",
            )
            try:
                self.run_scenarios(legacy_pair, legacy=True)
            finally:
                for node in legacy_pair.nodes.values():
                    self.stop_daemon(node)

        self.write_results()
        print()
        print(self.summary_markdown())
        if self.args.summary_md:
            summary = self.summary_markdown() + "\n"
            self.args.summary_md.write_text(common.redact(summary, self.work_root))
        print(f"\nresults: {self.args.output_json}")
        return int(not self.samples or any(
            sample.get("status") != "completed"
            or not sample.get("verification", {}).get("ok", False)
            or (
                sample.get("label", "").startswith("legacy")
                != (sample.get("transfer_path") == "legacy-v1")
            )
            for sample in self.samples
        ))


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--daemon-bin", type=Path, default=DEFAULT_DAEMON_BIN)
    parser.add_argument("--cli-bin", type=Path, default=DEFAULT_CLI_BIN)
    parser.add_argument("--legacy-daemon-bin", type=Path, default=None)
    parser.add_argument("--legacy-cli-bin", type=Path, default=None)
    parser.add_argument(
        "--scenarios",
        default="all",
        help="comma list: all,sizes,small,mixed,resume,legacy",
    )
    parser.add_argument("--cold-runs", type=int, default=1)
    parser.add_argument("--warm-repeats", type=int, default=3)
    parser.add_argument("--resume-repeats", type=int, default=3)
    parser.add_argument("--work-dir", type=Path, default=None)
    parser.add_argument(
        "--fixtures-dir",
        type=Path,
        default=None,
        help="cache fixtures outside the work dir; existing files are reused",
    )
    parser.add_argument(
        "--only",
        default="",
        help="comma list of scenario-name substrings to run",
    )
    common.add_arguments(parser)
    parser.add_argument("--keep-outputs", action="store_true")
    parser.add_argument("--reuse-fixtures", action="store_true")
    parser.add_argument("--no-io-trace", action="store_true")
    parser.add_argument("--output-json", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--summary-md", type=Path, default=None)
    args = parser.parse_args(argv)
    for name in ("daemon_bin", "cli_bin"):
        path = getattr(args, name)
        if not path.exists():
            parser.error(f"{name} does not exist: {path}")
    return args


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    bench = Benchmark(args)
    try:
        return bench.run()
    finally:
        bench.cleanup()


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

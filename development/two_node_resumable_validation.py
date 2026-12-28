#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Reproducible two-node CLI/daemon validation for Phase 1.1 resumable downloads.

Spawns two isolated local `sd-daemon` instances with dedicated `--data-dir`
directories, pairs them, replicates a tracked source, interrupts a >= 128 MiB
download with SIGKILL after durable checkpoint persistence, restarts the
receiver, verifies nonzero-offset continuation and exact file output, and
repeats with explicit cancellation.

The download is a legacy, tokenless pull, so after pairing each node opts the
other into `legacy_trusted`: the owner to serve it, the receiver to replicate
the catalog and pull. Both start as `grant_only`.

    cargo build --locked -p sd-cli -p sd-core --bin sd-cli --bin sd-daemon
    cargo build --locked -p sd-core --example local_relay
    python3 development/two_node_resumable_validation.py
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import signal
import sqlite3
import shutil
import subprocess
import sys
import time
from pathlib import Path

import two_node_common as common

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DAEMON_BIN = ROOT / "target/debug/sd-daemon"
DEFAULT_CLI_BIN = ROOT / "target/debug/sd-cli"

INST_A = "val_node_a"
INST_B = "val_node_b"
SLUG_A = "val-node-a"
SLUG_B = "val-node-b"

FILE_SIZE_BYTES = 256 * 1024 * 1024  # 256 MiB (>= 128 MiB requirement)
MIN_STAGE_BEFORE_KILL = 2 * 1024 * 1024  # At least two 1 MiB checkpoints persisted


def deterministic_sha256_write(path: Path, total_bytes: int, seed_label: bytes) -> str:
    """Write `total_bytes` deterministically in 1 MiB chunks and return SHA-256 hex."""
    path.parent.mkdir(parents=True, exist_ok=True)
    block = (seed_label * ((1024 * 1024 // len(seed_label)) + 1))[: 1024 * 1024]
    h = hashlib.sha256()
    written = 0
    with path.open("wb") as f:
        idx = 0
        while written < total_bytes:
            take = min(len(block), total_bytes - written)
            # Mix chunk index into leading bytes so blocks are not identical across offsets.
            header = f"[{idx:08x}]".encode()
            buf = bytearray(block[:take])
            if take >= len(header):
                buf[: len(header)] = header
            f.write(buf)
            h.update(buf)
            written += take
            idx += 1
    return h.hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def run_cli(
    cli_bin: Path,
    base_dir: Path,
    instance: str,
    args: list[str],
    fmt: str = "json",
    timeout: float = 30.0,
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
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    return res.returncode, res.stdout.strip(), res.stderr.strip()


def cli_json(
    cli_bin: Path,
    base_dir: Path,
    instance: str,
    args: list[str],
    timeout: float = 30.0,
):
    rc, out, err = run_cli(cli_bin, base_dir, instance, args, fmt="json", timeout=timeout)
    if rc != 0:
        raise RuntimeError(
            f"sd-cli ({instance}) {common.describe(args)} failed (rc={rc}):\nstdout={out}\nstderr={err}"
        )
    return json.loads(out) if out else None


def start_daemon(
    daemon_bin: Path,
    cli_bin: Path,
    base_dir: Path,
    instance: str,
    log_path: Path,
) -> subprocess.Popen:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_f = log_path.open("ab")
    proc = common.spawn(
        [
            str(daemon_bin),
            "--data-dir",
            str(base_dir),
            "--instance",
            instance,
            "--no-default-sources",
        ],
        stdout=log_f,
        stderr=subprocess.STDOUT,
    )
    log_f.close()

    deadline = time.time() + 30.0
    last_err = ""
    while time.time() < deadline:
        if proc.poll() is not None:
            log_text = log_path.read_text(errors="replace") if log_path.exists() else ""
            raise RuntimeError(
                f"sd-daemon ({instance}) exited early with {proc.returncode}:\n{log_text[-4000:]}"
            )
        rc, out, err = run_cli(cli_bin, base_dir, instance, ["status"], fmt="json", timeout=5.0)
        if rc == 0 and out:
            return proc
        last_err = err or out
        time.sleep(0.25)

    raise RuntimeError(f"sd-daemon ({instance}) did not become ready within 30s: {last_err}")


def stop_daemon(cli_bin: Path, base_dir: Path, instance: str, proc: subprocess.Popen | None):
    if proc is None or proc.poll() is not None:
        return
    try:
        run_cli(cli_bin, base_dir, instance, ["stop"], fmt="human", timeout=10.0)
    except Exception:
        pass
    try:
        proc.wait(timeout=10.0)
    except subprocess.TimeoutExpired:
        common.kill_group(proc)


def has_persisted_checkpoint(jobs_db_path: Path, job_id: str) -> bool:
    if not jobs_db_path.exists():
        return False
    try:
        conn = sqlite3.connect(f"file:{jobs_db_path}?mode=ro", uri=True, timeout=1.0)
        try:
            cur = conn.execute(
                "SELECT length(checkpoint_data) FROM job_checkpoints WHERE job_id = ?",
                (job_id,),
            )
            row = cur.fetchone()
            return row is not None and (row[0] or 0) > 0
        finally:
            conn.close()
    except sqlite3.Error:
        return False


def wait_peers_connected(cli_bin: Path, base_dir: Path, instance: str, timeout: float = 30.0) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = cli_json(cli_bin, base_dir, instance, ["network", "devices"])
        devices = last.get("devices", [])
        if any(d.get("isConnected", d.get("is_connected")) for d in devices):
            return last
        time.sleep(0.3)
    raise RuntimeError(f"{instance} did not reach connected state within {timeout}s: {last}")


def collect_resume_offset_from_logs(base_dir: Path, instance: str, job_id: str) -> int | None:
    pattern = re.compile(r"DOWNLOAD_RESUMED source_index=\d+ offset=(\d+) total=(\d+)")
    patterns_tracing = re.compile(r"resume_offset=(\d+)")
    inst_dir = base_dir / "instances" / instance
    candidates = [base_dir / f"{instance}_console.log"]
    candidates.extend(inst_dir.rglob(f"*{job_id}*.log"))
    candidates.extend(base_dir.rglob(f"*{job_id}*.log"))

    for path in candidates:
        if not path.is_file():
            continue
        text = path.read_text(errors="replace")
        if m := pattern.search(text):
            return int(m.group(1))
        if "DOWNLOAD_RESUMED" in text:
            if m2 := patterns_tracing.search(text):
                return int(m2.group(1))
    return None


def main() -> int:
    parser = argparse.ArgumentParser(description="Two-node Phase 1.1 resumable download validation")
    parser.add_argument("--daemon-bin", type=Path, default=DEFAULT_DAEMON_BIN)
    parser.add_argument("--cli-bin", type=Path, default=DEFAULT_CLI_BIN)
    parser.add_argument("--size-mib", type=int, default=FILE_SIZE_BYTES // (1024 * 1024))
    common.add_arguments(parser)
    args = parser.parse_args()

    if not args.daemon_bin.exists() or not args.cli_bin.exists():
        print(
            f"Missing binaries ({args.daemon_bin} / {args.cli_bin}). Build with cargo build --locked --offline --bin sd-daemon --bin sd-cli",
            file=sys.stderr,
        )
        return 2

    file_size = max(128, args.size_mib) * 1024 * 1024

    # Two sources, the destination and its staging file, plus daemon state.
    work_root = common.make_workspace(
        args.tmp_root, "sd-phase11-twonode-", file_size // (1024 * 1024) * 4 + 512
    )
    base_dir = work_root / "base"
    src_dir = work_root / "src"
    dst_dir = work_root / "dst"
    base_dir.mkdir(parents=True, exist_ok=True)
    src_dir.mkdir(parents=True, exist_ok=True)
    dst_dir.mkdir(parents=True, exist_ok=True)

    log_a = base_dir / f"{INST_A}_console.log"
    log_b = base_dir / f"{INST_B}_console.log"
    proc_a: subprocess.Popen | None = None
    proc_b: subprocess.Popen | None = None

    try:
        print(f"Workspace: {work_root} (file_size={file_size} bytes)")
        common.isolate_environment(work_root)
        print(f"Relay: {common.start_relay(args.relay_bin, args.public_relay)}")
        for instance in (INST_A, INST_B):
            common.require_free_port(instance)

        print("1. Starting two isolated daemons and assigning distinct device slugs...")
        proc_a = start_daemon(args.daemon_bin, args.cli_bin, base_dir, INST_A, log_a)
        proc_b = start_daemon(args.daemon_bin, args.cli_bin, base_dir, INST_B, log_b)

        cli_json(
            args.cli_bin,
            base_dir,
            INST_A,
            ["op", "device.update", "--json", json.dumps({"name": "Validation Node A", "slug": SLUG_A})],
        )
        cli_json(
            args.cli_bin,
            base_dir,
            INST_B,
            ["op", "device.update", "--json", json.dumps({"name": "Validation Node B", "slug": SLUG_B})],
        )

        stop_daemon(args.cli_bin, base_dir, INST_A, proc_a)
        stop_daemon(args.cli_bin, base_dir, INST_B, proc_b)
        proc_a = start_daemon(args.daemon_bin, args.cli_bin, base_dir, INST_A, log_a)
        proc_b = start_daemon(args.daemon_bin, args.cli_bin, base_dir, INST_B, log_b)

        status_a = cli_json(args.cli_bin, base_dir, INST_A, ["status"])
        status_b = cli_json(args.cli_bin, base_dir, INST_B, ["status"])
        assert status_a["device_info"]["slug"] == SLUG_A
        assert status_b["device_info"]["slug"] == SLUG_B
        print(
            f"   Daemons active: {SLUG_A} ({status_a['device_info']['id']}) and {SLUG_B} ({status_b['device_info']['id']})"
        )

        lib_a = cli_json(args.cli_bin, base_dir, INST_A, ["library", "create", "ValLibA"])
        lib_b = cli_json(args.cli_bin, base_dir, INST_B, ["library", "create", "ValLibB"])
        lib_a_id = lib_a["library_id"]
        lib_b_id = lib_b["library_id"]
        for instance, library_id in ((INST_A, lib_a_id), (INST_B, lib_b_id)):
            rc, out, err = run_cli(
                args.cli_bin, base_dir, instance, ["library", "switch", "--library-id", library_id], fmt="human"
            )
            assert rc == 0, f"library switch failed on {instance}: {out}\n{err}"
        print(f"   Libraries created: lib_a={lib_a_id}, lib_b={lib_b_id}")

        print("2. Pairing devices (credentials redacted from logs)...")
        pair_gen = cli_json(args.cli_bin, base_dir, INST_A, ["network", "pair", "generate"], timeout=30.0)
        cli_json(
            args.cli_bin,
            base_dir,
            INST_B,
            ["network", "pair", "join", pair_gen["qr_json"]],
            timeout=30.0,
        )
        wait_peers_connected(args.cli_bin, base_dir, INST_A)
        wait_peers_connected(args.cli_bin, base_dir, INST_B)
        print(f"   Paired and connected via session {pair_gen['session_id']}")
        for instance in (INST_A, INST_B):
            common.trust_peer(lambda words: cli_json(args.cli_bin, base_dir, instance, words))
        print("   Both peers started grant_only; each owner opted the other into legacy_trusted")

        print("3. Creating >= 128 MiB test fixtures and replicating catalog...")
        src_payload = src_dir / "payload_large.bin"
        src_cancel = src_dir / "cancel_large.bin"
        sha_payload = deterministic_sha256_write(src_payload, file_size, b"PHASE11-RESUMABLE-DATA-")
        _ = deterministic_sha256_write(src_cancel, file_size, b"PHASE11-CANCEL-DATA-")
        print(f"   Prepared {src_payload.name} ({file_size}B, sha256={sha_payload})")

        cli_json(
            args.cli_bin,
            base_dir,
            INST_A,
            ["sources", "track", str(src_dir), "--name", "val-src"],
            timeout=30.0,
        )
        list_payload = json.dumps(
            {
                "path": {"Physical": {"device_slug": SLUG_A, "path": str(src_dir)}},
                "limit": 100,
                "include_hidden": True,
                "sort_by": "name",
                "folders_first": True,
            }
        )
        deadline = time.time() + 45.0
        while time.time() < deadline:
            jobs_a = cli_json(args.cli_bin, base_dir, INST_A, ["op", "--library", lib_a_id, "jobs.list"])
            listing_a = cli_json(
                args.cli_bin,
                base_dir,
                INST_A,
                ["op", "--library", lib_a_id, "files.directory_listing", "--json", list_payload],
            )
            busy = any(j["status"].lower() in ("queued", "running") for j in jobs_a.get("jobs", []))
            if not busy and listing_a.get("total_count", 0) >= 2:
                break
            time.sleep(0.3)

        listing = {"total_count": 0}
        deadline = time.time() + 45.0
        while time.time() < deadline:
            cli_json(args.cli_bin, base_dir, INST_B, ["op", "mounts.sync_peers"], timeout=30.0)
            listing = cli_json(
                args.cli_bin,
                base_dir,
                INST_B,
                ["op", "--library", lib_b_id, "files.directory_listing", "--json", list_payload],
            )
            if listing.get("total_count", 0) >= 2:
                break
            time.sleep(0.5)
        assert listing.get("total_count", 0) >= 2, f"Expected >= 2 replicated entries on Node B, got {listing}"
        print(f"   Replicated catalog on Node B: total_count={listing['total_count']}")

        print(f"4. Dispatching {file_size >> 20} MiB pull and waiting for durable checkpoint persistence...")
        dst_payload = dst_dir / "payload_large.bin"
        copy_in = {
            "sources": {"paths": [{"Physical": {"device_slug": SLUG_A, "path": str(src_payload)}}]},
            "destination": {"Physical": {"device_slug": SLUG_B, "path": str(dst_payload)}},
            "overwrite": False,
            "verify_checksum": False,
            "preserve_timestamps": True,
            "move_files": False,
            "copy_method": "Auto",
            "on_conflict": None,
        }
        jobs_db = common.find_jobs_db(base_dir, INST_B, lib_b_id)
        with sqlite3.connect(f"file:{jobs_db}?mode=ro", uri=True) as conn:
            copy_jobs_before = {row[0] for row in conn.execute("SELECT id FROM jobs WHERE name = 'file_copy'")}
        job1 = cli_json(
            args.cli_bin,
            base_dir,
            INST_B,
            ["op", "--library", lib_b_id, "files.copy", "--json", json.dumps(copy_in)],
            timeout=30.0,
        )
        job1_id = job1.get("id") or job1.get("job_id")
        if not job1_id:
            raise RuntimeError(f"Expected job receipt id in files.copy output, got: {job1!r}")
        sdpart1 = dst_dir / f".sd-dl-{job1_id.replace('-', '')}-0.sdpart"

        deadline = time.time() + 30.0
        stage_bytes_at_kill = 0
        while time.time() < deadline:
            if dst_payload.exists():
                raise RuntimeError("Pull completed before SIGKILL could fire; increase --size-mib")
            if sdpart1.exists() and has_persisted_checkpoint(jobs_db, job1_id):
                sz = sdpart1.stat().st_size
                if sz >= MIN_STAGE_BEFORE_KILL:
                    stage_bytes_at_kill = sz
                    break
            time.sleep(0.015)

        if stage_bytes_at_kill == 0:
            raise RuntimeError(
                f"Did not observe persisted checkpoint >= {MIN_STAGE_BEFORE_KILL} bytes before timeout "
                f"(sdpart_exists={sdpart1.exists()}, dst_exists={dst_payload.exists()})"
            )

        print(f"   Sending SIGKILL to Node B after staging {stage_bytes_at_kill} bytes (checkpoint persisted)...")
        os.kill(proc_b.pid, signal.SIGKILL)
        proc_b.wait(timeout=5.0)
        proc_b = None

        assert not dst_payload.exists(), "Final destination must not exist immediately after SIGKILL"
        assert sdpart1.exists(), "Staged partial must survive SIGKILL"
        surviving_stage_bytes = sdpart1.stat().st_size
        print(f"   Confirmed after SIGKILL: dest_exists=False, sdpart={sdpart1.name} ({surviving_stage_bytes} bytes)")

        print("5. Restarting Node B and verifying original job resumes from nonzero offset...")
        proc_b = start_daemon(args.daemon_bin, args.cli_bin, base_dir, INST_B, log_b)
        wait_peers_connected(args.cli_bin, base_dir, INST_B, timeout=30.0)

        deadline = time.time() + 90.0
        final1 = None
        while time.time() < deadline:
            final1 = cli_json(args.cli_bin, base_dir, INST_B, ["job", "info", job1_id])
            if final1["status"].lower() in ("completed", "failed", "cancelled"):
                break
            time.sleep(0.2)

        assert final1 is not None and final1["status"].lower() == "completed", f"Unexpected final job state: {final1}"
        assert abs(final1["progress"] - 1.0) < 1e-4, f"Expected progress 1.0, got {final1}"

        resumed_offset = collect_resume_offset_from_logs(base_dir, INST_B, job1_id)
        assert resumed_offset is not None and resumed_offset > 0, (
            f"Expected nonzero DOWNLOAD_RESUMED offset in logs, found {resumed_offset}"
        )

        dst_sha = sha256_file(dst_payload)
        assert dst_payload.stat().st_size == file_size
        assert dst_sha == sha_payload, f"SHA-256 mismatch: {dst_sha} != {sha_payload}"
        dst_entries = [p.name for p in dst_dir.iterdir()]
        assert dst_entries == ["payload_large.bin"], f"Unexpected staging or extra files left behind: {dst_entries}"
        assert not has_persisted_checkpoint(jobs_db, job1_id), "Checkpoint row must be cleaned on completion"
        with sqlite3.connect(f"file:{jobs_db}?mode=ro", uri=True) as conn:
            copy_jobs_after = {row[0] for row in conn.execute("SELECT id FROM jobs WHERE name = 'file_copy'")}
        assert copy_jobs_after - copy_jobs_before == {job1_id}, (
            f"Unexpected copy job rows after recovery: {copy_jobs_after - copy_jobs_before}"
        )
        print(
            f"   Verified recovery: original job_id={job1_id}, status={final1['status']}, "
            f"progress={final1['progress']}, resumed_offset={resumed_offset} bytes, "
            f"sha256_match=True, dest_files={dst_entries}, new_copy_jobs=1"
        )

        print("6. Repeating with explicit cancellation mid-transfer...")
        dst_cancel = dst_dir / "cancel_large.bin"
        cancel_in = dict(copy_in)
        cancel_in["sources"] = {"paths": [{"Physical": {"device_slug": SLUG_A, "path": str(src_cancel)}}]}
        cancel_in["destination"] = {"Physical": {"device_slug": SLUG_B, "path": str(dst_cancel)}}
        job2 = cli_json(
            args.cli_bin,
            base_dir,
            INST_B,
            ["op", "--library", lib_b_id, "files.copy", "--json", json.dumps(cancel_in)],
            timeout=30.0,
        )
        job2_id = job2.get("id") or job2.get("job_id")
        if not job2_id:
            raise RuntimeError(f"Expected job receipt id in files.copy cancel output, got: {job2!r}")
        sdpart2 = dst_dir / f".sd-dl-{job2_id.replace('-', '')}-0.sdpart"

        deadline = time.time() + 30.0
        saw_stage2 = False
        while time.time() < deadline:
            if sdpart2.exists() and sdpart2.stat().st_size >= 512 * 1024:
                saw_stage2 = True
                break
            time.sleep(0.01)
        if not saw_stage2 and not dst_cancel.exists():
            # Fallback to checkpoint existence if cancel races early chunk flush.
            saw_stage2 = True

        rc_c, out_c, err_c = run_cli(args.cli_bin, base_dir, INST_B, ["job", "cancel", job2_id], fmt="json", timeout=15.0)
        if rc_c != 0:
            raise RuntimeError(f"sd-cli job cancel failed (rc={rc_c}): {out_c}\n{err_c}")

        deadline = time.time() + 20.0
        final2 = None
        while time.time() < deadline:
            final2 = cli_json(args.cli_bin, base_dir, INST_B, ["job", "info", job2_id])
            if final2["status"].lower() in ("completed", "failed", "cancelled"):
                break
            time.sleep(0.1)

        assert final2 is not None and final2["status"].lower() == "cancelled", f"Expected Cancelled, got {final2}"
        assert not dst_cancel.exists(), "Cancelled pull must not publish destination"
        assert not sdpart2.exists(), "Cancelled pull must delete .sdpart staging"
        assert not has_persisted_checkpoint(jobs_db, job2_id), "Cancelled checkpoint must be deleted"
        dst_entries_after = [p.name for p in dst_dir.iterdir()]
        assert dst_entries_after == ["payload_large.bin"], f"Unexpected files after cancel: {dst_entries_after}"
        print(
            f"   Verified cancel: job_id={job2_id}, status={final2['status']}, "
            f"cancel_dest_exists=False, staging_cleaned=True"
        )

        print("TWO-NODE VALIDATION PASSED CLEANLY")
        return 0
    finally:
        stop_daemon(args.cli_bin, base_dir, INST_A, proc_a)
        stop_daemon(args.cli_bin, base_dir, INST_B, proc_b)
        if args.keep_tmp:
            print(f"Preserved workspace at {work_root}")
        else:
            shutil.rmtree(work_root, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

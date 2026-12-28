#!/usr/bin/env python3
"""Read-only, two-node live enumeration demonstration. Credentials stay in memory.

The reader stays `grant_only` for the whole run, so the bearer grant is its only
way to see the owner's files and legacy catalog replication must give it nothing.

    cargo build --locked -p sd-cli -p sd-core --bin sd-cli --bin sd-daemon
    cargo build --locked -p sd-core --example local_relay
    python3 development/two_node_enumeration_validation.py
"""

import argparse
import json
import shutil
import socket
import subprocess
import time
from pathlib import Path

import two_node_common as common
from two_node_resumable_validation import stop_daemon, run_cli

ROOT = Path(__file__).resolve().parent.parent
OWNER, READER = "enum_owner", "enum_reader"


def cli(args, base, instance, words):
    rc, out, _ = run_cli(args.cli_bin, base, instance, words, timeout=90)
    if rc:
        raise RuntimeError("demonstration setup CLI request failed")
    return json.loads(out)


class RpcError(RuntimeError):
    def __init__(self, response):
        super().__init__("authenticated demonstration RPC request failed")
        self.response = str(response)


def rpc(base, instance, method, payload, library=None, device=None):
    port = common.instance_port(instance)
    secret = (base / "instances" / instance / "rpc.secret").read_text().strip()
    envelope = "Query" if method.startswith("query:") else "Action"
    with socket.create_connection(("127.0.0.1", port), timeout=60) as connection:
        stream = connection.makefile("rwb")
        stream.write((json.dumps({"auth": secret}) + "\n").encode())
        stream.write((json.dumps({envelope: {
            "method": method, "library_id": library, "payload": payload, "device": device,
        }}) + "\n").encode())
        stream.flush()
        response = json.loads(stream.readline())
    if "JsonOk" not in response:
        raise RpcError(response)
    return response["JsonOk"]


def start_daemon(daemon, cli_bin, base, instance, log):
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("ab") as output:
        process = common.spawn(
            [str(daemon), "--data-dir", str(base), "--instance", instance, "--no-default-sources"],
            stdout=output, stderr=subprocess.STDOUT,
        )
    try:
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError("demonstration daemon exited before readiness")
            try:
                rpc(base, instance, "query:core.status", None)
                return process
            except (OSError, RuntimeError, ValueError):
                time.sleep(0.25)
        raise RuntimeError("demonstration daemon readiness deadline expired")
    except BaseException:
        common.kill_group(process)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--daemon-bin", type=Path, default=ROOT / "target/debug/sd-daemon")
    parser.add_argument("--cli-bin", type=Path, default=ROOT / "target/debug/sd-cli")
    parser.add_argument("--output", type=Path, help="also write the summary to this file")
    common.add_arguments(parser)
    args = parser.parse_args()
    work = common.make_workspace(args.tmp_root, "sd-enumeration-", 512)
    base = work / "base"
    source = work / "source"
    source.mkdir()
    (source / "baseline").write_bytes(b"")
    processes = {}
    try:
        common.isolate_environment(work)
        print(f"Relay: {common.start_relay(args.relay_bin, args.public_relay)}")
        for instance in (OWNER, READER):
            common.require_free_port(instance)
        for instance, slug in [(OWNER, "enum-owner"), (READER, "enum-reader")]:
            processes[instance] = start_daemon(args.daemon_bin, args.cli_bin, base, instance, work / f"{instance}.log")
            rpc(base, instance, "action:device.update.input", {"name": slug, "slug": slug})
        for instance in [OWNER, READER]:
            stop_daemon(args.cli_bin, base, instance, processes[instance])
            processes[instance] = start_daemon(args.daemon_bin, args.cli_bin, base, instance, work / f"{instance}.log")
        owner_library = cli(args, base, OWNER, ["library", "create", "EnumerationOwner"])["library_id"]
        reader_library = cli(args, base, READER, ["library", "create", "EnumerationReader"])["library_id"]
        tracked = rpc(base, OWNER, "action:sources.track.input", {"path": str(source), "name": "enum-source"}, owner_library)
        source_id = tracked["id"]
        code = cli(args, base, OWNER, ["network", "pair", "generate"])
        cli(args, base, READER, ["network", "pair", "join", code["qr_json"]])
        listing_input = {
            "path": {"Physical": {"device_slug": "enum-owner", "path": str(source)}},
            "limit": None, "include_hidden": True, "sort_by": "name", "folders_first": False,
        }
        for instance in [OWNER, READER]:
            common.paired_peer(lambda words: cli(args, base, instance, words))
        common.require_grant_only(lambda words: cli(args, base, OWNER, words))

        def legacy_replica():
            synced = rpc(base, READER, "action:mounts.sync_peers.input", {})
            assert (synced["devices"], synced["sources"]) == (0, 0), "grant_only peer replicated"
            try:
                rpc(base, READER, "query:files.directory_listing", listing_input, reader_library)
            except RpcError as error:
                assert "no replica of device" in error.response, "unexpected listing failure"
                return 0
            raise AssertionError("grant_only peer sees the owner's catalog")

        before = legacy_replica()
        expected = {"baseline": "File", ".雪-😀": "File", "nested": "Directory"}
        (source / ".雪-😀").write_bytes(b"")
        (source / "nested" / "empty").mkdir(parents=True)
        (source / "nested" / "zero").write_bytes(b"")
        for index in range(600):
            name = f"file-{index:04}"
            (source / name).write_bytes(b"")
            expected[name] = "File"
        issued = rpc(base, OWNER, "action:grants.create.input",
                     {"path": str(source), "caps": "read", "label": "enumeration demonstration"}, owner_library)
        token = issued["token"]

        def enumerate_command(command):
            return rpc(base, READER, "query:agent.enumerate_directory", {
                "serving_library_id": owner_library, "source_id": source_id,
                "token": token, "command": command,
            }, owner_library, "enum-owner")

        first = enumerate_command({"kind": "open", "source_relative_segments": []})
        assert first["kind"] == "page", "live open failed"
        assert enumerate_command({"kind": "next", "cursor": first["cursor"], "page_number": 0}) == first
        actual = {}
        pages = []
        page = first
        while True:
            assert page["kind"] == "page" and not page["incomplete"]
            assert len(page["entries"]) <= 256
            for entry in page["entries"]:
                assert entry["result"] == "observed"
                assert entry["name"] not in actual
                actual[entry["name"]] = entry["entry_type"]
            pages.append(len(page["entries"]))
            if page["end_of_directory"]:
                break
            page = enumerate_command({"kind": "next", "cursor": page["cursor"], "page_number": page["page_number"] + 1})
        assert actual == expected
        nested = enumerate_command({"kind": "open", "source_relative_segments": ["nested"]})
        assert {e["name"]: e["entry_type"] for e in nested["entries"]} == {"empty": "Directory", "zero": "File"}
        empty = enumerate_command({"kind": "open", "source_relative_segments": ["nested", "empty"]})
        assert empty["end_of_directory"] and empty["entries"] == []
        after = legacy_replica()
        common.require_grant_only(lambda words: cli(args, base, OWNER, words))
        rpc(base, OWNER, "action:grants.revoke.input", {"id": issued["grant"]["id"]}, owner_library)
        denied = enumerate_command({"kind": "next", "cursor": page["cursor"], "page_number": page["page_number"]})
        assert denied == {"kind": "error", "code": "Unauthorized"}
        logs_clean = all(token not in p.read_text(errors="replace") for p in work.rglob("*") if p.is_file() and ".log" in p.name)
        assert logs_clean, "credential appeared in a log"
        summary = json.dumps({
            "platform": "Linux, same-host two-daemon demonstration, debug build",
            "owner_peer_mode": common.GRANT_ONLY,
            "entries": len(actual), "page_sizes": pages, "exact_names_and_types": True,
            "replay_equal": True, "nested_and_empty": True,
            "browser_count_before": before, "browser_count_after": after,
            "revoked_page_error": denied["code"], "credentials_absent_from_logs": logs_clean,
            "downloads_dispatched": False,
        }, indent=2) + "\n"
        if args.output:
            args.output.write_text(summary)
        print(summary, end="")
        print(f"PASS: {len(actual)} exact entries, pages={pages}, grant revocation enforced")
    finally:
        for instance, process in processes.items():
            stop_daemon(args.cli_bin, base, instance, process)
        if args.keep_tmp:
            print(f"Preserved workspace at {work}")
        else:
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()

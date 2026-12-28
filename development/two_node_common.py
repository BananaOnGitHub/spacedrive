# SPDX-License-Identifier: Apache-2.0
"""Process, workspace and trust handling shared by the two-node scripts.

Linux only. Every run gets its own workspace and HOME, every child process is
killed when the script ends, and trust is granted only where a script asks.
"""

from __future__ import annotations

import atexit
import ctypes
import json
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path
from typing import Callable

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_RELAY_BIN = ROOT / "target/debug/examples/local_relay"

GRANT_ONLY = "grant_only"
LEGACY_TRUSTED = "legacy_trusted"

_PR_SET_PDEATHSIG = 1
_libc = ctypes.CDLL(None, use_errno=True)
_children: list[subprocess.Popen] = []
_real_home = Path.home()


def _die_with_parent() -> None:
    # Covers the case no handler can: the script itself being SIGKILLed.
    _libc.prctl(_PR_SET_PDEATHSIG, signal.SIGKILL)


def spawn(cmd: list[str], **kwargs) -> subprocess.Popen:
    """Start a child in its own process group and remember to kill it."""
    proc = subprocess.Popen(cmd, start_new_session=True, preexec_fn=_die_with_parent, **kwargs)
    _children.append(proc)
    return proc


def kill_group(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.wait(timeout=10.0)


def _kill_all() -> None:
    for proc in _children:
        kill_group(proc)


def _exit_on_signal(signum, _frame) -> None:
    # Unwind normally so `finally` blocks and atexit handlers run.
    raise SystemExit(128 + signum)


atexit.register(_kill_all)
signal.signal(signal.SIGTERM, _exit_on_signal)
signal.signal(signal.SIGHUP, _exit_on_signal)


def add_arguments(parser) -> None:
    """Options every two-node script takes."""
    parser.add_argument(
        "--tmp-root",
        type=Path,
        default=Path(os.environ.get("TMPDIR") or "/var/tmp"),
        help="parent of the run's workspace; use a disk, not tmpfs, for large runs",
    )
    parser.add_argument("--keep-tmp", action="store_true", help="keep the workspace (holds test keys)")
    parser.add_argument("--relay-bin", type=Path, default=DEFAULT_RELAY_BIN)
    parser.add_argument(
        "--public-relay",
        action="store_true",
        help="use the public n0 relays instead of starting a local one",
    )


def make_workspace(tmp_root: Path, prefix: str, need_mib: int) -> Path:
    tmp_root.mkdir(parents=True, exist_ok=True)
    free_mib = shutil.disk_usage(tmp_root).free // (1024 * 1024)
    if free_mib < need_mib:
        raise RuntimeError(
            f"{tmp_root} has {free_mib} MiB free and this run needs {need_mib} MiB; pass --tmp-root"
        )
    return Path(tempfile.mkdtemp(prefix=prefix, dir=tmp_root))


def isolate_environment(work: Path) -> None:
    """Point HOME and XDG at the workspace and drop inherited SD_* settings.

    Changes this process's environment, which every daemon and CLI call
    inherits.
    """
    home = work / "home"
    home.mkdir(parents=True, exist_ok=True)
    for name in list(os.environ):
        if name.startswith("SD_"):
            del os.environ[name]
    os.environ["HOME"] = str(home)
    for name, sub in (
        ("XDG_DATA_HOME", ".local/share"),
        ("XDG_CONFIG_HOME", ".config"),
        ("XDG_CACHE_HOME", ".cache"),
        ("XDG_STATE_HOME", ".local/state"),
    ):
        os.environ[name] = str(home / sub)


def start_relay(relay_bin: Path, public_relay: bool) -> str:
    """Start the loopback relay and point the daemons at it.

    Endpoint discovery still publishes to dns.iroh.link. There is no setting
    that turns that off.
    """
    if public_relay:
        return "public"
    if not relay_bin.exists():
        raise RuntimeError(
            f"missing {relay_bin}; build it with "
            "`cargo build -p sd-core --example local_relay`, or pass --public-relay"
        )
    proc = spawn([str(relay_bin)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    watchdog = threading.Timer(30.0, kill_group, [proc])
    watchdog.start()
    url = proc.stdout.readline().strip()
    watchdog.cancel()
    if not url.startswith("http://127.0.0.1:"):
        kill_group(proc)
        raise RuntimeError("local relay did not report a loopback URL")
    os.environ["SD_RELAY_URL"] = url
    return "local"


def require_free_port(instance: str) -> None:
    """Refuse to run beside a daemon already listening on an instance's port."""
    port = instance_port(instance)
    with socket.socket() as probe:
        probe.settimeout(1.0)
        if probe.connect_ex(("127.0.0.1", port)) == 0:
            raise RuntimeError(f"port {port} for {instance} is already in use")


def instance_port(instance: str) -> int:
    return 6970 + sum(instance.encode()) % 1000


def describe(args: list[str]) -> str:
    """A command line safe to print: the pairing code carries credentials."""
    words = list(args)
    if "join" in words[:-1]:
        words[words.index("join") + 1] = "<pairing-code>"
    return " ".join(words)


def find_jobs_db(base_dir: Path, instance: str, library_id: str) -> Path:
    # Library directories are named after the library, so match on its config.
    for config in (base_dir / "instances" / instance).rglob("library.json"):
        if json.loads(config.read_text())["id"] == library_id:
            return config.parent / "jobs.db"
    raise RuntimeError(f"no library {library_id} on {instance}")


Call = Callable[[list[str]], object]


def paired_peer(call: Call, timeout: float = 30.0) -> dict:
    """The one device this node has paired with."""
    deadline = time.monotonic() + timeout
    while True:
        devices = call(["network", "devices"])["devices"]
        if len(devices) == 1:
            return devices[0]
        if time.monotonic() > deadline:
            raise RuntimeError(f"expected one paired device, found {len(devices)}")
        time.sleep(0.3)


def data_access_mode(call: Call, device_id: str) -> str:
    query = json.dumps({"device_id": device_id})
    return call(["op", "network.device.data_access.get", "--json", query])["mode"]


def require_grant_only(call: Call) -> str:
    """Assert the paired device has no legacy access, and return its id."""
    peer = paired_peer(call)
    listed = peer.get("dataAccessMode")
    effective = data_access_mode(call, peer["id"])
    if listed is None:
        raise RuntimeError(
            "the device listing has no dataAccessMode, so sd-cli or sd-daemon predates peer "
            "access modes. Rebuild both: a workspace-wide cargo build or clippy can overwrite "
            "target/debug with the copies in target/release"
        )
    if listed != GRANT_ONLY or effective != GRANT_ONLY:
        raise RuntimeError(f"expected a grant_only peer, listed={listed} effective={effective}")
    return peer["id"]


def trust_peer(call: Call) -> None:
    """The owner opting its paired device into legacy access.

    Confirms the pairing default first, so a build that trusts new peers by
    itself fails here.
    """
    device_id = require_grant_only(call)
    change = json.dumps({"device_id": device_id, "mode": LEGACY_TRUSTED})
    call(["op", "network.device.data_access", "--json", change])
    effective = data_access_mode(call, device_id)
    if effective != LEGACY_TRUSTED:
        raise RuntimeError(f"legacy_trusted did not take effect: {effective}")


def redact(text: str, work: Path) -> str:
    """Remove machine identifiers from anything written outside the workspace."""
    for old, new in (
        (str(work), "<workspace>"),
        (str(ROOT), "<repo>"),
        (str(_real_home), "$HOME"),
        (socket.gethostname(), "<host>"),
    ):
        text = text.replace(old, new)
    return text

"""P9 M2f (item (s)): a server process freezes its loaded state for the GC, so full
collections skip it (scripts/bench_gc.py: 1M keys, gen-2 pauses 59-124 ms to 6-7 ms).
In-process nodes never freeze: freezing is process-wide."""

from __future__ import annotations

import gc
import logging
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

from miniredis import gc_freeze
from tests.test_leader_recovery import _free_ports

_SERVER = (
    "import os, sys; open(sys.argv[1], 'w').write(str(os.getpid())); "
    "sys.argv = ['miniredis-server', *sys.argv[2:]]; "
    "from miniredis.server import main; main()"
)


def test_after_load_does_nothing_unless_the_server_enabled_it(monkeypatch) -> None:
    monkeypatch.setattr(gc_freeze, "_enabled", False)
    before = gc.get_freeze_count()
    gc_freeze.after_load("a test", collect=True)
    assert gc.get_freeze_count() == before


def test_after_load_freezes_what_is_alive(monkeypatch, caplog) -> None:
    monkeypatch.setattr(gc_freeze, "_enabled", True)
    kept = [set() for _ in range(100)]  # tracked, alive
    try:
        with caplog.at_level(logging.INFO, logger="miniredis.gc_freeze"):
            gc_freeze.after_load("a test", collect=True)
        assert gc.get_freeze_count() >= len(kept)
        assert "objects frozen after a test" in caplog.text
    finally:
        gc.unfreeze()


def _start_and_stop(tmp_path: Path, *flags: str) -> str:
    """Start a one-node server process with a ledger, wait until it serves, stop it;
    its log."""
    port, grpc_port = _free_ports(2)
    pid_file = tmp_path / f"pid{port}"
    args = ["--node-id", "solo", "--port", str(port), "--grpc-port", str(grpc_port)]
    args += ["--data-dir", str(tmp_path / f"data{port}"), *flags]
    proc = subprocess.Popen(
        [sys.executable, "-c", _SERVER, str(pid_file), *args],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and proc.poll() is None:
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
                break
            except OSError:
                time.sleep(0.1)
        else:
            pytest.fail(f"the server did not start: exit {proc.poll()}")
    finally:
        inner = int(pid_file.read_text()) if pid_file.exists() else None
        proc.terminate()
        if inner is not None and inner != proc.pid:  # a venv launcher's child (Windows)
            try:
                os.kill(inner, signal.SIGTERM)
            except OSError:
                pass
        _, log = proc.communicate(timeout=15)
    return log


def test_a_server_process_freezes_after_startup_unless_told_not_to(tmp_path: Path) -> None:
    assert "objects frozen after startup" in _start_and_stop(tmp_path)
    assert "objects frozen" not in _start_and_stop(tmp_path, "--no-gc-freeze")


def test_the_merkle_trees_key_sets_are_not_tracked_by_the_cyclic_gc() -> None:
    """P9 M2f root cause (item (s)): the per-bucket key sets hold one entry per key. As
    sets they were tracked and traversed by every full collection (1M keys: 59-124 ms);
    as dicts of bytes keys and None values CPython does not track them, after sets,
    deletes and a reset alike, so objects created after ``gc.freeze()`` cost nothing here."""
    from miniredis.storage import Store

    store = Store()
    for i in range(2_000):
        store.set(b"key-%d" % i, b"v")
    store.delete(b"key-7")
    buckets = store.merkle._keys
    assert sum(len(b) for b in buckets) == 1_999
    assert not any(gc.is_tracked(b) for b in buckets), "a tracked bucket: a full GC traverses it"
    store.merkle.reset([b"a", b"b"])
    assert not any(gc.is_tracked(b) for b in store.merkle._keys)
    assert store.merkle.root  # still hashes its buckets

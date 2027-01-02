"""Run one miniredis node with benchmark instrumentation (P9 milestone 1).

    python scripts/bench_node.py <miniredis.server arguments>

Environment:

* ``MINIREDIS_BENCH_STATS``: a JSON-lines file; one record per second (required).
* ``MINIREDIS_BENCH_INSTRUMENT=0``: no wrappers, no probes; the file then only gets
  the process id and CPU time (the overhead baseline).
* ``MINIREDIS_BENCH_BATCH=<n>``: experiment only, entries per AppendEntries
  (``log_replicator.BATCH``, 64 in the product).
* ``MINIREDIS_BENCH_ARGS="--flag value ..."``: extra server flags for every node (A/B of
  a setting, e.g. ``--max-writes-in-flight 0``).

The wrappers are benchmark-only and change nothing in the product code: they are
installed on the classes before the node is built (gRPC binds servicer methods when
its server starts). Each record carries cumulative counters, so a benchmark step
takes the difference between two records:

* ``append_sent`` / ``append_sent_entries`` / ``append_sent_bytes`` / ``append_sent_empty``:
  AppendEntries requests this node sent as leader, their entries and bytes;
* ``append_recv`` / ``append_recv_entries``: AppendEntries this node received;
* ``proposals``: entries the leader appended for clients (``LogReplicator.propose``);
* ``fsyncs`` / ``fsync_s``: ledger fsyncs (the group-commit thread) and their time;
* ``commit_lock_acquires`` / ``commit_lock_wait_s``: the write path's commit lock;
* ``apply_lock_acquires``: the Raft apply lock;
* ``commits`` / ``commit_ok`` / ``commit_s``: ``WritePath.commit`` calls (client writes);
* ``quorum_wait_s`` / ``durable_wait_s``: time waiting for the commit and for the fsync.

Per-second samples: event-loop lag (a thread posts a callback every 5 ms with
``call_soon_threadsafe`` and the loop records how long it took to run it, so the
Windows 15.6 ms timer tick does not quantize it), GC pauses per generation
(``gc.callbacks``), commit-lock waits and quorum waits, and every 100 ms the writes in
flight (``WritePath.in_flight``: appended, not answered yet).
"""

from __future__ import annotations

import asyncio
import atexit
import collections
import faulthandler
import gc
import inspect
import json
import os
import sys
import threading
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
# MINIREDIS_BENCH_SRC: another tree's src/ (the A side of an A/B run), else this tree's.
sys.path.insert(0, os.environ.get("MINIREDIS_BENCH_SRC") or str(ROOT / "src"))

STATS_PATH = os.environ.get("MINIREDIS_BENCH_STATS")
INSTRUMENT = os.environ.get("MINIREDIS_BENCH_INSTRUMENT", "1") != "0"
LAG_PERIOD_S = 0.005

_guard = threading.Lock()
counters: dict[str, float] = {
    key: 0
    for key in (
        "append_sent",
        "append_sent_entries",
        "append_sent_bytes",
        "append_sent_empty",
        "append_recv",
        "append_recv_entries",
        "proposals",
        "fsyncs",
        "fsync_s",
        "commit_lock_acquires",
        "commit_lock_wait_s",
        "apply_lock_acquires",
        "commits",
        "commit_ok",
        "commit_s",
        "quorum_waits",
        "quorum_wait_s",
        "durable_waits",
        "durable_wait_s",
        "gc_0",
        "gc_1",
        "gc_2",
        "gc_s",
        "read_index_served",
        "read_index_lease",
        "read_index_s",
        "follower_read_index",
        "follower_read_index_failed",
        "follower_read_index_s",
    )
}
samples: dict[str, list[Any]] = {
    "lag_ms": [],
    "gc_ms": [],
    "lock_wait_ms": [],
    "quorum_wait_ms": [],
    "read_index_ms": [],  # the leader's handling of one ReadIndex RPC
    "follower_read_index_ms": [],  # a follower's ReadIndex round trip (send to reply or failure)
    "in_flight": [],  # the write path's writes appended and not answered, every 100 ms
}


# GC pauses, (generation, seconds). The gc callback takes no lock: a collection can run on
# any thread while it holds _guard (in add, sample or snapshot), and a callback waiting for
# _guard there would deadlock the whole process (P9: it froze nodes mid-benchmark).
# deque.append is atomic under the GIL; snapshot() drains the pauses into the counters.
gc_pauses: collections.deque[tuple[int, float]] = collections.deque()
_gc_started: dict[int, float] = {}


def on_gc(phase: str, info: dict[str, Any]) -> None:
    if phase == "start":
        _gc_started[threading.get_ident()] = time.perf_counter()
        return
    began = _gc_started.pop(threading.get_ident(), None)
    if began is not None:
        gc_pauses.append((int(info.get("generation", 0)), time.perf_counter() - began))


def add(key: str, amount: float = 1) -> None:
    with _guard:
        counters[key] += amount


def sample(key: str, value: Any) -> None:
    with _guard:
        samples[key].append(value)


def snapshot() -> tuple[dict[str, float], dict[str, list[Any]]]:
    """The counters and the samples since the last call (the GC pauses drained in first)."""
    with _guard:
        for _ in range(len(gc_pauses)):  # pauses of collections during this call: next time
            generation, paused = gc_pauses.popleft()
            counters[f"gc_{generation}"] += 1
            counters["gc_s"] += paused
            samples["gc_ms"].append([generation, round(paused * 1000, 3)])
        taken = {k: v for k, v in samples.items()}
        for k in samples:
            samples[k] = []
        return dict(counters), taken


def _dump_forever() -> None:
    assert STATS_PATH is not None
    with open(STATS_PATH, "a", encoding="utf-8") as out:
        while True:
            totals, taken = snapshot()
            times = os.times()
            record = {
                "t": time.time(),
                "pid": os.getpid(),
                "cpu_s": times.user + times.system,
                "instrumented": INSTRUMENT,
                "counters": totals,
                **taken,
            }
            out.write(json.dumps(record, separators=(",", ":")) + "\n")
            out.flush()
            time.sleep(1.0)


# ── wrappers ─────────────────────────────────────────────────────────


def _install() -> None:
    from miniredis import ledger_fsync
    from miniredis.election.raft import RaftElection
    from miniredis.node import MiniRedisNode
    from miniredis.replication.append_service import AppendEntriesService
    from miniredis.replication.log_replicator import LogReplicator
    from miniredis.write_path import WritePath

    class TimedLock(asyncio.Lock):
        def __init__(self, name: str) -> None:
            super().__init__()
            self._bench_name = name

        async def acquire(self) -> bool:
            started = time.perf_counter()
            result = await super().acquire()
            waited = time.perf_counter() - started
            add(f"{self._bench_name}_acquires")
            if self._bench_name == "commit_lock":
                add("commit_lock_wait_s", waited)
                sample("lock_wait_ms", round(waited * 1000, 3))
            return result

    real_fsync = ledger_fsync._fsync

    def fsync(fd: int) -> None:
        started = time.perf_counter()
        real_fsync(fd)
        add("fsyncs")
        add("fsync_s", time.perf_counter() - started)

    ledger_fsync._fsync = fsync  # GroupCommit instances take it when they are built

    write_path_init = WritePath.__init__

    def write_path_init_timed(self: Any, *args: Any, **kwargs: Any) -> None:
        write_path_init(self, *args, **kwargs)
        self._lock = TimedLock("commit_lock")

    WritePath.__init__ = write_path_init_timed

    raft_init = RaftElection.__init__

    def raft_init_timed(self: Any, *args: Any, **kwargs: Any) -> None:
        raft_init(self, *args, **kwargs)
        self._apply_lock = TimedLock("apply_lock")

    RaftElection.__init__ = raft_init_timed

    commit = WritePath.commit

    async def commit_timed(self: Any, *args: Any, **kwargs: Any) -> bytes:
        started = time.perf_counter()
        reply = await commit(self, *args, **kwargs)
        add("commits")
        add("commit_s", time.perf_counter() - started)
        if isinstance(reply, bytes) and reply.startswith(b"+OK"):
            add("commit_ok")
        return reply

    WritePath.commit = commit_timed

    acknowledge = WritePath.acknowledge

    async def acknowledge_timed(self: Any, record: Any, reply: bytes) -> bytes:
        started = time.perf_counter()
        try:
            return await acknowledge(self, record, reply)
        finally:
            add("durable_waits")
            add("durable_wait_s", time.perf_counter() - started)

    WritePath.acknowledge = acknowledge_timed

    outcome = LogReplicator.outcome
    static = isinstance(inspect.getattr_static(LogReplicator, "outcome"), staticmethod)  # before P9 a4

    async def outcome_timed(*args: Any) -> Any:  # (future, timeout_s), after a4 with self first
        started = time.perf_counter()
        try:
            return await outcome(*args)
        finally:
            waited = time.perf_counter() - started
            add("quorum_waits")
            add("quorum_wait_s", waited)
            sample("quorum_wait_ms", round(waited * 1000, 3))

    setattr(LogReplicator, "outcome", staticmethod(outcome_timed) if static else outcome_timed)  # noqa: B010

    propose = LogReplicator.propose

    def propose_counted(self: Any, *args: Any, **kwargs: Any) -> Any:
        result = propose(self, *args, **kwargs)
        add("proposals")
        return result

    LogReplicator.propose = propose_counted

    call = LogReplicator._call

    def call_counted(self: Any, target: str, request: Any) -> Any:
        entries = len(request.entries)
        add("append_sent")
        add("append_sent_entries", entries)
        add("append_sent_bytes", request.ByteSize())
        if not entries:
            add("append_sent_empty")
        return call(self, target, request)

    LogReplicator._call = call_counted

    append_entries = AppendEntriesService.AppendEntries

    async def append_entries_counted(self: Any, request: Any, context: Any) -> Any:
        add("append_recv")
        add("append_recv_entries", len(request.entries))
        return await append_entries(self, request, context)

    AppendEntriesService.AppendEntries = append_entries_counted

    gc.callbacks.append(on_gc)

    # ReadIndex (follower reads only): the leader's handling time, lease path or a
    # confirmation round, and the follower's round trip.
    from miniredis.election.raft_reads import RaftReads

    on_read_index = RaftReads.on_read_index

    async def on_read_index_timed(self: Any, request: Any) -> Any:
        lease = self._lease_holds()
        started = time.perf_counter()
        try:
            return await on_read_index(self, request)
        finally:
            took = time.perf_counter() - started
            add("read_index_served")
            add("read_index_lease", 1 if lease else 0)
            add("read_index_s", took)
            sample("read_index_ms", round(took * 1000, 3))

    RaftReads.on_read_index = on_read_index_timed

    follower_index = RaftReads._follower_index

    async def follower_index_timed(self: Any, deadline: float) -> Any:
        started = time.perf_counter()
        try:
            return await follower_index(self, deadline)
        except BaseException:
            add("follower_read_index_failed")
            raise
        finally:
            took = time.perf_counter() - started
            add("follower_read_index")
            add("follower_read_index_s", took)
            sample("follower_read_index_ms", round(took * 1000, 3))

    RaftReads._follower_index = follower_index_timed

    node_start = MiniRedisNode.start

    async def start_probed(self: Any) -> None:
        await node_start(self)
        loop = asyncio.get_running_loop()
        in_flight = getattr(self.dispatcher.write_path, "in_flight", None)  # None on older trees

        def probe() -> None:
            ticks = 0
            while True:
                posted = time.perf_counter()
                ticks += 1
                try:
                    loop.call_soon_threadsafe(
                        lambda p=posted: sample("lag_ms", round((time.perf_counter() - p) * 1000, 3))
                    )
                    if in_flight is not None and ticks % 20 == 0:
                        loop.call_soon_threadsafe(lambda: sample("in_flight", in_flight.count))
                except RuntimeError:  # the loop closed
                    return
                time.sleep(LAG_PERIOD_S)

        threading.Thread(target=probe, name="bench-lag-probe", daemon=True).start()

    MiniRedisNode.start = start_probed


def main() -> None:
    if STATS_PATH is None:
        raise SystemExit("MINIREDIS_BENCH_STATS is required")
    faulthandler.enable()  # a native crash prints its traceback into the node's log
    # The last line of a normal exit: a log that ends without it means the process was
    # killed from outside or died natively (bench_cluster reads it).
    atexit.register(lambda: print("bench_node: interpreter exiting", file=sys.stderr, flush=True))
    if INSTRUMENT:
        _install()
    if os.environ.get("MINIREDIS_BENCH_BATCH"):
        from miniredis.replication import log_replicator

        log_replicator.BATCH = int(os.environ["MINIREDIS_BENCH_BATCH"])  # read at each send
    threading.Thread(target=_dump_forever, name="bench-stats", daemon=True).start()
    import miniredis
    from miniredis.server import main as server_main

    print(f"bench_node: miniredis from {Path(miniredis.__file__).parent}", file=sys.stderr, flush=True)

    sys.argv = ["miniredis-server", *sys.argv[1:], *os.environ.get("MINIREDIS_BENCH_ARGS", "").split()]
    server_main()


if __name__ == "__main__":
    main()

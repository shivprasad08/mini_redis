"""Pure helpers for the P9 throughput benchmark: percentiles, step summaries, the
saturation point, and py-spy stack buckets. No I/O, so the tests can check them.

Latency here is always measured from a request's *scheduled* send time (open loop),
so a slow reply delays the measurement of the requests queued behind it instead of
hiding them (coordinated omission).
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

PERCENTILES = (50.0, 99.0, 99.9)


def percentile(sorted_values: Sequence[float], p: float) -> float | None:
    """The nearest-rank percentile of an ascending sequence (None when empty)."""
    if not sorted_values:
        return None
    rank = math.ceil(p / 100.0 * len(sorted_values))
    return sorted_values[min(max(rank, 1), len(sorted_values)) - 1]


def distribution(values: Iterable[float], scale: float = 1000.0) -> dict[str, Any]:
    """n, p50, p99, p99.9 and max of *values* (seconds), reported in ms by default."""
    ordered = sorted(values)
    out: dict[str, Any] = {"n": len(ordered)}
    for p in PERCENTILES:
        value = percentile(ordered, p)
        out[f"p{p:g}"] = None if value is None else round(value * scale, 3)
    out["max"] = round(ordered[-1] * scale, 3) if ordered else None
    return out


@dataclass
class Step:
    """One offered-rate step of a sweep, as the analysis needs it."""

    offered: float  # requests per second scheduled
    achieved: float  # successful replies per second completed inside the window
    p50_ms: float | None
    p99_ms: float | None
    error_rate: float = 0.0
    extra: dict[str, Any] = field(default_factory=dict)


def summarize_requests(
    records: Sequence[Sequence[float]], window: tuple[float, float], shed: int
) -> dict[str, Any]:
    """Summarize one step's request records.

    Each record is ``(scheduled, done, latency, service, is_write, ok)`` with times as
    offsets in seconds; warm-up requests have negative scheduled times. *window* is the
    measured interval. Achieved throughput counts every successful completion inside
    the window, whenever the request was scheduled (a backlog from the warm-up still
    counts); latency covers every request scheduled in the window (a timed-out or
    unfinished one at its elapsed time, a lower bound). Failed requests scheduled in the
    window and *shed* ones (dropped by the generator's in-flight cap) count against the
    requests offered in the window.
    """
    start, end = window
    seconds = end - start
    scheduled = [r for r in records if start <= r[0] < end]
    completed_ok = sum(1 for r in records if r[5] and start <= r[1] < end)
    writes_ok = sum(1 for r in records if r[5] and r[4] and start <= r[1] < end)
    latencies = [r[2] for r in scheduled]
    service = [r[3] for r in scheduled]
    writes = [r[2] for r in scheduled if r[4]]
    reads = [r[2] for r in scheduled if not r[4]]
    offered_n = len(scheduled) + shed
    errors = sum(1 for r in scheduled if not r[5])

    def goodput(deadline_s: float) -> float:
        # Requests scheduled in the window answered with success within *deadline_s* of their
        # scheduled time: a later success is a timeout (and a retry) for a real client.
        within = sum(1 for r in scheduled if r[5] and r[2] <= deadline_s)
        return round(within / seconds, 2) if seconds > 0 else 0.0

    return {
        "offered_in_window": offered_n,
        "achieved_per_s": round(completed_ok / seconds, 2) if seconds > 0 else 0.0,
        "achieved_writes_per_s": round(writes_ok / seconds, 2) if seconds > 0 else 0.0,
        "goodput_1s_per_s": goodput(1.0),
        "goodput_500ms_per_s": goodput(0.5),
        "latency_ms": distribution(latencies),
        "service_ms": distribution(service),
        "write_latency_ms": distribution(writes),
        "read_latency_ms": distribution(reads),
        "errors": errors,
        "shed": shed,
        "error_rate": round((errors + shed) / offered_n, 4) if offered_n else 0.0,
    }


def saturation_point(steps: Sequence[Step], keep_up: float = 0.95, p99_factor: float = 5.0) -> dict[str, Any]:
    """The knee of a sweep.

    The saturation point is the highest offered rate at which the cluster still keeps
    up (achieved at least *keep_up* of offered, errors under 1%) and p99 stays within
    *p99_factor* times the p99 of the lowest step. Also returns the highest achieved
    throughput of any step (the ceiling, reached past the knee at worse latency).
    """
    if not steps:
        return {
            "saturation_offered": None,
            "saturation_achieved": None,
            "max_achieved": None,
            "reason": "no steps",
        }
    base = next((s.p99_ms for s in steps if s.p99_ms is not None), None)
    best: Step | None = None
    reason = "never saturated within the sweep"
    for step in steps:
        keeps_up = step.achieved >= keep_up * step.offered and step.error_rate < 0.01
        latency_ok = base is None or step.p99_ms is None or step.p99_ms <= p99_factor * base
        if keeps_up and latency_ok:
            best = step
            continue
        why = []
        if not keeps_up:
            why.append(f"achieved {step.achieved:g}/s < {keep_up:g} x offered {step.offered:g}/s")
            if step.error_rate >= 0.01:
                why.append(f"errors {step.error_rate:.1%}")
        if not latency_ok:
            why.append(f"p99 {step.p99_ms:g} ms > {p99_factor:g} x {base:g} ms")
        reason = f"at offered {step.offered:g}/s: " + "; ".join(why)
        break
    return {
        "saturation_offered": best.offered if best else None,
        "saturation_achieved": best.achieved if best else None,
        "max_achieved": max(s.achieved for s in steps),
        "reason": reason,
    }


def should_stop(steps: Sequence[Step], keep_up: float = 0.9, p99_factor: float = 20.0, past: int = 2) -> bool:
    """Stop a sweep once *past* consecutive steps fall behind (achieved under *keep_up*
    of offered, or p99 over *p99_factor* times the first step's, or 5% errors)."""
    if len(steps) < past:
        return False
    base = next((s.p99_ms for s in steps if s.p99_ms is not None), None)

    def behind(step: Step) -> bool:
        slow = base is not None and step.p99_ms is not None and step.p99_ms > p99_factor * base
        return step.achieved < keep_up * step.offered or slow or step.error_rate >= 0.05

    return all(behind(s) for s in steps[-past:])


# ── py-spy stacks ─────────────────────────────────────────────────────

# Checked from the leaf frame upward; the first bucket whose pattern matches a frame
# takes the sample. Order matters: specific libraries before the loop machinery.
BUCKETS: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        "idle (waiting for I/O or a timer)",
        ("GetQueuedCompletionStatus", "_poll (", "select (", "epoll", "poll ("),
    ),
    ("fsync (ledger thread)", ("_fsync (", "fsync (", "FlushFileBuffers")),
    ("GC (native frames)", ("gc_collect", "collect_with_callback", "gc_collect_main")),
    ("hashing", ("hashlib", "sha256", "_hash_record", "chain_hash", "EVP_Digest")),
    (
        "JSON (ledger records, sessions)",
        ("json/encoder", "json/decoder", "json\\encoder", "json\\decoder", "dumps (", "loads ("),
    ),
    (
        "protobuf (encode/decode)",
        (
            "google/protobuf",
            "google\\protobuf",
            "SerializeToString",
            "ParseFromString",
            "entry_to_proto",
            "entry_from_proto",
            "ByteSize",
        ),
    ),
    ("gRPC", ("grpc/", "grpc\\", "cygrpc", "_cython")),
    ("RESP parsing/encoding", ("miniredis/protocol.py", "miniredis\\protocol.py")),
    ("ledger (write, segments)", ("miniredis/ledger", "miniredis\\ledger")),
    ("logging", ("logging/", "logging\\")),
    ("asyncio event loop", ("asyncio/", "asyncio\\", "selectors.py", "_overlapped")),
)


def bucket_of(frames: Sequence[str]) -> str:
    """The bucket of one sample, *frames* ordered root first (py-spy raw format).

    From the leaf upward: the first library bucket that matches takes it; a project
    frame reached first takes it for its module (its own code, not the loop that
    called it: ``run_forever`` sits at the root of every event-loop stack)."""
    for frame in reversed(frames):
        for name, patterns in BUCKETS:
            if any(p in frame for p in patterns):
                return name
        if "miniredis" in frame:
            return "miniredis: " + _module_of(frame)
    return "other"


def _module_of(frame: str) -> str:
    # "func (C:\\...\\miniredis\\replication\\log_replicator.py:123)" -> "replication/log_replicator.py"
    inside = frame[frame.rfind("(") + 1 :].rstrip(")")
    path = inside.rsplit(":", 1)[0].replace("\\", "/")
    return path.split("miniredis/", 1)[-1] if "miniredis/" in path else path


def parse_raw(lines: Iterable[str]) -> list[tuple[list[str], int]]:
    """py-spy ``--format raw`` lines: ``frame;frame;... count``."""
    out: list[tuple[list[str], int]] = []
    for line in lines:
        line = line.rstrip("\n")
        if not line.strip():
            continue
        stack, _, count = line.rpartition(" ")
        if not count.isdigit():
            continue
        out.append((stack.split(";"), int(count)))
    return out


def bucket_samples(
    samples: Iterable[tuple[list[str], int]], main_thread_only: bool = False
) -> dict[str, Any]:
    """Share of samples per bucket, overall and per thread kind.

    With ``--threads`` the first frame names the thread (see ``thread_kind``).
    """
    totals: dict[str, int] = {}
    by_thread: dict[str, dict[str, int]] = {}
    total = 0
    for frames, count in samples:
        thread = thread_kind(frames)
        if main_thread_only and thread != "event loop":
            continue
        name = bucket_of(frames)
        totals[name] = totals.get(name, 0) + count
        by_thread.setdefault(thread, {})
        by_thread[thread][name] = by_thread[thread].get(name, 0) + count
        total += count

    def shares(counts: dict[str, int]) -> list[tuple[str, float, int]]:
        n = sum(counts.values()) or 1
        return sorted(((k, round(100.0 * v / n, 1), v) for k, v in counts.items()), key=lambda t: -t[2])

    return {
        "samples": total,
        "overall": shares(totals),
        "by_thread": {t: {"samples": sum(c.values()), "shares": shares(c)} for t, c in by_thread.items()},
    }


def thread_kind(frames: Sequence[str]) -> str:
    """Which thread a sample came from. py-spy ``--threads`` starts each stack with
    ``thread (id): Name`` (the name only on newer py-spy); the node's event loop runs on
    MainThread. Nonblocking samples can miss the outer frames, so the name is better
    evidence than a ``run_forever`` frame, which is the fallback."""
    head = frames[0] if frames else ""
    name = head.partition("): ")[2] if head.startswith("thread (") else ""
    if name == "MainThread":
        return "event loop"
    if name.startswith("ledger-fsync"):
        return "fsync thread"
    if name == "bench-lag-probe":
        return "bench probe"
    if name:
        return "other threads"
    return (
        "event loop"
        if any("run_forever" in f or "run_until_complete" in f for f in frames)
        else "other threads"
    )


def inclusive_share(samples: Iterable[tuple[list[str], int]], needles: Sequence[str]) -> dict[str, float]:
    """Percent of event-loop samples whose stack contains each needle (inclusive time)."""
    loop_samples = [(frames, n) for frames, n in samples if thread_kind(frames) == "event loop"]
    total = sum(n for _, n in loop_samples) or 1
    return {
        needle: round(
            100.0 * sum(n for frames, n in loop_samples if any(needle in f for f in frames)) / total, 1
        )
        for needle in needles
    }

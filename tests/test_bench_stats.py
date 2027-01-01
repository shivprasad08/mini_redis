"""The P9 benchmark's pure helpers (scripts/bench_stats.py): percentiles, the step
summary (open-loop accounting), the saturation point and the py-spy stack buckets."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import bench_stats as stats  # noqa: E402


def test_nearest_rank_percentiles() -> None:
    values = [float(v) for v in range(1, 101)]
    assert stats.percentile(values, 50) == 50.0
    assert stats.percentile(values, 99) == 99.0
    assert stats.percentile(values, 99.9) == 100.0
    assert stats.percentile([], 50) is None
    assert stats.distribution([0.001, 0.002]) == {"n": 2, "p50": 1.0, "p99": 2.0, "p99.9": 2.0, "max": 2.0}


def test_achieved_counts_warmup_backlog_and_latency_counts_only_the_window() -> None:
    # (scheduled, done, latency, service, is_write, ok); window [0, 10)
    records = [
        (-1.0, 0.5, 1.5, 0.1, 1.0, 1.0),  # warm-up request completing in the window: achieved, not latency
        (1.0, 1.01, 0.01, 0.01, 1.0, 1.0),
        (2.0, 12.0, 10.0, 10.0, 1.0, 0.0),  # timed out: latency at its elapsed time, an error
        (-2.0, 3.0, 5.0, 5.0, 1.0, 0.0),  # a warm-up request failing in the window: not this window's error
        (3.0, 3.02, 0.02, 0.02, 0.0, 1.0),
    ]
    out = stats.summarize_requests(records, (0.0, 10.0), shed=1)
    assert out["achieved_per_s"] == 0.3  # three successes completed inside the window
    assert out["latency_ms"]["n"] == 3 and out["latency_ms"]["max"] == 10000.0
    assert out["read_latency_ms"]["n"] == 1 and out["write_latency_ms"]["n"] == 2
    assert out["offered_in_window"] == 4 and out["error_rate"] == 0.5  # (1 error + 1 shed) / 4


def _step(offered: float, achieved: float, p99: float, errors: float = 0.0) -> stats.Step:
    return stats.Step(offered=offered, achieved=achieved, p50_ms=p99 / 3, p99_ms=p99, error_rate=errors)


def test_saturation_is_the_last_step_that_keeps_up_at_bounded_latency() -> None:
    steps = [
        _step(50, 50, 10),
        _step(100, 100, 12),
        _step(200, 199, 30),
        _step(400, 240, 5000),
        _step(800, 256, 9000),
    ]
    sat = stats.saturation_point(steps)
    assert sat["saturation_offered"] == 200 and sat["saturation_achieved"] == 199
    assert sat["max_achieved"] == 256
    assert "offered 400/s" in sat["reason"]
    # p99 past 5x the first step's stops it even while throughput keeps up
    assert stats.saturation_point([_step(50, 50, 10), _step(100, 100, 60)])["saturation_offered"] == 50
    # errors stop it too
    assert (
        stats.saturation_point([_step(50, 50, 10), _step(100, 100, 10, errors=0.02)])["saturation_offered"]
        == 50
    )


def test_a_sweep_stops_after_two_steps_behind() -> None:
    assert not stats.should_stop([_step(50, 50, 10), _step(100, 80, 10)])
    assert stats.should_stop([_step(50, 50, 10), _step(100, 80, 10), _step(140, 90, 10)])
    assert stats.should_stop([_step(50, 50, 10), _step(100, 100, 300), _step(140, 140, 400)])  # p99 > 20x


def test_stack_buckets_take_the_leaf_most_match() -> None:
    loop = "run_forever (C:\\Python311\\Lib\\asyncio\\base_events.py:607)"
    enc = "encode (C:\\Python311\\Lib\\json\\encoder.py:200)"
    parse = "try_parse (E:\\repo\\src\\miniredis\\protocol.py:80)"
    commit = "commit (E:\\repo\\src\\miniredis\\write_path.py:204)"
    raw = [
        f"thread (1);{loop};{commit};{enc} 6",
        f"thread (1);{loop};{parse} 3",
        f"thread (1);{loop};{commit} 1",
        "thread (2);_fsync (E:\\repo\\src\\miniredis\\ledger_fsync.py:36) 10",
        "",
        "garbage line",
    ]
    samples = stats.parse_raw(raw)
    assert [n for _, n in samples] == [6, 3, 1, 10]
    out = stats.bucket_samples(samples)
    shares = {name: n for name, _, n in out["overall"]}
    assert shares == {
        "JSON (ledger records, sessions)": 6,
        "RESP parsing/encoding": 3,
        "miniredis: write_path.py": 1,
        "fsync (ledger thread)": 10,
    }
    assert out["by_thread"]["event loop"]["samples"] == 10
    assert out["by_thread"]["other threads"]["samples"] == 10
    assert stats.inclusive_share(samples, ["commit ("]) == {"commit (": 70.0}


def test_named_threads_win_over_missing_outer_frames() -> None:
    """A nonblocking sample can lose its outer frames: MainThread is still the loop."""
    samples = stats.parse_raw(
        [
            "thread (1580): MainThread;handle_connection (E:\\repo\\src\\miniredis\\server.py:135) 4",
            "thread (13280): ledger-fsync-E:\\data\\ledger.jsonl_0;_fsync (E:\\repo\\src\\miniredis\\ledger_fsync.py:36) 3",
            "thread (8360): bench-lag-probe;wait (C:\\Python311\\Lib\\threading.py:320) 1",
            "thread (37212): Thread-1 (_poll_wrapper);_poll (grpc\\_channel.py:10) 2",
        ]
    )
    threads = {t: v["samples"] for t, v in stats.bucket_samples(samples)["by_thread"].items()}
    assert threads == {"event loop": 4, "fsync thread": 3, "bench probe": 1, "other threads": 2}
    assert stats.inclusive_share(samples, ["handle_connection"]) == {"handle_connection": 100.0}

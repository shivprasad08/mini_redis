"""P7: failed InstallSnapshot streams back off per follower (``snapshot_sender.StreamBackoff``).

A follower that is down, busy or refusing used to get a new stream every 0.15 s
(139 attempts in a 20 s outage, each reading the first 1 MiB chunk and logging a
warning). Now each failure doubles the pause from 0.15 s up to 5 s (+-20% jitter),
only progress resets it (an install that completes, an AppendEntries that succeeds),
and the warning is logged once, then at most once per 30 s.

Upper bounds, from the shortest schedule (every pause drawn at -20%, attempts taking
no time): attempts start at 0, 0.12, 0.36, 0.84, 1.80, 3.72, 7.56, 11.56, 15.56,
19.56 s, then every 4 s. So any 20 s holds at most 10 attempts and any 6 s at most 6.
No lower bound on the count: an attempt can take seconds (a connection timeout), so
the cluster tests check each reply's kind, that the backoff doubles from one failed
stream to the next, and that each gap is at least the backoff minus the jitter.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import grpc
import pytest

from miniredis.links import NotSent
from miniredis.replication import install_service, snapshot_sender
from miniredis.replication.install_service import Installer
from miniredis.replication.snapshot_sender import (
    BACKOFF_CAP_S,
    BACKOFF_JITTER,
    BACKOFF_START_S,
    WARN_EVERY_S,
    SnapshotSender,
    StreamBackoff,
)
from miniredis.state_snapshot_files import SnapshotInfo
from tests.test_compaction import SnapCompactCluster
from tests.test_install_snapshot import _behind_compacted_leader
from tests.test_leader_recovery import _wait_until

SENDER_LOGGER = snapshot_sender.logger.name
INSTALL_LOGGER = install_service.logger.name


def _shortest_schedule(window_s: float) -> int:
    """Attempts that start within *window_s* if every pause is as short as jitter allows."""
    attempts, at, backoff = 0, 0.0, 0.0
    while at < window_s:
        attempts += 1
        backoff = min(BACKOFF_CAP_S, backoff * 2 if backoff else BACKOFF_START_S)
        at += backoff * (1 - BACKOFF_JITTER)
    return attempts


def test_the_bounds_in_the_docstring_follow_from_the_constants() -> None:
    assert _shortest_schedule(20.0) == 10
    assert _shortest_schedule(6.0) == 6


def test_the_backoff_doubles_to_its_cap_with_jitter_and_only_progress_resets_it() -> None:
    draws: list[tuple[float, float]] = []

    def rand(low: float, high: float) -> float:
        draws.append((low, high))
        return high

    backoff = StreamBackoff(clock=lambda: 0.0, rand=rand)
    assert backoff.pause("b", 0.15) == 0.15 and not draws, "no failure: the sender's usual pause"
    levels = []
    for _ in range(8):
        backoff.failed("b", "down")
        levels.append(backoff.backoff("b"))
    assert levels == [0.15, 0.3, 0.6, 1.2, 2.4, 4.8, 5.0, 5.0]
    assert backoff.pause("b", 0.15) == pytest.approx(5.0 * 1.2)
    assert draws == [(0.8, 1.2)]
    assert backoff.backoff("c") == 0.0, "per follower"
    backoff.progress("b")
    assert backoff.backoff("b") == 0.0 and backoff.pause("b", 0.15) == 0.15
    backoff.failed("b", "down")
    assert backoff.backoff("b") == BACKOFF_START_S, "starts again from the bottom"


def test_the_warning_is_logged_once_then_at_most_once_per_interval(caplog: pytest.LogCaptureFixture) -> None:
    now = [100.0]
    backoff = StreamBackoff(clock=lambda: now[0])
    caplog.set_level(logging.INFO, logger=SENDER_LOGGER)
    for _ in range(50):  # 50 failures 0.5 s apart: 24.5 s, inside one interval
        backoff.failed("b", "UNAVAILABLE: down")
        now[0] += 0.5
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "failed: UNAVAILABLE: down" in warnings[0]
    now[0] = 100.0 + WARN_EVERY_S
    backoff.failed("b", "busy")
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 2 and "50 more failed attempts" in warnings[1] and "busy" in warnings[1]
    backoff.progress("b")
    assert "reached after 51 failed attempts" in caplog.records[-1].getMessage()


# ── clusters ────────────────────────────────────────────────────────


@dataclass
class Attempt:
    """One InstallSnapshot stream the leader started."""

    at: float  # loop time it started
    target: str
    backoff: float  # the target's backoff when it started: set by the previous failure
    kind: str = "pending"  # busy | refused | installed | unreachable | <other gRPC code>


def _record_streams(monkeypatch: pytest.MonkeyPatch) -> list[Attempt]:
    """Every InstallSnapshot stream a leader starts, with the reply it got."""
    attempts: list[Attempt] = []
    real = SnapshotSender._stream

    async def stream(self: Any, target: str, info: SnapshotInfo) -> Any:
        attempt = Attempt(asyncio.get_running_loop().time(), target, self.stream_backoff.backoff(target))
        attempts.append(attempt)
        try:
            reply = await real(self, target, info)
        except NotSent:
            attempt.kind = "unreachable"
            raise
        except grpc.aio.AioRpcError as exc:
            attempt.kind = "unreachable" if exc.code() == grpc.StatusCode.UNAVAILABLE else exc.code().name
            raise
        except Exception:
            attempt.kind = "error"
            raise
        attempt.kind = "busy" if reply.busy else "installed" if reply.success else "refused"
        return reply

    monkeypatch.setattr(SnapshotSender, "_stream", stream)
    return attempts


def _check_backoff(attempts: list[Attempt]) -> None:
    """Consecutive failed streams to one follower: the backoff doubles up to its cap (a
    failure never resets it), and the next stream starts no sooner than that backoff
    minus the jitter, however long each attempt took."""
    failed = [a for a in attempts if a.kind not in ("pending", "installed")]
    for previous, attempt in zip(failed, failed[1:], strict=False):
        expected = min(BACKOFF_CAP_S, previous.backoff * 2) if previous.backoff else BACKOFF_START_S
        assert attempt.backoff == pytest.approx(expected), (previous, attempt)
        assert attempt.at - previous.at >= attempt.backoff * (1 - BACKOFF_JITTER) - 0.02, (previous, attempt)


def _most_in_a_window(attempts: list[Attempt], window_s: float) -> int:
    return max((sum(a.at <= b.at < a.at + window_s for b in attempts) for a in attempts), default=0)


def _target(cluster: SnapCompactCluster, leader: str, node: str) -> str:
    replicator = cluster.nodes[leader].dispatcher.replicator
    return next(t for t in replicator._targets if replicator._target_to_node_id.get(t, t) == node)


async def test_a_follower_down_for_20s_gets_a_bounded_number_of_streams_and_installs_once_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """node-c is down while node-a's log is compacted past it: every stream finds it
    unreachable, the backoff grows (at most 10 streams in any 20 s, was 139), one
    warning; once node-c is back it installs the snapshot within the backoff cap plus
    the peer channel's reconnect backoff, and the backoff is reset."""
    caplog.set_level(logging.INFO, logger=SENDER_LOGGER)
    attempts = _record_streams(monkeypatch)
    cluster = await _behind_compacted_leader(tmp_path)
    try:
        replicator = cluster.nodes["node-a"].dispatcher.replicator
        target = _target(cluster, "node-a", "node-c")
        loop = asyncio.get_running_loop()

        def mine() -> list[Attempt]:
            return [a for a in attempts if a.target == target]

        await _wait_until(lambda: bool(mine()), 10, "a first stream")
        down_until = mine()[0].at + 20.0
        await asyncio.sleep(max(0.0, down_until - loop.time()))  # the outage itself
        await _wait_until(lambda: sum(a.kind != "pending" for a in mine()) >= 4, 40, "four streams failed")
        outage = mine()
        assert {a.kind for a in outage} <= {"unreachable", "pending"}, [a.kind for a in outage]
        assert _most_in_a_window(outage, 20.0) <= 10, [round(a.at - outage[0].at, 2) for a in outage]
        _check_backoff(outage)
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING and r.name == SENDER_LOGGER]
        span = loop.time() - outage[0].at
        assert 1 <= len(warnings) <= 1 + int(span // WARN_EVERY_S), [r.getMessage() for r in warnings]

        sent = replicator.snapshots_sent
        backoff = replicator.stream_backoff.backoff(target)
        back = loop.time()
        await cluster.start("node-c")
        await _wait_until(lambda: replicator.snapshots_sent > sent, 30, "node-c installed the snapshot")
        # the pause it was in, a stream that may still find the channel reconnecting
        # (peer channels cap that at 1 s) and the next pause, plus the install itself
        assert loop.time() - back < 2 * (BACKOFF_CAP_S * (1 + BACKOFF_JITTER)) + 1.0 + 10, backoff
        assert replicator.stream_backoff.backoff(target) == 0.0, "reset by the install"
        await _wait_until(lambda: cluster.in_sync("node-c", "node-a"), 20, "node-c caught up")
    finally:
        await cluster.close()


def _refuse(
    how: str, monkeypatch: pytest.MonkeyPatch, cluster: SnapCompactCluster
) -> tuple[list[bool], list[int]]:
    """Make node-c refuse every stream (busy, refused, or a checksum failure) while the
    returned flag is set; the counter counts the refusals node-c itself made."""
    refusing, refusals = [True], [0]
    if how == "busy":
        real_busy = Installer.busy

        def busy(self: Installer) -> bool:
            if refusing[0]:
                refusals[0] += 1
                return True
            return real_busy(self)

        monkeypatch.setattr(Installer, "busy", busy)
    elif how == "refused":
        real_install = Installer.install

        async def install(self: Installer, position: Any, chain_head: str, content: bytes) -> Any:
            if refusing[0]:
                refusals[0] += 1
                return False, self.compactor.node_log.commit
            return await real_install(self, position, chain_head, content)

        monkeypatch.setattr(Installer, "install", install)
    else:  # one flipped byte: node-c's checksum check refuses it (counted from its log)
        files = cluster.nodes["node-a"].compactor.files
        real_chunks = files.chunks

        async def chunks(info: SnapshotInfo, size: int = 1 << 20) -> Any:
            first = True
            async for piece in real_chunks(info, size):
                if first and refusing[0]:
                    piece = bytes([piece[0] ^ 0xFF]) + piece[1:]
                first = False
                yield piece

        setattr(files, "chunks", chunks)  # noqa: B010  # node-a only
    return refusing, refusals


@pytest.mark.parametrize("how", ["busy", "refused", "checksum"])
async def test_a_follower_that_keeps_refusing_stays_backed_off_until_it_installs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, how: str
) -> None:
    """Every stream node-c answers gets the refusal under test (not a connection
    failure); a refusal is not progress: the backoff keeps doubling, at most 6 streams
    in any 6 s. Once node-c accepts, it installs and the backoff is reset."""
    caplog.set_level(logging.WARNING, logger=INSTALL_LOGGER)
    attempts = _record_streams(monkeypatch)
    cluster = await _behind_compacted_leader(tmp_path)
    try:
        refusing, refusals = _refuse(how, monkeypatch, cluster)
        replicator = cluster.nodes["node-a"].dispatcher.replicator
        target = _target(cluster, "node-a", "node-c")
        expected = "busy" if how == "busy" else "refused"

        def mine() -> list[Attempt]:
            return [a for a in attempts if a.target == target]

        await cluster.start("node-c")
        installer = cluster.nodes["node-c"].replica_servicer._installer
        await _wait_until(
            lambda: sum(a.kind == expected for a in mine()) >= 4, 40, f"four {expected} replies"
        )
        streams = mine()
        first = next(i for i, a in enumerate(streams) if a.kind == expected)
        answered = [a for a in streams[first:] if a.kind != "pending"]
        assert all(a.kind == expected for a in answered), [a.kind for a in streams]
        if how == "checksum":  # node-c's own log names the checksum failure
            checks = [r for r in caplog.records if "refusing a snapshot" in r.getMessage()]
            assert len(checks) >= len(answered), [r.getMessage() for r in checks]
        else:
            assert refusals[0] >= len(answered), (refusals[0], len(answered))
        assert _most_in_a_window(streams, 6.0) <= 6, [round(a.at - streams[0].at, 2) for a in streams]
        _check_backoff(streams)
        assert installer is not None and installer.installed == 0

        refusing[0] = False
        await _wait_until(lambda: installer.installed >= 1, 20, "node-c installed the snapshot")
        await _wait_until(lambda: replicator.stream_backoff.backoff(target) == 0.0, 5, "the backoff reset")
        await _wait_until(lambda: cluster.in_sync("node-c", "node-a"), 20, "node-c caught up")
    finally:
        await cluster.close()

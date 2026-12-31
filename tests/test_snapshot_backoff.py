"""P7: failed InstallSnapshot streams back off per follower (``snapshot_sender.StreamBackoff``).

A follower that is down, busy or refusing used to get a new stream every 0.15 s
(139 attempts in a 20 s outage, each reading the first 1 MiB chunk and logging a
warning). Now each failure doubles the pause from 0.15 s up to 5 s (+-20% jitter),
only progress resets it (an install that completes, an AppendEntries that succeeds),
and the warning is logged once, then at most once per 30 s.

Bounds used below, from the shortest schedule (every pause drawn at -20%): attempts
start at 0, 0.12, 0.36, 0.84, 1.80, 3.72, 7.56, 11.56, 15.56, 19.56 s, then every
4 s. So a follower down for 20 s gets at most 10 attempts, and one refusing for 6 s
gets at most 6.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any

import pytest

from miniredis.replication import snapshot_sender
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


def _record_streams(monkeypatch: pytest.MonkeyPatch) -> list[tuple[float, str]]:
    """Every InstallSnapshot stream a leader starts: (loop time, target)."""
    started: list[tuple[float, str]] = []
    real = SnapshotSender._stream

    async def stream(self: Any, target: str, info: SnapshotInfo) -> Any:
        started.append((asyncio.get_running_loop().time(), target))
        return await real(self, target, info)

    monkeypatch.setattr(SnapshotSender, "_stream", stream)
    return started


def _target(cluster: SnapCompactCluster, leader: str, node: str) -> str:
    replicator = cluster.nodes[leader].dispatcher.replicator
    return next(t for t in replicator._targets if replicator._target_to_node_id.get(t, t) == node)


async def test_a_follower_down_for_20s_gets_a_bounded_number_of_streams_and_installs_once_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """node-c is down while node-a's log is compacted past it: at most 10 streams in 20 s
    (139 before the backoff), one warning; once node-c is back it installs the snapshot
    within the backoff cap and the backoff is reset."""
    caplog.set_level(logging.INFO, logger=SENDER_LOGGER)
    started = _record_streams(monkeypatch)
    cluster = await _behind_compacted_leader(tmp_path)
    try:
        a = cluster.nodes["node-a"]
        replicator, target = a.dispatcher.replicator, _target(cluster, "node-a", "node-c")
        loop = asyncio.get_running_loop()
        await _wait_until(lambda: any(t == target for _, t in started), 10, "a first stream")
        first = next(at for at, t in started if t == target)
        await asyncio.sleep(max(0.0, first + 20.0 - loop.time()))
        attempts = [at for at, t in started if t == target and at < first + 20.0]
        assert 5 <= len(attempts) <= 10, f"{len(attempts)} streams in 20 s"
        assert replicator.stream_backoff.backoff(target) == BACKOFF_CAP_S
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING and r.name == SENDER_LOGGER]
        assert len(warnings) == 1, [r.getMessage() for r in warnings]

        sent = replicator.snapshots_sent
        back = loop.time()
        await cluster.start("node-c")
        await _wait_until(lambda: replicator.snapshots_sent > sent, 20, "node-c installed the snapshot")
        assert loop.time() - back < BACKOFF_CAP_S * (1 + BACKOFF_JITTER) + 10
        assert replicator.stream_backoff.backoff(target) == 0.0, "reset by the install"
        await _wait_until(lambda: cluster.in_sync("node-c", "node-a"), 20, "node-c caught up")
    finally:
        await cluster.close()


def _refuse(how: str, monkeypatch: pytest.MonkeyPatch, cluster: SnapCompactCluster) -> list[bool]:
    """Make node-c refuse every stream (busy, refused, or a checksum failure) while the
    returned flag is set."""
    refusing = [True]
    if how == "busy":
        real_busy = Installer.busy
        monkeypatch.setattr(Installer, "busy", lambda self: refusing[0] or real_busy(self))
    elif how == "refused":
        real_install = Installer.install

        async def install(self: Installer, position: Any, chain_head: str, content: bytes) -> Any:
            if refusing[0]:
                return False, self.compactor.node_log.commit
            return await real_install(self, position, chain_head, content)

        monkeypatch.setattr(Installer, "install", install)
    else:  # one flipped byte: the follower's checksum check refuses it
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
    return refusing


@pytest.mark.parametrize("how", ["busy", "refused", "checksum"])
async def test_a_follower_that_keeps_refusing_stays_backed_off_until_it_installs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    """A refusal is not progress: the backoff keeps growing (at most 6 streams in 6 s,
    no tight loop). Once node-c accepts, it installs and the backoff is reset."""
    started = _record_streams(monkeypatch)
    cluster = await _behind_compacted_leader(tmp_path)
    try:
        refusing = _refuse(how, monkeypatch, cluster)
        replicator, target = (
            cluster.nodes["node-a"].dispatcher.replicator,
            _target(cluster, "node-a", "node-c"),
        )
        started.clear()
        await cluster.start("node-c")
        installer = cluster.nodes["node-c"].replica_servicer._installer
        await _wait_until(lambda: any(t == target for _, t in started), 10, "a first stream")
        first = next(at for at, t in started if t == target)
        loop = asyncio.get_running_loop()
        await asyncio.sleep(max(0.0, first + 6.0 - loop.time()))
        attempts = [at for at, t in started if t == target and at < first + 6.0]
        assert 4 <= len(attempts) <= 6, f"{len(attempts)} streams in 6 s"
        assert replicator.stream_backoff.backoff(target) >= 1.2, "still backing off"
        assert installer is not None and installer.installed == 0

        refusing[0] = False
        await _wait_until(lambda: installer.installed >= 1, 20, "node-c installed the snapshot")
        await _wait_until(lambda: replicator.stream_backoff.backoff(target) == 0.0, 5, "the backoff reset")
        await _wait_until(lambda: cluster.in_sync("node-c", "node-a"), 20, "node-c caught up")
    finally:
        await cluster.close()

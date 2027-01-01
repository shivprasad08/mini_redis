"""The smart client's retries (P9): exponential backoff, bounded, with jitter; a
``-TRYAGAIN server busy`` refusal (admission control) is retried at the same leader after
the backoff, never at once, so a flood of refusals does not become a retry storm."""

from __future__ import annotations

import asyncio
import time

from miniredis.protocol import CommandParser
from miniredis.redirect import BUSY
from miniredis.smart_client import MAX_BACKOFF_S, ClusterUnavailableError, SmartClient, retry_delay

BUSY_REPLY = b"-" + BUSY.encode()
TICK_S = 0.032  # on Windows asyncio may end a sleep up to ~2 timer ticks (15.6 ms) early


def test_the_retry_delay_is_exponential_bounded_and_jittered() -> None:
    for attempt in range(1, 12):
        full = min(0.1 * 2 ** (attempt - 1), MAX_BACKOFF_S)
        delays = [retry_delay(0.1, attempt) for _ in range(200)]
        assert all(0.5 * full <= d <= full for d in delays)
        assert max(delays) - min(delays) > 0.2 * full, "jittered"


async def test_a_flood_of_busy_refusals_does_not_raise_the_attempt_rate() -> None:
    """40 clients write to a leader that answers every write busy. Each retries only after
    its backoff (never at once), at most max_attempts times, at the same address; the
    flood's attempt rate falls from one retry round to the next instead of growing."""
    sent: dict[bytes, list[float]] = {}

    async def always_busy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        parser = CommandParser()
        while chunk := await reader.read(65536):
            parser.feed(chunk)
            while (command := parser.try_parse()) is not None:
                sent.setdefault(command.args[0], []).append(time.perf_counter())
                writer.write(BUSY_REPLY + b"\r\n")
        writer.close()

    server = await asyncio.start_server(always_busy, "127.0.0.1", 0)
    address = f"127.0.0.1:{server.sockets[0].getsockname()[1]}"
    clients = [
        SmartClient([address], timeout=2, max_attempts=6, backoff=0.1, sessions=False) for _ in range(40)
    ]
    for client in clients:
        client.primary = address  # no discovery round: every request is a write
    started = time.perf_counter()
    async with server:
        results = await asyncio.gather(
            *(c.set(f"k{i}", "v") for i, c in enumerate(clients)), return_exceptions=True
        )
    assert all(isinstance(r, ClusterUnavailableError) for r in results), results
    assert sorted(sent) == sorted(f"k{i}".encode() for i in range(40))
    for times in sent.values():
        assert len(times) == 6, "at most max_attempts tries"
        gaps = [b - a for a, b in zip(times, times[1:])]
        for n, gap in enumerate(gaps, start=1):
            assert gap >= 0.5 * min(0.1 * 2 ** (n - 1), MAX_BACKOFF_S) - TICK_S, (
                f"retry {n} after {gap:.3f} s"
            )
    assert all(c.busy_refusals == 6 and c.rediscoveries == 0 for c in clients)
    # Per retry round (the n-th attempt of every client) the flood's rate: attempts per
    # second over the span from the (n-1)-th to the n-th attempts. It falls each round.
    rates = []
    for n in range(1, 6):
        span = max(t[n] for t in sent.values()) - min(t[n - 1] for t in sent.values())
        rates.append(40 / span)
    assert all(later < earlier for earlier, later in zip(rates, rates[1:])), rates
    # Jitter: the clients' last retries do not arrive together.
    last = sorted(t[5] - started for t in sent.values())
    assert last[-1] - last[0] > 0.1, "40 clients refused together retried in lockstep"
    assert time.perf_counter() - started < 6, "bounded: max_attempts tries, each wait at most MAX_BACKOFF_S"

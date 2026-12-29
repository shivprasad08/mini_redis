"""Replaying the ledger rebuilds exactly the keyspace and Merkle root the node had,
even when the last append was torn by a crash."""

from __future__ import annotations

import asyncio
import tempfile
from pathlib import Path

from hypothesis import given
from hypothesis import strategies as st

from miniredis.ledger import LEDGER_FILE, WriteLedger
from miniredis.ledger_replay import replay
from miniredis.storage import Store

NOW = 1_700_000_000.0  # seconds, on the store's (injected) clock
KEYS = st.sampled_from([b"a", b"b", b"c", b"d"])
DEADLINES = st.none() | st.integers(min_value=-5_000, max_value=5_000).map(lambda d: int(NOW * 1000) + d)
OPS = st.one_of(
    st.tuples(st.just("SET"), KEYS, st.binary(max_size=6), DEADLINES),
    st.tuples(st.just("DEL"), KEYS, st.just(b""), st.none()),
    st.tuples(st.just("EXPIRE"), KEYS, st.just(b""), DEADLINES.filter(lambda d: d is not None)),
)


def clock() -> float:
    return NOW


def apply(store: Store, op: str, key: bytes, value: bytes, deadline_ms: int | None) -> None:
    """What the write path does after appending the record."""
    expires_at = None if deadline_ms is None else deadline_ms / 1000.0
    if op == "SET":
        store.set(key, value, expires_at=expires_at)
    elif op == "DEL":
        store.delete(key)
    else:
        assert expires_at is not None
        store.expire_at(key, expires_at)


def state(store: Store) -> tuple[list[tuple[bytes, bytes, float | None]], str]:
    store.purge_expired()
    return sorted(store.snapshot_items()), store.merkle.root


def close(ledger: WriteLedger) -> None:
    """Close on a private loop: asyncio.run() would also unset the thread's current
    loop, which later synchronous tests still look up."""
    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(ledger.close())
    finally:
        loop.close()


def append(ledger: WriteLedger, seq: int, op: tuple[str, bytes, bytes, int | None]) -> None:
    name, key, value, deadline_ms = op
    ledger.append_op(epoch=1, seq=seq, op=name, key=key, value=value, deadline_ms=deadline_ms or 0)


@given(
    ops=st.lists(OPS, max_size=25),
    torn=st.none() | st.tuples(OPS, st.integers(min_value=1)),
)
def test_replay_rebuilds_the_keyspace_and_merkle_root(
    ops: list[tuple[str, bytes, bytes, int | None]],
    torn: tuple[tuple[str, bytes, bytes, int | None], int] | None,
) -> None:
    with tempfile.TemporaryDirectory() as directory:
        live = Store(clock=clock)
        ledger = WriteLedger(directory, fsync_policy="interval")
        ledger.open()
        for seq, op in enumerate(ops, start=1):
            append(ledger, seq, op)
            apply(live, *op)
        if torn is not None:  # crash in the middle of one more append: never applied
            append(ledger, len(ops) + 1, torn[0])
        close(ledger)
        if torn is not None:
            path = Path(directory) / LEDGER_FILE
            data = path.read_bytes()
            last_line = len(data) - data.rstrip(b"\n").rfind(b"\n") - 1
            path.write_bytes(data[: len(data) - 1 - torn[1] % last_line])

        rebuilt = Store(clock=clock)
        reopened = WriteLedger(directory, fsync_policy="interval")
        replay(reopened.open(), rebuilt)
        assert reopened.record_count == len(ops)
        close(reopened)
        assert state(rebuilt) == state(live)

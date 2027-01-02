"""P9 a1 + a2: the ledger's own records are encoded once and checked cheaply
(``miniredis.ledger_append``). Every record must still be exactly what the full replay
check accepts, with the same chain state; a sampled full check catches an encoding bug."""

from __future__ import annotations

import asyncio
import random
from typing import Any

import pytest

from miniredis import ledger_append
from miniredis.ledger import TXN_PHASES, LedgerWriteError, WriteLedger, canonical_json, verify_file
from miniredis.ledger_log import commit_payload

ODD = ["", "plain", 'quote " inside', "back\\slash", '"kind":', '"hash":"x",', "ünïcode ✓", '{"nested":1}']


def _random_bytes(rng: random.Random) -> bytes:
    return rng.choice(
        [b"", b"k", b'"key":', b"\x00\xff", bytes(rng.randrange(256) for _ in range(rng.randrange(40)))]
    )


def _drive(ledger: WriteLedger, rng: random.Random, steps: int) -> None:
    """A random sequence of every record kind the node builds, always valid."""
    term, last, tail, committed = 1, (0, 0), [], (0, 0)
    for _ in range(steps):
        action = rng.random()
        if action < 0.55 or not tail:
            seq = last[1] + 1 if last[0] == term else 1
            ledger.append_op(
                epoch=term,
                seq=seq,
                op=rng.choice(["SET", "DEL", "EXPIRE", "NOOP", "SESSION", "REQ"]),
                key=_random_bytes(rng),
                value=_random_bytes(rng),
                ttl_seconds=rng.choice([0, 5]),
                deadline_ms=rng.choice([0, 1798800000000]),
                token=rng.choice(ODD),
                entry=True,
                ts_ms=rng.choice([0, 1798800000123]),
            )
            last = (term, seq)
            tail.append(last)
        elif action < 0.75:
            committed = rng.choice(tail)
            ledger.append_commit(committed)
            tail = [p for p in tail if p > committed]
        elif action < 0.82:
            to = rng.choice([committed, *tail])
            ledger.append_truncate(to)
            tail = [p for p in tail if p <= to]
            last = to
        elif action < 0.88:
            term += 1
        elif action < 0.97:
            ledger.append_txn(
                phase=rng.choice(TXN_PHASES),
                txid=rng.choice(ODD) + str(rng.randrange(1000)),
                coordinator=rng.choice(ODD),
                txepoch=rng.randrange(5),
                participants=[rng.choice(ODD) for _ in range(rng.randrange(3))],
                ops=_random_bytes(rng),
                reason=rng.choice(ODD),
            )
        else:
            # A checkpoint (full-check path, nested values before the hash): commit the tail first.
            if tail:
                committed = tail[-1]
                ledger.append_commit(committed)
                tail = []
            ledger.append_checkpoint(
                epoch=term,
                seq=last[1] if last[0] == term else 0,
                digest="d" * 64,
                adopt_head="",
                items=[(_random_bytes(rng), _random_bytes(rng), None)],
                watermarks={b"k": rng.choice(ODD)},
            )
            last, committed = (
                (term, last[1] if last[0] == term else 0),
                (term, last[1] if last[0] == term else 0),
            )


@pytest.mark.parametrize("seed", range(12))
def test_every_own_record_passes_the_full_check_with_the_same_state(tmp_path, monkeypatch, seed: int) -> None:
    monkeypatch.setattr(ledger_append, "SAMPLE_EVERY", 1)  # the full check beside every fast one
    encoded: list[tuple[dict[str, Any], str, bytes]] = []
    original = ledger_append.encode

    def recording(payload: dict[str, Any]) -> tuple[str, bytes]:
        digest, line = original(payload)
        encoded.append((dict(payload), digest, line))
        return digest, line

    monkeypatch.setattr(ledger_append, "encode", recording)
    ledger = WriteLedger(tmp_path, fsync_policy="interval")
    ledger.open()
    _drive(ledger, random.Random(seed), 400)  # raises if the fast path and the full check disagree
    state = ledger.chain_state
    asyncio.run(ledger.close())
    assert encoded
    for payload, digest, line in encoded:  # a1: byte-identical to encoding twice
        assert line == canonical_json({**payload, "hash": digest}) + b"\n"
    assert verify_file(ledger.path).ok
    reopened = WriteLedger(tmp_path, fsync_policy="interval")
    reopened.open()
    assert reopened.chain_state == state, "replay rebuilds exactly the state the fast path kept"
    asyncio.run(reopened.close())


def test_the_fast_path_still_refuses_invalid_own_records(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(ledger_append, "SAMPLE_EVERY", 10**9)  # fast checks only
    ledger = WriteLedger(tmp_path, fsync_policy="interval")
    ledger.open()
    ledger.append_op(epoch=2, seq=1, op="SET", key=b"a", value=b"1", entry=True)
    cases = [
        lambda: ledger.append_op(epoch=2, seq=3, op="SET", key=b"a", entry=True),  # sequence gap
        lambda: ledger.append_op(epoch=1, seq=1, op="SET", key=b"a", entry=True),  # older epoch
        lambda: ledger.append_op(epoch=3, seq=2, op="SET", key=b"a", entry=True),  # new epoch not at 1
        lambda: ledger.append_op(epoch=2, seq=2, op="BOGUS", key=b"a", entry=True),  # unknown op
        lambda: ledger.append_op(epoch=2, seq=2, op="SET", key=b"a"),  # version 1 after a tail
        lambda: ledger.append_commit((2, 9)),  # not an entry
        lambda: ledger.append_txn(phase="MAYBE", txid="t", coordinator="c", txepoch=1, participants=[]),
        lambda: ledger._append({**commit_payload("0" * 64, (2, 1))}),  # prev is not the head
        lambda: ledger._append(  # an entry whose prev is not the head
            {
                "v": 2,
                "kind": "op",
                "epoch": 2,
                "seq": 2,
                "op": "SET",
                "key": "",
                "value": "",
                "ttl": 0,
                "deadline_ms": 0,
                "token": "",
                "prev": "0" * 64,
            }
        ),
    ]
    for case in cases:
        before = ledger.chain_state.records
        with pytest.raises(LedgerWriteError, match="refusing to append invalid record"):
            case()
        assert ledger.chain_state.records == before, "a refused record changes nothing"
    asyncio.run(ledger.close())
    assert verify_file(ledger.path).ok


def test_a_sampled_full_check_catches_an_encoding_bug_within_the_sample_period(tmp_path, monkeypatch) -> None:
    """An encoder that writes a wrong hash is caught by the 1-in-64 full check: at most 64
    appends, instead of at the next restart."""
    monkeypatch.setattr(ledger_append, "SAMPLE_EVERY", 64)
    original = ledger_append.encode

    def broken(payload: dict[str, Any]) -> tuple[str, bytes]:
        digest, line = original(payload)
        return digest, line.replace(digest.encode(), ("0" * 64).encode())

    monkeypatch.setattr(ledger_append, "encode", broken)
    ledger = WriteLedger(tmp_path, fsync_policy="interval")
    ledger.open()
    with pytest.raises(LedgerWriteError, match="refusing to append invalid record"):
        for seq in range(1, 65):
            ledger.append_op(epoch=1, seq=seq, op="SET", key=b"k", value=b"v", entry=True)
    assert ledger.chain_state.records < 64
    asyncio.run(ledger.close())


def test_the_self_check_setting_checks_every_record() -> None:
    assert ledger_append.SAMPLE_EVERY in (1, 64)

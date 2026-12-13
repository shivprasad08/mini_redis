"""The Store behaves like a dict with expiry times, on an injected clock."""

from __future__ import annotations

from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, rule

from miniredis.storage import Store

KEYS = st.sampled_from([b"a", b"b", b"c"])
VALUES = st.binary(max_size=4)
TTLS = st.integers(min_value=0, max_value=5)


class StoreMatchesModel(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.now = 1000.0
        self.store = Store(clock=lambda: self.now)
        self.model: dict[bytes, tuple[bytes, float | None]] = {}  # key -> (value, expires_at)

    def live(self, key: bytes) -> bytes | None:
        entry = self.model.get(key)
        if entry is None:
            return None
        value, expires_at = entry
        if expires_at is not None and self.now >= expires_at:
            del self.model[key]
            return None
        return value

    @rule(seconds=st.floats(min_value=0, max_value=3, allow_nan=False))
    def advance_clock(self, seconds: float) -> None:
        self.now += seconds

    @rule(key=KEYS, value=VALUES, ttl=st.none() | TTLS)
    def set(self, key: bytes, value: bytes, ttl: int | None) -> None:
        self.store.set(key, value, ttl_seconds=ttl)
        self.model[key] = (value, None if ttl is None else self.now + ttl)

    @rule(key=KEYS)
    def delete(self, key: bytes) -> None:
        expected = 1 if self.live(key) is not None else 0
        self.model.pop(key, None)
        assert self.store.delete(key) == expected

    @rule(key=KEYS, ttl=TTLS)
    def expire(self, key: bytes, ttl: int) -> None:
        value = self.live(key)
        assert self.store.expire(key, ttl) == (0 if value is None else 1)
        if value is not None:
            self.model[key] = (value, self.now + ttl)

    @rule(ops=st.lists(st.tuples(st.sampled_from(["SET", "DEL"]), KEYS, VALUES), max_size=4))
    def transaction(self, ops: list[tuple[str, bytes, bytes]]) -> None:
        expected = []
        for op, key, value in ops:
            if op == "SET":
                self.model[key] = (value, None)
                expected.append(1)
            else:
                expected.append(1 if self.live(key) is not None else 0)
                self.model.pop(key, None)
        assert self.store.apply_ops(ops) == expected

    @rule(key=KEYS)
    def read(self, key: bytes) -> None:
        assert self.store.get(key) == self.live(key)
        assert self.store.exists(key) == (self.live(key) is not None)

    @invariant()
    def snapshot_matches(self) -> None:
        live = {k: v for k in list(self.model) if (v := self.live(k)) is not None}
        items = self.store.snapshot_items()
        assert {k: v for k, v, _ in items} == live
        assert all(exp == self.model[k][1] for k, _, exp in items)


TestStoreMatchesModel = StoreMatchesModel.TestCase

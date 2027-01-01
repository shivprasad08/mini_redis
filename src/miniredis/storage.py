"""
In-memory key-value store for mini-redis.

This module owns *all* mutable state for the node's key-value data.
It exposes a pure-Python API that returns native types (``bytes``,
``int``, ``bool``, ``None``) — it has **no knowledge** of the wire
protocol.  The :mod:`miniredis.dispatcher` is responsible for mapping
these return values into RESP-encoded responses.

Concurrency assumption
──────────────────────
``Store`` is designed to run inside a single ``asyncio`` event loop.
All public methods are synchronous and execute atomically from the
event loop's perspective (no ``await`` points), so no locking is
required.  Do **not** call ``Store`` methods from multiple OS threads.

Expiry strategy — lazy eviction
───────────────────────────────
Keys with a TTL are tracked in a parallel ``_expiries`` dict that maps
each key to its absolute expiry time (``time.monotonic()``-based).
Expired keys are **not** swept in the background; instead, every
read-path operation (``get``, ``exists``) calls ``_evict_if_expired``
so that stale keys are removed on access.  This keeps the
implementation simple and avoids background tasks, at the cost of
stale keys occupying memory until they are next touched.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any

from miniredis.mutex.protocol import FencingToken, FencingWatermarkError
from miniredis.sessions import SessionTable

# Type alias for a clock function — enables deterministic testing
# without monkey-patching ``time.monotonic`` globally.
ClockFn = Callable[[], float]


class Store:
    """In-memory key-value store with optional per-key TTL.

    Parameters
    ----------
    clock:
        A zero-argument callable returning the current time as a
        ``float`` (seconds).  Defaults to :func:`time.monotonic`.
        Inject a custom clock in tests for deterministic expiry
        behaviour.
    """

    def __init__(self, clock: ClockFn | None = None) -> None:
        self._data: dict[bytes, bytes] = {}
        self._expiries: dict[bytes, float] = {}
        self._clock: ClockFn = clock or time.monotonic
        self._fencing_watermarks: dict[bytes, Any] = {}
        self.sessions = SessionTable()  # P6 client sessions: replicated with the keyspace
        # WATCH support: a per-key change counter plus a generation bumped when
        # the whole keyspace is replaced (snapshot install).
        self._versions: dict[bytes, int] = {}
        self._generation = 0
        self.mutation_count = 0  # every change to the keyspace (repair detects concurrent writes)
        # Anti-entropy: incrementally maintained hash tree over the live keys.
        from miniredis.merkle import MerkleTree

        self._merkle = MerkleTree(self._merkle_lookup)

    @property
    def merkle(self):
        return self._merkle

    def merkle_key_count(self) -> int:
        """Number of stored keys (cheap: no expiry scan)."""
        return len(self._data)

    def _merkle_lookup(self, key: bytes):
        from miniredis.merkle import expiry_ms

        if key not in self._data:
            return None
        return self._data[key], expiry_ms(self._expiries.get(key))

    def purge_expired(self) -> int:
        """Evict every expired key now (repair compares live keys only)."""
        before = len(self._data)
        for key in list(self._data):
            self._evict_if_expired(key)
        return before - len(self._data)

    def replace_watermarks(self, fencing_watermarks: dict[bytes, str]) -> None:

        self._fencing_watermarks = {k: FencingToken.from_str(t) for k, t in fencing_watermarks.items()}

    def apply_repair(self, changes: list[tuple[bytes, bytes | None, float | None]]) -> None:
        """Merkle repair: set (value, absolute expiry) or delete (value None) each key."""
        for key, value, expires_at in changes:
            if value is None:
                self.delete(key)
            else:
                self.set(key, value, expires_at=expires_at)

    def version(self, key: bytes) -> tuple[int, int, bool]:
        """Opaque version of *key*: changes whenever the key is written,
        deleted, given a TTL, expires, or the keyspace is replaced."""
        exists = self.exists(key)
        return (self._generation, self._versions.get(key, 0), exists)

    def _bump(self, key: bytes) -> None:
        self._versions[key] = self._versions.get(key, 0) + 1
        self.mutation_count += 1
        self._merkle.touch(key)

    def apply_ops(self, ops: list[tuple[str, bytes, bytes]]) -> list[int]:
        """Apply a transaction's SET/DEL operations in one synchronous step
        (no await, so no reader can observe a partial transaction).
        Returns per-operation results: 1 for SET, the deleted count for DEL."""
        results = []
        for op, key, value in ops:
            if op == "SET":
                self.set(key, value)
                results.append(1)
            elif op == "DEL":
                results.append(self.delete(key))
            else:
                raise ValueError(f"unsupported transaction operation {op!r}")
        return results

    # ── public API ──────────────────────────────────────────────────

    def get(self, key: bytes) -> bytes | None:
        """Return the value for *key*, or ``None`` if missing/expired."""
        self._evict_if_expired(key)
        return self._data.get(key)

    def set(
        self,
        key: bytes,
        value: bytes,
        ttl_seconds: int | None = None,
        expires_at: float | None = None,
    ) -> None:
        """Set *key* to *value*, optionally with a TTL in seconds.

        If *ttl_seconds* is ``None`` any existing TTL on the key is
        removed (the key becomes persistent).
        """
        self._data[key] = value
        self._bump(key)
        if expires_at is not None:
            self._expiries[key] = expires_at
        elif ttl_seconds is not None:
            self._expiries[key] = self._clock() + ttl_seconds
        else:
            # Overwriting a key clears its old TTL.
            self._expiries.pop(key, None)

    def delete(self, key: bytes) -> int:
        """Delete *key*.  Returns 1 if the key existed, 0 otherwise."""
        self._evict_if_expired(key)
        if key in self._data:
            del self._data[key]
            self._expiries.pop(key, None)
            self._bump(key)
            return 1
        return 0

    def expire(self, key: bytes, ttl_seconds: int) -> int:
        """Set a TTL on an existing *key*.

        Returns 1 if the key exists and the timeout was set,
        0 if the key does not exist.
        """
        self._evict_if_expired(key)
        if key not in self._data:
            return 0
        self._expiries[key] = self._clock() + ttl_seconds
        self._bump(key)
        return 1

    def expire_at(self, key: bytes, expires_at: float) -> int:
        """Set an absolute expiry deadline using the store's clock domain."""
        self._evict_if_expired(key)
        if key not in self._data:
            return 0
        self._expiries[key] = expires_at
        self._bump(key)
        return 1

    def exists(self, key: bytes) -> bool:
        """Return ``True`` if *key* exists and has not expired."""
        self._evict_if_expired(key)
        return key in self._data

    # ── fencing watermark methods (M16) ─────────────────────────────

    def get_watermark(self, key: bytes) -> Any | None:
        """Return the current fencing high-water mark for *key*, if any."""
        return self._fencing_watermarks.get(key)

    def check_and_update_watermark(self, key: bytes, token: Any) -> Any:
        """Validate and record *token* as the highest accepted token for *key*.

        Raises FencingWatermarkError if *token* is older than or equal to
        the recorded high-water mark for *key*.
        """

        parsed_token = FencingToken.from_str(token)
        current = self._fencing_watermarks.get(key)
        if current is not None:
            current_parsed = FencingToken.from_str(current)
            if parsed_token <= current_parsed:
                raise FencingWatermarkError(
                    # The reply's wording (P9: the refusal now comes from apply, not the plan).
                    f"stale fencing token {parsed_token} (current high-water mark is {current_parsed})"
                )
        self._fencing_watermarks[key] = parsed_token
        return parsed_token

    def fenced_set(
        self,
        key: bytes,
        value: bytes,
        token: Any,
        ttl_seconds: int | None = None,
        expires_at: float | None = None,
    ) -> Any:
        """Perform a protected write validated against the fencing-token watermark.

        If *token* is stale or invalid, FencingWatermarkError is raised and
        no mutation occurs.
        """
        parsed_token = self.check_and_update_watermark(key, token)
        self.set(key, value, ttl_seconds=ttl_seconds, expires_at=expires_at)
        return parsed_token

    # ── snapshot support (replica rejoin) ───────────────────────────

    def snapshot_items(self) -> list[tuple[bytes, bytes, float | None]]:
        """Return ``(key, value, expires_at)`` for every live key."""
        items = []
        for key in list(self._data):
            if self._is_expired(key):
                continue
            items.append((key, self._data[key], self._expiries.get(key)))
        return items

    def fencing_watermarks(self) -> dict[bytes, str]:
        """Return every fencing high-water mark in its string form."""
        return {key: str(token) for key, token in self._fencing_watermarks.items()}

    def replace_all(
        self,
        items: list[tuple[bytes, bytes, float | None]],
        fencing_watermarks: dict[bytes, str] | None = None,
    ) -> None:
        """Atomically replace the whole keyspace with a leader snapshot."""

        self._data.clear()
        self._expiries.clear()
        self._fencing_watermarks.clear()
        self._generation += 1
        for key, value, expires_at in items:
            self.set(key, value, expires_at=expires_at)
        for key, token in (fencing_watermarks or {}).items():
            self._fencing_watermarks[key] = FencingToken.from_str(token)
        self._merkle.reset(self._data.keys())
        self.mutation_count += 1

    # ── internal helpers ────────────────────────────────────────────

    def _is_expired(self, key: bytes) -> bool:
        """Check whether *key* has a TTL that has elapsed."""
        expiry = self._expiries.get(key)
        if expiry is None:
            return False
        return self._clock() >= expiry

    def _evict_if_expired(self, key: bytes) -> None:
        """Remove *key* from both data and expiry dicts if it has expired."""
        if self._is_expired(key):
            self._data.pop(key, None)
            self._expiries.pop(key, None)
            self._bump(key)

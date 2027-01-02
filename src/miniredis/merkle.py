"""
Merkle tree over the key space, for anti-entropy repair.

Layout: ``LEAVES`` = 256 leaf buckets (a key's bucket is the first byte of
``sha256(key)``), ``FANOUT`` = 16 leaves per middle node, one root::

    level 0: root                   (1 hash)
    level 1: middle nodes           (16 hashes, node i covers leaves 16*i .. 16*i+15)
    level 2: leaves / buckets       (256 hashes)

A leaf hash covers the bucket's entries sorted by key; an entry is
``(key, value, absolute expiry in ms or 0)`` with length-prefixed fields, so
two nodes holding the same live data compute identical hashes. Parents hash
the concatenation of their children's hex digests.

Incremental maintenance: the store calls ``touch(key)`` on every applied write,
delete, TTL change, transaction and expiry eviction. ``touch`` only moves the key
between bucket key-sets and marks the bucket dirty; hashes of dirty buckets
(and their ancestors) are recomputed lazily the next time a hash is read, so a
write never triggers a rebuild and a read rehashes only what changed.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Iterable

LEAVES = 256
FANOUT = 16
LEVELS = 3  # root, middle, leaves

Entry = tuple[bytes, bytes, int]  # key, value, expiry deadline in ms (0 = none)


def bucket_of(key: bytes) -> int:
    return hashlib.sha256(key).digest()[0]


def expiry_ms(expires_at: float | None) -> int:
    return int(round(expires_at * 1000)) if expires_at is not None else 0


def _entry_bytes(entry: Entry) -> bytes:
    key, value, deadline = entry
    return (
        len(key).to_bytes(4, "big")
        + key
        + len(value).to_bytes(4, "big")
        + value
        + deadline.to_bytes(8, "big", signed=True)
    )


def leaf_hash(entries: Iterable[Entry]) -> str:
    digest = hashlib.sha256()
    for entry in sorted(entries):
        digest.update(_entry_bytes(entry))
    return digest.hexdigest()


def parent_hash(children: Iterable[str]) -> str:
    return hashlib.sha256("".join(children).encode("ascii")).hexdigest()


EMPTY_LEAF = leaf_hash([])


class MerkleTree:
    """Hash tree over a store; *lookup(key)* returns ``(value, expiry_ms)`` or None."""

    def __init__(self, lookup: Callable[[bytes], tuple[bytes, int] | None]) -> None:
        self._lookup = lookup
        # Per-bucket key sets as dicts (key -> None): CPython leaves a dict of atomic keys
        # and values untracked by the cyclic GC, so a full collection skips the ~1 key per
        # store entry held here (a set is always tracked and traversed: P9 M2f, item (s)).
        self._keys: list[dict[bytes, None]] = [{} for _ in range(LEAVES)]
        self._leaves = [EMPTY_LEAF] * LEAVES
        self._middle = [
            parent_hash(self._leaves[i * FANOUT : (i + 1) * FANOUT]) for i in range(LEAVES // FANOUT)
        ]
        self._root = parent_hash(self._middle)
        self._dirty: set[int] = set()
        self.rehashed_buckets = 0  # observability: how much work the incremental tree did

    # ── maintenance ──────────────────────────────────────────────────

    def touch(self, key: bytes) -> None:
        bucket = bucket_of(key)
        if self._lookup(key) is None:
            self._keys[bucket].pop(key, None)
        else:
            self._keys[bucket][key] = None
        self._dirty.add(bucket)

    def reset(self, keys: Iterable[bytes]) -> None:
        """Rebuild the key-sets after the whole keyspace was replaced."""
        self._keys = [{} for _ in range(LEAVES)]
        for key in keys:
            self._keys[bucket_of(key)][key] = None
        self._dirty = set(range(LEAVES))

    def _refresh(self) -> None:
        if not self._dirty:
            return
        middles = set()
        for bucket in self._dirty:
            self._leaves[bucket] = leaf_hash(self.bucket_entries(bucket))
            middles.add(bucket // FANOUT)
            self.rehashed_buckets += 1
        for m in middles:
            self._middle[m] = parent_hash(self._leaves[m * FANOUT : (m + 1) * FANOUT])
        self._root = parent_hash(self._middle)
        self._dirty.clear()

    # ── reads ────────────────────────────────────────────────────────

    def bucket_entries(self, bucket: int) -> list[Entry]:
        entries = []
        for key in self._keys[bucket]:
            found = self._lookup(key)
            if found is not None:
                entries.append((key, found[0], found[1]))
        return sorted(entries)

    @property
    def root(self) -> str:
        self._refresh()
        return self._root

    def level(self, level: int) -> list[str]:
        self._refresh()
        if level == 0:
            return [self._root]
        if level == 1:
            return list(self._middle)
        if level == 2:
            return list(self._leaves)
        raise ValueError(f"no tree level {level}")

    def hashes(self) -> list[list[str]]:
        """All levels at once (a consistent copy)."""
        self._refresh()
        return [[self._root], list(self._middle), list(self._leaves)]


def children(level: int, index: int) -> range:
    """Indexes at *level* + 1 below node *index* of *level*."""
    if level == 0:
        return range(LEAVES // FANOUT)
    if level == 1:
        return range(index * FANOUT, (index + 1) * FANOUT)
    raise ValueError("leaves have no children")


def differing_buckets(
    local: list[list[str]], fetch_level: Callable[[int, list[int]], list[str]]
) -> tuple[list[int], int]:
    """Descend only into differing subtrees. *local* is this node's ``hashes()``;
    *fetch_level(level, indexes)* returns the remote hashes for those nodes.
    Returns (differing leaf buckets, number of remote hashes fetched)."""
    fetched = 0
    frontier = [0]
    for level in (1, 2):
        indexes = [child for parent in frontier for child in children(level - 1, parent)]
        remote = fetch_level(level, indexes)
        fetched += len(indexes)
        frontier = [i for i, h in zip(indexes, remote, strict=False) if local[level][i] != h]
        if not frontier:
            return [], fetched
    return frontier, fetched

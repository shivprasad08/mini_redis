"""The snapshot file format (P7): bytes for ``state_snapshot.SnapshotState``.

Layout, every integer big-endian::

    MAGIC                       8 bytes  b"MRSNAP\\x00\\x01"
    u32 n, meta JSON            format, position, chain head, history digest,
                                session clock, key count, voter configuration
    u32 n, aux JSON             watermarks, sessions, transactions, locks
    keys                        per key: u32 key length, u32 value length, u8 has
                                deadline, f64 deadline (seconds), key, value
    sha256                      32 bytes over everything above (the content)
    -- node-local trailer, never sent to another node --
    u32 n, local JSON           where this node's ledger continues from the snapshot
    sha256                      32 bytes over the local JSON

The content is identical on every node that holds the snapshot: InstallSnapshot
streams exactly those bytes, and the receiver appends its own trailer. Bytes in JSON
(keys, values, cached replies) are base64. No pickle: a snapshot may come from the
network.

``encode`` yields the content in pieces of about ``CHUNK`` bytes, so a writer can
hash and write as it goes (on a worker thread, or in slices on the event loop) and
never builds the whole file in memory twice.
"""

from __future__ import annotations

import base64
import hashlib
import json
import struct
from collections.abc import Iterator
from typing import Any

from miniredis.state_snapshot import SessionState, SnapshotState, TxnState

MAGIC = b"MRSNAP\x00\x01"
CHUNK = 1 << 20
DIGEST = 32
_U32 = struct.Struct(">I")
_KEY = struct.Struct(">IIBd")


class SnapshotFormatError(ValueError):
    """The bytes are not a valid snapshot (truncated, corrupt or another format)."""


def _json(obj: Any) -> bytes:
    data = json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("ascii")
    return _U32.pack(len(data)) + data


def _b(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _unb(text: str) -> bytes:
    return base64.b64decode(text.encode("ascii"), validate=True)


def meta_of(snap: SnapshotState) -> dict[str, Any]:
    return {
        "format": snap.format,
        "position": list(snap.position),
        "chain_head": snap.chain_head,
        "history_digest": snap.history_digest,
        "session_clock_ms": snap.session_clock_ms,
        "keys": len(snap.keys),
        "config": snap.config,
    }


def encode(snap: SnapshotState) -> Iterator[bytes]:
    """The content, in pieces (without the checksum: ``Writer`` adds it)."""
    yield MAGIC + _json(meta_of(snap))
    yield _json(
        {
            "watermarks": [[_b(k), t] for k, t in snap.watermarks.items()],
            "sessions": [
                [s.client, s.active_ms, s.lowest_kept, [[q, _b(r)] for q, r in s.replies]]
                for s in snap.sessions
            ],
            "txns": [
                [
                    t.txid,
                    t.coordinator,
                    t.epoch,
                    [[op, _b(k), _b(v)] for op, k, v in t.ops],
                    list(t.participants),
                    t.state,
                    t.reason,
                    [list(v) for v in t.votes],
                    t.fenced,
                    t.applied,
                    t.in_doubt,
                    t.started_ms,
                    t.decided_ms,
                ]
                for t in snap.txns
            ],
            "locks": [[_b(k), txid] for k, txid in snap.locks],
        }
    )
    pieces: list[bytes] = []
    size = 0
    expiries = snap.expiries
    pack = _KEY.pack
    for key, value in snap.keys.items():
        deadline = expiries.get(key)
        head = pack(len(key), len(value), deadline is not None, deadline or 0.0)
        pieces += (head, key, value)
        size += len(head) + len(key) + len(value)
        if size >= CHUNK:
            yield b"".join(pieces)
            pieces, size = [], 0
    if pieces:
        yield b"".join(pieces)


def content_bytes(snap: SnapshotState) -> bytes:
    """The whole content with its checksum (tests, small snapshots)."""
    data = b"".join(encode(snap))
    return data + hashlib.sha256(data).digest()


def local_trailer(local: dict[str, Any]) -> bytes:
    data = _json(local)
    return data + hashlib.sha256(data[4:]).digest()


def split(data: bytes) -> tuple[bytes, dict[str, Any] | None]:
    """A whole file -> (content with its checksum, the local trailer or None if absent
    or damaged). Raises SnapshotFormatError when the content is not intact."""
    if not data.startswith(MAGIC):
        raise SnapshotFormatError("not a snapshot (bad magic)")
    end = _content_end(data)
    view = memoryview(data)  # hashing a view copies nothing (and releases the GIL)
    if hashlib.sha256(view[: end - DIGEST]).digest() != data[end - DIGEST : end]:
        raise SnapshotFormatError("content checksum mismatch")
    return (data if end == len(data) else data[:end]), parse_trailer(data[end:])


def parse_trailer(rest: bytes) -> dict[str, Any] | None:
    """The local trailer after the content, or None if absent or damaged."""
    if len(rest) < 4 + DIGEST:
        return None
    (n,) = _U32.unpack_from(rest)
    body = rest[4 : 4 + n]
    if len(rest) != 4 + n + DIGEST or hashlib.sha256(body).digest() != rest[4 + n :]:
        return None
    local: dict[str, Any] = json.loads(body)
    return local


def _content_end(data: bytes) -> int:
    """Where the content's checksum ends: walk the sections (keys by count)."""
    try:
        offset = len(MAGIC)
        (n,) = _U32.unpack_from(data, offset)
        meta = json.loads(data[offset + 4 : offset + 4 + n])
        offset += 4 + n
        (n,) = _U32.unpack_from(data, offset)
        offset += 4 + n
        for _ in range(int(meta["keys"])):
            klen, vlen, _, _ = _KEY.unpack_from(data, offset)
            offset += _KEY.size + klen + vlen
    except (struct.error, ValueError, KeyError, TypeError) as exc:
        raise SnapshotFormatError(f"truncated or corrupt snapshot: {exc}") from None
    end = offset + DIGEST
    if end > len(data):
        raise SnapshotFormatError("truncated snapshot (no checksum)")
    return end


def read_meta(content: bytes) -> dict[str, Any]:
    (n,) = _U32.unpack_from(content, len(MAGIC))
    meta: dict[str, Any] = json.loads(content[len(MAGIC) + 4 : len(MAGIC) + 4 + n])
    return meta


def decode(content: bytes) -> SnapshotState:
    """Content (checksum included, already verified by ``split``) -> SnapshotState."""
    try:
        offset = len(MAGIC)
        (n,) = _U32.unpack_from(content, offset)
        meta = json.loads(content[offset + 4 : offset + 4 + n])
        offset += 4 + n
        (n,) = _U32.unpack_from(content, offset)
        aux = json.loads(content[offset + 4 : offset + 4 + n])
        offset += 4 + n
        keys: dict[bytes, bytes] = {}
        expiries: dict[bytes, float] = {}
        unpack = _KEY.unpack_from
        view = memoryview(content)
        for _ in range(int(meta["keys"])):
            klen, vlen, has_deadline, deadline = unpack(content, offset)
            offset += _KEY.size
            key = bytes(view[offset : offset + klen])
            offset += klen
            keys[key] = bytes(view[offset : offset + vlen])
            offset += vlen
            if has_deadline:
                expiries[key] = deadline
        return SnapshotState(
            position=(int(meta["position"][0]), int(meta["position"][1])),
            chain_head=str(meta["chain_head"]),
            history_digest=str(meta["history_digest"]),
            keys=keys,
            expiries=expiries,
            watermarks={_unb(k): str(t) for k, t in aux["watermarks"]},
            session_clock_ms=int(meta["session_clock_ms"]),
            sessions=tuple(
                SessionState(str(c), int(a), int(lk), tuple((int(q), _unb(r)) for q, r in replies))
                for c, a, lk, replies in aux["sessions"]
            ),
            txns=tuple(
                TxnState(
                    str(t[0]),
                    str(t[1]),
                    int(t[2]),
                    tuple((str(op), _unb(k), _unb(v)) for op, k, v in t[3]),
                    tuple(str(p) for p in t[4]),
                    str(t[5]),
                    str(t[6]),
                    tuple((str(a), str(b)) for a, b in t[7]),
                    bool(t[8]),
                    bool(t[9]),
                    bool(t[10]),
                    int(t[11]),
                    None if t[12] is None else int(t[12]),
                )
                for t in aux["txns"]
            ),
            locks=tuple((_unb(k), str(txid)) for k, txid in aux["locks"]),
            config=meta["config"],
            format=int(meta["format"]),
        )
    except (struct.error, ValueError, KeyError, TypeError, IndexError) as exc:
        raise SnapshotFormatError(f"undecodable snapshot: {exc}") from None

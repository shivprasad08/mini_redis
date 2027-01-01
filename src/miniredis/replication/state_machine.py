"""The one implementation of a replicated write's effect and reply (P9 M2a).

Every node applies a log entry's write with :func:`apply_write`: the leader for its
own client (the reply it sends), followers and replay for the same entry (the reply
they would have sent). The checks that decide a write's outcome from replicated state
run here, in log order, so every replica reaches the same result:

* FENCED_SET (a ``SET`` carrying a fencing token) is refused if the token is not above
  the key's replicated high-water mark. The refusal is logged and replicated like any
  entry; its text is the one the leader's plan used to give before P9;
* DEL and EXPIRE of a missing key answer ``:0`` and change nothing.

What stays on the leader, outside this module: whether the node may accept writes at
all (leadership, the write gate, fail-stop), the 2PC key locks (node-local: PREPARE
reaches each node at a different log position, so a lock check here would differ
between replicas) and the client-session fast path (a reply already in the replicated
session table needs no new entry).

Not deterministic yet (recorded for P9): expiry is evaluated against each node's own
clock when it applies, so DEL and EXPIRE of a key at the moment it expires can answer
differently on different replicas.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from miniredis.mutex.protocol import FencingWatermarkError
from miniredis.protocol import encode_error, encode_integer, encode_simple_string


@dataclass(frozen=True)
class Applied:
    """What the store did: the client reply, and whether anything changed
    (only a change is recorded as replication progress)."""

    reply: bytes
    changed: bool = True


class WriteRejected(Exception):
    """A write refused by :func:`apply_write` after it was logged and replicated
    (replay and replicas reach the same refusal). The reply is returned as is: no
    progress record and no durability wait."""

    def __init__(self, reply: bytes) -> None:
        super().__init__(reply)
        self.reply = reply


def stale_token(token: object, current: object) -> bytes:
    return encode_error(f"ERR stale fencing token {token} (current high-water mark is {current})")


def apply_write(
    store: Any, op: str, key: bytes, value: bytes, ttl_seconds: int, deadline_ms: int, token: str = ""
) -> Applied:
    """Apply one SET / DEL / EXPIRE (a SET with *token* is a FENCED_SET) to *store*.

    Raises :class:`WriteRejected` for a refused FENCED_SET, ``ValueError`` for an
    operation that is not a single-key write."""
    expires_at = deadline_ms / 1000.0 if deadline_ms > 0 else None
    if op == "SET":
        ttl = ttl_seconds if ttl_seconds > 0 and expires_at is None else None
        if token:
            try:
                store.fenced_set(key, value, token, ttl_seconds=ttl, expires_at=expires_at)
            except FencingWatermarkError as exc:
                raise WriteRejected(encode_error(f"ERR {exc}")) from None
            except ValueError:  # the leader parsed it: only a damaged record gets here
                raise WriteRejected(encode_error("ERR invalid fencing token format")) from None
        else:
            store.set(key, value, ttl_seconds=ttl, expires_at=expires_at)
        return Applied(encode_simple_string("OK"))
    if op == "DEL":
        count = store.delete(key)
        return Applied(encode_integer(count), changed=bool(count))
    if op == "EXPIRE":
        result = (
            store.expire_at(key, expires_at) if expires_at is not None else store.expire(key, ttl_seconds)
        )
        return Applied(encode_integer(result), changed=bool(result))
    raise ValueError(f"not a single-key write: {op!r}")


__all__ = ["Applied", "WriteRejected", "apply_write", "stale_token"]

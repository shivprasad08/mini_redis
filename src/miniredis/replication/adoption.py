"""When a replica may adopt another node's state (P4, Raft).

A full snapshot or a Merkle repair replaces a replica's data. ``adoption_refusal``
applies the term rule and the history rule before either is allowed; see
``sync.py`` for the two callers.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from miniredis.replication.progress import ReplicationProgress


@dataclass(frozen=True)
class Leadership:
    """What a replica knows about leadership: its current term, the leader it
    accepted for that term ("" if none) and how it adopts a higher term."""

    term: Callable[[], int]
    leader: Callable[[], str]
    observe_term: Callable[[int], None]


def adoption_refusal(
    leadership: Leadership | None,
    progress: ReplicationProgress | None,
    source_id: str,
    source_term: int,
    source_position: tuple[int, int],
) -> str | None:
    """Why this replica must not adopt a source's state, or None (P4).

    The term rule: a source in an older term is refused; a newer term is
    adopted (and persisted) and the state refused until its leader is accepted.
    The history rule: a replica never moves back past its last applied write,
    except to the leader it accepted for its current term when that term is
    newer than its last write. That is Raft dropping writes that never
    committed: the voting rule makes such a leader hold every committed write.
    A stale snapshot of the same term, or another node's state, is refused.
    """
    if leadership is None:
        return None
    term = leadership.term()
    if source_term < term:
        return f"source term {source_term} is older than this node's term {term}"
    if source_term > term:
        leadership.observe_term(source_term)
        return (
            f"source term {source_term} is newer than this node's term {term}; its leader is not accepted yet"
        )
    local = progress.log_position() if progress is not None else (0, 0)
    if source_position >= local:
        return None
    if source_id == leadership.leader() and term > local[0]:
        return None
    return f"source state {source_position} is behind this node's last applied write {local}"

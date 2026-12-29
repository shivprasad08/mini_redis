"""Setup support for known-item tests.

A known-item xfail names the exception its check raises (``raises=``), so it xfails
only when the defect shows. Anything that goes wrong before the check (a node that
did not start, an election that did not happen, a write that was not acknowledged)
is a :class:`KnownItemSetupError`, which no xfail accepts: a broken setup errors
instead of passing as an expected failure.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Iterator
from typing import Any

from miniredis.replication import replicator as replicator_module
from miniredis.replication.log_replicator import LogReplicator


class KnownItemSetupError(Exception):
    """The scenario did not reach the state its check needs."""


@contextlib.contextmanager
def known_item_setup(what: str) -> Iterator[None]:
    """Report any failure inside the block as a :class:`KnownItemSetupError`."""
    try:
        yield
    except KnownItemSetupError:
        raise
    except Exception as exc:
        raise KnownItemSetupError(f"{what}: {exc!r}") from exc


def require(condition: object, message: str) -> None:
    if not condition:
        raise KnownItemSetupError(message)


PROBE_KEY = "known-item:probe"


async def confirm_replication(cluster: Any, primary: str, replicas: tuple[str, ...], timeout: float) -> None:
    """Write probes through ``primary`` until one probe is acknowledged (applied) by
    every replica in ``replicas``.

    A replica that has caught up by re-sync is not necessarily reachable by the
    primary's own replication channel (after a restart that channel can still be in
    gRPC reconnect backoff), so its progress alone does not show that it will
    acknowledge the next write. The primary's per-replica outcomes do: each replica
    send is recorded, including the ones still running after the quorum was reached.
    """
    replicator = cluster.nodes[primary].dispatcher.replicator
    require(replicator is not None, f"{primary} has no replicator: it is not primary")
    if isinstance(replicator, LogReplicator):
        await _confirm_log_replication(cluster, primary, replicator, replicas, timeout)
        return
    node_of = {f"127.0.0.1:{port}": nid for nid, port in cluster.grpc.items()}
    outcomes: dict[bytes, dict[str, str]] = {}

    def recording(original):
        async def wrapper(arg, req, target):
            outcome = await original(arg, req, target)
            if req.key == PROBE_KEY:  # WriteOp.key is a str, .value bytes
                outcomes.setdefault(req.value, {})[node_of.get(target, target)] = outcome
            return outcome

        return wrapper

    # The P4 Replicator (Bully, Ring: lab modes) through its private ack hooks; a Raft
    # leader's LogReplicator is confirmed above from its followers' acknowledgements.
    originals = {name: getattr(replicator, name) for name in ("_link_replica_ack", "_replica_ack")}
    for name, original in originals.items():
        setattr(replicator, name, recording(original))
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    last: dict[str, str] = {}
    attempt = 0
    try:
        while loop.time() < deadline:
            attempt += 1
            value = f"probe-{attempt}"
            reply = await cluster.command(primary, "SET", PROBE_KEY, value)
            settle = min(deadline, loop.time() + 2.0)  # the slower send outlives the quorum
            while loop.time() < settle and len(outcomes.get(value.encode(), {})) < len(replicas):
                await asyncio.sleep(0.02)
            last = outcomes.get(value.encode(), {})
            if reply == b"+OK" and all(last.get(r) == replicator_module._APPLIED for r in replicas):
                return
            await asyncio.sleep(0.1)
    finally:
        for name in originals:
            delattr(replicator, name)  # back to the class's method
    not_ready = [r for r in replicas if last.get(r) != replicator_module._APPLIED]
    raise KnownItemSetupError(
        f"{', '.join(not_ready)} did not acknowledge a write replicated by {primary} within "
        f"{timeout}s ({attempt} probes; last outcomes {last or 'none'})"
    )


async def _confirm_log_replication(
    cluster: Any, primary: str, replicator: LogReplicator, replicas: tuple[str, ...], timeout: float
) -> None:
    """The Raft log form: a probe the primary committed, held by every replica (their
    AppendEntries acknowledgements, as the leader counts them)."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    attempt = 0
    while loop.time() < deadline:
        attempt += 1
        reply = await cluster.command(primary, "SET", PROBE_KEY, f"probe-{attempt}")
        position = replicator.node_log.last()
        settle = min(deadline, loop.time() + 2.0)
        while loop.time() < settle and any(replicator.match_of(r) < position for r in replicas):
            await asyncio.sleep(0.02)
        if reply == b"+OK" and all(replicator.match_of(r) >= position for r in replicas):
            return
        await asyncio.sleep(0.1)
    not_ready = [r for r in replicas if replicator.match_of(r) < replicator.node_log.last()]
    raise KnownItemSetupError(
        f"{', '.join(not_ready)} did not acknowledge a write replicated by {primary} within "
        f"{timeout}s ({attempt} probes)"
    )

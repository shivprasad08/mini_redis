"""lab_mode: the teaching mechanisms, and what a node runs without them.

``lab_mode`` (default on, ``--lab-mode`` / ``--no-lab-mode``) covers the course
mechanisms that a production-like deployment does not need:

* Ricart–Agrawala mutual exclusion (``LOCK``, ``UNLOCK`` and ``FENCED_SET``
  with ``--mutex-algo ricart-agrawala``). The centralized lock manager is not a
  lab mechanism and keeps working;
* Chandy–Lamport global snapshots (``SNAPSHOT``);
* Cristian time synchronization and simulated clock skew;
* the Bully and Ring elections (comparison modes; Raft is the default);
* ``--simulate-latency-ms``;
* Lamport event logging (the ``lamport_event`` info lines).

With ``--no-lab-mode``:

* bully and ring election, a nonzero clock skew and a positive simulated latency are
  configuration errors at startup;
* the Ricart–Agrawala manager, the snapshot manager and the time synchronizer
  are not created, so their background work never starts. Expiry deadlines use
  the local clock (no correction offset);
* their client commands reply ``-ERR command disabled (enable lab_mode)``;
* their gRPC methods abort with ``FAILED_PRECONDITION``;
* this node's Lamport events are not logged (the clocks still tick).

Every node of a cluster must use the same setting; mixed clusters are not
supported.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

import grpc

from miniredis.config import ConfigError

if TYPE_CHECKING:
    from miniredis.config import NodeConfig

DISABLED_ERROR = "ERR command disabled (enable lab_mode)"
DISABLED_RPC_DETAILS = "disabled on this node (enable lab_mode)"

_MUTEX_SERVICE = "/miniredis.mutex.MutexService/"
_MUTEX_METHODS = ("RequestLock", "RequestReply", "ReleaseLock", "GetLockStatus", "Probe")
_SNAPSHOT_METHODS = (
    "/miniredis.replication.ReplicationService/SnapshotMarker",
    "/miniredis.replication.ReplicationService/CollectSnapshot",
    "/miniredis.replication.ReplicationService/ReleaseSnapshot",
)
_TIME_METHODS = ("/miniredis.time_sync.TimeService/GetTime",)


def config_errors(config: NodeConfig) -> list[str]:
    """Settings that need lab_mode, when it is off."""
    if config.lab_mode:
        return []
    errors = []
    if config.election_algo in ("bully", "ring"):
        errors.append(f"election_algo '{config.election_algo}' needs lab_mode (use 'raft')")
    if config.clock_skew_ms != 0:
        errors.append(f"clock_skew_ms {config.clock_skew_ms:g} needs lab_mode (use 0)")
    if config.simulate_latency_ms > 0:
        errors.append(f"simulate_latency_ms {config.simulate_latency_ms:g} needs lab_mode (use 0)")
    return errors


def check_config(config: NodeConfig) -> None:
    errors = config_errors(config)
    if errors:
        raise ConfigError("no-lab-mode: " + "; ".join(errors))


def ricart_agrawala_disabled(config: NodeConfig) -> bool:
    return not config.lab_mode and config.mutex_algo == "ricart-agrawala"


def disabled_commands(config: NodeConfig) -> frozenset[str]:
    """Client commands that answer DISABLED_ERROR on this node."""
    if config.lab_mode:
        return frozenset()
    from miniredis.commands import all_commands

    specs = all_commands().values()
    names = {spec.name for spec in specs if "lab" in spec.flags}
    if ricart_agrawala_disabled(config):
        names |= {spec.name for spec in specs if "mutex" in spec.flags}
    return frozenset(names)


def disabled_rpc_methods(config: NodeConfig) -> frozenset[str]:
    """Full gRPC method names that abort with FAILED_PRECONDITION on this node."""
    if config.lab_mode:
        return frozenset()
    methods = set(_SNAPSHOT_METHODS) | set(_TIME_METHODS)
    if ricart_agrawala_disabled(config):
        methods |= {_MUTEX_SERVICE + name for name in _MUTEX_METHODS}
    return frozenset(methods)


async def _abort_disabled(request: Any, context: grpc.aio.ServicerContext) -> None:
    del request
    await context.abort(grpc.StatusCode.FAILED_PRECONDITION, DISABLED_RPC_DETAILS)


class DisabledRpcInterceptor(grpc.aio.ServerInterceptor):
    """Answers the given unary methods with FAILED_PRECONDITION before any servicer runs."""

    def __init__(self, methods: frozenset[str]) -> None:
        self._methods = methods
        self._handler = grpc.unary_unary_rpc_method_handler(_abort_disabled)

    async def intercept_service(
        self,
        continuation: Callable[[grpc.HandlerCallDetails], Awaitable[grpc.RpcMethodHandler]],
        handler_call_details: grpc.HandlerCallDetails,
    ) -> grpc.RpcMethodHandler:
        if handler_call_details.method in self._methods:  # type: ignore[attr-defined]  # grpc stubs omit .method
            return self._handler
        return await continuation(handler_call_details)

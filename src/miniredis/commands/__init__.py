"""Client commands, grouped by area; importing this package registers them all.

See :mod:`miniredis.commands.registry` for the ``@command`` decorator.
"""

from miniredis.commands import (  # noqa: F401  (registration)
    cluster,
    debug,
    locks,
    pubsub,
    reads,
    server,
    sessions,
    strings,
    txn,
)
from miniredis.commands.registry import CommandSpec, all_commands, command, lookup

# Commands that run immediately inside MULTI instead of being queued.
TXN_CONTROL_COMMANDS = frozenset({"MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH"})

__all__ = ["TXN_CONTROL_COMMANDS", "CommandSpec", "all_commands", "command", "lookup"]

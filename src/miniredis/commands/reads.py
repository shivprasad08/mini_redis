"""READMODE: how this connection's GET and EXISTS are served (P6).

* ``READMODE`` → JSON: ``{"mode": "linearizable" | "stale", "max_ms": <bound or null>,
  "staleness_ms": <this node's current bound or null>}``
* ``READMODE LINEARIZABLE`` → ``+OK`` (the default): every read includes every write
  acknowledged before it (``miniredis.election.raft_reads``).
* ``READMODE STALE <max_ms>`` → ``+OK``: reads are served by this node from its own
  state if it was caught up with its leader at most ``max_ms`` ago; otherwise refused.
"""

from __future__ import annotations

import asyncio
import json
import math
from typing import TYPE_CHECKING

from miniredis.commands.registry import command
from miniredis.protocol import Command, encode_bulk_string, encode_error, encode_simple_string

if TYPE_CHECKING:
    from miniredis.dispatcher import Dispatcher

USAGE = "ERR READMODE takes no argument, LINEARIZABLE, or STALE <max_ms>"


@command("READMODE", arity=-1, flags={"admin"})
def readmode(d: Dispatcher, command: Command, writer: asyncio.StreamWriter) -> bytes:
    args = [a.decode("utf-8", errors="replace") for a in command.args]
    if not args:
        bound = d.read_mode(writer)
        staleness = d.reads.staleness_ms() if d.reads is not None else None
        status = {
            "mode": "linearizable" if bound is None else "stale",
            "max_ms": int(bound) if bound is not None and bound.is_integer() else bound,
            "staleness_ms": None if staleness is None else round(staleness, 1),
        }
        return encode_bulk_string(json.dumps(status).encode("utf-8"))
    mode = args[0].upper()
    if mode == "LINEARIZABLE" and len(args) == 1:
        d.set_read_mode(writer, None)
        return encode_simple_string("OK")
    if mode == "STALE" and len(args) == 2:
        try:
            bound = float(args[1])
        except ValueError:
            bound = -1.0
        if not math.isfinite(bound) or bound < 0:
            return encode_error("ERR READMODE STALE needs a non-negative number of milliseconds")
        d.set_read_mode(writer, bound)
        return encode_simple_string("OK")
    return encode_error(USAGE)

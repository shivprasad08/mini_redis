"""The CLI's sharded mode (``python -m miniredis.cli_client --shard ...``): a REPL that
routes each key command to the shard that owns the key on a consistent hash ring.
Moved out of ``cli_client`` unchanged (P6, module size)."""

from __future__ import annotations

import asyncio
import sys

from miniredis.cli_client import async_input, read_loop
from miniredis.protocol import encode_array, encode_bulk_string

# Commands whose first argument is the key used for shard routing.
_KEY_COMMANDS = frozenset({"GET", "SET", "DEL", "EXPIRE", "EXISTS"})


async def run_sharded_client(shards: dict[str, tuple[str, int]]) -> None:
    """Connect to multiple shard servers and route commands by key.

    *shards* is a dict mapping ``node_id`` → ``(host, port)``.
    """
    from miniredis.sharding.hashring import ConsistentHashRing

    ring = ConsistentHashRing()
    connections: dict[str, tuple[asyncio.StreamReader, asyncio.StreamWriter]] = {}
    read_tasks: list[asyncio.Task] = []
    # One event per shard so we can wait for the correct shard's reply.
    shard_events: dict[str, asyncio.Event] = {}

    # Build the ring and open connections.
    for node_id, (host, port) in shards.items():
        ring.add_node(node_id)
        print(f"Connecting to shard {node_id} at {host}:{port}...")
        try:
            reader, writer = await asyncio.open_connection(host, port)
        except ConnectionRefusedError:
            print(f"Could not connect to shard {node_id} at {host}:{port}. Is it running?")
            # Clean up already-opened connections.
            for _, (_, w) in connections.items():
                w.close()
            sys.exit(1)
        connections[node_id] = (reader, writer)
        ev = asyncio.Event()
        ev.set()
        shard_events[node_id] = ev
        label = f"mini-redis[{node_id}]> "
        read_tasks.append(asyncio.create_task(read_loop(reader, ev, label)))

    # Order-preserving list of node_ids so we have a "default" shard.
    ordered_nodes = list(shards.keys())
    default_node = ordered_nodes[0]

    print(f"Connected to {len(shards)} shards. Type 'help' for commands, 'quit' to exit.")

    try:
        while True:
            try:
                line = await async_input("mini-redis> ")
            except EOFError:
                break

            line = line.strip()
            if not line:
                continue

            parts = line.split()
            cmd_name = parts[0].upper()

            if cmd_name in ("QUIT", "EXIT"):
                break
            elif cmd_name == "HELP":
                print("Supported commands: GET, SET, DEL, EXPIRE, EXISTS, SUBSCRIBE, PUBLISH, PING")
                print("Client commands: quit, exit, help")
                print(f"Shards: {', '.join(ordered_nodes)}")
                continue

            # Decide which shard gets this command.
            if cmd_name in _KEY_COMMANDS and len(parts) >= 2:
                key = parts[1]
                target_node = ring.get_node(key)
                if target_node is None:
                    print("(error) No shards available on the ring.")
                    continue
            else:
                # Non-key commands (PING, SUBSCRIBE, PUBLISH) go to
                # the first shard — they aren't naturally key-shardable.
                target_node = default_node

            reader, writer = connections[target_node]
            ev = shard_events[target_node]

            encoded = encode_array([encode_bulk_string(arg.encode("utf-8")) for arg in parts])

            ev.clear()
            writer.write(encoded)
            try:
                await writer.drain()
            except ConnectionError:
                print(f"Connection lost to shard {target_node}.")
                break

            try:
                await asyncio.wait_for(ev.wait(), timeout=2.0)
            except TimeoutError:
                pass

    except KeyboardInterrupt:
        pass
    finally:
        for task in read_tasks:
            task.cancel()
        for _, (_, writer) in connections.items():
            writer.close()
            await writer.wait_closed()

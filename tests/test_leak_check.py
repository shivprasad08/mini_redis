"""The per-test leak check (tests/leak_check.py) sees each kind of leftover."""

from __future__ import annotations

import asyncio
import socket
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import grpc
import pytest

from miniredis.ledger import LedgerCorruptionError
from miniredis.node import MiniRedisNode, NodeConfig
from tests import grpc_objects, leak_check
from tests.test_leader_recovery import _free_ports


@contextmanager
def _inner_window() -> Iterator[leak_check.Window]:
    """A window inside this test's own (restored afterwards)."""
    outer = leak_check._window
    try:
        yield leak_check.open_window("inner", asyncio.get_running_loop())
    finally:
        leak_check._window = outer


async def test_sees_tasks_threads_sockets_and_grpc_objects() -> None:
    stop = threading.Event()
    with _inner_window() as window:
        task = asyncio.create_task(asyncio.sleep(60))
        thread = threading.Thread(target=stop.wait, name="leaky", daemon=True)
        thread.start()
        sock = socket.socket()
        server = grpc.aio.server()
        server.add_insecure_port("127.0.0.1:0")
        await server.start()
        channel = grpc.aio.insecure_channel("127.0.0.1:1")
    left = leak_check.leftovers(window, asyncio.get_running_loop())
    stop.set()
    thread.join()
    await leak_check.clean_up(left)
    assert task in left.tasks and left.threads == [thread]  # the server has tasks too
    assert left.sockets == [sock] and left.servers == [server] and left.channels == [channel]
    assert not await leak_check.settle(window)


async def test_sees_a_node_whose_failed_start_was_not_stopped(tmp_path: Path) -> None:
    port, grpc_port = _free_ports(2)
    data = tmp_path / "solo"
    data.mkdir()
    (data / "ledger.jsonl").write_bytes(b"not a ledger record\n")
    node = MiniRedisNode(NodeConfig(node_id="solo", port=port, grpc_port=grpc_port, data_dir=str(data)))
    with _inner_window() as window, pytest.raises(LedgerCorruptionError):
        await node.start()
    left = await leak_check.settle(window, seconds=0.2)
    assert left.nodes == [node]
    await node.stop()
    assert not leak_check.leftovers(window, asyncio.get_running_loop()).nodes


def test_holders_ignores_its_own_argument_tuple() -> None:
    """On Python 3.13 gc.get_referrers(*objs) reports its argument tuple; two objects
    nothing else refers to must still have no holders (CI run 51625021784, py3.13)."""

    class Orphan:
        pass

    assert grpc_objects._holders([Orphan(), Orphan()]) == [[], []]

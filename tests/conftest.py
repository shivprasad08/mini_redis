"""
Shared pytest configuration.

Every async test runs on one session-wide event loop. grpc.aio keeps
process-global poller state bound to an event loop; with pytest-asyncio's
default of a new loop per test, gRPC objects that outlive a test can leave
that poller calling into a closed loop ("RuntimeError: Event loop is
closed" in PollerCompletionQueue._poll_wrapper). After that, gRPC calls
without their own timeout (server start/stop, channel close) never complete
and the run hangs. A single loop for the whole session removes that hazard.
(Recipe from the pytest-asyncio 0.24 docs: "Run all tests in the session in
a single event loop".)
"""

from __future__ import annotations

import asyncio
import faulthandler
import gc
import os
import re
import signal
import socket
import time
from collections.abc import AsyncIterator
from typing import Any

import grpc
import pytest
import pytest_asyncio
from pytest_asyncio import is_async_test


def free_topology(topology: dict[str, Any]) -> dict[str, Any]:
    """Remap every ``127.0.0.1:<port>`` in a test topology to a free port.

    Fixed ports such as 41302 lie inside Linux's ephemeral range
    (32768-60999), so an outgoing connection from an earlier test can hold
    one and the bind fails with "address already in use". Ports are
    reserved from the OS and the same fixed port always maps to the same
    free port, so the topology's structure is unchanged.
    """
    text = repr(topology)
    fixed = sorted(set(re.findall(r"127\.0\.0\.1:(\d+)", text)))
    socks = [socket.socket() for _ in fixed]
    try:
        for sock in socks:
            sock.bind(("127.0.0.1", 0))
        mapping = {port: str(sock.getsockname()[1]) for port, sock in zip(fixed, socks)}
    finally:
        for sock in socks:
            sock.close()

    def remap(value: Any) -> Any:
        if isinstance(value, str):
            return re.sub(r"127\.0\.0\.1:(\d+)", lambda m: f"127.0.0.1:{mapping[m.group(1)]}", value)
        if isinstance(value, tuple):
            return tuple(remap(v) for v in value)
        return value

    return {key: remap(value) for key, value in topology.items()}


@pytest.hookimpl(tryfirst=True)
def pytest_configure(config: pytest.Config) -> None:
    """Pick pytest-timeout's method explicitly (before the plugin reads it).

    POSIX: ``signal`` fails only the test that timed out. Windows has no
    SIGALRM, so ``thread`` is the only option there; it dumps every stack
    and ends the whole pytest process on the first timeout. An explicit
    ``--timeout-method`` or ``timeout_method`` ini value still wins.
    """
    if getattr(config.option, "timeout_method", None) is None and not config.getini("timeout_method"):
        config.option.timeout_method = "signal" if hasattr(signal, "SIGALRM") else "thread"


#: Seconds the process may take to exit after the session ends (overridable for
#: tests/known_items/test_harness.py, which proves the watchdog fires).
EXIT_DEADLINE_SECONDS = float(os.environ.get("MINIREDIS_TEST_EXIT_DEADLINE", "60"))


@pytest.hookimpl(tryfirst=True)
def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    """Turn a hang after the tests into a failure with stacks.

    Once seen locally: every test passed, then the process never exited and
    pytest-timeout (which covers only the tests) never fired. If the process
    is still alive EXIT_DEADLINE_SECONDS after the session, faulthandler
    dumps every thread's stack to stderr and exits with status 1. Its
    watchdog is a C thread, so it fires even if a hang holds the GIL.
    """
    faulthandler.dump_traceback_later(EXIT_DEADLINE_SECONDS, exit=True)


def _live_grpc_objects() -> tuple[list[Any], list[Any], int]:
    """Live aio channels, aio servers and in-flight gRPC batch callbacks."""
    channels, servers, batches = [], [], 0
    for obj in gc.get_objects():
        if isinstance(obj, grpc.aio.Channel):
            channels.append(obj)
        elif isinstance(obj, grpc.aio.Server):
            servers.append(obj)
        elif type(obj).__name__ == "CallbackWrapper" and type(obj).__module__.startswith("grpc"):
            batches += 1
    return channels, servers, batches


@pytest_asyncio.fixture(scope="session", loop_scope="session", autouse=True)
async def _drain_grpc_before_exit() -> AsyncIterator[None]:
    """Settle gRPC while the session loop still runs (item (l), baseline_report.md).

    Node.stop() cancels an in-flight peer RPC (links.py:177) and closes the
    channel without waiting for the cancelled batch's completion. If the loop
    ends with that completion undelivered, the final gc runs gRPC's shutdown,
    which joins the poller thread and hangs the exit. The product fix is the
    first item after P3; until then, close what is left and let the poller
    deliver pending completions before the loop goes away.
    """
    yield
    deadline = time.monotonic() + 5.0
    while True:
        gc.collect()
        channels, servers, batches = _live_grpc_objects()
        for server in servers:
            await server.stop(grace=0)
        for channel in channels:
            await channel.close()
        if not (channels or servers or batches) or time.monotonic() > deadline:
            return
        await asyncio.sleep(0.05)


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    session_loop = pytest.mark.asyncio(loop_scope="session")
    for item in items:
        if is_async_test(item):
            item.add_marker(session_loop, append=False)

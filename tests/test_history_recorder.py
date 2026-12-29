"""The history recorder: what each reply, timeout and lost connection is recorded as."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Callable
from pathlib import Path

import pytest

from miniredis.protocol import CommandParser
from miniredis.server import run_server
from miniredis.testing.history import HistoryRecorder, RecordingClient, classify_error
from miniredis.testing.linearizability import check, load_jsonl


@pytest.fixture
async def real_node() -> AsyncIterator[tuple[str, int]]:
    server = await run_server(host="127.0.0.1", port=0)
    yield server.sockets[0].getsockname()[:2]
    server.close()
    await server.wait_closed()


async def scripted_server(reply: Callable[[str], bytes | None]) -> asyncio.Server:
    """A server answering each command with ``reply(name)``: bytes to send, or None to
    hang up without answering; ``b""`` to stay silent."""

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        # Close the transport on every exit: Python 3.12's Server.wait_closed() waits
        # for each connection, and returning on EOF alone leaves it open.
        parser = CommandParser()
        try:
            while chunk := await reader.read(65536):
                parser.feed(chunk)
                while (command := parser.try_parse()) is not None:
                    answer = reply(command.name)
                    if answer is None:
                        return
                    writer.write(answer)
                    await writer.drain()
        finally:
            writer.close()

    return await asyncio.start_server(handle, "127.0.0.1", 0)


async def test_a_real_node_history_round_trips_through_the_checker(
    real_node: tuple[str, int], tmp_path: Path
) -> None:
    path = tmp_path / "h.jsonl"
    with HistoryRecorder(path) as recorder:
        a = RecordingClient("c1", *real_node, recorder)
        b = RecordingClient("c2", *real_node, recorder)
        assert (await a.get("k"))["value"] is None
        await a.set("k", "1")
        assert (await b.get("k"))["value"] == "1"
        assert (await b.delete("k"))["output"] == 1
        assert (await a.delete("k"))["output"] == 0
        await a.close()
        await b.close()
    lines = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert [(e["op"], e["result"]) for e in lines] == [
        ("get", "ok"),
        ("set", "ok"),
        ("get", "ok"),
        ("del", "ok"),
        ("del", "ok"),
    ]
    assert all(e["invoke_ts"] <= e["complete_ts"] for e in lines)
    assert all(x["complete_ts"] <= y["invoke_ts"] for x, y in zip(lines, lines[1:], strict=False))
    assert check(load_jsonl(str(path)), check_del_output=True).status == "linearizable"


async def test_error_replies_timeouts_and_lost_connections() -> None:
    replies = iter(
        [
            b"-ERR quorum not reached, write not applied\r\n",
            b"-ERR write applied but not durable: disk full\r\n",
            b"",  # silence: the client times out
            None,  # the server hangs up mid-request
            b"$-1\r\n",  # the reconnected client gets an answer again
        ]
    )
    server = await scripted_server(lambda _name: next(replies))
    recorder = HistoryRecorder(None)
    client = RecordingClient("c1", *server.sockets[0].getsockname()[:2], recorder, timeout_s=0.2)
    try:
        quorum = await client.set("k", "1")
        durable = await client.set("k", "2")
        silent = await client.set("k", "3")
        hung_up = await client.delete("k")
        read = await client.get("k")
    finally:
        await client.close()
        server.close()
        await server.wait_closed()
    assert (quorum["result"], quorum["error"]) == ("fail", "ERR quorum not reached, write not applied")
    assert durable["result"] == "unknown" and "not durable" in durable["error"]
    assert silent["result"] == "unknown" and silent["complete_ts"] is None
    assert hung_up["result"] == "unknown"
    assert (read["result"], read["value"]) == ("ok", None)
    assert len(recorder.records) == 5


async def test_a_refused_connection_is_a_failure_nothing_was_sent() -> None:
    server = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
    host, port = server.sockets[0].getsockname()[:2]
    server.close()
    await server.wait_closed()
    client = RecordingClient("c1", host, port, HistoryRecorder(None))
    entry = await client.set("k", "1")
    assert entry["result"] == "fail" and entry["error"].startswith("connect:")


def test_error_classification() -> None:
    assert classify_error("ERR node is not primary") == "fail"
    assert classify_error("READONLY quorum write failed: minority") == "fail"
    assert classify_error("ERR write not persisted: EIO") == "unknown"
    assert classify_error("UNCERTAIN coordinator lost") == "unknown"


def test_outcome_unknown_replies_are_recorded_as_unknown() -> None:
    assert classify_error("ERR write outcome unknown (the leader stepped down)") == "unknown"
    assert classify_error("ERR quorum not reached, write not applied") == "fail"

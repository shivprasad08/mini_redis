"""Items (c) and (g): input limits in the RESP parser, and Ricart-Agrawala reply handling."""

from __future__ import annotations

import asyncio

import pytest

from miniredis.logical_clock import LamportClock
from miniredis.mutex.manager import RicartAgrawalaManager
from miniredis.mutex.protocol import LockState
from miniredis.protocol import CommandParser, ProtocolError

#: Redis refuses bulk strings longer than proto-max-bulk-len (512 MB by default).
MAX_BULK = 512 * 1024 * 1024
HUGE_HEADER = b"*1\r\n$2000000000\r\n"


def feed_in_chunks(parser: CommandParser, total: int, chunk: int = 1 << 20) -> None:
    payload = b"x" * chunk
    for _ in range(total // chunk):
        parser.feed(payload)
        assert parser.try_parse() is None


@pytest.mark.xfail(
    strict=True,
    raises=pytest.fail.Exception,  # pytest.raises: DID NOT RAISE ProtocolError
    reason="item (c): a bulk length is never bounded (protocol.py:332), so '$2000000000' makes "
    "the server buffer up to 2 GB per connection before it can parse anything (P12)",
)
def test_c_a_bulk_string_longer_than_the_limit_is_refused_at_its_header() -> None:
    parser = CommandParser()
    parser.feed(HUGE_HEADER)
    with pytest.raises(ProtocolError):
        parser.try_parse()


def test_c_characterize_the_buffer_grows_with_every_byte_sent() -> None:
    parser = CommandParser()
    parser.feed(HUGE_HEADER)
    assert parser.try_parse() is None  # waits for 2 GB
    feed_in_chunks(parser, 8 << 20)
    assert len(parser._buffer) == len(HUGE_HEADER) + (8 << 20)
    assert MAX_BULK < 2_000_000_000


@pytest.mark.xfail(
    strict=True,
    raises=pytest.fail.Exception,  # pytest.raises: DID NOT RAISE ProtocolError
    reason="item (c): a header line has no length limit (protocol.py:247): a client that never "
    "sends CRLF grows the buffer without bound, and each read rescans it (P12)",
)
def test_c_a_header_line_without_crlf_is_bounded() -> None:
    parser = CommandParser()
    parser.feed(b"*1\r\n$")
    with pytest.raises(ProtocolError):
        feed_in_chunks(parser, 8 << 20)


@pytest.mark.xfail(
    strict=True,
    raises=RecursionError,
    reason="item (n), found in P3: arrays nest by recursion (protocol.py:253 and :363, two frames "
    "per level), so about 500 nested '*1' headers (2 KB) raise RecursionError instead of "
    "ProtocolError; the server logs it as an unexpected error (server.py:153) (P12)",
)
@pytest.mark.parametrize("parse", ["try_parse", "try_parse_response"])
def test_n_deeply_nested_arrays_are_a_protocol_error(parse: str) -> None:
    parser = CommandParser()
    parser.feed(b"*1\r\n" * 600 + b"$1\r\nx\r\n")
    with pytest.raises(ProtocolError):
        getattr(parser, parse)()


@pytest.mark.xfail(
    strict=True,
    raises=pytest.fail.Exception,  # pytest.raises: DID NOT RAISE ProtocolError
    reason="item (o), found in P3: lengths are parsed with int() (protocol.py:300), which accepts "
    "' 1', '+1' and '1_0' (= 10); RESP allows only digits (and -1) (P12)",
)
@pytest.mark.parametrize(("header", "payload"), [(b"$ 1", b"x"), (b"$+1", b"x"), (b"$1_0", b"0123456789")])
def test_o_non_digit_lengths_are_refused(header: bytes, payload: bytes) -> None:
    parser = CommandParser()
    parser.feed(b"*1\r\n" + header + b"\r\n" + payload + b"\r\n")
    with pytest.raises(ProtocolError):
        parser.try_parse()


def ra_manager() -> RicartAgrawalaManager:
    return RicartAgrawalaManager(
        node_id="node-a", peer_addresses={"node-b": "127.0.0.1:1"}, lamport_clock=LamportClock()
    )


async def cancelled_request(**_kwargs):
    raise asyncio.CancelledError  # e.g. the RPC's channel was closed under it


@pytest.mark.xfail(
    strict=True,
    raises=TypeError,
    reason="item (g): gather(return_exceptions=True) returns a cancelled peer request as a "
    "CancelledError (a BaseException), which the isinstance(result, Exception) check at "
    "ricart_agrawala.py:268 misses; unpacking it raises TypeError and leaves the lock WANTED (P12)",
)
async def test_g_a_cancelled_peer_request_fails_the_acquisition_cleanly(monkeypatch) -> None:
    manager = ra_manager()
    monkeypatch.setattr(manager, "_send_request_lock", cancelled_request)
    try:
        with pytest.raises(RuntimeError, match="unreachable"):
            await manager.acquire("res", timeout_seconds=0.5)
        assert manager.get_status("res")["state"] == LockState.RELEASED.value
    finally:
        await manager.stop()  # closes its peer channel


async def test_g_characterize_type_error_and_stuck_wanted_state(monkeypatch) -> None:
    manager = ra_manager()
    monkeypatch.setattr(manager, "_send_request_lock", cancelled_request)
    try:
        with pytest.raises(TypeError):
            await manager.acquire("res", timeout_seconds=0.5)
        assert manager.get_status("res")["state"] == LockState.WANTED.value
        with pytest.raises(RuntimeError, match="already pending"):
            await manager.acquire("res", timeout_seconds=0.5)
    finally:
        await manager.stop()  # closes its peer channel

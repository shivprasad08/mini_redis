"""RESP parsing does not depend on how TCP splits the stream."""

from __future__ import annotations

from typing import Any

from hypothesis import given
from hypothesis import strategies as st

from miniredis.protocol import (
    CommandParser,
    ErrorReply,
    encode_array,
    encode_bulk_string,
    encode_error,
    encode_integer,
    encode_simple_string,
)

names = st.text(alphabet="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_", min_size=1, max_size=12)
commands = st.lists(st.tuples(names, st.lists(st.binary(max_size=40), max_size=5)), min_size=1, max_size=8)
line_text = st.text(
    alphabet=st.characters(blacklist_characters="\r\n", blacklist_categories=("Cs",)), max_size=20
)
replies = st.recursive(
    st.one_of(
        st.tuples(st.just("simple"), line_text),
        st.tuples(st.just("error"), line_text),
        st.tuples(st.just("int"), st.integers(-(2**63), 2**63 - 1)),
        st.tuples(st.just("bulk"), st.one_of(st.none(), st.binary(max_size=40))),
    ),
    lambda inner: st.tuples(st.just("array"), st.one_of(st.none(), st.lists(inner, max_size=4))),
    max_leaves=12,
)


def encode_reply(reply: tuple[str, Any]) -> bytes:
    kind, value = reply
    if kind == "simple":
        return encode_simple_string(value)
    if kind == "error":
        return encode_error(value)
    if kind == "int":
        return encode_integer(value)
    if kind == "bulk":
        return encode_bulk_string(value)
    return encode_array(None if value is None else [encode_reply(r) for r in value])


def expected(reply: tuple[str, Any]) -> Any:
    kind, value = reply
    if kind == "error":
        return ("error", value)
    if kind == "array":
        return None if value is None else [expected(r) for r in value]
    return value


def normalize(parsed: Any) -> Any:
    if isinstance(parsed, ErrorReply):
        return ("error", parsed.message)
    if isinstance(parsed, list):
        return [normalize(p) for p in parsed]
    return parsed


def chunked(data: bytes, cuts: list[int]) -> list[bytes]:
    points = sorted({c % (len(data) + 1) for c in cuts})
    edges = [0, *points, len(data)]
    return [data[a:b] for a, b in zip(edges, edges[1:], strict=False)]


@given(commands, st.lists(st.integers(min_value=0), max_size=30))
def test_commands_survive_any_chunking(cmds: list[tuple[str, list[bytes]]], cuts: list[int]) -> None:
    stream = b"".join(
        encode_array([encode_bulk_string(n.encode()), *map(encode_bulk_string, a)]) for n, a in cmds
    )
    parser, parsed = CommandParser(), []
    for chunk in chunked(stream, cuts):
        parser.feed(chunk)
        while (command := parser.try_parse()) is not None:
            parsed.append((command.name, command.args))
    assert parsed == [(n.upper(), a) for n, a in cmds]
    assert parser.try_parse() is None


@given(st.lists(replies, min_size=1, max_size=6), st.lists(st.integers(min_value=0), max_size=30))
def test_replies_survive_any_chunking(batch: list[tuple[str, Any]], cuts: list[int]) -> None:
    stream = b"".join(map(encode_reply, batch))
    parser, parsed = CommandParser(), []
    for chunk in chunked(stream, cuts):
        parser.feed(chunk)
        while (reply := parser.try_parse_response()) is not CommandParser._INCOMPLETE:
            parsed.append(normalize(reply))
    assert parsed == [expected(r) for r in batch]

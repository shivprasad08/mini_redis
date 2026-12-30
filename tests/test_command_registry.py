"""The command registry: every command is registered once, with Redis arity semantics."""

import pytest

from miniredis.commands import TXN_CONTROL_COMMANDS, all_commands, command, lookup
from miniredis.commands.registry import CommandSpec

EXPECTED = {
    "PING", "GET", "SET", "DEL", "EXPIRE", "EXISTS", "FENCED_SET", "SUBSCRIBE", "PUBLISH",
    "STALENESS", "SNAPSHOT", "MEMBERS", "LEAVE", "ROLE", "VERIFY", "MERKLE", "REPAIR",
    "LOCK", "UNLOCK", "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH", "TXSTATUS", "DEBUG",
    "READMODE", "SESSION", "REQ",
}  # fmt: skip


def test_every_command_is_registered():
    assert set(all_commands()) == EXPECTED
    assert TXN_CONTROL_COMMANDS <= EXPECTED
    assert lookup("NOPE") is None


def test_registering_a_name_twice_fails():
    with pytest.raises(ValueError, match="registered twice"):
        command("GET", arity=2)(lambda d, c, w: b"")


@pytest.mark.parametrize(
    ("arity", "args", "ok"),
    [(2, 1, True), (2, 0, False), (2, 2, False), (-3, 1, False), (-3, 2, True), (-3, 5, True), (-1, 0, True)],
)
def test_arity_counts_the_command_name(arity, args, ok):
    assert CommandSpec("X", lambda d, c, w: b"", arity, frozenset()).accepts(args) is ok

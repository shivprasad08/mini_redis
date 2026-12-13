"""
Committed voter configuration.

The voter set — not the gossip view — defines the cluster for every safety
decision: majority size, quorum writes, elections and the minority write
gate. It only changes through ``ConfigManager`` (one node at a time, while
the primary holds a majority) and each change gets a new configuration epoch.

Configurations are ordered by their *version* ``(term, epoch)``: ``term`` is the
election epoch of the leader that created the configuration and ``epoch`` its
sequence number. A leader elected later always creates higher versions, so two
configurations with the same ``epoch`` from different leaders never tie, and a
node only ever moves to a strictly higher version.
Learners receive replication but never vote or count towards a majority.

With a data directory the configuration is persisted to ``voters.json``
(written to a temp file, fsynced, then atomically renamed), so a restarted
node keeps the configuration it last committed.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

from miniredis.membership.proto import membership_pb2

CONFIG_FILE = "voters.json"


@dataclass(frozen=True)
class ConfigMember:
    node_id: str
    grpc_address: str
    tcp_address: str


@dataclass(frozen=True)
class VoterConfig:
    epoch: int
    voters: dict[str, ConfigMember] = field(default_factory=dict)
    learners: dict[str, ConfigMember] = field(default_factory=dict)
    term: int = 0  # election epoch of the leader that created this configuration

    @property
    def version(self) -> tuple[int, int]:
        return (self.term, self.epoch)

    @property
    def majority(self) -> int:
        return len(self.voters) // 2 + 1

    def members(self) -> dict[str, ConfigMember]:
        return {**self.learners, **self.voters}

    def with_change(self, action: str, member: ConfigMember, term: int = 0) -> VoterConfig:
        voters, learners = dict(self.voters), dict(self.learners)
        if action == "ADD_LEARNER":
            if member.node_id not in voters:
                learners[member.node_id] = member
        elif action == "PROMOTE":
            learners.pop(member.node_id, None)
            voters[member.node_id] = member
        elif action == "REMOVE":
            voters.pop(member.node_id, None)
            learners.pop(member.node_id, None)
        else:
            raise ValueError(f"unknown configuration change {action!r}")
        return VoterConfig(self.epoch + 1, voters, learners, max(term, self.term))

    def same_membership(self, other: VoterConfig) -> bool:
        return self.voters.keys() == other.voters.keys() and self.learners.keys() == other.learners.keys()

    # ── wire / disk ──────────────────────────────────────────────────

    def to_proto(
        self, phase: str = "", leader_id: str = "", leader_term: int = 0
    ) -> membership_pb2.ConfigMsg:
        def conv(m: ConfigMember) -> membership_pb2.ConfigMember:
            return membership_pb2.ConfigMember(
                node_id=m.node_id, grpc_address=m.grpc_address, tcp_address=m.tcp_address
            )

        return membership_pb2.ConfigMsg(
            epoch=self.epoch,
            voters=[conv(m) for m in self.voters.values()],
            learners=[conv(m) for m in self.learners.values()],
            phase=phase,
            leader_id=leader_id,
            term=self.term,
            leader_term=leader_term,
        )

    @staticmethod
    def from_proto(msg: membership_pb2.ConfigMsg) -> VoterConfig:
        def conv(m) -> ConfigMember:
            return ConfigMember(m.node_id, m.grpc_address, m.tcp_address)

        return VoterConfig(
            int(msg.epoch),
            {m.node_id: conv(m) for m in msg.voters},
            {m.node_id: conv(m) for m in msg.learners},
            int(msg.term),
        )

    def to_json(self) -> dict:
        def conv(group: dict[str, ConfigMember]) -> list[dict]:
            return [m.__dict__ for m in group.values()]

        return {
            "epoch": self.epoch,
            "term": self.term,
            "voters": conv(self.voters),
            "learners": conv(self.learners),
        }

    @staticmethod
    def from_json(data: dict) -> VoterConfig:
        return VoterConfig(
            int(data["epoch"]),
            {m["node_id"]: ConfigMember(**m) for m in data["voters"]},
            {m["node_id"]: ConfigMember(**m) for m in data.get("learners", [])},
            int(data.get("term", 0)),
        )


def _read(directory: str | None) -> dict | None:
    if not directory:
        return None
    path = Path(directory) / CONFIG_FILE
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def load_config(directory: str | None) -> VoterConfig | None:
    data = _read(directory)
    return VoterConfig.from_json(data) if data is not None else None


def load_promised_term(directory: str | None) -> int:
    """Highest leader term this node promised (accepted a QUERY/PREPARE from)."""
    data = _read(directory)
    return int(data.get("promised_term", 0)) if data is not None else 0


def save_config(directory: str | None, config: VoterConfig, promised_term: int = 0) -> None:
    if not directory:
        return
    path = Path(directory)
    path.mkdir(parents=True, exist_ok=True)
    tmp = path / (CONFIG_FILE + ".tmp")
    with open(tmp, "w", encoding="utf-8") as handle:
        json.dump({**config.to_json(), "promised_term": promised_term}, handle, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path / CONFIG_FILE)

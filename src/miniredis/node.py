"""
Node assembly and lifecycle for one mini-redis process.

``MiniRedisNode`` wires the store, dispatcher, gRPC services, election, majority monitor and
leadership reconciler together. ``server.main`` builds one from CLI flags; tests build several
in-process on dynamic ports to exercise the real startup, failover and rejoin paths.

Startup lifecycle
─────────────────
1. Every component starts in a *joining* state: role ``replica``, epoch 0,
   writes blocked. The configured ``--role`` is only a bootstrap hint.
2. The gRPC and client TCP servers start (PING/GET work, writes refused).
3. ``LeadershipReconciler.establish_initial_role`` decides, from what the
   peers report, whether this node follows an existing leader (and pulls its
   snapshot), bootstraps a brand-new cluster (configured primary + majority
   reachable + no established epoch anywhere), or waits.
4. The reconciler then keeps re-confirming leadership in the background.

With ``data_dir`` set (M20), the node first opens and verifies its ledger and replays it into
the store and progress tracker, before any server starts, so the state it advertises to peers
is the recovered one. A corrupted ledger raises ``LedgerCorruptionError`` and the node does not
start; a ledger that fails while running halts the node until restart (``miniredis.fail_stop``).
"""

from __future__ import annotations

import asyncio
import logging
import socket
import time
from typing import Any

import grpc

from miniredis import client_connections, fail_stop, gc_freeze, lab_mode
from miniredis.cluster import ClusterMajorityMonitor, WriteAdmissionGate
from miniredis.config import NodeConfig
from miniredis.dispatcher import Dispatcher, pubsub_message_framer
from miniredis.election.election import BullyElection, PeerEndpoint
from miniredis.election.factory import build_election
from miniredis.election.leadership import LeadershipReconciler, probe_peer_progress
from miniredis.election.proto import election_pb2_grpc
from miniredis.election.raft import RaftElection
from miniredis.election.raft_reconciler import RaftReconciler
from miniredis.election.ring import RingElection
from miniredis.health.heartbeat import FailureDetector, HealthServicer
from miniredis.health.proto import health_pb2_grpc
from miniredis.ledger import WriteLedger
from miniredis.ledger_segments import make_ledger
from miniredis.links import LinkGuard, LinkManager
from miniredis.logical_clock import LamportClock, set_lamport_event_logging
from miniredis.membership.config import ConfigMember, VoterConfig, load_config
from miniredis.membership.gossip import Gossip
from miniredis.membership.proto import membership_pb2_grpc
from miniredis.membership.servicer import ConfigManager, MembershipServicer
from miniredis.mutex import CentralizedLockManager, MutexServicer, RicartAgrawalaManager
from miniredis.mutex.proto import mutex_pb2_grpc
from miniredis.pubsub import PubSub
from miniredis.replication.adoption import Leadership
from miniredis.replication.log_wiring import attach_node_log, guarded_repair, open_ledger, recover
from miniredis.replication.progress import ReplicationProgress
from miniredis.replication.proto import replication_pb2_grpc
from miniredis.replication.replica_servicer import ReplicaServicer
from miniredis.replication.sync import merkle_repair_from_primary, sync_state_from_primary
from miniredis.shutdown import shutdown
from miniredis.snapshot import SnapshotManager
from miniredis.storage import Store
from miniredis.time_sync.clock import SynchronizedClock
from miniredis.time_sync.proto import time_pb2_grpc
from miniredis.time_sync.service import TimeServicer, TimeSynchronizer
from miniredis.txn.manager import TxnManager, TxnServicer
from miniredis.txn.proto import txn_pb2_grpc

logger = logging.getLogger(__name__)


class MiniRedisNode:
    """One mini-redis process: servers, replication, election and recovery."""

    def __init__(self, config: NodeConfig) -> None:
        if config.role == "replica" and not config.primary_address and not config.seeds:
            raise ValueError("--primary-address is required when --role=replica")
        lab_mode.check_config(config)

        self._config = config
        self.node_id = config.node_id or f"{config.host}:{config.grpc_port}"
        set_lamport_event_logging(self.node_id, config.lab_mode)
        self.tcp_address = f"{config.host}:{config.port}"
        self.grpc_address = f"{config.host}:{config.grpc_port}"
        advertise = config.advertise_host or (
            socket.gethostname() if config.host in ("0.0.0.0", "", "::") else config.host
        )
        self.me = ConfigMember(self.node_id, f"{advertise}:{config.grpc_port}", f"{advertise}:{config.port}")
        # Initial voter configuration: the --peer list (epoch 0), or the last
        # committed configuration persisted in the data directory.
        static = {pid: ConfigMember(pid, p.grpc_address, p.tcp_address) for pid, p in config.peers.items()}
        initial = VoterConfig(
            0, {**static, self.node_id: self.me} if (static or not config.seeds) else {}, {}
        )
        persisted = load_config(config.data_dir)
        self.initial_config = (
            persisted if persisted is not None and persisted.epoch >= initial.epoch else initial
        )
        self._peers = {
            pid: PeerEndpoint(pid, m.grpc_address, m.tcp_address)
            for pid, m in self.initial_config.members().items()
            if pid != self.node_id
        }
        self._total_cluster_size = max(1, len(self.initial_config.voters))

        self.physical_clock = SynchronizedClock(skew_ms=config.clock_skew_ms)
        self.store = Store(clock=self.physical_clock.corrected_time_seconds)
        self.lamport_clock = LamportClock()
        self.progress = ReplicationProgress(node_id=self.node_id, role="replica", epoch=0)
        self.ledger: WriteLedger | None = make_ledger(config)
        self.links = LinkManager(self.node_id, self._peers, rpc_filter=config.rpc_filter)
        self.write_gate = WriteAdmissionGate(can_serve_writes=False)
        self.write_gate.block_writes("joining cluster, leader not established yet")

        self._grpc_server: grpc.aio.Server | None = None
        self._grpc_started = False
        self._stop_task: asyncio.Future[None] | None = None
        self._tcp_server: asyncio.AbstractServer | None = None
        self._clients = client_connections.ClientConnections()
        self._majority_monitor: ClusterMajorityMonitor | None = None
        self._reconciler: LeadershipReconciler | None = None
        self._lifecycle_task: asyncio.Task[None] | None = None
        self._established = asyncio.Event()
        self._sync_lock = asyncio.Lock()
        self.repairs: list[dict[str, Any]] = []  # recent catch-ups: merkle repairs and full snapshots
        self.election: BullyElection | RingElection | RaftElection | None = None
        self.raft = config.election_algo == "raft"
        self._build()
        self._apply_membership(self.initial_config)

    # ── assembly ─────────────────────────────────────────────────────

    def _build(self) -> None:
        config = self._config
        epoch_provider = lambda: self.election.election_epoch if self.election is not None else 0

        self.lock_manager: CentralizedLockManager | RicartAgrawalaManager | None
        if lab_mode.ricart_agrawala_disabled(config):
            self.lock_manager = None  # LOCK/UNLOCK/FENCED_SET are disabled
        elif config.mutex_algo == "centralized":
            self.lock_manager = CentralizedLockManager(
                node_id=self.node_id,
                role="replica",
                primary_address=config.primary_address or "",
                write_gate=self.write_gate,
                lamport_clock=self.lamport_clock,
                epoch_provider=epoch_provider,
            )
        else:
            self.lock_manager = RicartAgrawalaManager(
                node_id=self.node_id,
                peer_addresses={pid: peer.grpc_address for pid, peer in self._peers.items()},
                lamport_clock=self.lamport_clock,
                epoch_provider=epoch_provider,
            )

        self.dispatcher = Dispatcher(
            self.store,
            PubSub(pubsub_message_framer),
            writes_enabled=False,
            write_gate=self.write_gate,
            clock=self.physical_clock.corrected_time_seconds,
            progress=self.progress,
            lock_manager=self.lock_manager,
        )

        peer_grpc_addresses = {peer.grpc_address for peer in self._peers.values()}
        self.election = build_election(
            config,
            node_id=self.node_id,
            tcp_address=self.tcp_address,
            grpc_address=self.grpc_address,
            peers=self._peers,
            dispatcher=self.dispatcher,
            total_cluster_size=self._total_cluster_size,
            write_gate=self.write_gate,
            lamport_clock=self.lamport_clock,
            progress=self.progress,
            lock_manager=self.lock_manager,
            extra_replica_targets=[t for t in config.replica_of if t not in peer_grpc_addresses],
        )
        election = self.election

        self.replica_servicer = ReplicaServicer(
            self.store,
            node_id=self.node_id,
            lamport_clock=self.lamport_clock,
            progress=self.progress,
            primary_id_provider=lambda: election.current_primary_id,
            role_provider=lambda: election.role,
            on_newer_epoch=election.observe_higher_epoch,
            ledger=self.ledger,
            link_guard=LinkGuard(),
            term_provider=lambda: election.election_epoch,
        )
        self.leadership = Leadership(
            term=lambda: election.election_epoch,
            leader=lambda: election.current_primary_id,
            observe_term=election.observe_higher_epoch,
        )
        election.attach_state_syncer(self._sync_from)
        election.attach_links(self.links)
        self.dispatcher.set_ledger(self.ledger)
        fail_stop.install(self)

        self.dispatcher.set_disabled_commands(lab_mode.disabled_commands(config))
        self.snapshots: SnapshotManager | None = None
        if config.lab_mode:
            self.snapshots = SnapshotManager(
                node_id=self.node_id,
                peers=self._peers,
                links=self.links,
                capture_state=self._capture_snapshot_state,
                epoch_provider=lambda: election.election_epoch,
                commit_lock=self.dispatcher.commit_lock,
                lamport_clock=self.lamport_clock,
                default_timeout_ms=config.snapshot_timeout_ms,
                rpc_filter=config.rpc_filter,
            )
            self.replica_servicer.attach_snapshot_manager(self.snapshots)
            self.dispatcher.set_snapshot_manager(self.snapshots)

        # Membership: committed voter configuration + gossip view.
        self.membership = ConfigManager(
            me=self.me,
            initial=self.initial_config,
            data_dir=config.data_dir,
            lamport_clock=self.lamport_clock,
            is_primary=lambda: election.role == "primary" and self.dispatcher.writes_enabled,
            leader_id=lambda: self.node_id if election.role == "primary" else election.current_primary_id,
            has_majority=self._voter_majority_reachable,
            apply=self._adopt_membership,
            peer_progress=lambda nid, address: probe_peer_progress(
                nid, address, self.node_id, self.lamport_clock, 1.0, config.rpc_filter
            ),
            local_progress=self.progress.snapshot,
            rpc_filter=config.rpc_filter,
            leader_term=lambda: election.election_epoch,
        )
        self.gossip = Gossip(
            self.node_id,
            self.me.grpc_address,
            self.me.tcp_address,
            lamport_clock=self.lamport_clock,
            interval_seconds=config.gossip_interval_ms / 1000.0,
            suspicion_timeout_seconds=config.suspicion_timeout_ms / 1000.0,
            rpc_filter=config.rpc_filter,
            config_version=lambda: self.membership.config.version,
            on_config_hint=self.membership.refresh_from,
        )
        self._join_task: asyncio.Task[None] | None = None
        self.dispatcher.set_membership(self.members_report, self.leave)

        # 2PC transactions: participants are every member of the committed configuration.
        self.txn = TxnManager(
            node_id=self.node_id,
            store=self.store,
            ledger=self.ledger,
            epoch_provider=lambda: max(election.election_epoch, self.progress.epoch),
            leader_epoch=lambda: election.election_epoch,
            is_primary=lambda: (
                election.role == "primary"
                and self.dispatcher.writes_enabled
                and self.write_gate.can_serve_writes
            ),
            members=lambda: self.membership.config.members(),
            lamport_clock=self.lamport_clock,
            rpc_filter=config.rpc_filter,
            timeout_ms=config.txn_timeout_ms,
        )
        self.dispatcher.set_txn_manager(self.txn)
        self.dispatcher.set_repair(self.merkle_report, guarded_repair(self), config.enable_debug_commands)
        attach_node_log(self)  # and the transaction manager
        self.dispatcher.set_status_provider(self._role_status)

        reconciler_cls = RaftReconciler if self.raft else LeadershipReconciler
        self._reconciler = reconciler_cls(
            election=election,
            progress=self.progress,
            peers=self._peers,
            node_id=self.node_id,
            lamport_clock=self.lamport_clock,
            state_syncer=self._sync_from,
            total_cluster_size=self._total_cluster_size,
            interval_seconds=config.reconcile_interval_seconds,
            rpc_filter=config.rpc_filter,
            on_follow=self._on_follow,
        )
        election.attach_leadership_listener(self._reconciler.wake)
        if self.raft:
            self.dispatcher.set_read_guard(election.read_guard)  # type: ignore[union-attr]

    def merkle_report(self) -> dict[str, Any]:
        """MERKLE: this node's tree root, bucket count and last repair."""
        assert self.election is not None
        progress = self.progress.snapshot()
        return {
            "node_id": self.node_id,
            "role": self.election.role,
            "root": self.store.merkle.root,
            "buckets": 256,
            "keys": self.store.merkle_key_count(),
            "epoch": progress.epoch,
            "sequence": progress.last_applied_sequence,
            "last_repair": self.repairs[-1] if self.repairs else None,
        }

    async def repair_now(self) -> tuple[bool, dict[str, Any]]:
        """REPAIR: a Merkle repair from the confirmed primary, now (replicas only)."""
        assert self.election is not None
        if self.election.role == "primary":
            return False, {"error": "this node is the primary; REPAIR runs on a replica"}
        leader = self.election.current_primary_id
        peer = self._peers.get(leader or "")
        if peer is None:
            return False, {"error": "no confirmed primary to repair from"}
        async with self._sync_lock:
            result = await merkle_repair_from_primary(
                primary_grpc_address=peer.grpc_address,
                store=self.store,
                replica_servicer=self.replica_servicer,
                progress=self.progress,
                lamport_clock=self.lamport_clock,
                node_id=self.node_id,
                rpc_filter=self._config.rpc_filter,
                ledger=self.ledger,
                apply_guard=lambda: not self._snapshot_recording(),
                undecided_holder=self.txn.undecided_holder,
                txn_merge=self.txn.merge_snapshot_states,
                leadership=self.leadership,
            )
            entry = result.as_dict()
            entry["trigger"] = "REPAIR command"
            self._record_repair(entry)
        if result.ok:
            await self.txn.on_synced(peer.grpc_address)
        return result.ok, entry

    def _record_repair(self, entry: dict[str, Any]) -> None:
        entry["at_ms"] = int(time.time() * 1000)
        self.repairs.append(entry)
        del self.repairs[:-20]

    async def _sync_from(self, grpc_address: str, *, require_primary: bool = True) -> bool:
        """Catch up from the confirmed leader: Merkle repair first (only the keys
        that differ), a full snapshot if that fails or this node has no data."""
        async with self._sync_lock:
            if self._config.merkle_repair and require_primary and self.store.merkle_key_count() > 0:
                result = await merkle_repair_from_primary(
                    primary_grpc_address=grpc_address,
                    store=self.store,
                    replica_servicer=self.replica_servicer,
                    progress=self.progress,
                    lamport_clock=self.lamport_clock,
                    node_id=self.node_id,
                    rpc_filter=self._config.rpc_filter,
                    ledger=self.ledger,
                    apply_guard=lambda: not self._snapshot_recording(),
                    undecided_holder=self.txn.undecided_holder,
                    txn_merge=self.txn.merge_snapshot_states,
                    leadership=self.leadership,
                )
                self._record_repair(result.as_dict())
                if result.ok:
                    await self.txn.on_synced(grpc_address)
                    return True
                logger.warning(
                    "Merkle repair from %s failed (%s); falling back to a full snapshot",
                    grpc_address,
                    result.reason,
                )
            synced = await sync_state_from_primary(
                primary_grpc_address=grpc_address,
                store=self.store,
                replica_servicer=self.replica_servicer,
                progress=self.progress,
                lamport_clock=self.lamport_clock,
                node_id=self.node_id,
                require_primary=require_primary,
                rpc_filter=self._config.rpc_filter,
                ledger=self.ledger,
                apply_guard=lambda: not self._snapshot_recording(),
                txn_merge=self.txn.merge_snapshot_states,
                leadership=self.leadership,
            )
            if require_primary:
                self._record_repair(
                    {
                        "ok": synced,
                        "method": "full_snapshot",
                        "keys": len(self.store.snapshot_items()),
                        "sequence": self.progress.snapshot().last_applied_sequence,
                    }
                )
        if synced:
            await self.txn.on_synced(grpc_address)
        return synced

    # ── membership ───────────────────────────────────────────────────

    def _apply_membership(self, config: VoterConfig) -> None:
        """Point every safety-relevant component at a committed configuration."""
        assert self.election is not None and self._reconciler is not None
        members = {
            pid: PeerEndpoint(pid, m.grpc_address, m.tcp_address)
            for pid, m in config.members().items()
            if pid != self.node_id
        }
        voter_ids = set(config.voters)
        self._peers = members
        self._total_cluster_size = max(1, len(voter_ids))
        for pid, peer in members.items():
            self.links.ensure(pid, peer.grpc_address)
            self.gossip.add_seed_member(pid, peer.grpc_address, peer.tcp_address)
        self.election.update_membership(members, voter_ids)
        self._reconciler.update_membership(members, voter_ids)
        if self.snapshots is not None:
            self.snapshots.update_peers(members)
        if self.lock_manager is not None and hasattr(self.lock_manager, "update_peers"):
            self.lock_manager.update_peers({pid: p.grpc_address for pid, p in members.items()})
        if self._majority_monitor is not None:
            self._majority_monitor.update_peers(
                {pid: p.grpc_address for pid, p in members.items() if pid in voter_ids},
                self._total_cluster_size,
                voter=self.node_id in voter_ids,
            )

    async def _voter_majority_reachable(self) -> bool:
        """A majority of the committed voters answers (works for Bully and Ring)."""
        assert self._reconciler is not None
        return await self._reconciler.survey_majority()

    async def _adopt_membership(self, config: VoterConfig) -> None:
        self._apply_membership(config)

    def members_report(self) -> dict[str, Any]:
        """MEMBERS: gossip view joined with the committed voter configuration."""
        assert self.election is not None
        config = self.membership.config
        leader = self.node_id if self.election.role == "primary" else self.election.current_primary_id
        rows: dict[str, dict[str, Any]] = {}
        for m in self.gossip.members():
            rows[m.node_id] = {
                "node_id": m.node_id,
                "grpc_address": m.grpc_address,
                "tcp_address": m.tcp_address,
                "status": m.status,
                "incarnation": m.incarnation,
            }
        for nid, cm in config.members().items():
            rows.setdefault(
                nid,
                {
                    "node_id": nid,
                    "grpc_address": cm.grpc_address,
                    "tcp_address": cm.tcp_address,
                    "status": "UNKNOWN",
                    "incarnation": 0,
                },
            )
        for nid, row in rows.items():
            row["voter"] = nid in config.voters
            row["learner"] = nid in config.learners
            row["role"] = (
                "primary"
                if nid == leader and row["voter"]
                else "replica"
                if row["voter"]
                else "learner"
                if row["learner"]
                else "non-member"
            )
        return {
            "node_id": self.node_id,
            "config_epoch": config.epoch,
            "config_term": config.term,
            "voters": sorted(config.voters),
            "learners": sorted(config.learners),
            "majority": config.majority,
            "members": sorted(rows.values(), key=lambda r: r["node_id"]),
            "config_history": [{"epoch": e, "change": d} for e, d in self.membership.history],
        }

    async def leave(self, target: str | None = None) -> tuple[bool, str]:
        """LEAVE: removed from the voters by the primary first, then gossip LEFT.

        ``LEAVE <node-id>`` instead asks the primary to remove another member,
        e.g. a permanently dead voter that would otherwise keep every
        Ricart-Agrawala lock and every snapshot failing.
        """
        if target is not None and target != self.node_id:
            return await self.membership.remove_member(target)
        ok, error = await self.membership.leave()
        if ok:
            self.gossip.leave()
            await self.gossip.probe_once()  # spread LEFT promptly
        return ok, error

    def _role_status(self) -> dict[str, Any]:
        """ROLE command payload (M24 smart-client discovery, M25 /status)."""
        assert self.election is not None
        progress = self.progress.snapshot()
        return {
            "node_id": self.node_id,
            "role": self.election.role,
            "epoch": self.election.election_epoch,
            "primary": self.election.current_primary_id or None,
            "replication_epoch": progress.epoch,
            "last_applied_sequence": progress.last_applied_sequence,
            "gap_detected": progress.gap_detected,
            "established": self.established,
            "last_repair": self.repairs[-1] if self.repairs else None,
            "merkle_root": self.store.merkle.root,
        }

    def _capture_snapshot_state(self) -> dict[str, Any]:
        """Local state for a Chandy-Lamport snapshot (called synchronously)."""
        assert self.election is not None
        progress = self.progress.snapshot()
        keys = {
            key.decode("utf-8", errors="replace"): {
                "value": value.decode("utf-8", errors="replace"),
                "expires_at_ms": int(expires_at * 1000) if expires_at is not None else None,
            }
            for key, value, expires_at in self.store.snapshot_items()
        }
        return {
            "role": self.election.role,
            "election_epoch": self.election.election_epoch,
            "current_primary": self.election.current_primary_id or None,
            "epoch": progress.epoch,
            "last_applied_sequence": progress.last_applied_sequence,
            "history_digest": progress.history_digest,
            "ledger": self.ledger.head() if self.ledger is not None else None,
            "lamport": self.lamport_clock._value,
            "key_count": len(keys),
            "keys": keys,
        }

    def _snapshot_recording(self) -> bool:
        return self.snapshots is not None and self.snapshots.recording_active()

    async def _on_follow(self, leader_id: str, peer: PeerEndpoint) -> None:
        """Point M14 clock synchronization at the leader being followed."""
        assert self.election is not None
        if not self._config.lab_mode:
            return  # no Cristian synchronization: expiry uses the local clock
        synchronizer = self.election.time_synchronizer
        if synchronizer is None:
            synchronizer = TimeSynchronizer(
                node_id=self.node_id,
                peer_address=peer.grpc_address,
                clock=self.physical_clock,
                interval_seconds=1.0,
                timeout_seconds=0.5,
                lamport_clock=self.lamport_clock,
            )
            self.election.attach_time_synchronizer(synchronizer)
            await synchronizer.start()
        elif synchronizer.peer_address != peer.grpc_address:
            await synchronizer.update_peer(peer.grpc_address)

    def _watch_primary(self, primary_id: str, primary_address: str) -> FailureDetector:
        assert self.election is not None
        election = self.election
        detector = FailureDetector(
            peer_node_id=primary_id,
            peer_address=primary_address,
            heartbeat_interval_seconds=1.0,
            heartbeat_timeout_seconds=0.5,
            failure_threshold=3,
            sender_id=self.node_id,
            rpc_filter=self._config.rpc_filter,
            lamport_clock=self.lamport_clock,
        )

        def _log_state_change(peer_id: str, old_state: str, new_state: str) -> None:
            del peer_id, old_state
            if new_state == "suspected":
                logger.warning("PRIMARY SUSPECTED DOWN")
            elif new_state == "dead":
                logger.error("PRIMARY DECLARED DEAD")
                asyncio.create_task(election.start_election())
            elif new_state == "alive":
                logger.info("PRIMARY RECOVERED")

        detector.on_state_change(_log_state_change)
        return detector

    # ── lifecycle ────────────────────────────────────────────────────

    @property
    def established(self) -> bool:
        return self._established.is_set()

    async def start(self) -> None:
        """Start servers and begin joining the cluster (non-blocking)."""
        assert self.election is not None
        config = self._config

        if self.ledger is not None:
            # Recover before serving anything: peers and clients must only ever
            # see the replayed state. Corruption raises and aborts the start.
            epoch, seq = recover(self, records := open_ledger(self))  # snapshot, store, txn table, Raft log
            self.replica_servicer.reset_state(epoch, seq, log=False)  # keep the uncommitted tail
            await self.ledger.start()
            if isinstance(self.election, RaftElection):  # terms count up from the stored epochs
                self.election.raise_term_floor(max(epoch, self.membership.config.term))
            logger.info(
                "Node %s replayed %d ledger records: epoch=%s seq=%s, %d keys",
                self.node_id,
                len(records),
                epoch,
                seq,
                len(self.store.snapshot_items()),
            )
            gc_freeze.after_load("startup", collect=True)  # P9 M2f: no gen-2 pass over it

        disabled_rpcs = lab_mode.disabled_rpc_methods(self._config)
        self._grpc_server = (
            grpc.aio.server(interceptors=[lab_mode.DisabledRpcInterceptor(disabled_rpcs)])
            if disabled_rpcs
            else grpc.aio.server()
        )
        if self.lock_manager is not None:
            mutex_pb2_grpc.add_MutexServiceServicer_to_server(
                MutexServicer(self.lock_manager, lamport_clock=self.lamport_clock), self._grpc_server
            )
        election = self.election
        health_pb2_grpc.add_HealthServiceServicer_to_server(
            HealthServicer(
                node_id=self.node_id,
                role="replica",
                lamport_clock=self.lamport_clock,
                role_provider=lambda: election.role,
            ),
            self._grpc_server,
        )
        replication_pb2_grpc.add_ReplicationServiceServicer_to_server(
            self.replica_servicer, self._grpc_server
        )
        time_pb2_grpc.add_TimeServiceServicer_to_server(
            TimeServicer(node_id=self.node_id, clock=self.physical_clock, lamport_clock=self.lamport_clock),
            self._grpc_server,
        )
        election_pb2_grpc.add_ElectionServiceServicer_to_server(election.servicer, self._grpc_server)
        membership_pb2_grpc.add_MembershipServiceServicer_to_server(
            MembershipServicer(self.gossip, self.membership, self.lamport_clock), self._grpc_server
        )
        txn_pb2_grpc.add_TxnServiceServicer_to_server(
            TxnServicer(self.txn, self.lamport_clock), self._grpc_server
        )
        self._grpc_server.add_insecure_port(self.grpc_address)
        await self._grpc_server.start()
        self._grpc_started = True
        logger.info("gRPC server listening on %s", self.grpc_address)

        if isinstance(election, RaftElection):
            await election.start()  # the lease replaces the majority monitor
        else:
            await self._start_majority_monitor(election)

        # Local import: server.py imports this module from main().
        from miniredis.server import run_server

        # Clients (and Docker health checks) can connect while the node is
        # still joining; reads are served and writes refused until a role
        # is established.
        self._tcp_server = await run_server(
            host=config.host,
            port=config.port,
            handler=self.dispatcher.handle_command,
            on_disconnect=self.dispatcher.handle_disconnect,
            clients=self._clients,
        )

        await self.gossip.start()
        self.txn.start()  # 2PC cooperative termination (acts only while primary)
        self._lifecycle_task = asyncio.create_task(self._lifecycle())

    async def _start_majority_monitor(self, election: BullyElection | RingElection) -> None:
        config = self._config
        voters = self.membership.config.voters
        self._majority_monitor = ClusterMajorityMonitor(
            node_id=self.node_id,
            peer_health_addresses={
                pid: peer.grpc_address for pid, peer in self._peers.items() if pid in voters
            },
            total_cluster_size=self._total_cluster_size,
            gate=self.write_gate,
            rpc_filter=config.rpc_filter,
            lamport_clock=self.lamport_clock,
            is_primary=lambda: self.dispatcher.writes_enabled,
        )
        self._majority_monitor.update_peers(
            {pid: peer.grpc_address for pid, peer in self._peers.items() if pid in voters},
            self._total_cluster_size,
            voter=self.node_id in voters,
        )

        async def _on_majority_change(state: str) -> None:
            # The monitor reports "majority"/"minority"; both are truthy strings.
            await election.handle_majority_change(state == "majority")

        self._majority_monitor.on_state_change(_on_majority_change)
        await self._majority_monitor.start()

    async def _lifecycle(self) -> None:
        assert self.election is not None and self._reconciler is not None
        config = self._config
        try:
            # Raft elects every leader, the first one too; --role only biases its timeout.
            role = "replica" if self.raft else await self._reconciler.establish_initial_role(config.role)
        except asyncio.CancelledError:
            raise
        except Exception:
            # Stay a write-blocked replica; the background reconciler below
            # keeps looking for a leader instead of the node silently stalling.
            logger.exception("Node %s failed to establish its initial role", self.node_id)
            role = "replica"

        if role != "primary" and self.election.role != "primary" and not self.raft:
            if not self.election.current_primary_id and config.primary_address:
                # Brand-new cluster: watch the configured primary, as before.
                if self.election.failure_detector is None:
                    detector = self._watch_primary(
                        config.primary_node_id or config.primary_address, config.primary_address
                    )
                    self.election.attach_failure_detector(detector)
                    await detector.start()
                if self.election.time_synchronizer is None:
                    await self._on_follow(
                        config.primary_node_id or config.primary_address,
                        PeerEndpoint(
                            node_id=config.primary_node_id or config.primary_address,
                            grpc_address=config.primary_address,
                            tcp_address="",
                        ),
                    )

        logger.info(
            "Node %s established: role=%s epoch=%s primary=%s",
            self.node_id,
            self.election.role,
            self.election.election_epoch,
            self.election.current_primary_id or "<unknown>",
        )
        self._established.set()
        await self._reconciler.start()
        if config.seeds:  # join() confirms membership with the seeds first
            self._join_task = asyncio.create_task(self.membership.join(config.seeds))

    async def wait_established(self, timeout: float) -> None:  # noqa: ASYNC109  # the timeout parameter is intentional public API
        await asyncio.wait_for(self._established.wait(), timeout=timeout)

    async def serve_forever(self) -> None:
        assert self._tcp_server is not None and self._grpc_server is not None
        # Both servers already serve. Not asyncio's serve_forever(): cancelled (Ctrl+C), it
        # waits for every client to disconnect (Python 3.12+); stop() closes them.
        # Shielded: cancelling wait_for_termination() would cancel a future the server shares
        # with stop().
        await asyncio.shield(self._grpc_server.wait_for_termination())

    async def stop(self) -> None:
        """Stop every background task and server (simulates a process exit).

        Idempotent (a second or concurrent call waits for the first), and safe
        after a failed or partial start(). Every step runs even if an earlier
        one fails; the first failure is raised at the end.
        """
        if self._stop_task is None:
            self._stop_task = asyncio.ensure_future(shutdown(self))
        await asyncio.shield(self._stop_task)

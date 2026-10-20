# Report material — mini-redis (FA-2, final integration)

Facts and measured numbers only, collected on 2026-10-20 on branch `main` (fast-forwarded from
`feature/merkle-repair`). Sources are named for every number. Environment for local runs: Windows 11
(10.0.26300), Python 3.11.9, Intel Core Ultra 7 155H (22 logical cores); Linux runs in Docker
`python:3.11-slim` (Python 3.11.17).

## 1. Architecture summary

- **Node** (`src/miniredis/node.py`): one asyncio process per node. Clients speak a RESP-like protocol over TCP
  (`protocol.py`, `server.py`, `dispatcher.py`); nodes talk gRPC (`*.proto` under each package).
- **Replication** (`replication/replicator.py`, `links.py`): single primary; every write gets (election epoch,
  sequence); one FIFO stop-and-wait link per replica; `async` or `quorum` write mode; replicas fence obsolete
  epochs, duplicates and gaps.
- **Leadership** (`election/election.py` Bully, `election/ring.py` Chang–Roberts, `election/leadership.py`):
  heartbeat failure detection, majority-gated elections, election epochs, a reconciler that makes restarted or
  stale nodes follow the confirmed leader and catch up.
- **Membership** (`membership/`): SWIM gossip for liveness; a committed, versioned voter configuration for
  majorities.
- **Persistence** (`ledger.py`): write-ahead, hash-chained JSON-lines ledger, replayed on start, `VERIFY`.
- **Transactions** (`txn/`): MULTI/EXEC over two-phase commit, coordinated by the primary.
- **Anti-entropy** (`merkle.py`, repair in `replicator.py`): Merkle-tree repair with full-snapshot fallback.
- **Clients** (`smart_client.py`, `gateway.py`, `dashboard.html`): primary discovery, HTTP gateway, dashboard.
- **Deployment**: Docker Compose (3 nodes + gateway; optional node-d) and AWS Terraform (`infra/aws/`).

## 2. Feature list

| Feature | Status | Evidence |
|---|---|---|
| RESP-like protocol, store, TTL, Pub/Sub | Implemented | `tests/test_protocol.py`, `test_storage.py`, `test_pubsub.py`, `test_server.py`, `test_dispatcher.py` |
| Async / quorum replication with epoch+sequence fencing | Implemented | `test_replication.py` |
| Heartbeat failure detection | Implemented | `test_heartbeat.py` |
| Bully election, Ring (Chang–Roberts) election | Implemented | `test_election.py`, `test_ring_election.py`, `test_election_comparison.py` |
| Split-brain protection (majority gate) | Implemented | `test_split_brain.py`, `test_leader_recovery.py` |
| Safe old-primary rejoin and catch-up | Implemented | `test_leader_recovery.py`, `test_rejoin.py`, Docker `test_docker_failover.py` |
| M13 Lamport clocks, M14 Cristian clock sync | Implemented | `test_lamport.py`, `test_time_sync.py` |
| M15 progress tracking / STALENESS | Implemented | `test_progress.py`, `test_staleness.py` |
| M16 Ricart–Agrawala / centralized locks, fencing tokens | Implemented | `test_mutex.py`, `test_mutex_integration.py` |
| M17 Chandy–Lamport snapshots | Implemented | `test_snapshot.py` |
| M19 Chandy–Misra–Haas deadlock detection | Implemented | `test_deadlock.py` |
| M20 hash-chained persistent ledger | Implemented | `test_ledger.py`, `test_persistence.py` |
| M21 latency simulation / benchmark | Implemented | `test_benchmark.py` |
| M24 smart client, M25 gateway + dashboard | Implemented | `test_smart_client.py`, `test_gateway.py` |
| Consistent-hashing client sharding | Implemented | `test_hashring.py` |
| **New:** gossip membership, dynamic join/leave, versioned voter config | Implemented | `test_membership.py` |
| **New:** atomic multi-key transactions (2PC) | Implemented | `test_transactions.py` |
| **New:** Merkle-tree anti-entropy repair | Implemented | `test_merkle.py`, `docs/merkle_results.md` |
| Leader leases (bounding old-primary overlap) | Theory only — not implemented | README M18 limitation |
| Joint-consensus / Raft log for configuration changes | Theory only — the implementation uses one-change-at-a-time with (term, epoch) versions and leader recovery instead | README membership section |

## 3. New features

### 3.1 Gossip membership and dynamic join/leave
- **Problem:** the cluster was a fixed `--peer` list; nodes could not be added or removed, and "who is up" was
  only known through heartbeats to the primary.
- **Design:** SWIM gossip (`membership/gossip.py`) for liveness, kept separate from a **committed voter
  configuration** (`membership/config.py`) that alone defines majorities for quorum writes, elections, the
  write gate, the reconciler and the replicator. Persisted to `voters.json` (temp file, fsync, atomic rename).
- **Algorithm:** gossip: every interval ping one random member; on no answer ask k = 2 others (ping-req); then
  SUSPECT, then DEAD after the suspicion timeout; updates piggy-back on pings; incarnations (from the wall clock)
  refute suspicion; LEFT is final for an incarnation. Configuration change: one at a time, only by the primary
  while it reaches a majority; PREPARE to old and new members; COMMIT only with a majority of **both** voter
  sets; versions are (term = leader's election epoch, epoch); members promise the highest term; a new leader
  first queries a majority and completes or aborts a predecessor's prepared change. Join: learner → catch-up →
  promote (lag ≤ 64). Leave: `LEAVE` / `LEAVE <node-id>`.
- **Failure handling:** gossip never changes the voter set; a deposed leader cannot finish a change (promise);
  two configurations with the same epoch number from different leaders are ordered by term.
- **Limitations:** the primary cannot `LEAVE` (fail over first); graceful shutdown does not leave; gossip
  suspicion does not feed the heartbeat failure detector; a removed but alive member keeps its old state.

### 3.2 Atomic multi-key transactions (two-phase commit)
- **Problem:** several keys must change on every node or on none.
- **Design:** `MULTI` / `EXEC` / `DISCARD` / `WATCH`; the primary coordinates; participants are all members of
  the committed configuration. A committed transaction is applied as **one** `TXN` entry of the replication
  sequence (one sequence number, one ledger op record).
- **Algorithm:** PREPARE (validate epoch, locks; durable PREPARE record; lock keys; vote) → COMMIT only if every
  participant voted YES within `--txn-timeout-ms` (2000) → durable decision record → apply `TXN` entry →
  COMMIT/ABORT to participants. Locked keys refuse reads and writes.
- **Failure handling (cooperative termination):** the primary's recovery loop asks the coordinator first (and
  fences it), then the participants: any COMMITTED → COMMIT; coordinator reachable and not committed → ABORT
  everywhere; coordinator unreachable and someone aborted / never prepared → ABORT; coordinator unreachable and
  every reachable participant PREPARED → **IN_DOUBT** (keys stay locked: 2PC's blocking problem). Participants
  replay PREPARE/decision records; snapshot installs merge (never replace) transaction state.
- **Invariant check:** every transaction test records each node's states (also just before a node is stopped)
  and asserts no txid is COMMITTED on one node and ABORTED on another; with the IN_DOUBT rule mutated to ABORT,
  the checker reported exactly such a violation.
- **Limitations:** only `SET key value` / `DEL key`; any single member down aborts every transaction; an
  IN_DOUBT transaction blocks until its coordinator returns; crash guarantees require `--data-dir`.

### 3.3 Merkle-tree anti-entropy repair
- **Problem:** catching up a replica copied the whole keyspace.
- **Design:** an incrementally maintained Merkle tree (256 leaf buckets by `sha256(key)`, 16 middle nodes,
  root); writes only mark buckets dirty; hashes are recomputed lazily.
- **Algorithm:** the primary freezes its tree, keyspace and (epoch, sequence S, digest, ledger head) in one
  synchronous step; the replica descends only into differing subtrees, fetches only differing buckets and, in one
  synchronous step, writes a hash-chained `repair` ledger record, applies only the differing keys (deletions
  included) and adopts the primary's state at S.
- **Failure handling:** concurrent local writes → compare again; a differing key locked by an undecided
  transaction → repair refuses and the full snapshot fallback runs; empty replicas use the full snapshot.
- **Limitations:** a differing bucket is sent whole and the comparison costs up to 1 + 16 + 256 hashes, so with
  many scattered differences it is not cheaper than a full snapshot (table below); the frozen view is an
  in-memory copy of the keyspace (session TTL 30 s).

## 4. Measured results

### 4.1 Merkle repair vs full snapshot (`docs/merkle_results.md`, `scripts/merkle_benchmark.py`)
In-process 3-node cluster, no fsync, keys 10 B, values 37 B; median of 3 runs; bytes are serialized response sizes.

| Keys | Divergent | Hashes compared | Buckets differing | Keys transferred | Bytes (Merkle) | Duration (Merkle) | Bytes (full) | Duration (full) | Bytes saved |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 1% (10) | 129 | 9 | 41 | 6,779 | 6.3 ms | 53,099 | 5.2 ms | 87% |
| 1,000 | 10% (100) | 273 | 82 | 376 | 29,819 | 8.0 ms | 53,099 | 5.1 ms | 44% |
| 10,000 | 1% (100) | 273 | 89 | 3,575 | 199,420 | 44.3 ms | 530,100 | 52.5 ms | 62% |
| 10,000 | 10% (1,000) | 273 | 252 | 9,885 | 534,743 | 90.0 ms | 530,100 | 59.7 ms | −1% |

Live Docker repair (3-node Compose cluster, this rehearsal): 3 keys corrupted + 2 dropped on node-b →
5/256 buckets differed, 17 keys / 3,618 bytes transferred (full snapshot ≈ 5,918 bytes), 5 keys changed, 13.7 ms.

### 4.2 Async data-loss experiment
In-process 3-node cluster, `--simulate-latency-ms 500` on the primary; `SET` acknowledged with `+OK`, primary
stopped immediately, then `GET` on the newly elected primary (run 2026-10-20):

| Mode | Trials | Acknowledged write present on the new primary |
|---|---:|---:|
| async | 5 | 0 of 5 (`GET` → nil every time) |
| quorum | 1 | 1 of 1 |

### 4.3 Docker integration tests (opt-in)
`MINIREDIS_DOCKER_TESTS=1 python -m pytest -v -rf tests/test_docker_failover.py`: **2 passed in 112 s**
(Bully and Ring: build, failover, old-primary rejoin as replica, restart replay; "never two primaries at once"
held over 46 and 43 samples).

## 5. Test inventory (380 tests collected)

| Area | Files | Tests |
|---|---|---:|
| Protocol, storage, dispatcher, server, Pub/Sub | protocol, storage, dispatcher, server, pubsub | 90 |
| Replication, progress, staleness, rejoin | replication, progress, staleness, rejoin | 85 |
| Elections, failure detection, split-brain, leader recovery | election, election_comparison, ring_election, heartbeat, split_brain, leader_recovery | 44 |
| Clocks | lamport, time_sync | 12 |
| Mutual exclusion and deadlock | mutex, mutex_integration, deadlock | 28 |
| Snapshots and persistence | snapshot, ledger, persistence | 35 |
| Clients, gateway | smart_client, gateway | 15 |
| Benchmark, sharding, deployment config | benchmark, hashring, deployment | 20 |
| Docker integration (opt-in, skipped by default) | docker_failover | 2 |
| **New:** gossip membership | membership | 21 |
| **New:** 2PC transactions | transactions | 17 |
| **New:** Merkle repair | merkle | 11 |

**Final pass counts (final code, `-rf`, outputs saved):** Linux (python:3.11-slim) full suite 3/3 runs —
378 passed, 2 skipped each; Windows full suite 3/3 runs — 378 passed, 2 skipped each. The 2 skipped are the
opt-in Docker tests, which passed when enabled (4.3).

## 6. Bugs found and fixed during this phase

| Bug | Symptom | Fix |
|---|---|---|
| Quorum early exit | Quorum loop counted *finished tasks* instead of *consumed results*, so it could give up while an ack was finished but not yet read (Linux-only failure) | Count consumed results; regression test `test_quorum_counts_acks_finished_but_not_yet_consumed` |
| Async flow control | A slow replica's link backlog grew without bound | Healthy links over 64 queued writes make the write wait (bounded by the write timeout) |
| gRPC reconnect backoff | Default backoff grows to 120 s; process-wide shared subchannels made a restarted peer look unreachable ("connection refused") for minutes | `open_peer_channel` caps backoff at 1 s; gossip uses isolated subchannels; `GetProgress` waits for the channel within its deadline; tests wait for reachability before starting |
| Split-brain harness race | Heartbeats started before every server listened, leaving shared subchannels in backoff | Start heartbeats only once every node listens and wait for a stable cluster |
| Same-epoch conflicting configurations | A new leader could commit a different change with the epoch number a failed leader had prepared | (term, epoch) versions, promises, leader recovery of prepared changes |
| 2PC termination rule | A down non-coordinator participant kept transactions IN_DOUBT although the reachable coordinator had not committed | Coordinator-first rule: coordinator reachable and not committed → ABORT |
| Snapshot vs 2PC state | A replica that missed both a commit entry and its decision kept the keys locked forever after a snapshot past that entry | Snapshot payloads carry transaction states; replicas merge them; `APPLIED` ledger record |
| Python 3.11 cancellation | `asyncio.wait_for` could swallow a cancellation, so stopping gossip hung | `cancel_and_wait` re-cancels until done |
| Gossip PingReq | Indirect probes raised `TypeError` after config versioning | Pass a (term, epoch) tuple; regression test |
| Rejoin after LEAVE | A node that left and restarted trusted its stale saved config and never rejoined; others kept it LEFT | Ask the seeds first; a newer incarnation overrides LEFT |
| Ring re-election churn | An already-primary node completing a second concurrent circuit moved to a new epoch, restarting the replication sequence | Re-assert the current epoch (as Bully does) |
| Smart client discovery | `MEMBERS` asked sequentially (one timeout per dead node); departed members kept being polled | Ask concurrently; drop learned members that left |
| 2PC prepare after restart | A participant that had just restarted was reported unreachable (stale channel backoff) | Retry `Prepare` until the vote deadline |

## 7. Known limitations (verified)

- `async` mode loses acknowledged writes when the primary fails before delivery (4.2).
- 2PC is unavailable while any member is down and can block (IN_DOUBT) while its coordinator is down.
- With Ring election, two survivors can both start an election; the second circuit no longer changes the epoch,
  but it is still extra messages.
- Ledger chain heads match across nodes only while they share the same history (2PC records are node-local);
  integrity is verified per node.
- `infra/aws/user_data.sh` (Terraform-managed, unchanged) must also compile `membership.proto` and `txn.proto`
  before a new AWS deployment.

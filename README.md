# mini-redis

[![CI](https://github.com/shivprasad08/mini_redis/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/shivprasad08/mini_redis/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/shivprasad08/mini_redis/branch/main/graph/badge.svg)](https://codecov.io/gh/shivprasad08/mini_redis)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

A distributed key-value store built from scratch in Python using `asyncio`, raw TCP framing for client traffic, and `gRPC` for internal node-to-node replication, failure detection, leader election, and cluster management.

---

## Features

- **Custom RESP-like Protocol**: Hand-rolled, streaming TCP wire protocol parser (no third-party protocol libraries).
- **In-Memory Store**: Supports `GET`, `SET`, `DEL`, `EXPIRE`, `EXISTS` with lazy TTL expiration.
- **Pub/Sub Engine**: Channel-based async message broadcasting (`SUBSCRIBE`, `PUBLISH`).
- **Raft Log Replication**: Every write is an entry in a replicated log, sent with AppendEntries over per-peer FIFO links (consistency check and log repair; an entry commits once a majority of the current term holds it durably). **Quorum** mode (the default) replies `+OK` once the entry is committed and on disk; **async** mode replies after the leader's own durable append. A write that may still commit answers `-ERR write outcome unknown (...)`.
- **Raft Leader Election**: Pre-vote, a persisted term and vote, voting on the last log entry, and **leader leases**; terms fence stale leaders, and a restarted old leader rejoins as a follower. **Bully** and **Chang–Roberts Ring** remain as lab-only comparison modes on the old replication path.
- **Linearizable Reads**: In quorum mode `GET` and `EXISTS` see every write acknowledged before them, on the leader (lease fast path or ReadIndex) and on followers (a read index from the leader); `READMODE STALE <max_ms>` opts a connection into bounded-staleness local reads.
- **Heartbeat & Failure Detection**: Raft leader heartbeats and randomized election timeouts; Bully and Ring use gRPC health checks with configurable failure thresholds.
- **Split-Brain Protection**: A leader accepts writes only while its lease holds (a majority acknowledged its recent heartbeats), so a minority side refuses writes; Bully and Ring use majority monitoring and write-admission gates.
- **Lamport Clocks & Clock Sync**: Logical timestamps on every gRPC message; Cristian clock synchronization for TTL deadlines.
- **Replica Staleness Detection**: `STALENESS` reports per-replica lag, gaps and history-digest divergence.
- **Distributed Mutual Exclusion & Deadlock Detection**: Ricart–Agrawala or centralized locks with fencing tokens; Chandy–Misra–Haas edge-chasing deadlock detection.
- **Global Snapshots**: Chandy–Lamport consistent snapshots (`SNAPSHOT`).
- **Persistent Hash-Chained Ledger**: Write-ahead, fsync policies, replay on restart, `VERIFY`.
- **Gossip Membership & Dynamic Join/Leave**: SWIM gossip (ALIVE/SUSPECT/DEAD/LEFT); a versioned voter configuration changed one node at a time; `MEMBERS`, `LEAVE`, `LEAVE <node-id>`.
- **Atomic Multi-Key Transactions (2PC)**: `MULTI`/`EXEC`/`WATCH` over two-phase commit with cooperative termination after a coordinator crash; `TXSTATUS`.
- **Merkle-Tree Anti-Entropy Repair**: A re-sync compares hash trees and transfers only differing buckets, with full-snapshot fallback; `MERKLE`, `REPAIR`. Under Raft the log keeps followers in sync, so a re-sync (and `REPAIR`) runs only when the leader requests one.
- **Smart Client, HTTP Gateway & Dashboard**: Primary discovery, leader redirects (`-LEADER <node-id> <host:port>`, also followed by the CLI) and safe retries; client sessions (`SESSION OPEN`, `REQ`) make retried writes exactly-once on the Raft log; REST endpoints and a live control-center dashboard.
- **Consistent Hashing Sharding**: Client-side key routing across multiple primary nodes with 150 virtual nodes per physical node.
- **Docker Compose Cluster** and **AWS (Terraform) deployment**.

---

## Results

mini-redis replicates writes with Raft (leader election and log replication) and is verified
with a linearizability checker, chaos testing and a randomized simulator. Bully and Ring
remain as lab-only comparison modes on the old replication path.

### Correctness under faults

| Check | Before | After |
|---|---|---|
| Stale-leader rollback, 30-seed stress (item (p)): runs with a linearizability violation | 7 / 30[^p4] | **0 / 30** (Raft election, P4[^p4]; still 0 / 30 after P5[^p5]) |
| "Quorum not reached" write later applied, 30-seed stress (item (a)): runs with a linearizability violation attributed to item (a) | 27 / 30[^p5] | **0 / 30** (Raft log replication, P5[^p5]) |
| The 5-node seed-1 chaos run that showed a violation before P5 | violation | **linearizable**[^p5] |

Every stress and chaos history is checked with a WGL linearizability checker
(`miniredis.testing.linearizability`). Faults are injected with Docker and Toxiproxy:
partitions, crashes, pauses, latency and restarts.

### Simulator

1,000 seeded runs with message delay and loss, partitions, crashes and restarts, stalls and
clock drift, plus scripted scenarios (Raft Figure 8, a stale voter, a step-down with a
request in flight, a follower disk failure). Every step checks election safety, log
matching, leader completeness and state-machine safety; every random run also checks
liveness at its end.[^sim] Each of these deliberately
broken variants is caught:

- committing an earlier-term entry by counting replicas (Raft paper, Figure 8)
- voting on the applied position instead of the last log entry
- skipping the AppendEntries consistency check
- applying entries before they commit
- writing to memory before disk on a follower
- forgetting a request in flight when the leader steps down (an entry it sent counted as never sent)
- dropping never-sent entries after a step-down (truncating outside AppendEntries)

### Performance and stability

- Failover (leader killed → new leader accepting writes): about 2 s (1.86 s after P4,
  2.06 s after P5, median of 10), down from 3.75 s with Bully.[^failover]
- Ledger fsync moved off the event loop: with 300 ms fsyncs injected, leader step-downs in
  30 s went from 12 to 0; event-loop time spent in fsync went from 13–23% to 0.[^fsync]

### Testing

About 1,940 tests[^tests] run in CI on Linux, macOS and Windows with Python 3.11, 3.12 and
3.13. They include byte-exact golden replies for every client command, a per-test leak check
(nodes, tasks, threads, gRPC servers and channels, sockets) and a nightly chaos workflow.
Known limitations and open items are tracked in
[docs/hardening/STATUS.md](docs/hardening/STATUS.md) and
[docs/chaos/flaky_tests.md](docs/chaos/flaky_tests.md).

Sources (run directories are local, under the git-ignored `artifacts/`; STATUS.md records each one):

[^p4]: [STATUS.md](docs/hardening/STATUS.md), "P4 results": item (p) stress, seeds 1–30, 0 violations (baseline 7/30).
[^p5]: [STATUS.md](docs/hardening/STATUS.md), "Next steps", item 6 (P5): item (a) stress `artifacts/stress/20261229-194405` and item (p) stress `artifacts/stress/20261229-195839`, both 30/30 linearizable (item (a) baseline on main: 27/30); the seed-1 5-node chaos run `artifacts/chaos/20261229-170456-n5-quorum-s1` (baseline: violation).
[^sim]: `miniredis.testing.raft_log_sim` (random runs) and `miniredis.testing.raft_log_scenarios` (scripted); the 1,000 seeds and one test per broken variant are in [tests/test_raft_log_sim.py](tests/test_raft_log_sim.py).
[^failover]: `bench_failover.py`, 3 nodes, 10 runs: [STATUS.md](docs/hardening/STATUS.md), "P4 results" (Raft 1.86 s, Bully 3.75 s before P4) and "Next steps", item 6 (2.06 s after P5, the same on main).
[^fsync]: [STATUS.md](docs/hardening/STATUS.md), "Ledger fsync off the event loop: measurements" (`scripts/loop_stall.py`, 30 s runs; `--slow-fsync-ms 300` for the step-downs).
[^tests]: `pytest --collect-only` on main at 75044f7: 1,960 tests collected; a full run passes 1,943, the rest are skips and expected failures.

---

## Quickstart with Docker Compose

### 1. Build and Start Cluster

Build the image and launch the default cluster: **3 nodes** (`node-a`, `node-b`, `node-c`) plus the **HTTP gateway / dashboard**. The nodes elect a leader with Raft; `node-a`'s `--role primary` only shortens its first election timeout, so on a fresh cluster it usually wins. An optional 4th node, `node-d`, belongs to the `extra` profile and is not started by default (see *Gossip Membership* below).

```bash
docker compose up --build -d
docker compose ps
```

Open the dashboard at http://127.0.0.1:8080/ — it shows the current primary, the membership table, transactions and each node's Merkle root. Client ports: `node-a` 6380, `node-b` 6381, `node-c` 6382 (`node-d` 6383 when started).

---

### 2. Connect CLI Client from Host Machine

Connect the CLI client to any node. A follower answers a write with
`-LEADER <node-id> <host:port>` and the CLI follows it to the leader; inside Docker that
address is the container's (`node-b:6380`), so tell the CLI where each node is reachable
from the host:

```bash
python -m miniredis.cli_client --port 6380 --node node-a=127.0.0.1:6380 --node node-b=127.0.0.1:6381 --node node-c=127.0.0.1:6382
```

```text
mini-redis> SET demo:key "hello-from-docker"
OK
mini-redis> GET demo:key
hello-from-docker
```

---

### 3. Demo Primary Failure & Automatic Failover (FA-2 Centerpiece)

#### Step A: Tail Logs to Watch Election Live

```bash
docker compose logs -f node-a node-b node-c
```

#### Step B: Simulate Primary Failure
Stop the service that is currently primary (here `node-a`):

- **Graceful Stop**:
  ```bash
  docker compose stop node-a
  ```
- **Hard Kill** (simulates abrupt crash / power loss):
  ```bash
  docker compose kill node-a
  ```

#### Step C: Observe Failover & Promotion
1. The replicas stop receiving the leader's Raft heartbeats; after their election timeout
   (1.5–3 s) one of them runs a pre-vote, then an election in the next term.
2. The survivor with the most recent log wins (Raft: either `node-b` or `node-c`; Bully,
   a lab mode, picks the highest live node id).
3. The dashboard shows the new ★ PRIMARY with a higher term (epoch).

#### Step D: Verify Data and Rejoin

```bash
python -m miniredis.cli_client --port 6382 --node node-b=127.0.0.1:6381 --node node-c=127.0.0.1:6382
docker compose start node-a                     # rejoins as a replica of the new leader and catches up
```

```text
mini-redis> GET demo:key
hello-from-docker
```

---

### 4. Gossip Membership, Transactions and Merkle Repair

```bash
docker compose --profile extra up -d node-d     # node-d joins: learner, then voter (4 voters, majority 3)
python -m miniredis.cli_client --port 6383
```
```text
mini-redis> MEMBERS
mini-redis> LEAVE                                # back to 3 voters
```
```text
mini-redis> MULTI                               # on the primary: an atomic two-key transfer (2PC)
mini-redis> SET acct:alice 40
mini-redis> SET acct:bob 160
mini-redis> EXEC
mini-redis> MERKLE                              # this node's Merkle root and last repair
```
Merkle repair demo (debug commands are off by default). Under Raft (the default) the log keeps replicas in sync and `REPAIR` is refused unless the leader has requested a re-sync, so run the demo with the Bully lab mode: `ELECTION_ALGO=bully DEBUG_COMMANDS=1 docker compose up -d`, then on a replica `DEBUG CORRUPT <key> <value>` and `REPAIR` (or the dashboard's **Repair** button). See the sections below for details.

---

### 5. Sharded Mode (Consistent Hashing)

Connect client in sharded mode across the published node ports:

```bash
python -m miniredis.cli_client \
  --shard node-a=127.0.0.1:6380 \
  --shard node-b=127.0.0.1:6381 \
  --shard node-c=127.0.0.1:6382
```

---

### 6. Cluster Teardown

```bash
docker compose down        # stop and remove containers and the network; data volumes are kept
docker compose down -v     # also delete the node volumes (ledgers and saved voter configuration)
```

---

## Manual Multi-Node Startup (Without Docker)

You can also run nodes locally in separate terminal windows. Under Raft (the default) every
node starts as a follower and the nodes elect a leader; `--role primary` only shortens that
node's first election timeout, so it usually wins the first election. Neither `--role` nor
`--primary-address` decides who leads under Raft (`--role replica` still requires
`--primary-address`); under the Bully and Ring lab modes they are bootstrap hints.

### 1. Start Replicas

```bash
# Terminal 1 (Replica 1)
python -m miniredis.server --role replica --port 6381 --grpc-port 7381 --node-id node-b --primary-address 127.0.0.1:7380 --primary-node-id node-a --peer node-a,127.0.0.1:7380,127.0.0.1:6380

# Terminal 2 (Replica 2)
python -m miniredis.server --role replica --port 6382 --grpc-port 7382 --node-id node-c --primary-address 127.0.0.1:7380 --primary-node-id node-a --peer node-a,127.0.0.1:7380,127.0.0.1:6380
```

### 2. Start Primary

```bash
# Terminal 3 (Primary)
python -m miniredis.server --role primary --port 6380 --grpc-port 7380 --node-id node-a --replica-of 127.0.0.1:7381 --replica-of 127.0.0.1:7382 --peer node-b,127.0.0.1:7381,127.0.0.1:6381 --peer node-c,127.0.0.1:7382,127.0.0.1:6382
```

### Configuration files and environment variables

Every flag can also come from a TOML file (`--config path`) or an environment variable named
`MINIREDIS_<KEY>`, where the key is the setting's name in upper case (`--write-mode` → `write_mode` →
`MINIREDIS_WRITE_MODE`). Per setting, the first source that sets it wins:

**CLI flag > `MINIREDIS_<KEY>` environment variable > `--config` TOML file > built-in default**

```bash
python -m miniredis.server --config examples/cluster/node-a.toml                 # whole node from a file
MINIREDIS_WRITE_MODE=async python -m miniredis.server --config examples/cluster/node-a.toml
python -m miniredis.server --config examples/cluster/node-a.toml --port 7390     # the flag wins
```

- [`examples/miniredis.toml`](examples/miniredis.toml) documents every key with its default;
  [`examples/cluster/`](examples/cluster/) is the three-node cluster above as files.
- Keys use the TOML names (`peers`, `seeds`, `replica_of`, `fsync_policy`, `persistence = false` for
  `--no-persistence`). Unknown keys and invalid values (wrong type, a value outside the choices,
  negative latency) stop the node at startup with a message naming the file and key or the variable.
- List settings are replaced, never merged, by a higher source. In environment variables their items
  are separated by **`;`**, because a peer descriptor already contains commas:

  ```bash
  MINIREDIS_PEERS="node-b,127.0.0.1:7381,127.0.0.1:6381;node-c,127.0.0.1:7382,127.0.0.1:6382"
  ```
- Booleans in the environment accept `true/false`, `1/0`, `yes/no`, `on/off`. Other `MINIREDIS_*`
  variables (such as `MINIREDIS_DOCKER_TESTS`) are ignored.

### Lab mode

`lab_mode` (default `true`; `--lab-mode` / `--no-lab-mode`, `MINIREDIS_LAB_MODE`) switches the course
mechanisms that a production-like deployment does not need. With `--no-lab-mode`:

| Mechanism | With `--no-lab-mode` |
|---|---|
| Ricart–Agrawala mutex (`--mutex-algo ricart-agrawala`) | `LOCK`, `UNLOCK`, `FENCED_SET` reply `-ERR command disabled (enable lab_mode)`; the manager is not created. With `--mutex-algo centralized` they keep working. |
| Chandy–Lamport `SNAPSHOT` | disabled; no snapshot manager |
| Cristian time sync | not started; TTL deadlines use the local clock |
| `--clock-skew-ms`, `--simulate-latency-ms`, `--election-algo ring` | a non-default value stops the node at startup |
| Lamport event logs (`lamport_event ...`) | not written (the clocks still tick) |

gRPC calls to a disabled mechanism fail with `FAILED_PRECONDITION`. Every node of a cluster must use
the same setting.

---

## Running Tests

Run the full pytest suite:

```bash
python -m pytest -q
```

## P1 — Repo Hygiene, Tooling and CI

Production-hardening milestones use the `P<n>` prefix (P1, P2, ...) so they never collide with
the feature milestones above.

A fresh clone installs, builds and tests with one command on Windows, Linux and macOS:

```bash
pip install -e ".[dev]"
python -m pytest
```

- **gRPC stubs are generated at install time.** `setup.py` adds a setuptools `build_py` hook that
  runs `grpc_tools.protoc` on every `src/miniredis/**/proto/*.proto`, for editable installs and
  wheels alike. The generated `*_pb2.py` / `*_pb2_grpc.py` files stay out of git. `grpcio-tools`
  is pinned exactly in `[build-system].requires`, and the runtime `grpcio` / `protobuf` floors
  equal that pin (generated code refuses to import under an older runtime).
- **Developer tasks** (no `make` needed): `python scripts/dev.py test|lint|fmt|proto`.
- **Lint and types**: `ruff` (lint + format, line length 110) and `mypy` (`check_untyped_defs`),
  configured in `pyproject.toml`; `pre-commit install` runs ruff and basic file checks on every commit.
- **Timeouts**: every test has a 60 s limit (`pytest-timeout`).
- **CI** (`.github/workflows/ci.yml`): lint; tests on Linux/Windows/macOS × Python 3.11–3.13 with
  coverage; a wheel install check; a Docker image build (`pip install .`, stubs from the build
  hook only) checked by `tests/test_deployment.py -m docker` with `MINIREDIS_DOCKER_TESTS=1`.

See [CONTRIBUTING.md](CONTRIBUTING.md) for the workflow and commit style.

## P3 — Correctness Testing (Chaos, Linearizability, Properties)

```bash
python -m miniredis.testing.chaos --nodes 3 --duration 120 --seed 42 --write-mode quorum
python -m miniredis.testing.linearizability_report artifacts/chaos/<run>/history.jsonl
```

- **Chaos runner** (Docker Desktop or Docker Engine; Windows and Linux): builds `miniredis:chaos`,
  starts a generated `docker-compose.chaos.yml` where every node has its own network and all
  node-to-node gRPC traffic goes through Toxiproxy (one proxy per directed link), runs N recorded
  clients against the primary while a seeded nemesis kills, pauses, restarts, partitions
  (majority/minority, isolate primary) and slows links, then checks the history. Options:
  `--nodes --duration --seed --nemesis kill,pause,partition,isolate-primary,latency,restart
  --write-mode async|quorum --clients --keys --reads primary|any --quorum-error-as fail|unknown`.
  Each run writes `artifacts/chaos/<time>-n<nodes>-<mode>-s<seed>/` (history, fault timeline,
  node logs, `verdict.json` with host and container details) and exits 0 linearizable,
  1 violation, 2 inconclusive, 3 run failed.
- **`--seed` reproduces the fault schedule and the operation mix, not the outcome**: timing,
  elections and the target of `isolate-primary` differ between runs.
- **Stress mode** (`python -m miniredis.testing.chaos.stress --runs 30`): repeats one fault shape, link
  latency and then the primary paused or isolated, with consecutive seeds on up to 8 clusters at once,
  and counts the violations. It is the before/after check for election changes: run the same command on
  both commits. `--reads any` sends GETs to every node (P6 linearizable reads). A violation caused only by a refused quorum write (item (a)) is counted separately.
  Writes `artifacts/stress/<time>/stress.md`; exits 0 when no run is a violation, inconclusive or failed.
- **Checker** (`miniredis.testing.linearizability`): WGL search with memoization over a per-key
  register; unknown results (timeouts) may take effect later or never; a key that exhausts its
  time budget is `inconclusive`, never a pass; a violation is shrunk to the smallest failing window.
- **Property tests** (`tests/property`, Hypothesis): RESP round trips under any chunking, the Store
  against a model with TTLs, ledger replay (also after a torn final record).
- **Known items** (`tests/known_items`): one deterministic test per suspected defect, a confirmed
  one as `xfail(strict=True)`. Results: [docs/chaos/baseline_report.md](docs/chaos/baseline_report.md).

---

## P6 — Linearizable Reads, Leader Redirects and Client Sessions

**Linearizable reads in quorum mode only.** In `async` mode the leader applies a write when
it appends it, before a majority holds it, so a read there (on the leader or a follower) can
see a write that is never committed. Use `quorum` mode (the default) when reads must be
linearizable.

In quorum mode `GET` and `EXISTS` (Raft dissertation §6.4) are served only from a state that
includes every write acknowledged before the read arrived:

- **Lease read** (the leader's fast path): the leader serves at once while its lease has at
  least one heartbeat interval left, its term's NOOP is applied and it has applied its whole
  commit. Safe because no voter grants a vote within the election timeout of acknowledging
  the leader (stickiness) and the lease is shorter than that by a drift margin.
- **ReadIndex** (the leader): it records its commit position, waits until a majority
  acknowledges a heartbeat round sent after the read arrived (reads waiting together share a
  round), then until it has applied that far. It never serves before its term's NOOP is applied.
  `read_consistency = "readindex"` (`--read-consistency readindex`) turns the lease fast path
  off, so reads do not depend on bounded clock drift.
- **Follower read**: the follower asks the leader for a read index (the `ReadIndex` RPC; the
  leader answers from its lease when it holds, otherwise runs a round) and serves once it has
  applied that far. Follower reads are batched (P9): a follower has one ReadIndex request out
  at a time, and the reads that arrive while it is out share the next request, sent when it is
  answered. A read never uses a request sent before it arrived (that one's answer could predate
  a write acknowledged in between). A request not answered within 0.5 s no longer holds reads
  up: they go in the next request as well, and whichever answer comes first serves them.
- **Stale read** (opt-in, per connection): `READMODE STALE <max_ms>` serves `GET`/`EXISTS`
  from the node's own state if it had applied everything its leader had committed, as of a
  message from the leader received at most `max_ms` ago; otherwise
  `-ERR stale read bound exceeded (staleness <n> ms > <max_ms> ms)`. The true staleness is
  that bound plus the message's one-way delay. `READMODE` alone reports the mode and the
  node's current staleness as JSON; `READMODE LINEARIZABLE` switches back.

A read that cannot be confirmed in 2 s, or arrives while no leader is known, is refused with
nothing read: `-TRYAGAIN read not confirmed (<reason>)` or `-TRYAGAIN no leader elected yet`;
the client may retry it. A key locked by a prepared transaction is refused as before
(`-ERR key '<key>' is locked by transaction <txid> ...`), without waiting for the read barrier.

Checked by the read simulator (`python -m miniredis.testing.raft_read_sim --runs 200`: every
read sees every entry committed before it arrived, with applies delayed as on a real node),
by scripted scenarios (a deposed leader's lease, a new leader that has not learned the last
commit, a follower read arriving while its follower's request is out) and by mutation tests
that each break one rule and must be caught: serving before applied reaches the read index
(lease, ReadIndex and follower reads), serving before the NOOP, ReadIndex without its round,
lease reads without stickiness, and a follower read joining the request already out
(`tests/test_raft_read_sim.py`). Latency per read path (`python scripts/bench_reads.py`,
three in-process nodes and the client on one event loop, Windows 11, Python 3.11, 6,000
reads each, `artifacts/bench/reads-20261230-083442.json`; compare the paths, not the absolute
numbers):

| Path | p50 | p99 | mean |
|---|---|---|---|
| Lease read (leader) | 0.24 ms | 1.85 ms | 0.35 ms |
| ReadIndex (leader, `readindex`) | 0.27 ms | 4.68 ms | 0.50 ms |
| Follower read | 1.53 ms | 5.73 ms | 1.78 ms |
| Stale read (`READMODE STALE`) | 0.36 ms | 1.81 ms | 0.42 ms |


### Leader redirects

A Raft node that is not the ready leader answers a command only the leader serves (writes,
`MULTI`/`EXEC`, `FENCED_SET`, `STALENESS`; `GET`/`EXISTS` too with `--no-follower-reads`) with
a redirect instead of `-ERR node is not primary`. Nothing was applied in any of these cases:

| Reply | Meaning |
|---|---|
| `-LEADER <node-id> <host:port>` | Send the command to that leader (its client address) |
| `-TRYAGAIN no leader elected yet` | No leader known (election running, or this node is cut off): retry later |
| `-TRYAGAIN leader not ready yet` | This node was just elected; its term's NOOP is not applied yet: retry shortly |
| `-TRYAGAIN node is shutting down` | This leader is stopping: retry, a new leader follows |

`ROLE` reports `leader_id` and `leader_address`. The smart client and the HTTP gateway follow
`-LEADER` at once (at the address they already use for that node id, if they know one) and
retry `-TRYAGAIN` after a backoff. The CLI follows `-LEADER` and stays connected to the leader;
`--no-redirect` shows the raw reply, and `--node <node-id>=<host:port>` says where a node is
reachable from the client (inside Docker the redirect carries the container's address).
Bully and Ring (lab modes) keep `-ERR node is not primary`.

### Client sessions (exactly-once writes)

A write whose outcome the client does not know (no reply, or `-ERR write outcome unknown`) may
still be committed, so re-sending it as a plain write could apply it twice. With a session
(Raft dissertation §6.3) the client retries it with the same request id and the cluster applies
it at most once:

```text
SESSION OPEN                         -> "<term>.<seq>"   the client id: its log entry's position
REQ <client-id> <seq> <ack> SET k v  -> the reply of SET k v
```

`SESSION OPEN` goes through the log, so every node knows the session. Each `REQ` is one log entry
carrying the client id, `seq`, `ack` (every reply up to it was received) and the wrapped `SET`,
`DEL` or `EXPIRE` (key and value in base64: any bytes). Every node applies it to the same session
table: a new `seq` applies the write and caches its reply; a `seq` already applied returns the
cached reply, byte for byte, and applies nothing. The table is replicated state: it survives
failover and restart, and snapshots, checkpoints and Merkle repairs carry it.

| Reply | Meaning |
|---|---|
| `-ERR session expired` | Unknown or expired session: nothing applied. A session never opens implicitly |
| `-ERR request already applied, reply discarded` | `seq` at or below the acknowledged one, or its reply was evicted |
| `-ERR REQ supports SET, DEL and EXPIRE only` | Anything else inside `REQ` (`GET`, `MULTI`, `FENCED_SET`, ...) |
| `-ERR sessions require the Raft log` | Bully and Ring (lab modes) have no sessions |

Limits: a session expires after 1 hour without requests, at most 10,000 sessions (opening one
more evicts the least recently active) and 64 cached replies per session. Expiry uses the log's
own clock (the largest leader timestamp applied), so every node expires the same sessions at the
same entry; a leader whose clock runs ahead can expire sessions early, which only refuses later
requests. The smart client and the HTTP gateway open a session first and retry an
unknown-outcome `SET`/`DEL`/`EXPIRE` with its `seq`; `-ERR session expired` after an unknown
outcome is raised as `UncertainWriteError` (the old session cannot tell whether the write was
applied). They keep at most 64 `seq`s of a session outstanding (a newer write queues), so the
server never evicts a reply they may still retry. Every `REQ` is a log entry, a `DEL` or `EXPIRE`
of a missing key included (P9: its `:0` comes from the entry's apply, as on every node). Out of scope for now: `MULTI`/`EXEC` (an unknown transaction outcome is still raised,
not retried) and `FENCED_SET` (a lab-mode lock write, retried by its lock holder with a new token).

**Use sessions for safe retries.** Many writes are in flight on a leader at once (P9), and a
step-down or a crash answers every one of them `-ERR write outcome unknown (...)` (or drops the
connection): each may or may not have been committed. Only a client in a session can retry such a
write without the risk of applying it twice; the smart client and the HTTP gateway do so
automatically. A client without a session must not retry it blindly. A planned stop first drains:
the leader refuses new writes (`-TRYAGAIN node is shutting down`) and gives the writes in flight up
to `--shutdown-drain-ms` (default 1500; 0 steps down at once) to commit and be answered before it
steps down, so only those still in flight after that are outcome unknown.

**Admission control (overload).** A Raft leader refuses a new write with `-TRYAGAIN server busy,
too many writes in flight` (nothing appended) while `--max-writes-in-flight` writes (default 512;
0 turns the bound off) are appended and not answered yet. Reads and 2PC decisions are never
refused. The smart client and the HTTP gateway retry it at the same leader after an exponential
backoff with jitter (a random 50-100% of `min(backoff * 2**(n-1), 2 s)`), never at once, so a
flood of refusals does not turn into a retry storm. Without a bound, offered load past the write
ceiling queues without limit: on the benchmark machine (P9) the leader's event loop fell so far
behind that it lost leadership again and again, and almost no write was answered within 1 s.

Sizing the bound (Little's law: writes in flight = throughput x time in flight): choose the
queueing delay a write may add at the ceiling, and set the bound to **write ceiling x that
delay**. On the P9 benchmark machine (about 2,900 writes/s) 512 is about 175 ms, which kept
goodput within 1 s at 2,200-2,900 writes/s past the ceiling; 1,024 (about 350 ms) let latency
and connection errors grow and answered fewer writes within 1 s. Measure the ceiling on your own
machine (`scripts/bench_throughput.py sweep`) and scale the bound with it: a leader twice as
fast can take twice the bound for the same delay. A bound below the writes normally in flight
under peak load (about 30-80 here) refuses writes that would have been served; short stalls
(a GC pause, a slow fsync) can still refuse a few writes just below the ceiling (0-2% at
2,600 writes/s here).

**GC pauses with a large keyspace.** A full (gen-2) collection walks every object the GC
tracks. The Merkle tree kept a set of keys per bucket, and a set is always tracked, so with 1M
keys a full collection paused the event loop for 55-124 ms (`python scripts/bench_gc.py`; more
when a snapshot capture's objects are alive too). The buckets are now dicts of key -> None,
which CPython does not track: 13-17 ms without anything else (Python 3.11; 3.12: 15-20 ms). On
top of that, after loading its state (startup recovery, or a snapshot install on a follower) a
server process moves every live object into the GC's permanent generation (`gc.freeze()`),
which collections skip: 6-7 ms at 1M keys, the same for a store that grew to 1M keys after
startup, and all GC time over 20 s of writes is 16 ms (it was 149-309 ms with neither). Startup
also runs one full collection first (6-8 ms at 1M keys, before anything is served; 40-68 ms
with sets); a snapshot install only freezes, so its garbage cycles, if
any, are never collected (bounded by one install). `--no-gc-freeze` turns it off. Only the
server process freezes, not nodes started in-process (tests), because freezing is process-wide.

**Security note:** client ids are log positions, so they are guessable. Until sessions are
bound to authenticated clients (P13), a client that guesses another's id and `seq` can read that
request's cached reply or exhaust its session.

Checked by the session simulator (`python -m miniredis.testing.raft_session_sim --runs 200`:
clients retry unknown outcomes across faults and failovers; no node applies a request twice and a
duplicate gets its first reply), a scripted failover retry, and the mutation that keeps the
dedup table only on the leader (caught as a double apply), plus cluster tests
(`tests/test_sessions.py`): exactly once across a failover with non-UTF-8 and CRLF bytes, a
leader clock 2 h ahead, eviction, restart, snapshot and Merkle repair.

---

## FA-2: Latency Benchmark, Lamport Timeline, and Clock Sync

### M21: Simulated Replication Latency

`miniredis-server` accepts:

```bash
--simulate-latency-ms 50
```

The value is a per-replication-RPC artificial one-way delay. It is applied inside the real gRPC replication path, so both async fire-and-forget replication and quorum acknowledgement collection include the delay in their timeout and latency behavior. The default is `0`.

Run the write benchmark against a running node:

```bash
python -m miniredis.benchmark --host 127.0.0.1 --port 6380 --mode async --operations 100 --value-size 32 --key-prefix fa2-async --seed 7 --output async-results.json
python -m miniredis.benchmark --host 127.0.0.1 --port 6380 --mode quorum --operations 100 --value-size 32 --key-prefix fa2-quorum --seed 7 --output quorum-results.json
```

The JSON and table report attempted, successful, and failed writes; elapsed time; throughput; mean, p50, and p99 latency; and optional post-failover verification counts.

#### Async vs quorum write paths

**`quorum` is the default** (`--write-mode`, `MINIREDIS_WRITE_MODE`, `write_mode`; the
Compose file's `WRITE_MODE`). Under Raft (the default election) both modes replicate through
the Raft log:

- **`quorum`:** the leader appends the entry to its log and sends it in AppendEntries; it
  applies the entry once a majority has it durably (the entry is committed) and replies
  `+OK` after its own fsync. When it cannot commit in time it replies
  `-ERR quorum not reached, write not applied` only when that is provable (the entry was
  never sent to any peer and the leader, still leading its term, dropped it before
  replying); otherwise `-ERR write outcome unknown (...)`, because the entry may still
  commit. An entry counts as sent once its request is handed to the link, whatever
  happens to it after (timeout, error, cancellation), unless the link refused it or it is
  withdrawn while still queued, before the link starts sending it; a leader that steps down drops
  nothing, and outside AppendEntries a node truncates its log only as the leader of the
  entry's term; anything else, or an AppendEntries conflict at or below the commit
  (divergent committed histories), halts it: `-ERR node halted: log safety check failed`. Clients must not
  resend an outcome-unknown write: the smart client raises `UncertainWriteError`, and the
  gateway answers 504 with outcome `unknown`.
- **`async`:** the leader applies the entry when it appends it and replies after its own
  durable append, without waiting for followers; followers apply it at commit. If a new
  leader truncates entries the old leader had applied, the old leader re-syncs by snapshot.
  Acknowledged writes can be lost on failover (item (e)). A write is visible to reads from
  the moment it is applied, before the ledger's writer thread has written it: an
  *unacknowledged* write that a reader saw can be lost on a process crash, not only on
  an OS crash (see the read-before-durable window below).

The rest of this section describes the P4 replicator, which Bully and Ring (lab modes) still use.

Each replica is fed by one ordered link that sends one write at a time (see M17), so a replica can absorb at most about one write per round trip (plus `--simulate-latency-ms`).

**`async` mode — flow control.** The primary enqueues the write on every replica link, applies it, and acknowledges the client without waiting for replicas. If a *healthy* replica's link then holds more than **64** queued writes, the write waits for that link to drain below 64, for at most the write timeout (`write_timeout_seconds`, 2 s). The wait happens inside the primary's commit lock, so it throttles all writes on that primary to the speed of its slowest healthy replica.
- On timeout the write is **not** rejected: it was already queued, so it is applied, acknowledged and still delivered later. Under sustained overload the backlog can therefore keep growing (by at most one write per timeout period); at 10,000 queued writes a link refuses new entries and that replica later repairs the gap by re-sync.
- A link whose last send failed (dead or partitioned replica) is never waited on, so an unreachable replica does not slow the primary.

**`quorum` mode — failed writes.** A write needs acknowledgements from a majority. As soon as a majority has acknowledged, the client gets `+OK` and the remaining sends keep running in the background (they are not cancelled, so slower replicas still receive the write in order). If a majority becomes impossible, the client gets `-ERR quorum not reached, write not applied` and the primary's store is unchanged, but first every send already in flight is allowed to finish or reach the write timeout — a cancelled send could still have been applied by a replica. The sequence number is given back only if every replica definitely rejected the write (explicit rejection, or the connection was never established); if any replica applied it or its outcome is unknown (timeout), the number stays used so it can never be reused for a different write. This wait also runs inside the commit lock: during a partition where replicas time out rather than refuse, each failed write holds the primary for up to the write timeout.

**`async` mode can lose acknowledged writes.** The client is acknowledged before any replica has the write. If the primary dies before its links deliver it, the write is gone: with `--simulate-latency-ms 500`, a `SET` acknowledged with `+OK` and the primary stopped immediately afterwards is missing (`GET` → nil) on the newly elected primary. Use `quorum` mode when an acknowledged write must survive a primary failure.

### M13: Lamport Logical Clocks

Replication, heartbeat, election, coordinator, and time-sync gRPC messages carry Lamport timestamps. Each node logs structured lines containing `lamport_event`.

Merge logs from three nodes into a deterministic presentation timeline:

```bash
python -m miniredis.timeline nodeA.log nodeB.log nodeC.log
```

Rows are ordered by Lamport timestamp, then node id as a display-only tie breaker. Equal timestamps do not imply a causal relationship.

### M14: Cristian Clock Synchronization and TTL

`miniredis-server` accepts:

```bash
--clock-skew-ms -250
```

The skew changes only the node's simulated wall clock, not the OS clock. Replicas use the gRPC `TimeService` on the primary to estimate offset and RTT using Cristian's algorithm. TTL-bearing writes replicate a common absolute expiry deadline, so replicas do not restart a fresh TTL when the replication message arrives.

Example local replica with skew:

```bash
python -m miniredis.server --role replica --port 6381 --grpc-port 7381 --node-id node-b --primary-address 127.0.0.1:7380 --primary-node-id node-a --peer node-a,127.0.0.1:7380,127.0.0.1:6380 --clock-skew-ms 500
```

Cristian synchronization is an estimate. Network delay, jitter, and primary changes can make the offset stale; replicas mark failed sync attempts as unsynchronized rather than pretending the estimate is perfect.

---

## M15 — Replica Staleness and Divergence Detection

### What Replication Progress Means

Every mini-redis node maintains a `ReplicationProgress` tracker that records:

- **Node ID and Role** — whether the node is currently `primary` or `replica`.
- **Election Epoch** — the leadership epoch under which the current sequence counter is valid. Sequence numbers across different epochs are not directly comparable.
- **Last Applied Sequence** — the highest *contiguous* sequence number that has been successfully applied to the local store. A sequence is "applied" only when the store mutation succeeds; queued or received-but-rejected sequences are not counted.
- **History Fingerprint** — a rolling SHA-256 digest over all applied write operations (epoch, sequence, op type, key, value, TTL/deadline). Identical operation histories produce identical fingerprints.
- **Gap Information** — whether a sequence gap or rejected replication message was ever detected, and which sequence numbers were expected vs. observed.

A **sequence gap** is permanent once detected. It is never automatically cleared by reconnection or network healing. Only an explicit node replacement with a verified consistent snapshot can clear a gap.

### Election Epoch and Applied Sequence Semantics

An election epoch is monotonically increasing. Under Raft (the default) the epoch is the Raft **term**: 1, 2, 3, …, persisted with the node's vote and never derived from a clock. The Bully and Ring comparison modes (lab_mode) give each new primary `max(previous + 1, time_ns())` instead. Epoch `0` means "this process has not learned any leadership yet" (fresh node). When a new epoch starts, the per-epoch sequence counter resets to 0. The history fingerprint is **not** reset — it accumulates across epoch transitions so divergence can be detected even when two nodes both start a new epoch at sequence 0.

### History Fingerprint Purpose and Limitations

The fingerprint is a hash chain: each applied write computes `sha256(previous_digest || canonical_write)`. Because the whole history is summarized by the hex digest, a rejoining replica can adopt the leader's digest from a snapshot and keep producing identical digests for subsequent writes.

The fingerprint detects the **DIVERGENT_HISTORY** condition: two nodes that have the same epoch and same sequence number, but applied different writes along the way. This can happen after a split-brain scenario where writes were made on an isolated minority node that later reconnected.

**Limitations:**
- The fingerprint is a diagnostic tool, not a consensus or durability guarantee.
- It does not provide Byzantine fault tolerance.
- Two nodes that have genuinely identical write histories produce identical fingerprints, but the converse is not guaranteed for all possible hash collisions (SHA-256 collision resistance is assumed sufficient for distributed diagnostics).
- The Lamport timestamp is intentionally excluded from the fingerprint because it differs per node for the same write.

### The `STALENESS` Command

Run on the **primary node** to get a cluster-wide replication consistency report:

```text
STALENESS
```

The command takes no arguments. It queries every configured replica via a `GetProgress` gRPC RPC, compares each replica's progress against the primary's current snapshot, and returns a JSON bulk-string report.

**Example response:**

```json
{
  "primary_node_id": "node-a",
  "primary_epoch": 3,
  "primary_last_applied_sequence": 5,
  "nodes": [
    {
      "node_id": "node-a",
      "role": "primary",
      "epoch": 3,
      "last_applied_sequence": 5,
      "history_digest": "3b4c5d...",
      "status": "LOCAL_PRIMARY",
      "lag": 0
    },
    {
      "node_id": "node-b",
      "role": "replica",
      "epoch": 3,
      "last_applied_sequence": 5,
      "history_digest": "3b4c5d...",
      "status": "IN_SYNC",
      "lag": 0,
      "message": "Replica is fully synchronised."
    },
    {
      "node_id": "127.0.0.1:7382",
      "status": "UNREACHABLE",
      "message": "GetProgress RPC failed or timed out"
    }
  ]
}
```

### Status Values

| Status | Meaning |
|---|---|
| `LOCAL_PRIMARY` | This entry is the primary node itself. |
| `IN_SYNC` | Same epoch, same contiguous applied sequence, no gap, matching fingerprints. |
| `LAGGING` | Same epoch, replica is behind the primary by `lag` writes; no evidence of divergence. |
| `STALE_EPOCH` | Replica's epoch is older than the primary's. Sequences are not comparable across epochs. |
| `FUTURE_EPOCH` | Replica reports a newer epoch than the queried node — the queried node may not be the current leader. |
| `DIVERGENT_GAP` | A sequence gap has been detected on the replica; consistency cannot be assumed. |
| `DIVERGENT_HISTORY` | Same epoch and sequence, but the history fingerprints differ — writes diverged. |
| `UNREACHABLE` | The `GetProgress` RPC failed or timed out. |
| `STALE_VIEW` | The primary epoch changed while collecting responses; the report may be incoherent. |

### Protobuf Regeneration

Generated stubs are **not** committed. `pip install -e .` generates them automatically (P1 build
hook). After editing a `.proto` file, regenerate them from the repository root (PowerShell or bash):

```powershell
python scripts/gen_proto.py      # or: python scripts/dev.py proto
```

The script compiles every `.proto` under `src/miniredis/**/proto/`. `grpcio-tools` is part of the
`dev` extra (`pip install -e ".[dev]"`) and of the build requirements.

### Unit and Integration Test Commands

Run M15 tests:

```powershell
python -m pytest -q tests/test_progress.py tests/test_staleness.py
```

Run M16 & M18 mutual exclusion and ring election tests:

```powershell
python -m pytest -q tests/test_mutex.py tests/test_mutex_integration.py tests/test_ring_election.py tests/test_election_comparison.py
```

Run replication and election regressions:

```powershell
python -m pytest -q tests/test_replication.py tests/test_election.py
```

Run safe failover / rejoin regressions (in-process three-node clusters on dynamic ports):

```powershell
python -m pytest -q tests/test_leader_recovery.py tests/test_rejoin.py
```

Run the Docker failover-and-rejoin integration test (opt-in; builds images in a throwaway Compose project):

```powershell
$env:MINIREDIS_DOCKER_TESTS = "1"; python -m pytest -v tests/test_docker_failover.py
```

Run the full suite:

```powershell
python -m pytest -q
```

Expected results:
- `test_progress.py` — 44 tests covering the `ReplicationProgress` tracker.
- `test_staleness.py` — 19 tests covering classification, RPC, and the `STALENESS` command.
- `test_mutex.py` & `test_mutex_integration.py` — 22 tests covering mutual exclusion and fencing tokens.
- `test_ring_election.py` & `test_election_comparison.py` — 6 tests covering ring election and algorithm comparison.
- `test_deployment.py` — 5 tests validating Docker and Terraform deployment configurations.
- `test_leader_recovery.py` — 32 tests covering safe bootstrap, failover, old-primary rejoin (Raft, Bully and Ring, async and quorum), epoch fencing, symmetric and asymmetric partitions, replica repair (gap, stalled lag, divergent digest), write bursts and concurrent startup.
- `test_docker_failover.py` — 3 opt-in Docker tests, Raft, Bully and Ring (skipped unless `MINIREDIS_DOCKER_TESTS=1`).
- Full suite — **1814 passed, 4 skipped, 13 xfailed** (known items, see [docs/chaos/baseline_report.md](docs/chaos/baseline_report.md); all async tests share one session event loop, see `tests/conftest.py`).

### Three-Node Demonstration

#### 1. Start Three Nodes

Open three PowerShell terminals in the repository root.

> **Which node leads.** node-b and node-c know each other and are a majority, so if
> node-a starts more than about a second after them they elect one of themselves (Raft:
> whichever times out first). That is fine: the CLI below talks to node-a, which answers
> a write with `-LEADER <node-id> <host:port>`, and the CLI follows it to the leader
> (`--no-redirect` shows the raw reply). `ROLE` on any node names the leader
> (`leader_id`, `leader_address`).

**Terminal 1 — Replica B (start before primary):**
```powershell
python -m miniredis.server --role replica --port 6381 --grpc-port 7381 --node-id node-b --primary-address 127.0.0.1:7380 --primary-node-id node-a --peer node-a,127.0.0.1:7380,127.0.0.1:6380 --peer node-c,127.0.0.1:7382,127.0.0.1:6382
```

**Terminal 2 — Replica C:**
```powershell
python -m miniredis.server --role replica --port 6382 --grpc-port 7382 --node-id node-c --primary-address 127.0.0.1:7380 --primary-node-id node-a --peer node-a,127.0.0.1:7380,127.0.0.1:6380 --peer node-b,127.0.0.1:7381,127.0.0.1:6381
```

**Terminal 3 — Primary A:**
```powershell
python -m miniredis.server --role primary --port 6380 --grpc-port 7380 --node-id node-a --replica-of 127.0.0.1:7381 --replica-of 127.0.0.1:7382 --peer node-b,127.0.0.1:7381,127.0.0.1:6381 --peer node-c,127.0.0.1:7382,127.0.0.1:6382
```

#### 2. Perform Writes and Inspect Staleness

**Terminal 4 — CLI:**
```powershell
python -m miniredis.cli_client --port 6380
```

```text
mini-redis> SET k1 v1
-> redirected to leader node-b at 127.0.0.1:6381
OK
mini-redis> SET k2 v2
OK
mini-redis> SET k3 v3
OK
mini-redis> STALENESS
```

**Expected output (all nodes synchronised):**
```json
{
  "primary_node_id": "node-b",
  "primary_epoch": ...,
  "primary_last_applied_sequence": 4,
  "nodes": [
    { "node_id": "node-b", "status": "LOCAL_PRIMARY", "lag": 0 },
    { "node_id": "node-a", "status": "IN_SYNC", "lag": 0 },
    { "node_id": "node-c", "status": "IN_SYNC", "lag": 0 }
  ]
}
```

(The leader's log entries of its term: its NOOP, then the three writes. Here node-b won;
if node-c won, read node-b for node-c below.)

#### 3. Simulate Replica Isolation

Stop Replica C (Ctrl+C in Terminal 2; if node-c is the leader, stop node-b in Terminal 1
instead). Perform more writes:

```text
mini-redis> SET k4 v4
OK
mini-redis> SET k5 v5
OK
mini-redis> STALENESS
```

**Expected output:**
```json
{
  "primary_node_id": "node-b",
  "primary_last_applied_sequence": 6,
  "nodes": [
    { "node_id": "node-b", "status": "LOCAL_PRIMARY", "lag": 0 },
    { "node_id": "node-a", "status": "IN_SYNC", "lag": 0 },
    { "node_id": "127.0.0.1:7382", "status": "UNREACHABLE", "message": "GetProgress RPC failed or timed out" }
  ]
}
```

Replica C is `UNREACHABLE` — it does not prevent the report from being generated for node-a.

#### 4. Restart Replica C and Heal

Restart Replica C (Terminal 2 with the same command). It will reconnect. Run `STALENESS` again.

The restarted node-c first discovers the current leader and pulls a snapshot (see [Safe Restart and Leader Recovery](#safe-restart-and-leader-recovery)), so it normally reports `IN_SYNC` within a second or two. While it is still catching up — or if snapshot transfer is failing — `STALENESS` reports its real progress, for example `LAGGING` or `DIVERGENT_GAP` as below; it is never reported `IN_SYNC` before its epoch, sequence and digest match the primary.

```text
mini-redis> STALENESS
```

If node-c restarted cleanly and missed sequences were not replicated (gap):
```json
{
  "nodes": [
    { "node_id": "node-b", "status": "LOCAL_PRIMARY" },
    { "node_id": "node-a", "status": "IN_SYNC", "lag": 0 },
    { "node_id": "node-c", "status": "LAGGING", "lag": 2 }
  ]
}
```

If the replication gap is explicitly detected by the replica (non-contiguous sequence arrives):
```json
{
  "nodes": [
    { "node_id": "node-c", "status": "DIVERGENT_GAP",
      "gap_expected_sequence": 4, "gap_observed_sequence": 4 }
  ]
}
```

### What M15 Does Not Do

- **No repair by M15 itself** — M15 only reports inconsistencies. Under Raft (the default) the leader's AppendEntries repair a follower's log, and a follower re-synchronizes from a snapshot only when the leader requests one (it no longer holds the entries the follower lacks). Under Bully and Ring the leadership reconciler repairs (see [Safe Restart and Leader Recovery](#safe-restart-and-leader-recovery)): a replica that detects a gap, a divergent digest or stalled lag re-synchronizes from a snapshot of the confirmed primary. Network reconnection alone still never clears a gap — only adopting the leader's snapshot does.
- **No log replay** — missed writes are not replayed one by one; the replica adopts the leader's full state, sequence and digest.
- **No Byzantine fault tolerance** — The history fingerprint is a diagnostic tool, not a cryptographic proof of data integrity.

---

## M16 — Distributed Mutual Exclusion

M16 introduces distributed lock management with fencing tokens to prevent split-brain writes and race conditions across distributed clients.

### Algorithms Supported

`miniredis-server` accepts:

```bash
--mutex-algo ricart-agrawala  # Default: fully distributed Ricart-Agrawala
--mutex-algo centralized      # Baseline: primary-coordinated lock manager
```

1. **Ricart-Agrawala (`ricart-agrawala`)**:
   - Fully distributed, permission-based mutual exclusion algorithm.
   - Uses Lamport logical clocks to totally order lock requests: `(timestamp, node_id)`.
   - Node requests a lock by broadcasting `LockRequest` via gRPC to all cluster peers.
   - Peers reply immediately if not requesting or holding the lock, or if their own request has a higher `(timestamp, node_id)` tuple. Otherwise, replies are deferred until release.
   - The critical section is entered once replies/grants are collected from all peers.
   - Message complexity: $2(N - 1)$ messages per critical section entry.

2. **Centralized Baseline (`centralized`)**:
   - Primary acts as coordinator for lock grants and queue management.
   - Replicas forward lock requests to the primary via gRPC.
   - Integrates with leader election: when a new primary is elected, lock ownership and state adapt dynamically.

### Fencing Tokens

To safeguard against stale clients operating past lease expiration or partitioned leaders:
- Each granted lock issues a monotonically increasing **fencing token** `(epoch, sequence)`.
- Key-value mutations validate the fencing token via the watermark mechanism.
- Stale or lower token writes are rejected with an error.

### Redis Client Commands

- `LOCK <resource_id>`: Acquire exclusive lock for `resource_id`. Returns the assigned fencing token string.
- `UNLOCK <resource_id> [token]`: Release the lock held by the caller. Returns `+OK`.
- `FENCED_SET <key> <value> <token> [EX seconds]`: Atomic set operation guarded by a fencing token. If the provided token is older than the storage watermark, the write is rejected.

```text
mini-redis> LOCK res:accounts
"0:1"
mini-redis> FENCED_SET acc:100 "active" "0:1"
OK
mini-redis> UNLOCK res:accounts 0:1
OK
```

---

## P4 — Raft Leader Election (default)

Leaders are elected with Raft ([raft_core.py](src/miniredis/election/raft_core.py), a pure state machine; [raft.py](src/miniredis/election/raft.py) drives it). Replication still uses the existing replicator; Raft log replication is P5.

- **Terms and votes.** Each node keeps `(term, voted_for)` in `raft_state.json` in its data dir, written and fsynced before any reply that depends on it. A node votes once per term. Terms only count up (from the highest stored epoch at startup); the wall clock is never read.
- **Pre-vote.** A node first asks whether a majority *would* vote for it; only then does it start a real election in the next term. An isolated node never inflates the term.
- **Voting rule.** A voter refuses a candidate whose last applied write (term, sequence) is older than its own, so a node that missed a quorum-acknowledged write cannot win (this fixes item (p)).
- **Leader lease.** The write gate checks the lease synchronously: a leader accepts writes only within `L` of the send time of its latest heartbeat round a majority acknowledged. A write that finds the lease ended steps the leader down at that point, before anything is applied, and is refused with `-ERR node is not primary` like on any non-leader (`minority partition` is a Bully/Ring reply). A node that acknowledged it votes for no one for `T_min` (*stickiness*), so a cut-off leader stops writing before anyone else can be elected.
- **Term rule.** Every replica-side request (writes, heartbeats, snapshot sync, Merkle repair) carries the sender's term: a lower term is refused, a higher one is adopted, persisted, and makes a leader step down.
- **History check.** A new leader's first write names the log position it continues; a replica elsewhere refuses it and re-syncs. A replica only moves back past its last write to the leader it accepted for a newer term.
- **Primary bias.** The configured `--role primary` node times out first (0.3–0.6 s), so it usually leads a fresh cluster; nothing depends on it.

| Setting | Default | Rule |
|---|---|---|
| `raft_heartbeat_ms` (H) | 150 | H ≤ L/5 |
| `raft_election_timeout_ms` (T_min) | 1500 | timeouts drawn from [T_min, 2·T_min] |
| `raft_drift_margin_ms` | 500 | 0 < margin < T_min; lease L = T_min − margin = 1000 ms |
| `raft_first_election_timeout_ms` | unset (20–40% of T_min) | the `--role primary` node's first timeout, drawn from [x, 2x]; > 0 |

The rules are checked when the config loads. Evidence: [test_raft.py](tests/test_raft.py), [test_raft_history.py](tests/test_raft_history.py), [test_raft_lease.py](tests/test_raft_lease.py), and 1,000 seeded simulations with crashes, restarts, partitions and leader stalls ([test_raft_sim.py](tests/test_raft_sim.py); `python -m miniredis.testing.raft_sim --runs 1000`).

**Failover time** (3-node in-process cluster, quorum mode, primary stopped → first write accepted by a new leader, median of 10, [bench_failover.py](scripts/bench_failover.py)): Raft **1.86 s**, Bully 3.75 s (before P4).

**Restarts need a data dir.** A Raft node started with `--no-persistence` keeps its term and vote in memory only; restarting it can make it vote twice in a term. Use persistence (the default) for any node that may restart.

## M18 — Ring-Based Leader Election (lab mode)

M18 implements ring-based distributed leader election (Chang-Roberts / token-ring style) alongside election performance metrics and comparison against Bully election. Bully and Ring are comparison modes: they need `lab_mode` and choose leaders by node id, not by data.

### Algorithm Selection

`miniredis-server` accepts:

```bash
--election-algo raft   # Default: Raft (P4)
--election-algo bully  # Lab mode: Bully election (Garcia-Molina)
--election-algo ring   # Lab mode, M18: Ring-based election
```

### How Ring Election Works

1. **Logical Ring Topology**:
   - Nodes are arranged in a deterministic circular ring ordered by node identifiers.
   - Successor and predecessor links are computed dynamically from cluster peer configurations.

2. **Election Process**:
   - When a node detects failure of the primary, it creates an election message `(epoch, candidate_list)` containing its own identifier and forwards it to its immediate successor in the ring.
   - If an immediate successor is unreachable or declared dead, the message skips over it to the next reachable successor in the ring.
   - Each receiving node appends its identifier to the candidate list and forwards the message along the ring.
   - When the election message completes a traversal of the ring back to the initiator (or collects a majority of reachable cluster votes), the candidate with the highest identifier is declared the new leader.
   - A coordinator message is circulated around the ring announcing the new primary.

3. **Fault Tolerance**:
   - Successor skip routing ensures elections succeed even in the presence of node crashes or network partitions.
   - Requires majority quorum before confirming leadership to prevent split-brain.

### Algorithm Comparison & Metrics

Both algorithms collect real-time diagnostic metrics via `ElectionMetrics`:
- `total_messages`: Count of all election-related RPC messages sent.
- `candidate_messages`: Number of election query/forwarding messages.
- `coordinator_messages`: Number of coordinator announcement messages.
- `election_duration_ms`: Wall-clock latency required to resolve leader failover.

| Property | Bully Election (`--election-algo bully`) | Ring Election (`--election-algo ring`) |
|---|---|---|
| **Message Complexity (Best Case)** | $O(N)$ when highest node initiates | $O(N)$ |
| **Message Complexity (Worst Case)** | $O(N^2)$ when lowest node initiates | $O(N)$ (typically $2N$ messages including coordinator announcement) |
| **Turnaround Time** | Fast when highest node initiates (immediate) | Proportional to ring length ($N$ hops) |
| **Topology Requirement** | Full mesh connectivity between nodes | Circular ring overlay with skip links for fault tolerance |

---

## M22 — Docker Compose Deployment

M22 packages `mini-redis` into a container image and runs a 3-node cluster using Docker Compose.

### Image Build & Stubs

The [`Dockerfile`](Dockerfile) builds a container image using `python:3.11-slim`:
- Installs `grpcio` and `grpcio-tools`.
- Copies source files and compiles all `.proto` files (`election.proto`, `health.proto`, `mutex.proto`, `replication.proto`, `time.proto`) inside the image build.
- Installs `mini-redis` package.
- Sets entrypoint to `python -m miniredis.server`.

### Cluster Architecture

The Compose setup (`docker-compose.yml`) configures:
- **`node-a`**: `port 6380`, `grpc-port 6381`. Its `--role primary` only shortens its first Raft election timeout, so it usually leads a fresh cluster; under the Bully and Ring lab modes it is a bootstrap hint — see [Safe Restart and Leader Recovery](#safe-restart-and-leader-recovery).
- **`node-b`**: Replica (`port 6380`, `grpc-port 6381`, mapped to host port `6381`).
- **`node-c`**: Replica (`port 6380`, `grpc-port 6381`, mapped to host port `6382`).
- **Network**: Private Docker bridge network `miniredis-net`. Inter-node gRPC and health traffic uses container hostnames (`node-a`, `node-b`, `node-c`).
- **Healthchecks**: Periodically checks socket connectivity with Redis `PING`.

> [!NOTE]
> Each node's M20 ledger lives on its own named volume, so data survives container recreation; `docker compose down -v` deletes it.

### Quick Start & Validation Commands

1. **Configure environment (optional)**:
   ```bash
   cp .env.example .env
   ```

2. **Build and launch cluster**:
   ```bash
   docker compose up --build -d
   ```

3. **Verify running containers and health status**:
   ```bash
   docker compose ps
   ```

4. **Perform writes on the primary (usually `node-a` on port 6380; `ROLE` tells you)**:
   ```bash
   python -m miniredis.cli_client --port 6380
   mini-redis> SET alpha 100
   +OK
   mini-redis> GET alpha
   "100"
   mini-redis> STALENESS
   # Returns cluster staleness report showing all nodes IN_SYNC
   ```

5. **Verify replication on replicas (`node-b` on port 6381, `node-c` on port 6382)**:
   ```bash
   python -m miniredis.cli_client --port 6381
   mini-redis> GET alpha
   "100"
   ```

6. **Test failover by stopping the primary**:
   ```bash
   docker compose stop node-a
   ```
   - `node-b` and `node-c` stop receiving the leader's heartbeats and start an election (Raft: pre-vote, then a vote in the next term).
   - The winner (Raft: whichever survivor times out first, either `node-b` or `node-c`; Bully: `node-c`, the highest id) becomes primary and accepts writes once its first log entry of the new term is committed.
   - A minority side still refuses writes: if another node fails leaving one node alone (1 of 3), it has no lease and no quorum.

7. **Restart the old primary**:
   ```bash
   docker compose start node-a
   ```
   `node-a` replays its ledger, learns the newer term from the leader, rejoins as a follower and catches up through AppendEntries (Bully and Ring: it follows the newer leader and pulls a snapshot); it refuses writes. Check from the current primary (only the primary answers `STALENESS`; here `node-c`, port 6381 if `node-b` won):
   ```bash
   python -m miniredis.cli_client --port 6382
   mini-redis> STALENESS
   # the other two nodes: IN_SYNC with the leader
   ```

8. **Automated check of steps 2–7** (bounded polling, no fixed sleeps):
   ```bash
   python scripts/verify_failover_recovery.py                     # raft, bully and ring, throwaway projects
   python scripts/verify_failover_recovery.py --algorithms ring --keep
   ```
   Each algorithm runs in its own new Compose project (`mrverify-<algo>-<random>`) with its own container names, network, free host ports and images, so a running cluster is never touched; afterwards only that project's resources are removed. It samples all nodes during failover and rejoin and fails if two ever answer as primary, and prints container state, `STALENESS` and recent logs on any timeout. Running against the existing cluster requires the explicit `--use-existing-cluster` flag (it stops and starts `node-a`). The same check runs as an opt-in test: `MINIREDIS_DOCKER_TESTS=1 python -m pytest tests/test_docker_failover.py -v`.

9. **Tear down cluster**:
   ```bash
   docker compose down -v
   ```

### Safe Restart and Leader Recovery

> Under Raft (the default) leadership works as described in [P4 — Raft Leader Election](#p4--raft-leader-election-default): no survey or bootstrap step, a persisted term and vote, and a lease instead of the majority monitor. The rest of this section describes the Bully and Ring lab modes.

Nodes keep data, epoch and replication progress in memory only, so a restarted process knows nothing about the cluster. `--role` is therefore a **bootstrap hint**, not an instruction:

1. Every node starts *joining*: role `replica`, epoch `0`, writes refused (`PING`/`GET` work, so health checks pass).
2. It asks every peer for its progress (`GetProgress`: role, epoch, sequence, digest, followed leader).
3. **Established cluster** (any reachable peer reports epoch >= 1): it follows the *confirmed* leader — a peer that itself reports `role=primary` in the newest epoch — adopts that epoch and pulls a `SyncSnapshot` (keys, TTL deadlines, fencing watermarks, sequence, digest). Replicas naming a leader is not enough: after a fast restart they may still name the restarted node.
4. **Brand-new cluster** (no peer reports leadership): only the node configured `--role primary` may bootstrap, and only once a **majority is reachable**. An isolated node never promotes itself.
5. A background reconciler keeps confirming leadership: a primary that sees a newer epoch steps down and follows; a replica re-syncs after a sequence gap, divergent digest or stalled lag; an established cluster with no confirmed primary (e.g. peers still name the restarted node as leader) starts an election through the configured algorithm (Bully or Ring), which enforces majority.

Fencing is epoch-based and reuses the existing write gate: replicas reject writes from an epoch older than the newest one they accepted (including via a coordinator announcement), the rejection carries the newer epoch back, and the stale primary fences itself immediately before stepping down. A primary never applies replicated writes. Before a node starts leading after an election it catches up from the most advanced reachable peer, so a restarted node's empty history never replaces the cluster's data.

**Why epochs are not persisted:** the data an epoch describes is in memory. A persisted epoch on a node whose store was wiped would make it look up to date. Instead a restarted node always relearns epoch *and* state from the cluster.

**Limitations:**
- **Full cluster restart:** with M20 persistence each node replays its ledger and an election picks a leader from the persisted state; with `--no-persistence` all data is lost and the cluster bootstraps again.
- If a *majority* restarts at once while the only node holding data is unreachable, that majority can bootstrap a fresh cluster. When the old node reconnects, the higher-epoch side wins and the other side's writes are discarded — there is no merge.
- **No leader leases (Bully/Ring).** In an asymmetric partition (e.g. only the `node-a`↔`node-c` link fails) the old primary keeps a majority through `node-b` while `node-c` is elected, so for up to about one reconciler interval (1 s) two nodes are write-authorized — always in *different* epochs, never the same one. The stale one fences itself on its first rejected write or the next leadership survey.
- **`async` mode:** in that window, or before a deposed primary learns of the newer epoch, it can acknowledge client writes that are never replicated; they are discarded when it rejoins. More generally, any acknowledged async write that the primary had not yet delivered is lost if the primary fails, and replica backlogs are only throttled, not hard-bounded (see [Async vs quorum write paths](#async-vs-quorum-write-paths)).
- **`quorum` mode:** once a majority has accepted the newer epoch, a stale primary cannot commit anything (replicas reject it). It is still not Raft: a quorum write acknowledged during the election itself (after the winner's catch-up, before the replicas accept the new epoch) can be lost.
- **Sustained write load:** asynchronous writes are sent as independent RPCs and can arrive out of order, so a rejoining replica may hit gaps and re-sync repeatedly; it is guaranteed to converge once writes pause, and `STALENESS` reports `LAGGING`/`DIVERGENT_GAP` until then.
- Exactly one node must be configured `--role primary`. Two misconfigured bootstrap primaries starting together can both bootstrap; the higher epoch wins once their coordinator announcements cross.
- Bully and Ring choose leaders by node id, not by data; the pre-leadership catch-up adopts the most advanced *reachable* peer's state.

---

## M17 — Chandy–Lamport Global Snapshot

Implementation: [`src/miniredis/snapshot.py`](src/miniredis/snapshot.py) (algorithm, coordinator), [`src/miniredis/links.py`](src/miniredis/links.py) (FIFO channels), RPCs `SnapshotMarker` / `CollectSnapshot` / `ReleaseSnapshot` in [`replication.proto`](src/miniredis/replication/proto/replication.proto).

**Channels.** Every ordered pair of nodes has one directed channel (3 nodes → 6 channels). Concurrent unary gRPC calls are *not* FIFO, so each node sends to each peer through one `PeerLink`: a single sender task that sends one RPC at a time and waits for its response (stop-and-wait), stamping `sender_id`, `link_incarnation` and an increasing `link_seq`. The receiver's `LinkGuard` rejects any message whose `link_seq` is not newer than the last one accepted from that sender (e.g. a late delivery of a request the sender gave up on). Replication messages (`AppendEntries` under Raft, `ReplicateWrite` under Bully and Ring) and markers share the link, so a marker always arrives after every message sent before it.

**Algorithm.** The initiator records its local state and enqueues a marker on every outgoing link. A node receiving its first marker records its state (that channel's state is empty), sends markers and starts recording all other incoming channels; a later marker on a channel stops recording it. Recording and marker enqueueing happen in one synchronous step under the node's *commit lock* — the lock the primary holds while it sequences, sends, logs and applies a write — so the recorded state matches exactly what was sent. A node's part is complete when markers arrived on all incoming channels; the coordinator then collects every node's report.

**Recorded state per node:** keys (value + absolute expiry), role, election epoch, replication epoch / last applied sequence / history digest, ledger head, Lamport time. **Channel state:** the writes a message on that channel caused the receiver to apply after it recorded and before that channel's marker (under the Raft log: the entries an `AppendEntries` commit let it apply). Each channel also reports `opened_after_link_seq` (the sender's last message delivered before the receiver recorded) and `marker_link_seq`; every recorded message lies strictly between them.

**The cut is consistent, not equal across nodes.** Under the Raft log (P5) the leader applies an entry before any follower can (at commit; in async mode at append), and a follower learns the commit in a later message, possibly one sent after the marker. So a follower's recorded state plus its channel state is a *prefix* of the leader's history: in order, never ahead of the leader's recorded state, not necessarily all of it. What is guaranteed: no node records a message its sender had not sent, each channel's state is exactly what was received after the receiver recorded and sent before the sender's marker, and every recorded state is a prefix of the leader's history.

**Result.** `COMPLETED` only if every node completed, all n·(n-1) channels received their marker, and all nodes recorded the same leadership epoch (election traffic is not a recorded channel, so a leadership change mid-snapshot gives `FAILED`). Snapshot installs on recovering replicas are deferred while a snapshot is recording.

| Case | Behaviour |
|---|---|
| Duplicate marker on a channel | Ignored (`duplicate`), counted in `duplicate_markers`; state is recorded once per id |
| Concurrent `SNAPSHOT`s | Independent (different ids), at most 4 active per node |
| Invalid / unknown id | `-ERR invalid snapshot id` / `-ERR unknown snapshot id` |
| Node down (marker undeliverable) | Fails fast: `-ERR SNAPSHOT <id> FAILED: ...` |
| Lost marker | `FAILED` after `--snapshot-timeout-ms` (default 5000), naming the missing channel |
| Cleanup | Coordinator releases every node's state; late markers for released ids are ignored; stale state is garbage-collected |

**Demo** (3-node cluster, e.g. Docker Compose):
```bash
python -m miniredis.cli_client --port 6380
mini-redis> SET a 1
mini-redis> SNAPSHOT
# JSON: snapshot_id, status COMPLETED, participants, per-node epoch/last_applied_sequence/keys,
# 6 channels each with marker_received=true and its in-flight messages
mini-redis> SNAPSHOT GET snap-node-a-<id>
```
A consistent cut means: for every replica, *recorded state + messages on primary→replica* equals the primary's recorded state, and no replica holds a write the primary had not sent. `tests/test_snapshot.py` checks exactly this, including with in-flight writes (slow primary link, snapshot started on a replica) and with a concurrent writer.

## M20 — Persistent Hash-Chained Write Log

Implementation: [`src/miniredis/ledger.py`](src/miniredis/ledger.py) (format, chain, fsync policies, replay, verification), commit path in [`dispatcher.py`](src/miniredis/dispatcher.py), replica path and snapshot installs in [`replicator.py`](src/miniredis/replication/replicator.py), startup replay in [`node.py`](src/miniredis/node.py).

**Record** (one JSON line, `<data-dir>/ledger.jsonl`): `v`, `kind` (`op` | `checkpoint`), `epoch`, `seq`, `op` (`SET`/`DEL`/`EXPIRE`), base64 `key`/`value`, `ttl`, absolute `deadline_ms`, fencing `token`, `prev`, `hash`. `hash = sha256(canonical JSON without "hash")`; the first record links to the fixed genesis hash `sha256("miniredis-ledger:v1:genesis")`. No node-specific field is hashed, so replicas applying the same writes build byte-identical `op` records and the same chain head. A replica that catches up by snapshot appends a `checkpoint` (full state) — or, with Merkle repair, a `repair` record — that *adopts* the leader's chain head, so later hashes match the leader's. Chain heads are therefore equal only while nodes share the same history: 2PC `txn` records (PREPARE / decision / APPLIED) are node-local bookkeeping (e.g. only the coordinator logs its COMMIT decision before the `TXN` entry), and a node that has not caught up by snapshot since keeps its own history. Integrity is per node: `VERIFY` checks each node's own chain.

**Write path.** Primary: under the commit lock, the write is replicated (async or quorum), appended (write-ahead), applied, recorded in progress; the client ack waits for the durability rule outside the lock, so concurrent writes share fsyncs (group commit); in quorum mode the commit wait itself is still under the lock (item (f), P9). Replica: appended and applied in one synchronous step after the epoch/sequence checks (duplicates and gaps are rejected before logging, so a retried RPC is never logged twice); the replication ack waits for durability. Replay never appends.

**Writes and fsyncs off the event loop.** An append builds its record on the event loop, in commit order, and queues it for the ledger's writer thread ([`ledger_fsync.py`](src/miniredis/ledger_fsync.py), P9), which writes the queue in order (so the file order is the commit order) with one write per batch, then fsyncs. No write, flush or fsync runs on the event loop, so a slow or stalled disk does not stall heartbeats, the leader lease or other in-process nodes (`test_durability.py::test_a_250ms_disk_stall_does_not_stall_the_loop_or_cost_the_leader_its_lease`). Each fsync covers every record written before it started; records written meanwhile share the next one (group commit). One thread writes and fsyncs, so a record queued during a slow fsync is written after it. A failed write or fsync on the thread halts the node (below) before anything after it is acknowledged. Every acknowledgement (client reply, replica ack, PREPARE vote, 2PC decision, checkpoint, repair) waits for the fsync covering its record. A follower's AppendEntries success waits too for entries the request only matched (already in its memory, e.g. a resent request) until they are durable: otherwise a leader could commit an entry with an acknowledgement that a follower crash takes back (simulator scenario `run_resent_before_fsync`).

| `--fsync` | Written | fsync | Ack returned | Lost on process crash | Lost on OS crash / power loss |
|---|---|---|---|---|---|
| `always` (default) | writer thread, in order (flushed to OS) | writer thread, at once | after the fsync covering it | nothing acknowledged | nothing acknowledged |
| `batch` | writer thread, in order (flushed to OS) | writer thread, after a `--fsync-interval-ms` (2) window | after the fsync covering it | nothing acknowledged | nothing acknowledged |
| `interval` | writer thread, in order (flushed to OS) | writer thread, every `--fsync-interval-ms` (1000) | once written (behind a running fsync) | nothing acknowledged | up to one interval of acknowledged writes |

**Read-before-durable window.** A write is applied once its record is appended (queued for the writer thread), before it is written and fsynced; only the acknowledgement waits. A read can therefore return a write that is not durable yet, and a process crash before the write, or an OS crash or power loss before the fsync, loses it (its writer never got `+OK`). Under quorum writes (the default) the leader applies an entry only after a majority holds it durably in their logs, so what a read sees on the leader survives a leader crash; on a single node that majority is the node's own fsync, so no read sees a write before it is durable (`test_durability.py::test_single_node_quorum_reads_never_see_a_write_before_its_fsync`). In async mode the leader applies an entry at its own append, so a crash in that window loses a write a reader saw (`test_durability.py::test_single_node_a_read_can_see_a_write_an_os_crash_would_lose`).

**Fail-stop on a failed fsync.** If a write or fsync fails, durability of what is on disk is unknown, so the node halts until restarted ([`fail_stop.py`](src/miniredis/fail_stop.py)): waiting writes get `-ERR write applied but not durable: ...`; every later command except `ROLE` gets `-ERR node halted: ledger failed (...); restart required` (reads too); the write path refuses before replicating; a leader steps down and, under Raft, the node never campaigns again, so another node takes over. A restart replays what is on disk and the node catches up from the leader as a replica.

**Startup.** The ledger is locked (one process per directory), validated record by record (hash, `prev` link, version, epoch/sequence order) and replayed; absolute deadlines mean an expired key stays expired. An incomplete last line (interrupted append) is moved to `ledger.jsonl.torn-<ms>` and truncated. Any invalid *complete* record makes the node exit with code 2 and leave the file untouched (fail closed). After replay the node still joins through leader discovery; with all nodes restarted, an election picks a leader from the persisted state.

**Storage.** Local runs default to `./data/<node-id>` (gitignored); `--data-dir` overrides, `--no-persistence` disables. Docker Compose mounts one named volume per node (`node-a-data`, `node-b-data`, `node-c-data` → `/data`). On AWS the service's working directory is `/opt/mini_redis`, so ledgers live in `/opt/mini_redis/data/<node-id>` on the instance's root volume (survives service restarts and instance stop/start). `user_data.sh` was deliberately not changed, to avoid Terraform drift on the running instances.

**Verify, tamper and replay demo** (temporary directory, never real data):
```powershell
python -m miniredis.server --node-id demo --port 7390 --grpc-port 7391 --data-dir $env:TEMP\mr-demo
# second terminal
python -m miniredis.cli_client --port 7390
mini-redis> SET a 1
mini-redis> SET b 2 EX 30
mini-redis> DEL a
mini-redis> VERIFY        # {"ok": true, "records": 3, "last_sequence": 3, "head_hash": ...}
# stop the server (Ctrl+C), start it again with the same command:
mini-redis> GET b         # "2" (replayed; TTL deadline unchanged)
mini-redis> GET a         # (nil)
# tamper: edit a value field in $env:TEMP\mr-demo\ledger.jsonl, then
mini-redis> VERIFY        # -ERR VERIFY FAILED: record 2: hash does not match record content (modified record)
# restarting now exits with code 2: "Refusing to start: ledger error ..."
```

**Limitations.** Under `always`/`batch`, a write whose fsync failed is reported as failed but may still be on disk and replayed (indeterminate outcome, as with any WAL); the node then halts until restart (above). The Raft term/vote file (`raft_state.json`) is still fsynced on the event loop, on term and vote changes only (p50 about 2 ms locally). Ledgers grow without compaction. `VERIFY` reads the whole file. A node that recovered by snapshot keeps the checkpoint, not the individual earlier records. FIFO links send one RPC at a time per peer, which lowers replication throughput under high write rates.

---

## M19 — Distributed Deadlock Detection (Edge Chasing)

Implementation: `RicartAgrawalaManager` in [`src/miniredis/mutex/manager.py`](src/miniredis/mutex/manager.py) (`waiting_for`, `_probe_loop`, `handle_probe`, `DeadlockError`), `Probe` RPC in [`mutex.proto`](src/miniredis/mutex/proto/mutex.proto). Tests: [`tests/test_deadlock.py`](tests/test_deadlock.py).

**Wait-for graph (distributed, never assembled anywhere).** A process is a node's lock client. Node P *waits for* Q while some resource is `WANTED` at P and Q's Ricart–Agrawala reply is still missing — Q deferred it because Q holds that resource (or wants it with higher priority). Each node only knows its own outgoing edges.

**Chandy–Misra–Haas probes.** While blocked, a node sends `probe(initiator=self, probe_id)` every 0.5 s to every node it waits for. A receiver that is itself blocked forwards the probe once to every node *it* waits for, appending itself to `path`; a receiver that is not blocked drops it. Duplicates (same initiator + probe id) are dropped, paths longer than the cluster are dropped, and the seen-set is bounded (4096 entries), so every probe terminates. If a probe returns to its initiator while the initiator is still blocked, `path` is a cycle. The **highest node id in the cycle** is the victim: its pending acquisitions raise `DeadlockError` (`LOCK` replies `-ERR lock acquisition failed: deadlock detected: wait-for cycle node-b -> node-a -> node-b`), its `WANTED` state is cleaned up and deferred replies are flushed. The victim's client must then release the locks it holds; the others proceed. Only pending acquisitions are aborted, so held locks, mutual exclusion and fencing tokens are unaffected.

**Failures.** A lost probe (dead node, partition) only delays detection: a cycle is reported only after a probe actually completed it, so failures cannot fabricate a deadlock; the lock timeout still bounds every wait. **Limitations (correctness):**
- *Phantom deadlocks.* A probe reports edges as they were when it passed each node. If a wait ends (a reply arrives) while the probe is still travelling, a cycle that no longer exists can be reported and the victim's pending acquisition is aborted unnecessarily. This costs liveness for that one request (the client gets `DeadlockError` and may retry); it never violates mutual exclusion or fencing, because only a *pending* acquisition is aborted and held locks are untouched.
- *Node granularity.* Wait-for edges are between nodes, not individual clients: two clients on the same node share one identity, and a victim aborts all of its node's pending acquisitions.
- *Detection, not prevention.* Deadlock is resolved only after a probe completes the cycle (probe interval 0.5 s); if probes are lost, the lock timeout still bounds the wait.
- *Centralized manager not covered.* With `--mutex-algo centralized` all lock state lives on the primary, so no probes are sent; a cycle there ends only by the lock timeout.

## M24 — Smart Distributed Client

Implementation: [`src/miniredis/smart_client.py`](src/miniredis/smart_client.py), discovery via the new `ROLE` command (JSON: `node_id`, `role`, `epoch`, `primary`, `last_applied_sequence`, `accepts_writes`). Tests: [`tests/test_smart_client.py`](tests/test_smart_client.py).

The client asks every configured node for `ROLE`, routes all commands to the node that reports `role=primary` with writes enabled and the highest epoch, and caches it. On failure it rediscovers and retries up to `max_attempts` with exponential backoff:
- **Reads** (`GET`) are retried after any failure.
- **Writes** (`SET`/`DEL`) are retried only when they definitely did not apply: connection refused, or the server answered *not primary*, *minority partition*, `READONLY`, or *quorum not reached, write not applied*. If a write was sent but no reply arrived, the server has no request-id deduplication, so the client raises `UncertainWriteError` and does **not** re-send.

Demo (writes continue across failover):
```powershell
docker compose up --build -d
python scripts/smart_client_demo.py          # terminal 1
docker compose stop node-a                   # terminal 2, while it runs
```
Writes pause for ~3–5 s during the election, then continue on `node-c`.

## M25 — HTTP Gateway and Dashboard

Implementation: [`src/miniredis/gateway.py`](src/miniredis/gateway.py) (asyncio only, no new dependency), built on the smart client; it never touches storage, replication or elections directly. Tests: [`tests/test_gateway.py`](tests/test_gateway.py).

| Endpoint | Success | Errors |
|---|---|---|
| `GET /kv/{key}` | 200 `{"key","value"}` | 404 missing key, 400 invalid key, 503 no primary |
| `PUT /kv/{key}` body `{"value": "<string>", "ttl": <optional positive int>}` | 200 `{"key","stored":true,"primary"}` | 400 invalid JSON/fields, 411 no Content-Length, 413 > 1 MiB, 503 no primary, 504 outcome unknown |
| `GET /status` | 200 primary, epoch, per-node role / health / epoch / applied sequence / lag | 503 (same JSON) when no primary |
| `GET /` | dashboard (refreshes `/status` every 2 s, logs primary changes, marks down nodes) | |

Keys are URL-decoded, 1–512 printable characters, no `/`. Run it:
```powershell
docker compose up --build -d          # includes the gateway service on port 8080
# or locally against any cluster:
python -m miniredis.gateway --nodes 127.0.0.1:6380,127.0.0.1:6381,127.0.0.1:6382 --port 8080
curl -X PUT http://127.0.0.1:8080/kv/hello -H "Content-Type: application/json" -d '{\"value\": \"world\"}'
curl http://127.0.0.1:8080/kv/hello
curl http://127.0.0.1:8080/status
```
### Control Center (dashboard)

`docker compose up --build -d`, then open **http://127.0.0.1:8080/** (laptop, tablet or phone). The page is [`src/miniredis/dashboard.html`](src/miniredis/dashboard.html), plain HTML/CSS/JS served by the gateway; everything it shows comes from real endpoints:

- **Cluster** — the three nodes from `/status` (refreshed every 2 s): role (★ PRIMARY / REPLICA / ✖ DOWN, not colour alone), epoch, applied sequence, lag, and a log of primary changes.
- **Key-Value** — PUT / GET a key through `/kv/{key}`; **Verify ledgers** calls `GET /verify` (M20 `VERIFY` on every node); **Take snapshot** calls `POST /snapshot` (a real M17 Chandy–Lamport snapshot; read-only).
- **Concepts** — one card per module (M13–M21, M24, M25): concept, mechanism, source files, what to demonstrate, limitations. Explanations only; the named tests are the executable proof.
- **Presentation** — 7 guided steps with Back/Next: architecture → write/read → replication → mutual exclusion & deadlock (`python -m pytest -v tests/test_deadlock.py`) → failover → dashboard follows the new leader → persistence & async/quorum.

The page never stops nodes or deletes data. For the failover step run `docker compose stop <current primary>` yourself (optionally with `python scripts/smart_client_demo.py` running); within a few seconds that node shows ✖ DOWN and another becomes ★ PRIMARY. `docker compose start <node>` brings it back as a replica. **Limitations:** one request per connection, no TLS or authentication, values are UTF-8 strings.

---

## Gossip Membership and Dynamic Join/Leave

Implementation: [`src/miniredis/membership/`](src/miniredis/membership/) — `gossip.py` (SWIM), `config.py` (committed voter configuration), `manager.py` (configuration changes, join, leave); `MembershipService` in [`membership.proto`](src/miniredis/membership/proto/membership.proto). Tests: [`tests/test_membership.py`](tests/test_membership.py).

**Gossip (SWIM).** Every `--gossip-interval-ms` (1000) a node pings one random member; if it does not answer, up to 2 other members ping it on its behalf (`PingReq`). Still no answer → **SUSPECT**, and **DEAD** after `--suspicion-timeout-ms` (5000). Updates are piggybacked on pings and acks (each retransmitted ≈3·log₂n times), so they spread epidemically. A node that hears it is suspected refutes it by raising its incarnation; incarnations start from the wall clock, so a restarted node always out-ranks its old record. A node that leaves is **LEFT** (final). Gossip messages carry Lamport timestamps.

**Gossip never changes who votes.** Majority size, quorum writes, Bully/Ring elections, the minority write gate, the leadership reconciler and the replicator all use the **committed voter configuration** (`config_epoch`, voters, learners). It changes only through the primary:
1. one change at a time (concurrent requests are serialized);
2. only while the primary reaches a majority of the current voters;
3. the new configuration (epoch + 1) is sent to every member as PREPARE and committed only if a majority of the old **and** of the new voters acknowledged; otherwise ABORT;
4. the primary persists and applies it, then sends COMMIT; a member that missed it sees the higher epoch in gossip and fetches it.

The configuration is persisted to `<data-dir>/voters.json` (atomic rename), so a restart keeps it. `--peer` flags still work and are the initial configuration (epoch 0).

**Join.** A node started with `--seed host:grpc-port` and no `--peer` learns the configuration and leader from the seed, is added as a **learner** (it receives replication but does not vote), catches up through the existing `SyncSnapshot` re-sync, and is then promoted to **voter** once its progress matches the primary (re-checked by the primary). **Leave.** `LEAVE` asks the primary to remove the node from the voters, then gossips LEFT. A node started with `--seed` always asks the seeds for the current configuration before trusting its own saved copy, so a node that left and is started again joins again (learner → voter); its new incarnation replaces LEFT in gossip. Gossip uses its own gRPC connections, so probing a down peer never delays replication or elections to that peer when it returns. Reconnect backoff on every node-to-node gRPC channel is capped at 1 s, so a restarted peer is reachable again within about a second.

**Commands:** `MEMBERS` (JSON: every member with status, incarnation, voter/learner, role, config epoch and term, majority), `LEAVE` (this node leaves) and `LEAVE <node-id>` (ask the primary to remove another member, e.g. a dead one). The gateway learns members from `MEMBERS` (its `--nodes` list is only the bootstrap) and serves `GET /members`; the dashboard's Cluster tab shows the membership table (status in words and symbols, voter/learner, config epoch) and logs joins and leaves.

**Demo — a live join:**
```powershell
docker compose up --build -d                       # node-a, node-b, node-c + gateway
docker compose --profile extra up -d node-d        # node-d joins with --seed only
python -m miniredis.cli_client --port 6383         # node-d's client port
mini-redis> MEMBERS                                # node-d: learner, then voter; majority 3 of 4
mini-redis> LEAVE                                  # back to 3 voters, majority 2
```
Watch http://127.0.0.1:8080/ — the Membership table shows node-d appear as LEARNER, then VOTER, and the config epoch increase. The configuration is persisted in the node volumes, so the config epoch keeps increasing across demos while the volumes are kept; `docker compose down -v` resets it to the 3-node epoch 0, but also deletes every node's stored ledger.

**Other algorithms.** Ricart–Agrawala asks every member of the committed configuration (voters and learners — a learner can request locks too, so it must be asked); gossip status is not used, because excluding a member that is only *suspected* dead could give two nodes the lock. A dead member therefore makes `LOCK` fail within the RPC timeout (`Participant node-d unreachable`), never hang, until it is removed with `LEAVE node-d`. Chandy–Lamport snapshots likewise include every member (learners included); with a dead member the snapshot ends `FAILED` at its deadline with a reason naming that node. The Ring election ring and the Bully majority are rebuilt from the committed voters on every change (4 voters → majority 3).

**Limitations.** The primary cannot remove itself (`LEAVE` on the primary is refused; fail over first). Graceful shutdown does not leave automatically — send `LEAVE` first. Gossip suspicion does not feed the heartbeat failure detector; primary failure detection still uses heartbeats. **Leader changes during a configuration change.** Every configuration has a *version* `(term, epoch)`: `term` is the election epoch of the leader that created it, `epoch` its sequence number; both are saved in `voters.json`. Nodes adopt only a strictly higher version (COMMIT, gossip anti-entropy, join), so two leaders can never leave two different voter sets under one version. Members also *promise* the highest leader term they have seen (persisted) and refuse PREPARE/COMMIT/ABORT from an older leader, so a deposed primary cannot finish its change. A newly elected primary, before its first change, asks a majority of the voters (QUERY) for their committed and prepared configurations: it adopts the highest committed one, and re-proposes the highest prepared-but-unfinished one under its own term — committed only if a majority of both its old and new voter sets accept it again, otherwise aborted — and only then proceeds. If the old primary returns with a configuration it had committed only locally, that configuration has an older term, so it adopts the new leader's configuration instead of overriding it. **AWS:** `infra/aws/user_data.sh` (Terraform-managed, not changed here) compiles the `.proto` files explicitly and must also compile `src/miniredis/membership/proto/membership.proto` **and** `src/miniredis/txn/proto/txn.proto` before any new AWS deployment; otherwise the nodes fail at import.

---

## Atomic Multi-Key Transactions (Two-Phase Commit)

Implementation: [`src/miniredis/txn/`](src/miniredis/txn/) — `manager.py` (coordinator, participant, recovery), `ops.py`, `TxnService` in [`txn.proto`](src/miniredis/txn/proto/txn.proto); `MULTI`/`EXEC` in [`dispatcher.py`](src/miniredis/dispatcher.py). Tests: [`tests/test_transactions.py`](tests/test_transactions.py).

```text
mini-redis> WATCH acct:alice          (optional: EXEC aborts if it changes first)
mini-redis> MULTI
mini-redis> SET acct:alice 40         → QUEUED
mini-redis> SET acct:bob 160          → QUEUED
mini-redis> EXEC                      → 1) OK 2) OK   or   ERR transaction <txid> aborted: <reason>
mini-redis> TXSTATUS <txid>           → JSON: decision, votes, state on every node
```

**Protocol.** The primary is the coordinator; the participants are *every* member of the committed configuration (voters and learners), the coordinator included.
1. `EXEC` gets txid `<election epoch>-<counter>` and checks WATCHed keys (per-key versions) — a change aborts with `watched key ... changed`.
2. **PREPARE** to every participant (`TxnService.Prepare`). Each one refuses a stale coordinator epoch or a key locked by another prepared transaction; otherwise it appends a durable `txn` PREPARE record to its ledger (hash-chained like every record), locks the keys and votes YES.
3. **Decision:** COMMIT only if every participant voted YES within `--txn-timeout-ms` (default 2000) and the coordinator is still the primary of that epoch; otherwise ABORT (`node-x voted NO: ...`, `no vote from node-x within ... ms`, `node-x unreachable`). The decision record is appended and made durable before anything is sent or applied; the client is answered only after that.
4. **COMMIT** is applied as one `TXN` entry of the normal replication sequence (one sequence number, one ledger op record, one progress-digest step), so `STALENESS`, `SNAPSHOT`, `VERIFY` and replica catch-up treat it like any write; then COMMIT/ABORT goes to every participant. ABORT releases the keys at once; COMMIT keeps them locked on a participant until its `TXN` entry is applied (or it installs a snapshot from a primary that applied it), so the new values appear together.

**A follow-up transaction on the same keys may briefly get TRYAGAIN; retry.** The client's reply to a COMMIT can arrive before every participant has applied the `TXN` entry (a replication round trip; under Raft a follower learns the commit with the next entry, at most 2 ms later when idle). A transaction on those keys in that window is not committed and nothing is applied: `EXEC` answers `-TRYAGAIN transaction <txid> not committed: key 'k' is committed by transaction <txid> and not applied on node-x yet`, and the abort is counted as `applying` in `TXSTATUS` (not as a conflict). Single-key commands on such a key, on that node, get `-TRYAGAIN key 'k' is committed by transaction <txid> and not applied on this node yet`. The smart client retries both with its backoff at the same leader; a transaction with `WATCH` is not retried automatically (a retry would watch the new versions) and the gateway answers it 503 with `"retry": true`. A key locked by a *prepared, undecided* transaction is a real conflict and still aborts (`node-x voted NO: key 'k' is locked by transaction <txid>`). This window dates from the first 2PC version; before, it was a conflict abort.

A locked key refuses `GET`, `EXISTS`, `SET`, `DEL`, `EXPIRE` and `FENCED_SET` with `ERR key 'k' is locked by transaction <txid> (prepared, waiting for its decision)` — nobody ever reads a prepared-but-undecided value (or with the TRYAGAIN above when the transaction is committed and only not applied there yet). Single-key commands on unlocked keys behave exactly as before.

**2PC is not quorum replication.** Quorum writes need a majority and keep working with a node down; 2PC needs **every** participant: one stopped or partitioned member makes every transaction abort (`node-x unreachable`). It trades availability for atomicity, and it can *block*. A PREPARE that fails because the connection is not up yet is retried until `--txn-timeout-ms`, so a just-restarted node can still vote, and an abort caused by a down node takes up to that timeout.

**Coordinator failure (cooperative termination).** The primary runs a recovery loop: it collects undecided transactions (its own and every participant's `ListInDoubt`) and asks the coordinator first, then every participant (`Query`). A COMMIT can only exist after the coordinator recorded it, and the coordinator is itself a participant, so:
* a participant has COMMITTED → COMMIT everywhere (the new primary applies the `TXN` entry in its own epoch);
* the coordinator is reachable and has not COMMITTED → it is fenced (can no longer decide COMMIT) and the transaction is ABORTED everywhere — **even if some other participant is unreachable**;
* the coordinator is unreachable and a participant has ABORTED or never prepared it → ABORT everywhere;
* the coordinator is unreachable and every reachable participant is PREPARED → **IN_DOUBT**: the keys stay locked until the coordinator returns — 2PC's classic blocking problem.

Participants that were unreachable list the transaction as in doubt when they return and are told the decision. The loop is idle when nothing is undecided: it polls the participants' in-doubt lists right after a node becomes primary, every 0.3 s while undecided transactions exist, and otherwise every 3 s.

**Why no transaction is committed on one node and aborted on another.** A participant reports COMMITTED only after the coordinator durably decided COMMIT, which requires every YES vote. A reachable coordinator that has not decided is *fenced* by the recovery query (it can no longer decide COMMIT; the check and the durable decision record are one synchronous step), so after it answered "not committed" no node can ever commit — aborting is safe whoever else is unreachable. A participant that never prepared can no longer vote YES (the query leaves a tombstone), so "never prepared" also proves the coordinator could not commit. The answers recovery acts on therefore cannot change afterwards. Decisions are refused from an older epoch, and restarted participants replay PREPARE/decision records from the ledger (in-doubt keys stay locked). The tests check the invariant after every scenario, including coordinator crashes before deciding (abort), after a partly delivered decision (commit), with the decision only on the crashed coordinator (IN_DOUBT until it returns, then commit), and a participant restarting while prepared.

**Interfaces.** Commands `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`, `TXSTATUS [txid]` (metrics: commits, aborts by reason, in-doubt count; or one transaction's votes, reason and state per node). Smart client: `await client.transaction([("SET", "a", "1"), ("DEL", "b")], watch=["a"])` — retried only if EXEC was definitely not executed; a lost reply raises `UncertainWriteError`. Gateway: `POST /txn` `{"ops": [{"op": "SET", "key", "value"}, {"op": "DEL", "key"}], "watch": [...]}` → 200 committed / 409 aborted with the reason / 503 TRYAGAIN (a committed transaction's keys not released yet, after the client's retries) / 504 outcome unknown; `GET /txns`. Dashboard: Transactions table (state in words and symbols, votes per node, reason) on the Cluster tab, a two-key transfer on the Key-Value tab, a 2PC concept card.

**Demo:**
```powershell
docker compose up --build -d
python -m miniredis.cli_client --port 6380      # or the dashboard's "Run transfer"
docker compose stop node-b                      # next transfer: ABORTED, node-b unreachable
docker compose start node-b                     # transfers commit again
```

**Limitations.** Only `SET key value` and `DEL key` can be queued (no TTLs, reads inside the transaction or cross-transaction isolation beyond key locks and WATCH). Every member must be reachable, so 2PC is unavailable during any single-node outage, and an IN_DOUBT transaction (coordinator unreachable) keeps its keys locked until the coordinator returns; a down or removed *non-coordinator* participant no longer blocks anything once the coordinator is reachable. Without `--data-dir` (no ledger) a restarted node forgets its PREPARE/decision records, so crash recovery guarantees only hold with persistence. Recovery re-applies a committed transaction on a new primary that had it prepared but not applied; this is safe because its keys stayed locked there, but if a replica's decision message is lost *and* it is then caught up by snapshot from a primary that had not applied the transaction yet, its keys stay locked until recovery completes. Transactions are serialized per key only (no deadlock detection is needed because a conflicting PREPARE votes NO instead of waiting).

---

## Merkle-Tree Anti-Entropy Repair

Implementation: [`src/miniredis/merkle.py`](src/miniredis/merkle.py) (the tree), `merkle_repair_from_primary` in [`replication/sync.py`](src/miniredis/replication/sync.py), the `Merkle*` RPCs in [`replication/state_service.py`](src/miniredis/replication/state_service.py) / [`replication.proto`](src/miniredis/replication/proto/replication.proto). Tests: [`tests/test_merkle.py`](tests/test_merkle.py).

Instead of copying the whole keyspace, a lagging or divergent replica compares hash trees with the primary and transfers only the keys that differ (as in Cassandra/DynamoDB).

**The tree.** 256 leaf buckets (a key's bucket is the first byte of `sha256(key)`), 16 middle nodes of 16 leaves, one root. A leaf hash covers the bucket's entries `(key, value, absolute expiry ms)` sorted by key; parents hash their children. The store marks a bucket dirty on every applied write, delete, TTL change, transaction and expiry eviction; only dirty buckets are rehashed, lazily, when a hash is read — no rebuild per write.

**Repair (replica pulls from the confirmed primary).**
1. `MerkleBegin`: the primary evicts expired keys and, in one synchronous step, freezes its tree hashes, a copy of its keyspace and its `(epoch, sequence S, history digest, ledger head)`. The session answers every later request from that frozen view, so the comparison is against the primary's state at exactly S even while it keeps accepting writes.
2. The replica compares roots, fetches the 16 middle hashes only if the roots differ, fetches leaf hashes only under differing middle nodes, and fetches entries (`MerkleBucket`) only for differing buckets.
3. In one synchronous step it checks that its own keyspace did not change during the comparison (otherwise it compares again), computes the key-level changes (sets and deletions), appends a hash-chained `repair` ledger record listing them and the adopted chain head, applies them, and adopts the primary's `(epoch, S, digest)`. It now holds exactly the primary's state at S; normal replication continues from S+1. VERIFY, STALENESS and snapshots see a consistent node; a restart replays the repair record.
4. A differing key locked by an undecided 2PC transaction is never changed by repair: the repair is refused instead (unless the primary had already applied that transaction at S).

**2PC state across catch-up.** Every snapshot install — Merkle repair or full snapshot — carries the source's transaction states (`txid`, state, applied) captured at S, and the replica *merges* them into its own transaction table instead of replacing it: its PREPARE records, locks and recovery tombstones stay, and a prepared key never becomes readable. A transaction the primary had already applied at S is part of the installed state, so the replica marks it committed and applied (an `APPLIED` ledger record, so this survives restarts) and releases its keys — before this, a replica that had missed both the commit entry and the decision kept those keys locked forever, because the sequence was already past the entry. Tested in `tests/test_transactions.py` (fails without the merge).

**Commands and demo.** `MERKLE` returns a node's root, bucket count and last repair. `REPAIR` runs a Merkle repair now on a replica (refused on the primary; under Raft also refused unless the leader has requested a re-sync: `-ERR REPAIR refused: the Raft log keeps this replica in sync; ...`) and returns buckets compared and differing, keys and bytes transferred, an estimate of the full-snapshot size and the duration. For demonstrations only, `DEBUG CORRUPT <key> <value>` and `DEBUG DROP <key>` change a node's local store without replication or a ledger record; they are refused unless the node runs with `--enable-debug-commands` (Docker: `DEBUG_COMMANDS=1 docker compose up -d`, off by default). Gateway: `GET /merkle` (every node's root, `roots_match`) and `POST /repair/{node}`; the dashboard shows each node's Merkle root (equal to / different from the primary's) with a **Repair** button per replica.

```powershell
$env:ELECTION_ALGO = "bully"; $env:DEBUG_COMMANDS = "1"; docker compose up -d --build   # the demo needs a lab mode
python -m miniredis.cli_client --port 6381      # a replica
mini-redis> DEBUG CORRUPT key1 bad              # roots now differ (dashboard: "≠ primary")
mini-redis> REPAIR                              # or click Repair on the dashboard
```

**Measured cost** ([`docs/merkle_results.md`](docs/merkle_results.md), `scripts/merkle_benchmark.py`): with 1 % of keys divergent, Merkle repair transferred 87 % (1,000 keys) and 62 % (10,000 keys) fewer bytes than a full snapshot; with 10 % divergent on 10,000 keys almost every bucket differed and it transferred slightly *more* (−1 %) and took longer. Merkle repair pays off when differences are few relative to the number of buckets.

**Where it is used.** Every re-sync goes through `_sync_from`, which tries Merkle repair first and falls back to the full `SyncSnapshot` if repair fails or is refused. Under Raft (the default) a follower re-syncs only when the leader requests it (the leader no longer holds the entries the follower lacks) or when entries it applied early as an async leader were truncated; the log repairs everything else. Under Bully and Ring every catch-up of the leadership reconciler (sequence gap, divergent history digest, stalled lag, rejoin after restart) re-syncs. An empty replica (a new learner) uses the full snapshot directly. Each node's last catch-up (`merkle` with keys changed and buckets fetched, or `full_snapshot`) is in `ROLE` and on the dashboard's node cards.

**Limitations.** The primary's frozen view is a copy of its keyspace (memory, not network); the session expires after 30 s. Keys with an expiry are compared after evicting expired keys on both sides, so a key that expires during a repair can make one round retry or leave the replica's root briefly different until the key is evicted there too. Only differing buckets are transferred, but a differing bucket is sent whole and the comparison itself costs up to 1 + 16 + 256 hashes, so with many scattered differences a full snapshot is as cheap (see the measured table).

---

## M23 — AWS Multi-AZ EC2 Deployment (Terraform)

M23 automates the provisioning of a 3-node cluster across three Availability Zones in AWS using Terraform.

### Architecture

```text
               VPC (10.0.0.0/16)
  ┌─────────────────┬─────────────────┬─────────────────┐
  │  Subnet 1 (AZ-a)│  Subnet 2 (AZ-b)│  Subnet 3 (AZ-c)│
  │    10.0.1.0/24  │    10.0.2.0/24  │    10.0.3.0/24  │
  │                 │                 │                 │
  │   [ node-1 ]    │   [ node-2 ]    │   [ node-3 ]    │
  │   10.0.1.10     │   10.0.2.10     │   10.0.3.10     │
  │ (Initial Primary│   (Replica)     │   (Replica)     │
  └─────────────────┴─────────────────┴─────────────────┘
```

- **VPC & Subnets**: 1 custom VPC with 3 public subnets distributed across 3 distinct Availability Zones (`us-east-1a`, `us-east-1b`, `us-east-1c`).
- **Security Groups (Least Privilege)**:
  - Internal gRPC cluster traffic (`port 6381`) strictly allowed between cluster nodes (`self = true`).
  - Internal Redis TCP traffic (`port 6380`) allowed between cluster nodes (`self = true`).
  - Redis TCP (`6380`) client access restricted to the administrator/client CIDR (`var.client_cidr` or `var.admin_cidr`).
  - Administrative SSH (`22`) restricted strictly to the administrator CIDR block (`var.admin_cidr`). Wildcard `0.0.0.0/0` is actively rejected.
- **EC2 Instances & Cloud-Init**:
  - Deploys 3 **Ubuntu 24.04 LTS (Noble)** instances with static private IPs (`10.0.1.10`, `10.0.2.10`, `10.0.3.10`), which provides native **Python 3.12** matching the project's `>=3.11` runtime requirements.
  - `user_data.sh` verifies Python version, installs dependencies, compiles the 5 original protobuf modules (`election`, `health`, `mutex`, `replication`, `time_sync`) — **before a new deployment it must also compile `membership/proto/membership.proto` and `txn/proto/txn.proto`** (the file is Terraform-managed and was deliberately not changed) — verifies clean package imports, configures systemd service `mini-redis.service`, and starts the server with appropriate peer arguments.
- **Failover & High Availability**:
  - If any AZ or instance fails, the remaining nodes detect the primary loss via heartbeats, hold an election, and continue serving writes as long as a majority (2/3) exists.

### Prerequisites & Windows Setup

1. **Install Terraform on Windows**:
   ```powershell
   winget install Hashicorp.Terraform
   # Verify
   terraform -version
   ```

2. **Install AWS CLI on Windows**:
   ```powershell
   winget install Amazon.AWSCLI
   # Configure credentials
   aws configure
   ```

### Deployment Steps

1. **Navigate to Terraform directory**:
   ```bash
   cd infra/aws
   ```

2. **Configure variables**:
   ```bash
   cp terraform.tfvars.example terraform.tfvars
   # Edit terraform.tfvars:
   # Set admin_cidr to your IP (e.g. "203.0.113.10/32")
   # Set ssh_public_key if you wish to SSH into instances
   ```

3. **Initialize and validate Terraform**:
   ```bash
   terraform init
   terraform fmt -check
   terraform validate
   ```

4. **Review execution plan**:
   ```bash
   terraform plan
   ```

5. **Deploy the cluster (requires user authorization)**:
   ```bash
   terraform apply
   ```

6. **Retrieve cluster details**:
   ```bash
   terraform output
   ```

7. **Test connectivity and cluster state**:
   ```bash
   # Connect to node-1 using the public IP from terraform output
   python -m miniredis.cli_client --host <node-1-public-ip> --port 6380
   mini-redis> SET k1 v1
   +OK
   mini-redis> STALENESS
   ```

8. **Simulate AZ / Primary failover**:
   ```bash
   # Stop instance node-1 via AWS CLI or Console
   aws ec2 stop-instances --instance-ids <node-1-instance-id>
   ```
   Connect to `node-2` or `node-3` to observe leadership takeover and continued write availability.

9. **Teardown & Clean Up**:
   ```bash
   terraform destroy -auto-approve
   ```

# P9 milestone 1: throughput baseline and bottlenecks

Measured on `feat/p9-throughput` from `main` at a7a5a66, before any optimization. The raw
results (JSON, per-step markdown, py-spy stacks and flame graphs) are in
`artifacts/bench/p9/` (not committed); `scripts/bench_throughput.py report <file>`
re-renders any of them.

## How it was measured

- `scripts/bench_throughput.py` starts a local process cluster (`scripts/bench_cluster.py`,
  one `scripts/bench_node.py` per node: Raft, quorum writes, `--fsync always` unless
  stated) and drives it with `scripts/bench_load.py` workers.
- **Open loop:** requests are sent at the offered rate whatever the replies do; latency is
  measured from the scheduled send time, so a stall counts against every request queued
  behind it (no coordinated omission). Steps: 3 s warm-up, 15 s measured, rate x1.4 per step.
- **Saturation ("knee"):** the highest offered rate where achieved >= 95% of offered,
  errors < 1% and p99 <= 5x the first step's p99. **Ceiling:** the highest achieved rate.
- **Counters** come from wrappers installed by `bench_node.py` only (no product code
  changed): fsyncs and their time, commit-lock waits, quorum waits, AppendEntries sent
  and received (entries, bytes, empty), ReadIndex handling, GC pauses, event-loop lag
  (a probe thread, every 5 ms).
- **Workloads:** `writes` = SET of 100 B or 4 KiB values; `mixed` = 90% GET / 10% SET;
  sessions = `SESSION OPEN` + `REQ` (exactly-once path); keys uniform over 1,000 keys.

### Environment and caveats

Intel Core Ultra 7 155H (hybrid, 22 logical CPUs), 15.5 GB RAM, Samsung PM9C1a NVMe,
Windows 11, CPython 3.11.9, Balanced power plan, on AC.

- Every node **and** the load generator share one machine: numbers are relative (before
  vs after an optimization on this machine), not absolute capacity.
- The machine idles at 1.3-3.5 busy cores (system time, Docker Desktop's backend at ~0.7
  core). Steps whose background rose by more than 1.5 cores over the pre-sweep level were
  rerun once.
- **This SSD's fsync latency moves in phases:** ~0.8 ms for minutes, then 2-5 ms per
  fsync on all three nodes at once, with the disk otherwise idle (a standalone probe:
  p50 0.74 ms, p99 3.5 ms). Because of the commit lock (below), write throughput follows
  it: the same 180 writes/s run gave p99 14 ms in one phase and p99 1-3.6 s in another.
  Later runs that fell in a slow phase were discarded and rerun below that phase's
  ceiling; this is why the knee below is unstable while the ceiling is not.
- Windows: timer resolution raised to 1 ms in the generator (`timeBeginPeriod`); the
  proactor loop everywhere (the selector loop is limited to 512 sockets).
- Docker mode: skipped in M1, as agreed (WSL is capped at 6 GB).

### Instrumentation overhead

- **Wrappers on vs off** (writes, 180/s, 3 rounds ABBA, fresh clusters): all runs
  achieved 180/s; p50 3.82-3.92 ms vs 3.86-3.94 ms; p99 13.97-14.10 ms vs 12.09-14.54 ms.
  No measurable difference.
- **py-spy attached vs not** (nonblocking, Python frames only, 100 Hz, leader and one
  follower; writes, 120/s, 3 rounds alternating): all achieved 120/s; p50 4.35-4.55 ms vs
  4.41-4.56 ms; leader CPU 47-53% vs 47-48%; p99 13-27 ms vs 13-17 ms (higher in two of
  three runs). Used for every profile below.
- **py-spy `--native` is not usable here:** it needs py-spy's blocking mode, which pauses
  the target for every sample; at 100 Hz it cut the leader from ~210 to ~23 writes/s. The
  native share is therefore estimated as process CPU minus the Python-visible samples.

## Results

### Saturation (3 and 5 nodes)

| Configuration | Knee (offered/s) | Ceiling (achieved/s) |
|---|---|---|
| writes 100 B, 3 nodes | 137 (repeats: 70, 192) | 267 (repeats: 264, 263) |
| writes 4 KiB, 3 nodes | 192 | 252 |
| writes 100 B, sessions, 3 nodes | 192 | 253 |
| writes 4 KiB, sessions, 3 nodes | 137 | 223 |
| writes, 5 nodes (4 variants) | 70-137 | 192-208 |
| mixed 90/10, 3 nodes (4 variants) | 1,506-2,108 | 3,812-3,926 (repeats: 3,921, 3,935) |
| mixed 90/10, 5 nodes (4 variants) | 392-1,506 | 2,767-2,833 |
| async writes 100 B / 4 KiB, 3 nodes | 753 / 384 | 1,276 / 731 |
| async writes 100 B / 4 KiB, 5 nodes | 538 / 384 | 1,026 / 566 |
| `--fsync batch`, writes 100 B, 3 nodes | 274 | 313 |
| `--fsync batch`, mixed, 3 nodes | 2,108 | 3,977 |
| follower reads (mixed, GETs spread over the followers via ReadIndex), 3 nodes | 1,076 | 1,408 |

Knee spread on identical configurations (70-192 writes/s) comes from the fsync phases
above; the ceiling repeats within 2%.

**`--fsync batch` gives up no durability:** it waits a group-commit window (2 ms by
default) before each fsync so that more records share it, and still acknowledges a write
only once its record is durable (`ledger_fsync.py`). What it costs is latency: up to one
window per fsync. The policy that acknowledges before the disk, and can lose acknowledged
writes on power failure, is `--fsync interval`; it was not benchmarked. `batch` gains only
~17% here (313 vs 267 writes/s): with the commit lock serializing writes there is rarely
a second record to share the window, so the leader still made 1.56 fsyncs per write.

### Closed loop (for comparison)

| Workload | 1 client | 16 clients | 64 clients |
|---|---|---|---|
| writes 100 B, 3 nodes: throughput / p50 | 263/s / 3.6 ms | 265/s / 58.6 ms | 260/s / 243 ms |
| mixed, 3 nodes: throughput | 1,852/s | 2,477/s | 2,420/s |

One client already reaches the write ceiling: more clients only queue on the commit lock.

### Per write (quorum, 3 nodes, below saturation)

| Measure | Value |
|---|---|
| AppendEntries sent by the leader | 4.0 (2 per follower: the entry, then the commit index in an empty one); 7.9 at 5 nodes; falls to ~3.1 at saturation, when a queued entry carries the previous commit |
| entries per AppendEntries | 1.00 (no batching; async mode: 2.8) |
| leader fsyncs | 2.0 (entry record + commit record) |
| follower fsyncs per leader-acknowledged write | 2.0 below saturation, 1.6 at the ceiling (1.6-1.8 in mixed) |
| quorum wait | p50 2.7-4.4 ms |
| commit-lock wait at the ceiling | p50 ~2 s, p99 ~2.2 s (quorum wait stays ~3 ms) |
| leader event-loop lag | p99 ~1-5 ms, no stall > 50 ms |
| GC | gen-2 collections rare; single pauses of 24-71 ms only under overload; <= 15 ms of GC per second (small keyspace; P7's 70-590 ms pauses were with 1M keys) |

### CPU per operation (py-spy profiles, 3 nodes)

An idle 3-node cluster uses ~5.5% of a core per node (heartbeats, timers, the lag probe).

| Profile (rate) | Leader CPU | Leader CPU per op | Follower CPU | Follower CPU per op |
|---|---|---|---|---|
| writes 100 B (150/s) | 55% | 3.3 ms per write (idle subtracted) | 45% | 2.6 ms per write |
| mixed (2,500 ops/s, 250 writes/s) | 90% | 0.34 ms per op | 51% | 1.8 ms per write |
| follower reads (900 ops/s) | 89% | 0.98 ms per op | 52% | 0.57 ms per op |
| async writes (800/s) | 80% | 0.93 ms per write | 40% | 0.43 ms per write |

**Where the leader's ~3.3 ms per write goes** (writes at 150/s; Python-visible samples,
idle excluded; the rest by subtraction):

| Part | ms per write | What it is |
|---|---|---|
| native, not visible to Python sampling | ~1.3 | gRPC's C core (HTTP/2, completion queue), kernel time inside fsync and socket calls |
| gRPC client calls on the event loop | 0.48 | `UnaryUnaryCall._invoke` / `__init__` for the 4 AppendEntries per write |
| event-loop machinery | 0.42 | `Handle._run` (the Cython gRPC callbacks run inside it), proactor send/recv, self-pipe wake-ups |
| fsync thread | 0.46 | 2 fsyncs per write (the time the thread is on the CPU) |
| gRPC poller thread | 0.43 | grpc.aio on Windows: a `_poll_wrapper` thread wakes the loop with `call_soon_threadsafe` for every completion |
| ledger (encode, write, segments) | 0.11 | |
| replicator, links, raft log, write path, dispatcher, JSON, protobuf | ~0.2 | all of miniredis's own logic together |

Follower (2.6 ms per write): event-loop machinery 0.60 (mostly gRPC server callbacks
inside `Handle._run`), gRPC poller thread 0.66, fsync thread 0.44, ledger 0.10, own
logic ~0.1, native ~0.7.

So **~85% of the CPU per write is per-RPC and per-fsync overhead**, not miniredis's
logic: each write costs the leader 4 AppendEntries RPCs and 2 fsyncs, and each follower
2 RPCs and 2 fsyncs. The async profile shows the effect of batching: at 2.8 entries per
AppendEntries the leader needs ~1 ms per write.

### Follower reads and the leader's ReadIndex

- The leader answers ReadIndex from its lease (100% of requests in the follower-reads
  sweep); the handler takes p99 ~0.01 ms (max 1 ms). It never waits for the commit lock
  or for writes. The leader's event-loop lag stays at p99 3-9 ms.
- The limit is the RPC rate: one ReadIndex RPC per follower read. The leader served at
  most ~1,250 ReadIndex/s, at 124-131% CPU (gRPC's threads included). The follower's
  round trip is p50 ~1 ms up to 1,076 reads/s, then 722 ms at 1,506/s and 1,665 ms at
  2,108/s, where 6,162 reads failed after the follower's 2 s ReadIndex timeout.
- Those failures read "TRYAGAIN read not confirmed (leader ... unreachable)" although the
  leader was reachable and only slow. Fixed on this branch (below).

### Stability notes

- One node (node-c) exited silently once during the first matrix run, at 09:32:21, with
  no traceback in its log, no Windows Error Reporting entry and no Defender or
  Application event. Its stats thread stopped at the same moment. The only nearby event
  was the machine leaving Modern Standby at 09:31:24. Not reproduced in the 13 sweeps
  after it, with `faulthandler` enabled and exit codes recorded. Unexplained.
- Once, after an overload step, a live follower did not answer `ROLE` within the
  harness's timeout; the sweep passed on retry.

## Bottlenecks, ranked

1. **The commit lock held across the quorum round trip (item (f)).** Writes are
   serialized through entry fsync, two RPC hops, the followers' fsync and apply: ~3.8 ms
   per write, so the ceiling is ~265 writes/s (3 nodes) or ~200/s (5 nodes) whatever the
   client count. Evidence: one closed-loop client reaches the ceiling; at the ceiling the
   lock wait is ~2 s while the quorum wait stays ~3 ms and the leader's CPU is 65-70%;
   the ceiling halves in slow-fsync phases; async mode, which does not hold the lock for
   the quorum, reaches 1,276/s. Design for M2:
   [p9_commit_lock_design.md](p9_commit_lock_design.md).
2. **One entry per AppendEntries and a separate commit RPC (no batching or pipelining).**
   4 RPCs per write (8 at 5 nodes), with each RPC costing roughly 0.5-1 ms of CPU across
   gRPC's Python and C layers. This is the next ceiling once (1) is removed: ~3.3 ms of
   leader CPU per write means roughly 300-400 writes/s on one core. Evidence: the CPU
   table above; async mode with 2.8 entries per AppendEntries costs ~1 ms per write.
3. **Two fsyncs per write on every node** (entry record, then commit record). The
   commit record does not need its own fsync: it could ride with the next record's fsync
   if restart replay treats a missing commit record as "not known committed" (to verify
   in M2). Evidence: 2.0 fsyncs per write on every node; fsync is ~0.45 ms of thread CPU
   per write per node and sits inside the commit lock.
4. **Follower reads: one ReadIndex RPC per read.** The leader's RPC rate caps follower
   reads at ~1,250/s, below the ~3,900/s the leader reaches serving the same reads itself.
   Evidence: the ReadIndex figures above.
5. **gRPC overhead on Windows.** The grpc.aio poller thread plus a self-pipe wake-up for
   every completion; part of (2) and (4), and lowered by the same remedies (fewer RPCs).
6. **GC:** not a bottleneck at these rates with this keyspace; P7's 70-590 ms pauses with
   1M keys remain the case to fix (`gc.freeze()` after startup, thresholds).

## M2 candidates

In order of expected gain:

1. **Commit lock:** option (b), the checks moved into deterministic apply, per the design
   doc; it lands together with (2), because removing the lock alone runs into leader CPU.
2. **Batching and pipelining in the replicator:** several entries per AppendEntries, the
   commit index carried by the next AppendEntries instead of an empty one, and more than
   one AppendEntries in flight per follower.
3. **Commit record without its own fsync,** if restart replay allows it.
4. **Follower-side ReadIndex batching** under the recorded rule: a read may only use a
   ReadIndex round sent after it arrived; reads arriving while a round is in flight wait
   for the next one. It comes with a read-simulator mutation (a follower that lets a new
   read join an in-flight round) that the linearizability check must catch.
5. **GC:** `gc.freeze()` after startup and snapshot load, measured with the 1M-key pause
   benchmark.
6. **Serialization:** JSON ledger records and protobuf conversion are small today
   (< 0.05 ms per write); revisit only after (1)-(3).

## Fixed in M1

- A follower's ReadIndex that times out now reads "TRYAGAIN read not confirmed (leader X
  did not answer in time)". A gRPC failure other than UNAVAILABLE names its status code.
  A leader the follower cannot reach, or that the fault filter blocks, still reads
  "unreachable". The golden reply `raft_leader_unreachable_for_reads` is unchanged; a new
  test covers the timeout.

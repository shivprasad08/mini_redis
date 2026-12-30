# P3 baseline report: correctness under failures

Status of the current design (Bully/Ring election, primary-backup replication) as
measured in P3. Nothing here is fixed: each confirmed defect has an
`xfail(strict=True)` test in `tests/known_items/` and the module expected to fix it
(P4 election, P5 log replication, P6 reads and docs, P7 snapshots, P9 throughput,
P12 limits and hardening).

Machine for every figure below: Windows 11 (10.0.26300), 22 logical CPUs, Python
3.11.9, Docker Desktop 29.1.3 (linux/amd64 VM), Toxiproxy 2.9.0.

## 1. Chaos runs

`python -m miniredis.testing.chaos` (3 or 5 nodes, 10 clients, 5 keys, 120 s workload,
all nemeses unless stated). A seed fixes the fault schedule and the operation mix,
not the outcome. "Ops" counts every recorded operation (ok / unknown / fail).

| Run directory (`artifacts/chaos/`) | Nodes | Mode | Seed | Reads | Faults (in order) | Ops: ok / unknown / fail | Verdict |
|---|---|---|---|---|---|---|---|
| `20261213-190224-n3-quorum-s1` (40 s smoke) | 3 | quorum | 1 | primary | partition | 10 971 / 10 / 57 | linearizable |
| `20261213-190350-n3-quorum-s42` (done-when run) | 3 | quorum | 42 | primary | kill, restart, latency, kill, latency, latency, pause | 23 202 / 122 / 170 | linearizable |
| `20261213-210439-n3-quorum-s1` | 3 | quorum | 1 | primary | kill, isolate-primary, kill, kill, pause, kill | 20 633 / 4 416 / 12 | linearizable |
| `20261213-210741-n3-quorum-s2` | 3 | quorum | 2 | primary | kill, restart, partition, latency, kill | 19 128 / 149 / 8 056 | linearizable |
| `20261213-211000-n3-quorum-s3` | 3 | quorum | 3 | primary | latency, kill, pause, latency, pause, kill, latency | 20 386 / 345 / 1 897 | linearizable |
| `20261213-211710-n3-quorum-s7` | 3 | quorum | 7 | primary | isolate-primary ×7 (`--nemesis isolate-primary,partition`) | 23 075 / 74 / 21 | linearizable |
| `20261213-212411-n5-quorum-s1` | 5 | quorum | 1 | primary | kill, isolate-primary, kill, kill, pause, kill | 22 537 / 154 / 738 | **violation** (V1, item (a)) |
| `20261213-211220-n3-async-s1` | 3 | async | 1 | primary | kill, isolate-primary, kill, kill, pause, kill | 36 484 / 62 / 18 | violation (V2, item (e), expected) |
| `20261213-211445-n3-async-s2` | 3 | async | 2 | primary | kill, restart, partition, latency, kill | 39 872 / 59 / 9 | violation (V2, item (e), expected) |
| `20261213-211931-n3-async-s7` | 3 | async | 7 | primary | isolate-primary ×7 | 25 092 / 130 / 28 | violation (V2, item (e), expected) |
| `20261213-212151-n3-quorum-s5` | 3 | quorum | 5 | any | pause, latency, latency, pause, latency, pause (`--nemesis latency,pause`) | 17 168 / 488 / 0 | violation (V3, by design) |
| `20261229-170456-n5-quorum-s1` (P5 rerun, Raft log, caca167) | 5 | quorum | 1 | primary | kill, isolate-primary, kill, kill, pause, kill | 30 344 / 13 / 16 | linearizable (V1 gone) |

Every quorum run with reads on the primary was linearizable on 3 nodes (6 runs, about
134 000 operations). No key was inconclusive in any run; the slowest key took 1.5 s.
Quorum errors are counted as failed writes (`--quorum-error-as fail`, the default)
unless stated.

## 2. Violations

Each violation below is the smallest failing window the checker printed
(`verdict.txt` in the run directory) and is linked to its root-cause item in section 3.

**V1: 5 nodes, quorum, seed 1 → item (a).** Keys k2, k3, k4 fail together at the
moment node-e is killed (93.5 s). Client c8's `SET k2 c8-721` was answered
`-ERR quorum not reached, write not applied`; 4.7 s later c9 reads `c8-721` from the
primary, after k2 had been read as absent. The write was applied by the replicas that
acked before the primary gave up. Rechecked with `--quorum-error-as unknown`, the same
history is linearizable, so item (a) is the only cause. On 3 nodes the same schedule
(seed 1) passed: with 5 nodes a quorum needs 3 of 5 acks, so more writes are half
acked when a node dies. Until P5 the nightly judge applied the same recheck (a quorum
violation explained only by (a) was a warning). P5 fixed item (a) with Raft log
replication and removed the recheck: every quorum violation fails the nightly.

Nightly red on quorum seeds is expected until P4 if the failure is item (p) (V4); any
other quorum violation is new. A green nightly does not show that (p) is fixed: the 8
scheduled runs of 2026-12-14 to 2026-12-21 were all green with (p) unfixed. The nightly
is an ongoing guard; the proof is the stress comparison below.

**V2: async, seeds 1, 2, 7 → item (e), expected.** Every failing window starts within
about 1 s of a primary kill, restart or isolation (k2 at node-c's kill in seed 1, k2 at
node-b's restart in seed 2, all five keys at the isolate-primary faults in seed 7). A
`+OK` write is followed by reads that never see it: async mode acknowledges before any
replica has the write. Unchanged with `--quorum-error-as unknown`.

**V3: quorum with `--reads any`, seed 5 → by design, not a defect.** All five keys fail
within 0.1 s of node-c resuming from a 13 s pause: c4 writes `k0=c4-152`, then reads the
older `c5-94` from node-c, which is still catching up. Reads from replicas are eventually
consistent by design; this run shows the checker catches stale reads. Linearizable reads
from replicas are P6.

**V4: nightly run 49141811033, 3 nodes, quorum, seed 2 (300 s) → new item (p).** All five
keys fail within 3 s of node-c's pause at 265.9 s (17:46:41). Every read after that
returns the state of 17:46:22 (writes numbered about 5720–5800), and about 2 200 writes
acknowledged by node-c and node-a with `+OK` between 260 s and 265.9 s are never read
again: an acknowledged quorum write was rolled back. The smallest window (k0, 5 ops):
`get k0 -> 'c4-5973'` at 265.94 s, then `get k0 -> 'c8-5724'` (written at 246.97 s) from
node-b at 269.16 s. Rechecked with `--quorum-error-as unknown`: violation on CI,
inconclusive within the 60 s budget locally; not item (a), since the lost writes were
answered `+OK`. Timeline from the node logs: during the 400 ms latency fault
(248–260 s) node-b logged "now follows primary node-c" at 17:46:34.739 and "WON the
election" 45 ms later, promoted itself with its 17:46:22 state (its last sync, seq 6306)
while node-c also led; after node-c paused, node-a followed node-b and adopted its
state (Merkle repair, 17:46:43), and the workload's clients moved to node-b. Reproduced
locally with the same seed and settings in 1 of 3 runs
(`20261213-234708-n3-quorum-s2`: node-b "WON" 39 ms after following node-c, then
served an older value than node-c had 31 ms before). The fault schedule is fixed by the
seed; the race is not.

### Item (p) stress baseline (before P4)

`python -m miniredis.testing.chaos.stress`: 3 nodes, quorum, 130 s per run, 6 clusters at
a time. The schedule repeats the V4 shape three times per run: 400 ms ± 200 ms latency on
every link for 18–24 s, then 1–3 s later the current primary is paused or isolated for
8–11 s. A run counts as a violation only if it is not linearizable even when refused
quorum writes may have been applied, so item (a) is reported separately.

| Product code | Tool commit | Seeds | Runs | Violation | Item (a) only | Inconclusive | Failed |
|---|---|---|---|---|---|---|---|
| `main` at 026a37f (Bully) | 7c8848b | 1–30 | 30 | **7** (1, 4, 14, 15, 22, 24, 30) | 0 | 0 | 0 |
| `feat/raft-election` at 8746447 (Raft) | 7c8848b (unchanged) | 1–30 | 30 | **0** | 0 | **0** | 0 |

After P4 all 30 runs were linearizable, and leadership moved in every one (2 or 3
different primaries served writes per run; `artifacts/stress/20261223-111740`).

In all 7 violating runs the node logs show the cause of (p): a node promoted itself while
another primary was leading and was neither paused nor isolated. That also happened in 6 of
the 23 linearizable runs, without a client seeing it. If P4 changed nothing, 30 clean runs
would have a chance of about 0.04% (at 7 in 30).

Earlier sets, not used for the comparison: with 10–14 s of latency, more than 40% of the
latency faults caused no election and 3 of 30 runs were violations (seeds 6, 20, 27, tool
commit 04ecfe7); the schedule was then changed and tried on seeds 101–118 (6 of 18). One of
those 6 (seed 109) has no overlap of primaries: leadership moved from node-c to node-b and
back within 2 s, and node-c led again from the state it had copied before node-b's last
acknowledged write.

## 3. Known items (a)–(r)

**Top severity: (h) and (p).** (p): an election can roll back writes acknowledged by a
quorum (V4); fix in P4. (h): after a partition heals, a replica accepts and acknowledges a
FENCED_SET that is never replicated, so the cluster diverges silently; fix in P4/P5.
**(h) is fixed** in P4, commit 5b35c46 (FENCED_SET refused with `-READONLY node is not
primary` on a non-primary; the monitor no longer reopens a replica's gate).
**(p) is fixed** in P4, commit 8746447, under Raft (the default election): a node that missed
a quorum-acknowledged write gets no vote. Bully, now a lab mode, keeps the defect.

### Failover time, before and after P4

3-node in-process cluster, quorum mode, Windows 11, Python 3.11: the leader is stopped and
the time to the first write a new leader accepts is measured, median of 10 runs
(`scripts/bench_failover.py`).

| Election | Median | Range |
|---|---|---|
| Bully, before P4 (the default then) | 3.75 s | 3.64–4.44 s |
| Bully on the P4 branch (lab mode), same session as Raft | 3.77 s | 3.45–4.39 s |
| Raft (P4 default) | 1.86 s | 1.59–2.31 s |

| Item | Result | Test | Root cause | Fix in |
|---|---|---|---|---|
| (a) failed quorum write visible on a replica | **Confirmed** | `test_writes.py::test_a_*` | Replicas apply a write as soon as it arrives (`replicator.py:288`); the primary decides afterwards whether a quorum acked (`replicator.py:888-914`). A write answered `-ERR quorum not reached, write not applied` stays on every replica that acked, is readable there and survives if that replica becomes primary. The checker shows both views: violation with `--quorum-error-as fail`, linearizable with `unknown`. | **Fixed in P5** (`feat/raft-log-replication`) under Raft: entries apply only at commit, and a write that may still commit is answered `-ERR write outcome unknown (...)`; Bully and Ring (lab modes) keep it |
| (b) wall-clock epochs and skew | **Confirmed** | `test_election.py::test_b_*` | A ring election proposes `int(time.time_ns())` (`ring.py:222`), not `max(current + 1, now)` as Bully does (`leadership.py:79`). A node whose clock is behind proposes an epoch every node ignores as obsolete (`ring.py:327`); a node ahead pushes the epoch far forward. Explains the flaky `test_old_primary_restart_rejoins_as_replica_and_catches_up[ring-async/ring-quorum]` (rejoined node one epoch above the failover epoch), both still `xfail(strict=False)`. | **Fixed in P4, 8746447** (Ring uses `lab_epochs.next_epoch`; Raft terms never read a clock). The ring rejoin tests stay `xfail(strict=False)` for a separate Ring race (see flaky_tests.md) |
| (c) unbounded parser buffer | **Confirmed** | `test_protocol_and_mutex.py::test_c_*` | No bulk-length limit (`protocol.py:332`; Redis caps at 512 MB) and no header-line limit (`protocol.py:247`): `$2000000000` makes a connection buffer up to 2 GB, a header without CRLF grows forever, and each read rescans the buffer. `server.py` `handle_connection` never caps it. | P12 |
| (d) README startup order elects node-c | **Confirmed**, "Three-Node Demonstration" only | `test_election.py::test_d_*` | In "Three-Node Demonstration" node-b and node-c list each other as peers, form a majority before node-a starts and Bully elects node-c; the README's next step (`cli_client --port 6380`, `SET`) reaches a replica. The "Manual Multi-Node Startup" commands (replicas know only node-a) elect node-a, checked with 3, 15 and 30 s gaps. Only those commands are affected. | **Fixed in P6** (milestone B): a follower redirects (`-LEADER <node-id> <host:port>`) and the CLI follows, so the README's CLI step reaches the leader whichever node wins; `test_d_readme_three_node_demonstration_reaches_the_leader` runs the README's commands and CLI session |
| (e) async mode loses writes on failover | **Expected, shown** | `test_writes.py::test_e_*` | Async mode acknowledges before any replica has the write (README). With replication from node-a blocked, a `+OK` write is gone after failover; the recorded history is a checker violation ending in that write. | By design; quorum is the default since P5 |
| (f) quorum throughput | **Measured** | `scripts/bench_quorum.py` | This machine: 1 client 270.5 ops/s (p50 3.3 ms), 50 clients 306.8 ops/s (p50 157 ms); with the ledger 287.4 and 309.9 ops/s. Different machine (your earlier baseline): about 640 ops/s at 1 client and 610 at 50. Every reply `+OK`. The ceiling is flat in both: adding clients adds only latency, because `WritePath.commit` holds the commit lock across the whole quorum round trip (`write_path.py:167-182`), so one write is in flight at a time. The absolute numbers depend on the machine and logging; the shape does not. | P9 |
| (g) RA gather returns CancelledError | **Confirmed** | `test_protocol_and_mutex.py::test_g_*` | `asyncio.gather(..., return_exceptions=True)` returns a cancelled peer request as `CancelledError` (a `BaseException`), which `isinstance(result, Exception)` at `ricart_agrawala.py:268` misses; unpacking raises `TypeError` and the resource stays `WANTED`, so every later acquire is refused "already pending". | P12 |
| (h) FENCED_SET on a replica returns +OK | **Confirmed. Top severity** | `test_writes.py::test_h_*` | FENCED_SET's `plan()` (`strings.py:178-180`) checks only the write gate, never `WritePath.refusal()`. A replica's gate starts closed ("node is not primary") but the majority monitor reopens it on any node when a partition heals (`cluster.py:223`); from then on FENCED_SET on that replica is applied locally, acknowledged, and never replicated: the replica diverges. A replica accepts and acknowledges a write after a partition heals: silent divergence, with no fault in progress. | **Fixed in P4, 5b35c46** |
| (i) empty READONLY reason | **Confirmed** | `test_writes.py::test_i_*` | FENCED_SET's quorum failure is `-READONLY quorum write failed: ` (`strings.py:219`): it formats the gate's reason, which is empty while the gate is open; it also uses a READONLY code where SET says `-ERR quorum not reached`. The golden reply (`tests/golden/replies.json`) records it. | P12 |
| (j) key locked after an unpersisted EXEC commit | **Confirmed** | `test_writes.py::test_j_*` | If the coordinator's ledger refuses the committed `TXN` entry (`write_path.py:218`), the transaction is COMMITTED but unapplied on the coordinator; `finish()` releases keys only when applied (`participant.py:87`), so the keys stay locked on the primary (every read and write refused) while replicas have the values, until a restart or snapshot install. | **Fixed in P5** (`feat/raft-log-replication`): the TXN entry goes through the Raft log and is applied once per transaction |
| (k) snapshot markers under write load, minority symptom | **Mechanism shown; markers not reproduced** | `test_election.py::test_k_*` | Two pieces. (1) One probe round in which no peer answers within 0.5 s closes the write gate; there is no grace round (`cluster.py:146-167`). (2) In-process tests run all nodes on one event loop, and the ledger fsynced synchronously on it (`ledger.py:637` before 904dd66, policy `always` by default), so one stall longer than 0.5 s makes every node miss its round at once: all report "minority partition". Local fsync is 0.7 ms p50 / 1.5 ms p99, so the stall source on Windows CI is unproven (slower disk, or CPU starvation). Markers travel on the replication links behind queued writes (`snapshot.py:8`); under the same stall they miss the 5 s deadline. 0 failures of the snapshot write-load test's assertions in 15 runs under load here. | P7 (markers); gate: no majority monitor under Raft (P4); fsync: **fixed** in 904dd66 (fsync on the ledger's own thread; `test_k_a_slow_fsync_no_longer_stalls_the_loop`) |
| (l) post-session hang | **Fixed** (0b4cbea, 83f49a3, 04d1cda, 7762d92) | `test_peer_channel.py`, `test_node_stop.py`, `test_harness.py`, `tests/conftest.py` | Reproduced 7 times in 30 runs of two tests under load. The tests pass; then `pytest_unconfigure` runs `gc.collect()` and gRPC's aio shutdown joins the completion-queue poller thread, spinning with the GIL held, until the faulthandler watchdog exits 1 after 60 s. The leaked object was the completion callback of a `ReplicateWrite` call that `Link.close()` cancelled and whose channel it closed without waiting for the cancelled batch to be delivered; `Node.stop()` also stopped the gRPC server before closing the links. `call.cancel()`, `Channel.close()` and even `await call.code()` return before the core delivers a cancelled batch to the loop (its status is set locally). Fix: `peer_channel.cancel_in_flight` cancels in-flight calls in the core only and waits, for all calls together and at most 1 s, on each call's invocation task, which ends once the cancellation is delivered; `close_peer_channels` then closes the channels. Every channel owner closes through it (Link, heartbeat, time sync, majority monitor, elections, gossip, membership, mutex, replicator incl. its one-shot channels, snapshot, txn rpc); channels dropped while running are closed in the background and awaited at stop. `Node.stop()` (`shutdown.py`): client TCP server, background tasks together, outbound channel owners together, gRPC server stopped and awaited until terminated, ledger; idempotent and safe after a failed start. The conftest drain is now a session-end check that fails, naming each leftover and where it was opened, if a channel, server or pending call callback is alive after 2 s; it found elections built without a node leaving their failure detector open (fixed in 7762d92). Acceptance, with the drain removed and under full-suite load: join-learner and snapshot write-load tests 30 of 30 each, 0 hangs, 0 leftovers. Full suite 268.3 s (main: 268.5 s), same slowest tests. Follow-up: on Python 3.12 and 3.13 this order hung `Node.stop()` whenever a client was connected, because there `Server.wait_closed()` waits for every client connection to end, and an `EXEC` ends only once the transaction manager stops, in a later step; every CI run after PR #14 failed on 3.12 and 3.13 in five `test_transactions.py` tests. `stop()` now first only stops listening, and closes the client connections itself after the background tasks and outbound channels. A second gap, seen on Windows / py3.11 (run 50843085559): a task cancelled while closing its channels skipped the close; `close_peer_channels` now finishes it before passing the cancellation on. | Done |
| (m) other flaky entries | See below | | | |
| (n) deeply nested arrays (new) | **Confirmed** | `test_protocol_and_mutex.py::test_n_*` | Arrays nest by recursion (`protocol.py:253`, `:363`, two frames per level): about 500 nested `*1` headers (2 KB) raise `RecursionError`, not `ProtocolError`; the server logs it as an unexpected error and drops the connection. The fuzz target tolerates it until fixed (`FUZZ_STRICT=1` to see it). | P12 |
| (o) lenient length parsing (new) | **Confirmed** | `test_protocol_and_mutex.py::test_o_*` | Lengths go through `int()` (`protocol.py:300`), which accepts `" 1"`, `"+1"` and `"1_0"` (= 10). | P12 |
| (p) stale Bully winner rolls back acknowledged quorum writes (new) | **Confirmed** (nightly V4; local 1 of 3 at seed 2) | `test_election.py::test_p_*` (deterministic) | Three steps. (1) A lower-priority node whose Election probe to the higher-priority peer times out declares victory (`election.py:316-333`, `_probe_higher_peer` returns False on timeout, `:367-370`), even when it has just accepted that peer's Coordinator: `accept_coordinator` (`:561-579`) resets `_is_electing` but does not stop the round already running. (2) `_catch_up_before_leading` compares positions only among peers that answered `GetProgress` (`leadership.py:365-370`); peers that time out count as not newer, and no majority of answers is required, so a stale node leads. (3) Followers then adopt the new leader's state, older than what they acknowledged, and the writes acknowledged by the previous quorum are gone on every node. The test blocks node-b's Election and GetProgress RPCs (in place of the latency timeouts) after node-b missed `SET k new` (acknowledged by node-c + node-a): node-b leads and every node reads `old`, 10 of 10 runs. | **Fixed in P4, 8746447** under Raft (the default): the voting rule; Bully keeps it (lab mode) |
| (q) snapshot marker from a member joined since the snapshot began (new) | **Confirmed**. Medium: lab-mode snapshots fail while membership changes; no data is lost | `test_snapshot_markers.py::test_q_*` (deterministic) | A node fixes a snapshot's channels from its peers when it records (`snapshot.py:201`). `update_peers` (`snapshot.py:140`, called from `node.py:412`) can add a member while the snapshot runs. `handle_marker` checks the sender against the current peers (`snapshot.py:168`) but looks it up in the snapshot's channels (`snapshot.py:185`): a marker from the new member raises `KeyError`, the `SnapshotMarker` servicer (`replicator.py:622`) returns gRPC UNKNOWN to the sender, and the snapshot is FAILED. Seen in CI run 49337982349 (macos-latest / py3.13, on bf05298): `test_learner_takes_part_in_locks_and_snapshots`, `node-d: INCOMPLETE (marker to node-b undeliverable: UNKNOWN: Unexpected <class 'KeyError'>: 'node-d')`; node-b had recorded on node-a's marker before it learned of the newly joined learner node-d. Fix: refuse a sender not among the snapshot's channels (`unknown_sender`, as `update_peers` intends), and agree on the participants when the snapshot starts | P7 |
| (r) Ring rejoin race (new, P4) | **Confirmed**, flaky. Low severity, lab-only: Ring is a lab mode (`lab_mode` required); no second primary, no data lost | `test_leader_recovery.py::test_old_primary_restart_rejoins_as_replica_and_catches_up[ring-async]`, `[ring-quorum]` (`xfail(strict=False)`, about 3%: 2 of 60 with a data dir, 0 of 60 in memory, under suite load) | After failover to node-c, the restarted old primary node-a sometimes runs its own ring election before it has adopted node-c's epoch. The round still ends with node-c as the only primary (the test's `primaries() == ["node-c"]` check passes), but `lab_epochs.next_epoch` gives it the next epoch, so node-a ends one epoch above the failover epoch and `election_epoch == failover_epoch` fails. Not item (b): since 8746447 the epoch is always newer, never a wall-clock value. Same family as Ring's other startup races: a restarting node does not wait to hear the current coordinator before it campaigns | Not planned unless Ring leaves lab mode |

### Known-item xfails under `--runxfail`

Each known-item xfail is `strict=True` with `raises=` the exception its check raises,
so it counts as xfailed only when that check fails. Setup and preconditions raise
`KnownItemSetupError` (`tests/known_items/_setup.py`), which no xfail accepts: a broken
setup is an error, not an expected failure. `tests/known_items/conftest.py` refuses to
collect a known-item xfail without `strict=True` and `raises=`. Run with
`pytest --runxfail tests/known_items` (Windows, Python 3.11), every xfail fails on its check:

| Test | `raises=` | Failing check |
|---|---|---|
| `test_election.py::test_b_ring_election_epoch_is_newer_than_the_current_one` | `AssertionError` | `:39` `assert proposed > current` (proposed is 5 s behind) |
| `test_election.py::test_d_readme_three_node_demonstration_makes_node_a_primary` | `AssertionError` | `:90` `assert 'node-c' == 'node-a'` |
| `test_election.py::test_p_a_quorum_acknowledged_write_survives_an_election` | `AssertionError` | `:215` `assert [b'old', b'old', b'old'] == [b'new', b'new', b'new']` |
| `test_protocol_and_mutex.py::test_c_a_bulk_string_longer_than_the_limit_is_refused_at_its_header` | `pytest.fail.Exception` | `:35` `DID NOT RAISE ProtocolError` |
| `test_protocol_and_mutex.py::test_c_a_header_line_without_crlf_is_bounded` | `pytest.fail.Exception` | `:57` `DID NOT RAISE ProtocolError` |
| `test_protocol_and_mutex.py::test_n_deeply_nested_arrays_are_a_protocol_error[try_parse, try_parse_response]` | `RecursionError` | `protocol.py:250` maximum recursion depth exceeded |
| `test_protocol_and_mutex.py::test_o_non_digit_lengths_are_refused[$ 1, $+1, $1_0]` | `pytest.fail.Exception` | `:86` `DID NOT RAISE ProtocolError` |
| `test_protocol_and_mutex.py::test_g_a_cancelled_peer_request_fails_the_acquisition_cleanly` | `TypeError` | `ricart_agrawala.py:287` cannot unpack non-iterable CancelledError object |
| `test_snapshot_markers.py::test_q_a_marker_from_a_member_joined_since_the_snapshot_began_is_refused` | `KeyError` | `snapshot.py:185` `KeyError: 'node-d'` |
| `test_writes.py::test_a_failed_quorum_write_is_not_visible_anywhere` | `AssertionError` | `:97` `assert b'v' is None` (replica store) |
| `test_writes.py::test_i_fenced_set_quorum_failure_names_its_reason` | `AssertionError` | `:111` no reason in `'READONLY quorum write failed: '` |
| `test_writes.py::test_h_fenced_set_on_a_replica_is_refused` | `AssertionError` | `:133` `reply.startswith(b"-")`: got `+OK` |
| `test_writes.py::test_j_keys_are_released_after_an_unpersisted_commit` | `AssertionError` | `:199` acct:a still locked on node-a |

The item (p) setup confirms, before the scenario write, that one probe write through
node-c is acknowledged by both node-a and node-b (`confirm_replication`); being caught
up is not enough, since node-c's channel to the restarted node-a can still refuse (CI
runs 49201420693 and 49205997083).

### TODO(P3) items in the code

- **B904** (`protocol.py:303`, `:329`, `centralized.py:124`, `ricart_agrawala.py:318`, `cli_client.py:307`):
  not a defect. Raising inside `except` without `from` only sets the implicit
  `__context__` ("During handling of the above exception..."); no caller reads
  `__cause__` or `__context__`. Comments now say so; P12 may add `from exc` for clearer tracebacks.
- **centralized.py union-attr race** (`:161`, `:219`): not reachable. `_primary_stub` is
  assigned only in `__init__` and `set_role()` (`centralized.py:65`, `:81`), always to a
  new stub; it is never cleared, so it cannot be `None` after the caller's check.
  `set_role()` closing the old channel while a request is in flight fails that one RPC
  with a gRPC error, which the caller already handles.

### (m) Flaky entries in `docs/chaos/flaky_tests.md`

Each test below ran 15 times in its own pytest process while three other processes ran
`test_leader_recovery.py` and `test_transactions.py` in a loop (logs in `artifacts/p3-stress/`).

| Test | Result | Explanation |
|---|---|---|
| `test_join_learner_catches_up_then_becomes_voter` | 12 pass, 3 post-session hangs, 0 assertion failures; after the conftest drain 30 of 30 pass; after the (l) fix, without the drain, 30 of 30 under full-suite load | The "load-dependent failure, assertion not captured" is item (l): the test passes, then the process hangs and the watchdog exits 1. |
| `test_snapshots_during_concurrent_writes_are_consistent_cuts` | 11 pass, 4 post-session hangs, 0 assertion failures; after the conftest drain 30 of 30 pass; after the (l) fix, without the drain, 30 of 30 under full-suite load | Same hang. The CI symptoms (markers missing, minority) are item (k). |
| `test_in_flight_writes_are_recorded_as_channel_state` | 14 pass, 1 failure | Reproduced: `assert [2, 3] == [1, 2, 3]`, as on CI. The test relies on 150 ms simulated latency keeping three writes in flight; under load write 1 arrives before node-b records. A test timing assumption: it should hold the link (e.g. a paused link) instead of relying on latency. Test-side fix (P7). |
| `test_divergent_replica_is_corrected_key_by_key` | 15 pass | The four-test minority failure on Windows CI is item (k)(2); not reproduced locally. |
| `test_concurrent_clients_get_contiguous_logged_sequences` | 15 pass | Same as above. |
| `test_isolated_configured_primary_never_self_promotes` | 15 pass | Fixed in P1; the single-run hang it showed is item (l). |

## 4. Resources (item D)

Peak per container over the run (`docker stats`, recorded in `verdict.json` under
`containers.peak`):

| Cluster | Runs | Peak memory per node | Total for the nodes | Peak CPU per node | Toxiproxy |
|---|---|---|---|---|---|
| 3 nodes (6 links) | 8 × 120 s | 26.4–32.6 MiB | 78–88 MiB | 28–51 % | 8–11 MiB, 10–19 % |
| 5 nodes (20 links) | 1 × 120 s | 28.3 MiB | 137 MiB | 56 % | 22 MiB, 28 % |

Five nodes cost about 1.6× the memory and the per-node CPU stays below 60 %; a 300 s
run fits a standard GitHub runner (2 vCPU, 7 GB) with a wide margin. The nightly
keeps the one 5-node quorum run.

## 5. Checker performance

Synthetic histories of 20 000 operations, 10 clients, 5 keys: a clean history checks in
0.7 s (1 % unknown results) and 1.1 s (5 %); the same history with one stale read
injected at the end or in the middle is refuted in 0.7–1.5 s, shrunk to a window of
5–10 operations. Before the window scan and the unknown-write simplifications the
injected violation stayed inconclusive after the full 60 s budget.

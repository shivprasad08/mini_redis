# Production hardening: status

Phases P1–P17 (`P<n>`, separate from the README's course milestones M1–M20). Read this
file at the start of every working session; update it on the branch that changes it.

Last updated: 2026-12-25, on `test/per-test-leak-check` (from `main` at 67075aa).

## Phases

| Phase | Scope | State |
|---|---|---|
| P1 | Repo hygiene, tooling and CI | Done (PR #1) |
| P2 | Refactor for change, no behavior change (command registry, `WritePath`, one config system) | Done (PR #1) |
| P3 | Correctness testing: chaos runs, linearizability checker, property tests, baseline report | Done (PR #1; follow-ups #11–#14, #20, #21) |
| P4 | Raft leader election: terms, pre-vote, voting rule, leader lease; fixes items (p), (h), (b) | Done (PR #24, merged 2026-12-23): (a) terms, persistence, pre-vote; (b0) sync code moved to `replication/sync.py`; (b) voting rule, replica history checks, term rule on replica RPCs; (c) lease and stickiness tests, timing checks at config load; (d) item (h) fixed; (e) Raft default, items (p) and (b) fixed, 1,000-run simulator; (f) stress 0/30, failover 1.86 s, docs |
| P5 | Raft log replication: commit on quorum, then apply; fixes (a), (j); quorum becomes the safe default (e) | Planned |
| P6 | Reads and docs: linearizable reads from replicas, redirects, README startup commands (d) | Planned |
| P7 | Snapshots: marker delivery under load (k), markers from new members (q) | Planned |
| P8 | Not defined yet | — |
| P9 | Throughput: the commit lock held across the quorum round trip (f) | Planned |
| P10 | Not defined yet | — |
| P11 | Not defined yet | — |
| P12 | Limits and hardening: parser limits (c, n, o), RA gather (g), FENCED_SET quorum reason (i), fsync off the event loop (k) | Planned |
| P13–P17 | Not defined yet | — |

Only the scopes above are recorded in the repo (baseline report, test reasons, TODO tags).
The undefined phases are left blank on purpose rather than guessed.

## Open items

From [docs/chaos/baseline_report.md](../chaos/baseline_report.md), section 3:

| Item | Summary | Fix in |
|---|---|---|
| (a) | A refused quorum write stays on the replicas that acked it | P5 |
| (b) | Ring election epochs come from the wall clock | **Fixed** in P4 (8746447) |
| (c) | Unbounded parser buffer | P12 |
| (d) | README "Three-Node Demonstration" elects node-c | P6 |
| (e) | Async mode loses acknowledged writes on failover (by design) | P5 (quorum default) |
| (f) | Quorum throughput ceiling (commit lock) | P9 |
| (g) | Ricart–Agrawala gather returns `CancelledError` | P12 |
| (h) | FENCED_SET on a replica returns `+OK` after a partition heals (top severity) | **Fixed** in P4 (5b35c46) |
| (i) | Empty READONLY reason on FENCED_SET quorum failure | P12 |
| (j) | Key locked after an unpersisted EXEC commit | P5 |
| (k) | One missed probe round closes the write gate; event-loop fsync stalls | Gate part fixed under Raft in P4 (no majority monitor); P7, P12 |
| (n) | Deeply nested arrays raise `RecursionError` | P12 |
| (o) | Lenient length parsing | P12 |
| (p) | A stale Bully winner rolls back quorum-acknowledged writes (top severity) | **Fixed** under Raft in P4 (8746447); Bully keeps it (lab mode) |
| (q) | Snapshot marker from a member that joined during the snapshot | P7 |
| (r) | Ring rejoin race: a restarted old primary ends one epoch above the failover epoch (lab-only, low) | Not planned unless Ring leaves lab mode |

Fixed: (l) post-session hang (PR #14, follow-ups in PR #21).

Flaky tests and their status: [docs/chaos/flaky_tests.md](../chaos/flaky_tests.md).

## P4 acceptance (from the brief)

- `test_p_a_quorum_acknowledged_write_survives_an_election` and the (h) and (b) xfail tests
  pass with their xfail marks removed; the `strict=False` ring rejoin xfails resolved or
  removed with a reason.
- New tests for votes, term persistence across restart, pre-vote, the lease and leader
  stickiness.
- Election safety: at most one leader per term across 1,000 randomized in-process runs.
- Stress proof: `python -m miniredis.testing.chaos.stress`, seeds 1–30, 0 violations and
  0 inconclusive (baseline on `main`: 7 of 30). Both counts in the PR description.
- Full suite green on Python 3.11, 3.12 and 3.13 (containers), with wall time against `main`.

## Next steps

1. `test/per-test-leak-check` (test-only so far): a per-test leak check (tests/leak_check.py)
   and the leaks it found. The single-process lease-expiry cascade seen after PR #25 came
   from a test, not from the fsync thread: when
   `test_new_leader_completes_a_prepared_change_before_its_own` failed, its 10 ms
   `EpochMonitor` sampler kept running into every later test (it failed in all 3 cascading
   runs and in none of 19 others; left running on purpose, 2 of 3 runs cascaded, 0 of 3
   controls). With the fixes, 10 single-process Windows py3.11 runs: 0 cascades, 6-8 lease
   step-downs each. PR #25 stays.
2. Fixed on the same branch (product): gossip opened a peer channel for a PingReq served
   after `Gossip.stop()` (node shutdown stops gossip before the gRPC server), and nothing
   closed it; `_ping` now returns early once stop() has begun.
   PR CI run 51625021784 follow-up: `test_quorum_write_fails_without_majority` (and eight
   other replication tests) never closed their Replicator: test fix; `Replicator.aclose()`
   also closes channels in reconnect backoff. The py3.13 session error ("1 pending call
   callback held by tuple") was the check itself: since Python 3.13,
   `gc.get_referrers(*objs)` lists its own argument tuple; nothing was left running.
   Containers on 17e0aeb, single process with coverage, 3 runs each: 3.11 and 3.13 all
   1816 passed, 0 leak-check failures (one 3.13 run: 14 xfailed, 1 xpassed, item (r)).
   `test_new_leader_completes_a_prepared_change_before_its_own` failed once on windows
   py3.11 (lease expired during the propose, no cascade): flaky row, open, with dead_voter.
3. Open: one run left 9 gRPC channels after `test_join_refused_without_majority`; not
   reproduced in 19 runs since.
4. After this branch merges, before P5: root cause of
   `test_dead_voter_fails_locks_and_snapshots_fast_until_removed` (7 of 10 single-process
   runs fail: `LEAVE node-d` times out), same approach as the cascade; together with
   `test_new_leader_completes_a_prepared_change_before_its_own` (lease or config-change timing).
5. P5: Raft log replication (items (a), (j); quorum as the safe default).

## Ledger fsync off the event loop: behaviour

- Order: each record is written and flushed on the event loop, in commit order; the fsync
  runs on the ledger's own thread and covers every record written before it started.
- Acks: client replies, replica acks, PREPARE votes, 2PC decisions, checkpoints and repairs
  wait for the fsync covering their record (`always`, `batch`). Under quorum, `+OK` means
  the leader and a majority's replicas fsynced the write (`test_durability.py`).
- Read-before-durable window (approved): a write is applied before its fsync returns. A read
  can see a write that is not durable yet. On a single node and in async mode an OS crash or
  power loss in that window loses it (its writer never got `+OK`); pinned by
  `test_single_node_a_read_can_see_a_write_an_os_crash_would_lose`. Under quorum what a read
  sees is already durable on a majority's replicas.
- Fail-stop: a failed write or fsync fails waiting writes ("applied but not durable") and
  halts the node until restart: every command except ROLE is refused with
  `-ERR node halted: ledger failed (...); restart required`, a leader steps down, a halted
  Raft node never campaigns. Restart replays the durable ledger; the node rejoins as a
  replica (`test_a_failed_fsync_halts_the_leader_until_a_restart`).

## Ledger fsync off the event loop: measurements

Windows 11, Python 3.11.9, local SSD. `scripts/loop_stall.py`: three in-process nodes on one
event loop (as in the tests), data dirs, `--fsync always`, quorum writes, 8 clients, 30 s;
a 5 ms monitor measures loop lag (Windows timers tick every ~15.6 ms, so only the 50, 150 and
500 ms stall counts are meaningful); every `os.fsync` is timed by caller and thread.
`--slow-fsync-ms N` adds N ms to each ledger fsync (a slower disk, as on CI runners).
Suite: six parallel parts, with a per-test WARNING log (step-downs, `leader_write` re-steers).

Before (`main` at 9daf24a):

| Run | Loop time in ledger fsync | Max fsync | Stalls >50/150/500 ms | Step-downs | Writes/s |
|---|---|---|---|---|---|
| Idle, 3 runs | 3.9–4.4 s of 30 s (13–15%) | 42–76 ms | 0–1 / 0 / 0 | 0 | 48–55 |
| Under full-suite load, 3 runs | 6.6–6.9 s of 30 s (22–23%) | 18–61 ms | 0–1 / 0 / 0 | 0 | 84–92 |
| `--slow-fsync-ms 100` | 22.3 s of 30 s | 192 ms | 178 / 17 / 0 | 5 (lease expired), term +4 | 2.1 |
| `--slow-fsync-ms 300` | 22.9 s of 30 s | 359 ms | 61 / 60 / 7 | 12 (lease expired), term +12 | 0.7 |

Writes/s rises under load because other processes raise the Windows timer resolution;
throughput is not comparable across those two rows.

- Full suite, 3 runs: 109, 108, 113 s (median 109 s); 1,798 passed each. Step-downs 9 and
  re-steers 8 in every run, all in tests that cause them on purpose (partitions, the
  stalled-leader and lease-expiry tests, the `leader_write` helper tests): 0 incidental.
- Merkle repair test (`test_repair_command_fixes_corrupted_and_dropped_keys`) 20 times:
  20/20, 0 re-steers, 0 step-downs.
After (904dd66): every ledger fsync runs on the ledger's thread; 0 ms of loop time.

| Run | Loop time in ledger fsync | Fsync on the thread: p50 / p99 / max | Stalls >50/150/500 ms | Step-downs | Writes/s |
|---|---|---|---|---|---|
| Idle, 3 runs | 0 | 1.8–2.0 / 14–16 / 71–133 ms | 0 / 0 / 0 (max lag 5–11 ms) | 0 | 47–54 |
| Under full-suite load, 3 runs | 0 | 1.3–1.5 / 8–10 / 28–151 ms | 0 / 0 / 0 (max lag 5–8 ms) | 0 | 73–91 |
| `--slow-fsync-ms 100` | 0 | 105 / 337 / 393 ms | 6 / 0 / 0 (max lag 72 ms) | **0** (before: 5), term +0 | 7.1 (before: 2.1) |
| `--slow-fsync-ms 300` | 0 | 305 / 374 / 395 ms | 0 / 0 / 0 (max lag 45 ms) | **0** (before: 12), term +0 | 3.1 (before: 0.7) |

Each fsync is slower on the thread (p50 1.3–2.0 ms against 0.7 ms) because the three nodes'
fsyncs now overlap on one disk instead of running one at a time on the loop. Steady
throughput is unchanged: writes still serialize on the commit lock across the quorum round
trip (item (f), P9), so concurrent writes rarely share an fsync (about 3 fsyncs per write
before and after).

- Full suite, 3 runs: 112, 107, 104 s (median 107 s; before 109 s); 1,812 passed each
  (1,798 + 14 new). Step-downs 10 (the same 9 plus the new fail-stop test), re-steers 8:
  0 incidental, as before.
- Merkle repair test 20 times: 20/20, 0 re-steers, 0 step-downs (as before).
- Mutation check: with the fsync run inline on the loop again, 10 of the new tests fail
  (loop, order, ack, close, slow-fsync cluster test, quorum, single-node window, item (k));
  without the fail-stop, the fail-stop test fails; with acks not waiting, 15 fail; with the
  replica acking before its own fsync, the quorum test fails.
- Goldens 63/63, files unchanged (the harness's fake ledger gained `failed = None`).
- Containers on 2d984bc: 3.12 and 3.13 each 1812 passed, 4 skipped, 13 xfailed, 2 xpassed;
  3.11 the same except 14 xfailed, 1 xpassed (one non-strict Ring rejoin case, item (r)).
- Stress (seeds 1–30, frozen tool 7c8848b) on 2d984bc: 29 linearizable, 0 violations,
  0 inconclusive; seed 9 did not start (Docker: toxiproxy's host port 127.0.0.1:49213
  "already allocated") and was linearizable when re-run alone. Leadership moved in all 30
  (2 or 3 primaries). `artifacts/stress/20261223-174716`, seed 9: `20261223-180127`.

- Raft state (term/vote) file, out of scope (stays on the loop): a save costs p50 2.0–2.3 ms,
  p99 3.9–24 ms, max 6–58 ms (200 saves, 8 runs); it happens only on term or vote changes
  (0 in the steady runs; 19 and 53 in the slow-disk runs, max 40 and 55 ms on the loop).

## P4 results

- Stress (seeds 1–30, frozen tool 7c8848b): **0 violations, 0 inconclusive** (baseline 7/30).
- Failover, 3-node in-process, median of 10: Raft **1.86 s**, Bully 3.75 s before P4.
- Ring rejoin xfails: item (b) is fixed, but a second Ring race remains (item (r); 2 of 60 with a
  data dir), so both stay `xfail(strict=False)` with the reason updated. Ring is a lab mode.
- Docker (3 nodes + gateway, Raft): the `MINIREDIS_DOCKER_TESTS=1` docker failover test
  passes for raft, bully and ring; `verify_failover_recovery.py --algorithms raft` passes;
  manual `docker kill` of leader node-a: node-b won term 2, first `+OK` 1.95 s after the
  kill, and the pre-kill write survived on every node and through the gateway.
- Found there and fixed (6db0e9c): healthy Raft replicas answered SET with "minority
  partition"; they now say `-ERR node is not primary`. Goldens unchanged.
- `steer_election`: 82 test functions (94 collected items). Not used by the election-safety,
  vote, term, lease, stickiness and simulator tests (except the asymmetric-cut lease test);
  the (p) tests use it only for the initial leader.
- Docs: README "P4 — Raft Leader Election", baseline_report (stress row, (b)/(h)/(p) fixed),
  flaky_tests (ring rows fixed, three P4 test races).

Lease gap closed (da8a3f6): a write that waited for the commit lock while the leader's
lease ended (before the next tick) was refused with "minority partition". The write gate's
lease check now steps the leader down synchronously, so the write is refused with
`-ERR node is not primary` before anything is applied; under Raft a closed gate always says
"not primary", "minority partition" stays for Bully/Ring. Goldens unchanged (63/63).
Containers on da8a3f6: 3.11, 3.12, 3.13 each 1798 passed, 4 skipped, 13 xfailed, 2 xpassed.

PR #24 CI follow-up 2 (31d1270), CI run 51281636655: the 1,000-seed simulator test hit
the 60 s timeout (ubuntu and windows py3.11; on Windows the timeout ended the process, so no
FAILED line). It is now ten batches of 100 seeds: 15.5–16.0 s each at `--cpus=0.5` with
coverage. test_merkle's repair test (windows py3.13): node-a's lease ran out during a stall
and it stepped down (correct Raft behaviour; likely the ledger's synchronous fsync on the
shared event loop, item (k)). Writes after setup in the steered tests go through
`leader_write` / `leader_transaction`: retry only on `-ERR node is not primary` (refused
before anything is applied), steer the same node back in, log each re-steer, fail after 3.
Merkle repair test 20/20 on Windows (0 re-steers). Containers on 31d1270: 3.11 and 3.13
1797 passed, 4 skipped, 13 xfailed, 2 xpassed; 3.12 the same except 14 xfailed, 1 xpassed
(one ring rejoin case, item (r), failed as allowed).

PR #24 CI follow-up (3f51288): `test_fast_restart_before_failure_detection` timed out on
macos py3.12 and windows py3.13. Not a Raft bug: node-a restarts with its data dir and may
win term 2 (node-a won 6 of 50 under load), but the test waited for a leader other than
node-a. Now parametrized (data kept: any leader of a newer term; write log lost: never
node-a) with the deadline 3 * (T_min + T_max) + 1.5 s from the config; 50/50 under suite
load, 30/30 with `--cpus=0.5`. Added a RaftCore restart test, the simulator's end-of-run
liveness check and fast-restart scenario (with two mutation tests). Stress re-run on
3f51288 (seeds 1–30, tool unchanged): 30 linearizable, 0 violations, 0 inconclusive,
0 errors; leadership moved in 29 of 30 (seed 30 kept one primary);
`artifacts/stress/20261223-131433`. Local suite: 1782 passed, 4 skipped, 13 xfailed,
2 xpassed.

Pre-push checks (on e8c7189, after the replica refusal fix):

- Full suite in containers: 3.11, 3.12, 3.13 each 1774 passed, 4 skipped, 13 xfailed,
  2 xpassed (the non-strict ring cases), about 6 min each (on ef97ced: 1773 passed).
- Local wall time, six parallel parts: `main` 113 s (1,676 passed) vs branch 109 s (1,773 passed).

## P4 lease numbers

| Name | Setting | Default | Rule |
|---|---|---|---|
| H, heartbeat | `raft_heartbeat_ms` | 150 ms | H <= L/5 |
| T_min, election timeout | `raft_election_timeout_ms` | 1500 ms | timeouts drawn from [T_min, 2 T_min] |
| Drift margin | `raft_drift_margin_ms` | 500 ms | 0 < margin < T_min |
| L, lease | derived | 1000 ms | L = T_min - margin |

The lease ends L after the send time of the latest heartbeat (or vote) round a majority
acknowledged. A node that acknowledged it grants no vote for T_min, so a cut-off leader
stops writing about `margin` before anyone else can win. Clocks are monotonic only. The
rules are checked when the config loads. Tests: [test_raft_lease.py](../../tests/test_raft_lease.py).

## P4 test changes (e)

- Clusters default to Raft. `steer_election(cluster, winner)` (tests/test_leader_recovery.py)
  lets only the chosen node campaign until it leads and the others have synced from it, so
  tests that need a known leader do not depend on timeouts; under Bully/Ring it only waits.
- Tests that restart a Raft node use `data_dir=tmp_path`; `LocalCluster.start` refuses an
  in-memory Raft restart (it would forget its term and vote).
- Bully-only behaviour stays pinned to `election_algo="bully"`: the (h) gate test, the
  asymmetric-partition test and the (p) characterization. Raft has its own tests for each.
- Simulator: `python -m miniredis.testing.raft_sim --runs 1000`
  ([raft_sim.py](../../src/miniredis/testing/raft_sim.py)); six mutation tests break one
  mechanism each and check that the runs catch it.

## P4 decisions

- FENCED_SET on a non-leader: `-READONLY <reason>`. One recorded golden changed:
  `fenced_set_on_replica` (`+OK` was the item (h) defect) is now `-READONLY node is not primary`.
- A replica moves back to older state only from the leader it accepted for its current
  term, and only when that term is newer than its last applied write
  ([adoption.py](../../src/miniredis/replication/adoption.py)).
- Term rule: every replica-side request (write, heartbeat, sync, Merkle) carries the
  sender's term; lower is refused, higher is adopted and persisted, a leader steps down.
- Internal .proto changes so far: `RequestVote`, `LeaderHeartbeat` (election);
  `WriteOp.history_check/prev_epoch/prev_sequence`, `term` and `log_epoch/log_sequence` on
  progress, snapshot and Merkle messages (replication). Client protocol and ledger unchanged.

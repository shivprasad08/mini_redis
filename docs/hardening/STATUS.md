# Production hardening: status

Phases P1–P17 (`P<n>`, separate from the README's course milestones M1–M20). Read this
file at the start of every working session; update it on the branch that changes it.

Last updated: 2026-12-31, on `feat/p7-snapshots` (from `main` at 32e28db).

## Phases

| Phase | Scope | State |
|---|---|---|
| P1 | Repo hygiene, tooling and CI | Done (PR #1) |
| P2 | Refactor for change, no behavior change (command registry, `WritePath`, one config system) | Done (PR #1) |
| P3 | Correctness testing: chaos runs, linearizability checker, property tests, baseline report | Done (PR #1; follow-ups #11–#14, #20, #21) |
| P4 | Raft leader election: terms, pre-vote, voting rule, leader lease; fixes items (p), (h), (b) | Done (PR #24, merged 2026-12-23): (a) terms, persistence, pre-vote; (b0) sync code moved to `replication/sync.py`; (b) voting rule, replica history checks, term rule on replica RPCs; (c) lease and stickiness tests, timing checks at config load; (d) item (h) fixed; (e) Raft default, items (p) and (b) fixed, 1,000-run simulator; (f) stress 0/30, failover 1.86 s, docs |
| P5 | Raft log replication: commit on quorum, then apply; fixes (a), (j); quorum becomes the safe default (e) | Done (PR #28, merged 2026-12-29) |
| P6 | Linearizable reads (leader lease, ReadIndex, follower reads, opt-in stale reads), leader redirects and the README startup commands (d), client sessions with exactly-once writes (absorbs P11) | Done (PR #34, merged 2026-12-30) |
| P7 | Raft snapshots and log compaction (§7): segmented ledger, snapshots of all replicated state written off the loop, log cut behind the previous snapshot, restart from snapshot + log, InstallSnapshot replacing SyncSnapshot / Merkle re-sync / checkpoints on Raft nodes. Item (k) markers stay open; (q) is a separate PR | In progress (`feat/p7-snapshots`): milestones 1 and 2 committed; M2 stress 90/90 linearizable, containers 3.11/3.12/3.13 pass |
| P8 | Raft membership changes, with leadership transfer (`TimeoutNow`, Raft §3.10): a leader that stops hands over to an up-to-date follower instead of leaving the cluster to wait an election timeout (P9's planned-stop drain steps down by detaching; recorded 2027-01-01) | Not started; scope beyond these two items not defined yet |
| P9 | Throughput: the commit lock held across the quorum round trip (f); GC pauses on the event loop (s) | In progress (`feat/p9-throughput` from `main` at a7a5a66): M1 done ([p9_baseline.md](p9_baseline.md)); M2 staged a-f ([p9_m2.md](p9_m2.md)): M2a (checks at apply) done; item (t) (expiry decided by the log) fixed; M2b (commit wait out of the lock, batching, commit on the next message) done: write ceiling 210/s to ~2,970/s, approved in principle; after-M2b checks (2PC and WATCH ordering with writes in flight, pipelined read-your-writes and reply order, planned-stop drain, session retries) done and approved; leader profile at ~2,900 writes/s and batch-cap experiment done (no gain past 64); M2c and M2d dropped (decisions below); admission control (`--max-writes-in-flight`, default 512) and client backoff with jitter done; the overload freeze was a benchmark deadlock (fixed); ledger writes design approved ([p9_ledger_design.md](p9_ledger_design.md)): a1 + a2 (own records encoded once, checked cheaply, sampled full check) done; a4 (one callback per fsync, one shared commit deadline) done (~7-10% ceiling at full clock); (b) writer thread done: a 250 ms write stall no longer costs the lease, no throughput regression (gains past the ceiling), follower guard (success only once appended entries are durable) approved; 2PC: a follow-up transaction on keys a committed transaction still locks (not applied on a node yet) answers TRYAGAIN, retried by the smart client (approved 2027-01-02; before: a conflict abort, since the first 2PC version); M2e (follower ReadIndex batching, the in-flight rule with its simulator and node mutations) done: follower reads no longer cap at ~1,460/s (all of 5,378/s served, 0 errors, not saturated); M2f (`gc.freeze()` after startup and snapshot install) done: 1M keys, gen-2 pauses 59-124 ms to 6-7 ms, item (s) fixed; wrap-up before the PR: fix the test-harness port race (item (w)), `test_durability.py::test_quorum_ok_means_the_leader_and_a_replica_fsynced_the_write` (failed 1 run in 95 after (b), 6 in 180 under load) root-caused: test timing, no +OK before a majority fsync. node-c's gate was entered by the fsync of its NOOP commit marker, and the (b) guard made node-c's reply to the commit-only request wait for that fsync, so the leader never sent it the write (`KeyError`: node-c never appended it). Fixed (approved 2027-01-02): the follower guard waits only for records that changed the log (entries and truncations, `WriteLedger.wait_log_durable`), not commit markers; the test installs its gates only once every node has committed and made all it wrote durable. A leader's "not applied" reply after dropping a never-sent entry now waits until the truncate record is durable (`NodeLog.dropped_durable`; a failed fsync answers outcome unknown; approved 2027-01-02; before: a crash before the record was durable brought the entry back and a re-elected leader committed it, since (b) also on a process crash). The log simulator has a mode where writes become durable later (`raft_log_disk`: slow-link and crash-while-dropping faults): seeds 1-300 at 0.02 s and 0.1 s disk delays, 0 violations; the old reply is caught by 10 of the 300 seeds and by the scripted window on 20/20. M2e timeout path covered (a late answer to an abandoned ReadIndex request never serves a read that arrived after it); GC follow-up: the Merkle per-bucket key sets became dicts (untracked by the GC): 1M keys without a freeze, gen-2 pauses 55-89 ms to 13-17 ms; a store whose containers were made after the freeze 55-83 ms to 9-10 ms; the long-running case (empty at startup, 1M keys later) was already 6-10 ms (the startup freeze covers the store's containers); `gc.freeze` kept (6-7 ms, and its own cost 40-60 ms to 6-8 ms); 3.12 and 3.13 measured in containers, same picture; final safety validation, README results |
| P10 | Not defined yet | — |
| P11 | Client request IDs with server-side deduplication (Raft §8): a write carries a client id and sequence number, the state machine answers a repeat with the first result, so a client can safely retry an outcome-unknown write (today it must not) | Merged into P6 (milestone C, approved 2026-12-30) |
| P12 | Limits and hardening: parser limits (c, n, o), RA gather (g), FENCED_SET quorum reason (i), fsync off the event loop (k) | Planned |
| P13 | Authentication; bind client sessions to authenticated clients (P6 client ids are guessable log positions) | Not planned yet (noted 2026-12-30) |
| P14–P17 | Not defined yet | — |

Only the scopes above are recorded in the repo (baseline report, test reasons, TODO tags).
The undefined phases are left blank on purpose rather than guessed.

## Open items

From [docs/chaos/baseline_report.md](../chaos/baseline_report.md), section 3:

| Item | Summary | Fix in |
|---|---|---|
| (a) | A refused quorum write stays on the replicas that acked it | **Fixed** in P5 (`feat/raft-log-replication`) |
| (b) | Ring election epochs come from the wall clock | **Fixed** in P4 (8746447) |
| (c) | Unbounded parser buffer | P12 |
| (d) | README "Three-Node Demonstration" elects node-c | P6 |
| (e) | Async mode loses acknowledged writes on failover (by design) | By design; quorum is the default since P5 |
| (f) | Quorum throughput ceiling (commit lock) | P9 |
| (g) | Ricart–Agrawala gather returns `CancelledError` | P12 |
| (h) | FENCED_SET on a replica returns `+OK` after a partition heals (top severity) | **Fixed** in P4 (5b35c46) |
| (i) | Empty READONLY reason on FENCED_SET quorum failure | P12 |
| (j) | Key locked after an unpersisted EXEC commit | **Fixed** in P5 (`feat/raft-log-replication`) |
| (k) | One missed probe round closes the write gate; event-loop fsync stalls | Gate part fixed under Raft in P4 (no majority monitor); P7, P12 |
| (n) | Deeply nested arrays raise `RecursionError` | P12 |
| (o) | Lenient length parsing | P12 |
| (p) | A stale Bully winner rolls back quorum-acknowledged writes (top severity) | **Fixed** under Raft in P4 (8746447); Bully keeps it (lab mode) |
| (q) | Snapshot marker from a member that joined during the snapshot | P7 |
| (r) | Ring rejoin race: a restarted old primary ends one epoch above the failover epoch (lab-only, low) | Not planned unless Ring leaves lab mode |
| (s) | Full (gen-2) GC pauses of 70–590 ms measured on the event loop with 1M keys (P7 pause benchmark), about half the production lease at worst. Candidate remedies: `gc.freeze()` after startup, tuned GC thresholds | **Fixed** in P9 M2f (`feat/p9-throughput`): a server process freezes its state for the GC after loading it; 1M keys: gen-2 pauses 59-124 ms to 6-7 ms ([p9_m2.md](p9_m2.md#m2f-gcfreeze-after-loading-the-state-item-s)) |
| (u) | Admission control bounds the writes in flight by count (`--max-writes-in-flight`), sized by hand from the machine's write ceiling (Little's law). A delay-based bound (CoDel-style: refuse while the time writes spend queued stays above a target for an interval) would adapt to the machine and the load without sizing | Future (recorded 2027-01-01, P9) |
| (v) | Heartbeats share the event loop with client work. Without admission control, overload made the leader lose leadership again and again (P9 overload runs, 2027-01-01), most likely because its AppendEntries heartbeats were delayed by the saturated loop. Admission control (`--max-writes-in-flight`) mitigates it but the weakness remains: anything else that saturates the loop can still delay heartbeats. Candidate fixes: send heartbeats ahead of client work (priority), or a path client load cannot starve (e.g. heartbeats from their own thread or process) | Not planned yet (recorded 2027-01-02) |
| (w) | Test-harness port race: `_free_ports` closes its probe sockets before use, so a test that needs "nothing listening" on a port, or a server that binds it later, can collide with a server another test (or gate part) started on it meanwhile. It has caused several gate and CI failures (latest: `test_gateway.py::test_unavailable_cluster_returns_503` got a gRPC reply on its "dead" port, 2027-01-02). Fix: "nothing listening" tests keep a socket bound to the port; servers bind port 0 and report the port they got; verify by running the affected files in parallel | P9 wrap-up (recorded 2027-01-02) |
| (t) | Expiry is decided by each node's own clock when it applies an entry (`Store._is_expired`), so a DEL or EXPIRE of a key at the moment it expires can answer differently on different replicas, and an EXPIRE can leave the key alive on one replica and gone on another. Found by the P9 apply simulator (`raft_apply_sim`, `expiry=True`; strict xfail in `tests/test_raft_apply_sim.py`). Remedy: entries carry the leader's time and apply evaluates expiry against it, or only the leader expires keys (replicated DEL entries) | **Fixed** in P9 (`feat/p9-throughput`, before M2b): entries carry the leader's timestamp (never going back), every node applies at it, reads never mutate, only the leader expires keys through conditional DEL entries ([p9_m2.md](p9_m2.md#item-t-expiry-decided-by-the-log)) |

Fixed: (l) post-session hang (PR #14, follow-ups in PR #21).

Consistency guarantee under Raft (since item (t), P9), to go into the README when it gets
a consistency section: every operation is linearizable with no clock assumption, except
TTL expiry, which is linearizable up to the maximum clock offset between nodes. That bound
includes a failover to a leader whose clock is behind: entry timestamps never go back, so
such a leader's keys expire late by at most the offset, never early. The details are in
[p9_m2.md](p9_m2.md#the-guarantee).

Future improvements (optional, not scheduled):

- A ReadIndex reply could carry the leader's read timestamp, so a follower evaluates
  expiry at the leader's time rather than its own. Follower reads of expiring keys would
  then not depend on the follower's clock offset.

Behaviour change in the Bully/Ring lab modes (item (t), P9): reads no longer free expired
keys (they read as absent but stay in memory until a write to the key or a Merkle
repair). Those modes have no background expiry; under Raft the leader's conditional DEL
entries free them.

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

1. Merged (PR #26, `test/per-test-leak-check`): the per-test leak check, the leaks it
   found, and the gossip fix. The single-process cascade came from a test's leaked
   `EpochMonitor`; PR #25 (fsync off the event loop) stays.
2. `fix/config-change-timeouts` (product, membership; P8 rebuilds membership changes on
   the Raft log, so the fix is minimal):
   - Root cause of `test_dead_voter_fails_locks_and_snapshots_fast_until_removed` and
     `test_new_leader_completes_a_prepared_change_before_its_own` (Windows only): a call to
     a stopped peer's port waits instead of being refused, and every configuration
     broadcast waited for every member. A forwarded `LEAVE` (2 s timeout) timed out behind
     node-a's 1.9-2.1 s removal, once after the removal had committed; node-c's recovery
     plus proposal took 6.4-6.7 s, long enough for its lease to lapse.
   - Fixed: broadcasts (PREPARE, COMMIT, recovery QUERY) and the reachability survey
     return once a majority of the old and of the new voter set answered
     (membership/quorum.py); other members get their message in background tasks that
     `ConfigManager.stop()` cancels; ABORT is only sent in the background. The leader
     replies without waiting for unreachable members. A forwarded change waits
     6T + survey + learner probe (past the leader's worst case, 5T + S + P) and a timeout
     is `-ERR configuration change outcome unknown (timeout)`. Recovery that loses its
     leadership stops the proposal with `-ERR leadership lost during configuration change`
     and sends no ABORT, so the change stays prepared for the next leader. The new-leader
     test retries only after a leadership loss (at most 3).
   - Fixed: a configuration adopted after `ConfigManager.stop()` (a COMMIT served during
     shutdown) is persisted but not applied; applying it reopened election channels after
     the election had closed (the channels left after
     `test_join_refused_without_majority`; 0 in 20 solo runs, seen in full runs).
   - Acceptance (Windows py3.11, ba1f292): both tests 30/30 while two single-process
     full suites ran; those suites 1820 passed each, 6 and 7 lease step-downs (the 6
     expected ones, plus one in the new-leader test, which passed without a retry).
   - Containers on a39acce, single process with coverage, leak check on: python:3.13 3 of 3
     runs 1820 passed; python:3.11 1 of 3 first, then 3 of 3 reruns 1820 passed; the 2
     failures were `steer_election` setup timeouts in test_transactions.py (flaky row,
     open); 0 leak-check failures in all 9 runs.
   - Goldens unchanged (no recorded reply changed; test_golden_replies passes): the two new errors replace `-ERR leave refused: ...` only
     for those outcomes.
3. Open: Windows gRPC delivery delay. In some single-process runs, heartbeat round trips
   between in-process nodes rise from ~15 ms to 100-250 ms (timeout 300 ms) while the event
   loop shows no lag; the follower's handler takes 0 ms and the delay is in both transport
   legs, in steps of the 15.6 ms Windows timer tick. Process-local (other processes on the
   machine stay at 15 ms), starts around the membership tests with dead peers; a 10 ms
   sampler (`EpochMonitor`) adds to it. Not investigated further (grpc.aio's completion
   delivery on Windows).
4. Merged (PR #27): the configuration-change fix above.
5. `test/election-bound-setup`: the `tcluster` fixture's first election waits for the
   derived bound 3 * (T_min + T_max) + 1.5 s (15 s) instead of 10 s. The steering-timeout
   row stays open: in six python:3.11 full suites at once (all 1820 passed) the slowest of
   126 setups took 2.95 s, so the earlier 10 s timeouts were a stall, not a slow election.
6. P5: Raft log replication (items (a), (j); quorum as the safe default). Plan approved
   2026-12-27; on `feat/raft-log-replication`. Done so far: the setup bound (5); an item (a)
   stress shape, baseline on main 27 of 30 seeds item (a), 0 violations; replicator.py
   split; ledger version 2 records; the pure log and its simulator (1,000 seeds, 0
   violations; Figure 8, apply-before-commit, no-consistency-check and vote-on-applied
   mutations caught); AppendEntries and the follower side; the leader side for quorum
   mode (`LogReplicator`: per-follower senders, commit on a voter majority of the current
   term, NOOP before the write gate opens, voting on the last log entry, "not applied" only
   for an entry never transmitted, else `-ERR write outcome unknown (...)`); async mode on
   the log (option A: the leader applies at append and replies once durable, followers
   apply at commit, a deposed leader whose applied entries are truncated re-syncs by
   snapshot); item (j) fixed (a TXN append that fails leaves no entry, so recovery
   proposes it again at the same position; on `main` each retry took a new sequence the
   ledger refused); a re-proposed TXN is applied once (live and on replay); a restart
   keeps the uncommitted tail in the log (it was dropped in memory by `reset_state`);
   Chandy-Lamport under the log (A1, approved 2026-12-29): the cut is consistent, not
   equal across nodes (a follower's state plus channel is a prefix of the leader's
   history; channels report `opened_after_link_seq` and `marker_link_seq`); re-syncs
   under the log (B1, approved 2026-12-29): only when the leader requested one or the
   node's own early-applied entries were truncated, AppendEntries refused meanwhile
   (no step-down: tested), REPAIR refused on a log node unless a re-sync is pending
   (dashboard shows "Not run: ..."); Raft no longer sends ReplicateWrite (tests that
   cut replication block AppendEntries; P4 reconciler and REPAIR coverage kept under
   Bully).
   Replies: "-ERR write outcome unknown (...)" is surfaced, never resent, by the smart
   client (`UncertainWriteError`), the gateway (504, outcome "unknown") and the
   leader_write/leader_transaction helpers, and the checker and history recorder treat it
   as unknown; a timed-out tcluster election wait dumps each node's term, role, vote, last
   log position, applied position and write gate; the no-quorum goldens run on a real
   `LogReplicator` that never sends (the provable "not applied" case, replies.json
   unchanged). The outcome-unknown golden case `writes_outcome_unknown` is recorded
   (approved 2026-12-29; 63 cases, the 62 existing byte-identical).
   Item (a): the strict xfail is replaced by a passing test (a refused quorum write is not
   visible on any node, before or after failover); the characterization test stays for
   Bully/Ring.
   Quorum is the default (config, CLI, example TOML, Compose `WRITE_MODE`, README); on a
   single node a quorum write commits at the node's own fsync, so no read sees it before
   it is durable (tested; the read-before-durable characterization now runs in async).
   Nightly: the item (a) recheck is removed; every quorum violation fails the job.
   Acceptance, item (a) stress on 12692e0: 30/30 linearizable (main: 27/30 item (a)).
   Item (p) stress on 12692e0: 27/30 "item (a) only" (`artifacts/stress/20261229-145919`):
   a leader whose lease expired with an AppendEntries in flight forgot the send (the
   cancelled sender left `_inflight` without counting it), dropped the entry and answered
   "not applied"; the followers held it and the next leader committed it. Fix (approved
   2026-12-29): entries count as transmitted once handed to the link (only `NotSent`, a
   refusal before sending, takes it back); a stepped-down leader never drops; the truncate
   invariant (outside AppendEntries only the leader of the entry's term truncates; else
   fail-stop, "log safety check failed"). Tests: unit (each fix alone), in-process
   (step-down with the entry in flight: exactly "outcome unknown"; fails on the old code),
   simulator scenario `run_step_down_in_flight` (each fix removed: caught 20/20 seeds;
   both checks off: the seed 1 symptom 20/20). Random seeds now give 0 "not applied"
   (every drop came from step-downs). An AppendEntries conflict at or below the commit
   (divergent committed histories) now halts the node too (fail-stop, nothing truncated;
   it used to log and refuse), approved 2026-12-29. "Not applied" is now rare outside
   tests that block AppendEntries: most failed quorum writes are "outcome unknown"
   (client-side safe retry needs P6 milestone C, formerly P11).
   Acceptance on 779891b: item (p) stress 30/30 linearizable (`artifacts/stress/20261229-153951`);
   item (a) stress 29/30 + 1 harness bind error, rerun linearizable (`20261229-155335`,
   `20261229-160749`). Full suite: Windows 1924 passed; containers 3.11 clean, 3.12 one
   item (k) stall (removed_participant, 20/20 alone), 3.13 one test_split_brain bind race
   (20/20 alone). Lease step-downs vs main (9ba1d51, containers): main's 6 plus 2 on the
   branch, both in tests that stop the leader or its followers mid-write
   (`test_a_write_that_may_have_been_sent_is_answered_outcome_unknown`,
   `test_stop_during_in_flight_replication_leaves_nothing_alive`). Test-only follow-ups: the
   shared `start_with_port_retry` (split_brain, election, election_comparison,
   mutex_integration; split_brain 20/20) and the state dump on every long wait in
   test_transactions.py.
   Shutdown fix (approved 2026-12-29): shutdown closed the `LogReplicator` but left it
   installed with writes enabled, so writes queued on the commit lock proposed on the closed
   replicator, appended an entry nobody sent, waited out the 2 s write timeout and then
   logged a lease step-down. Shutdown step 3 now first calls `detach_replicator()` (the
   dispatcher helper every step-down path uses too: writes disabled and replicator removed
   in one synchronous step, before the ledger closes in step 5), and `propose` refuses a
   closed replicator before appending (`NotLeading`, "ERR node is not primary"). Tested in
   test_node_stop.py (queued writes answered "not primary" within 1 s, nothing appended or
   proposed after `aclose()`, no step-down logged) and test_log_transmitted.py; each half
   removed is caught.
   5-node chaos rerun of the V1 run (seed 1, same six faults) on caca167: linearizable,
   30 344 ok / 13 unknown / 16 fail (`artifacts/chaos/20261229-170456-n5-quorum-s1`;
   baseline: violation, 22 537 / 154 / 738). Failover (`bench_failover.py`, 10 runs, raft,
   quorum): median 2.06 s on the branch and on main. Throughput (`bench_quorum.py`, 1 and 50
   clients, two rounds each, branch vs main 9ba1d51): inconclusive; branch 160-284 ops/s,
   main 174-240 ops/s in the same session, and main itself gave 411 ops/s at 50 clients in
   an earlier run, so run-to-run noise exceeds any difference. The script assumes node-a
   leads, which Raft does not guarantee: in-memory runs often time out (on main too).
   Stress on caca167 (frozen 30-seed schedules): item-a 30/30 linearizable (24, plus seeds
   4, 6, 26, 28-30 rerun alone after Docker port-allocation errors at startup;
   `artifacts/stress/20261229-171142`, reruns `20261229-173923`..`20261229-175217`; main: 27
   "item (a) only"); p 30/30 linearizable, 0 "item (a) only" (`20261229-172540`).
   Follow-up, separate branch (not P5): `bench_quorum.py` benchmarks the elected leader,
   runs more rounds and reports the variance.
   After the merge: CI run 52517185381 (macos-latest / py3.12) failed
   `test_a_leader_failure_elects_a_new_leader_in_a_higher_term` on the primaries sampler's
   observation race (the gate opens only after the NOOP); fixed test-only on
   `test/primaries-sampler-race` (`assert_one_primary_observed`, see flaky_tests.md).
   The same branch carries the golden case and stress notes above, committed after PR #28
   was pushed and so left out of it.
   Bully and Ring keep the P4 `Replicator` (lab modes).
   After PR #29 (CI run 52530142990), on `fix/async-fsync-batching`, two P5 fixes:
   - Async writes wait for the leader's own fsync outside the commit lock again (P5 had
     moved it inside, so concurrent writes stopped sharing fsyncs: 50 leader fsyncs for 50
     writes, against 6-7 before P5). The quorum commit wait stays under the lock (P9).
   - Halted follower: entries are written to the ledger before the log changes, and a
     halted node refuses AppendEntries, votes, pre-votes and heartbeats until restarted.
     Before, a halted node took entries into memory, then answered a later empty request
     with success: its leader stopped sending, so after a restart it did not catch up
     (`never_sent` failure), and its acknowledgement could count toward a commit. The
     simulator's `run_disk_failure` scenario catches the old order (mutation
     `memory_before_disk`). See flaky_tests.md.
   - Checks on c949ed2: stress item-a 30/30 linearizable, 0 errors
     (`artifacts/stress/20261229-194405`); p 30/30 linearizable, 0 errors
     (`artifacts/stress/20261229-195839`); `never_sent` 30/30 in python:3.11 and in
     python:3.13 containers (1/30 failed on 3.11 before the fix).
   - PR #30 CI (run 52552487518): `Deliveries.stop()` (membership/quorum.py, from PR #27)
     spun forever on Python 3.12+ when a delivery had just finished (`gather` over finished
     tasks completes without yielding, so the done callback that untracks the task never
     ran). Fixed: it waits only for unfinished tasks, re-cancels, and is bounded
     (`STOP_TIMEOUT_SECONDS`); idempotent. Other owners checked: none loops over its tracked
     tasks like this, and their loops end on a closed flag. The silent-voter test no longer
     assumes the COMMIT is still pending (failed on macos py3.11). See flaky_tests.md.
   - Main CI after PR #30 (run 52569123657, macos py3.11): the quorum durability test
     asserted that everything node-b had written was durable at +OK; node-b's commit
     marker (not waited for) can be written by then. Instrumented: the entry was durable
     at node-b's ack in every run. Test-only fix on `test/quorum-fsync-offsets`.
   - README "Results" section (`docs/readme-results`): every number cites its source here or
     an artifact directory recorded here. Test count on main 75044f7: 1,960 collected,
     1,943 passed in the gate (the rest skip or are expected failures).
   - Main CI after PR #32 (run 52585922896, macos and windows py3.12): the never-sent write
     got "outcome unknown". When the loop is late enough that the write's 2 s deadline
     and a sender's retry fall due in the same iteration, Python 3.12+ runs the decision
     before the link refuses the retry's request. That request is queued, not yet refused,
     so it counted as possibly sent (the safe direction). Fix (approved 2026-12-30,
     Option 1): the decision withdraws requests still queued in the link
     (`PeerLink.withdraw`). Withdrawing and the link's start are each one synchronous
     step, so a request is withdrawn or started, never both. A started request is never
     withdrawn. The other entries of a withdrawn request are resent in order. The
     simulator models the link queue (`raft_log_links`) and checks that no withdrawn
     request is delivered; random seeds withdraw nothing, and `run_withdrawn_batch`
     covers it, catching both mutations (`withdraw_started`, `drop_withdrawn_batch`) on
     20/20 seeds. The loop-freeze regression test failed 10/10 on the old code in
     python:3.12 and 10/10 in python:3.13. With the fix, both never-sent tests passed
     50/50 in each container and on Windows during the gate; 49/50 on Windows during the
     stress run, the one failure a harness port race after the "not applied" reply.
     Gate: 1,989 passed. Stress: p 30/30 linearizable, 0 errors
     (`artifacts/stress/20261230-012247`); item-a 27/30 linearizable with 3 harness port
     errors (seeds 4, 5, 29 never started: ports in use; `20261230-010726`), rerun
     linearizable (`20261230-013624`, `20261230-013901`). 0 violations. See
     flaky_tests.md.
   - PR CI on that branch (run 52604547982): lint failed on 4 mypy errors in the
     simulator's link model (Optional positions; `min(position, *firsts)` typed as
     returning an int, though with at least one `first` it always returned a position,
     and only under the `drop_withdrawn_batch` mutation). Fixed with exact types, no
     `type: ignore`; the simulator tests catch what they did before. Missed locally
     because the gate ran only ruff and the venv's mypy was older than CI's: the gate now
     runs CI's lint job exactly. windows py3.11: a lease step-down during the setup write
     of `test_a_failed_write_of_new_entries...`; those two tests now use a 5 s election
     timeout (test-only). See flaky_tests.md.
   Known gap: a node that never saw a transaction and installs a snapshot containing it
   would apply a later duplicate TXN entry for it (the snapshot's transaction states only
   mark transactions the node already knows).
7. P6 on `feat/p6-reads-redirects-sessions` (plan approved 2026-12-30). Decisions: redirects
   `-LEADER <node-id> <host:port>` and `-TRYAGAIN no leader elected yet` (not MOVED);
   `REQ <client-id> <seq> <ack> <command...>` with explicit `SESSION OPEN` through the log
   (an unknown or expired session is always refused, so no seq creates one), MULTI/EXEC
   out of exactly-once scope; follower GET is a linearizable ReadIndex read by default,
   stale reads opt-in (`READMODE STALE <max_ms>`); sessions TTL 3600 s, 10,000 sessions,
   64 cached replies.
   Milestone A (reads), done:
   - `election/raft_reads.py`: lease reads (at least one heartbeat interval of lease
     left, NOOP applied, applied >= commit), ReadIndex (`RaftCore.confirmed_since`: a
     majority acknowledged a round sent after the read arrived; at most one round out,
     shared by the reads waiting), follower reads through a `ReadIndex` RPC on the
     election service (answered from the lease when it holds), stale reads from
     `NodeLog.caught_up_at` (the leader's commit now travels on heartbeats too).
     `read_consistency = lease | readindex` (config, flag, example TOML). The dispatcher
     runs the barrier before GET and EXISTS, after the prepared-transaction lock check.
   - Wire changes: new replies `-TRYAGAIN no leader elected yet` and
     `-TRYAGAIN read not confirmed (<reason>)` (GET/EXISTS that used to answer from local
     state); new admin command `READMODE`. election.proto: `rpc ReadIndex`,
     `ReadIndexRequest`, `ReadIndexReply`, `LeaderHeartbeatRequest` fields 5-6 (the
     leader's commit). No golden reply changed (the golden harness has no Raft log).
   - Tests that asserted a local read on a deposed or partitioned node now assert the
     store directly plus the TRYAGAIN refusal (`test_raft_lease.py`,
     `test_leader_recovery.py::test_rejoin_under_rpc_failures_reports_honestly`).
   - Read simulator (`testing/raft_read_sim.py`, scenarios in `raft_read_scenarios.py`):
     every read sees every entry committed before it arrived; applies are delayed (as
     on a node) so a leader's applied can lag its commit. 140 random seeds, 0
     violations. Mutations caught on 20/20 seeds each: serving before applied reaches
     the read index for lease, ReadIndex and follower reads (separately); serving before
     the NOOP (lease and ReadIndex); ReadIndex without its round; lease reads without
     stickiness (also caught as two valid leases). Without stickiness ReadIndex still
     serves nothing on the deposed leader.
   - Chaos, quorum, reads from any node, all nemeses, 120 s: seed 1 linearizable
     (`artifacts/chaos/20261230-082803-n3-quorum-s1`; 8,449 reads served by all three
     nodes; image built before the lease answer to ReadIndex was added); seed 2 on the
     final code linearizable, 22,748 ok / 244 unknown / 1,032 fail
     (`artifacts/chaos/20261230-083123-n3-quorum-s2`).
   - Milestone A approved 2026-12-30 (committed 61ec6ee), including ReadIndex on the
     election service and the lease-answered follower ReadIndex. Required before the
     final P6 push: the read simulator at 1,000 random seeds (batched); the 30-seed
     `--reads any` stress shape on the final code (0 violations, 0 inconclusive); item-a
     and item-p still 0/30. Milestone B: the golden harness runs a real Raft node with
     its log (leader and follower cases); show the full golden diff before re-recording.
     PR description must say: GET/EXISTS on a deposed or partitioned node now answers
     -TRYAGAIN instead of serving possibly stale local data.
   Milestone B (redirects), approved 2026-12-30 (both extra TRYAGAIN replies, the
   raft_replies.json golden file, READMODE's integer max_ms):
   - `miniredis/redirect.py` (`LeaderHint`, installed by `log_wiring` on Raft log nodes
     only): `-LEADER <node-id> <host:port>`, `-TRYAGAIN no leader elected yet`,
     `-TRYAGAIN leader not ready yet` (elected, NOOP not applied), `-TRYAGAIN node is
     shutting down` (set by shutdown when it detaches the write path). Used by every
     write refusal (`WritePath.not_primary`), FENCED_SET, EXEC, STALENESS and, with
     `follower_reads = false` (`--no-follower-reads`), GET/EXISTS on a follower. ROLE
     adds `leader_id`, `leader_address`. Bully/Ring replies unchanged.
   - Smart client (and the gateway through it) follows `-LEADER` at once, preferring the
     address it knows for that node id; retries `-TRYAGAIN` after the backoff. CLI follows
     `-LEADER` (`--no-redirect`, `--node ID=HOST:PORT` for Docker); the sharded REPL moved
     to `cli_sharded.py` unchanged (module size).
   - Item (d) fixed: the README demonstration says the CLI follows the redirect; the strict
     xfail is replaced by `test_d_readme_three_node_demonstration_reaches_the_leader`,
     which starts the nodes from the README and runs the README's CLI session.
   - Golden: `tests/test_golden_raft.py` records replies from a real 3-node Raft cluster
     (leader, follower, follower reads off, leader unreachable for reads, no leader) into
     `tests/golden/raft_replies.json` (recorded from the approved candidate, identical;
     reproduced 20/20). `tests/golden/replies.json` unchanged.
   - Confirmed by tests before commit: a transaction refused by a follower (-LEADER at
     EXEC) is replayed whole on the leader by the smart client and the gateway, WATCH
     included (the pipelined block re-takes it there; before P6 a WATCH transaction was
     not retried after "not primary"); retry helpers retry only pre-apply refusals and
     surface "outcome unknown" after one send (smart client after a redirect, writes and
     transactions; `refused_not_leader` for the test helpers); a deposed leader answers
     -TRYAGAIN no leader elected yet while it knows none (also after the other side
     elected node-c) and -LEADER node-c once it hears node-c.
   - Tests that matched `-ERR node is not primary` on Raft nodes now accept the redirects
     (`refused_not_leader`, `REFUSED` in test_leader_recovery); exact replies asserted in
     test_raft_history, test_raft_lease, test_node_stop.
   - Read latency (`scripts/bench_reads.py`, reported only, one event loop, 6,000 reads
     each, `artifacts/bench/reads-20261230-083442.json`): p50 / p99 lease 0.24 / 1.85 ms,
     ReadIndex 0.27 / 4.68 ms, follower 1.53 / 5.73 ms, stale 0.36 / 1.81 ms.
   Milestone C (client sessions), design approved 2026-12-30 with four conditions (binary
   safety, clock skew, guessable ids noted for P13, FENCED_SET outside REQ):
   - `miniredis/sessions.py`: the replicated `SessionTable` (on the store, so replay,
     snapshots, checkpoints and repairs reach it). Encoded in the existing entry fields
     (no new ledger record version): `op="SESSION"` (value `{"at_ms"}`; the client id is
     the entry's position `"<term>.<seq>"`) and `op="REQ"` (key = client id, value = JSON
     with seq, ack, at_ms and the wrapped write, key and value in base64). Applied by
     `node_log` (leader and followers) and `ledger_replay`; the ledger accepts the two ops
     in version 2 entries (`ledger_log.LOG_OPS`) and an optional `"sessions"` field on
     checkpoint and repair records. Expiry uses the log clock (largest at_ms applied).
   - `WritePath.commit`: a REQ (contextvar set by the REQ command around the wrapped
     SET/DEL/EXPIRE handler) is checked against the table before the command's own checks
     (a retried DEL gets its cached `:1`, not `:0`), then proposed as a REQ entry.
   - Wire: new commands `SESSION OPEN`, `REQ`; new replies `-ERR session expired`,
     `-ERR request already applied, reply discarded`, `-ERR REQ supports SET, DEL and
     EXPIRE only` (also FENCED_SET, MULTI), `-ERR sessions require the Raft log`
     (Bully/Ring), plus argument errors. No existing reply changed.
     replication.proto: `ClientSession`, `CachedReply`; `SyncSnapshotResponse` fields
     14-15 and `MerkleBeginResponse` fields 17-18 (`sessions`, `session_clock_ms`).
   - Smart client (and the gateway through it) opens a session and retries an
     unknown-outcome SET/DEL/EXPIRE with the same seq; `-ERR session expired` after an
     unknown outcome raises `UncertainWriteError`; on a first attempt it opens a new
     session. A cluster that refuses SESSION OPEN gets plain writes (never re-sent on an
     unknown outcome, as before). Transactions unchanged (out of scope). At most 64 seqs
     of a session outstanding (newest at most 64 past the oldest unanswered; more writes
     queue), so the server never evicts a reply the client may retry (tested; the test
     fails without the window). Session code split into `smart_client_sessions.py`.
   - Not recording requests answered without an entry (DEL/EXPIRE of a missing key) is
     correct and documented in `WritePath._session_check`: nothing was applied, and a
     retry may take effect at any point before the client's final reply.
   - Approved 2026-12-30: the golden files (`raft_sessions` case, two steps in
     `raft_no_leader`, `sessions_without_raft_log` in replies.json; no existing reply
     changed), recorded from the reviewed candidates (reproduced 10/10).
   - Tests: `tests/test_sessions.py` (table rules; cluster replies; exactly once across a
     failover with non-UTF-8 and CRLF key and value; a new leader's clock +2 h: retry
     refused, never applied twice, on every node; eviction; restart, full snapshot and
     Merkle repair carry the table; smart client and gateway retries, also end to end
     across a real failover). Session simulator `testing/raft_session_sim.py`
     (`tests/test_raft_session_sim.py`): 60 random seeds (20 with a 1.5 s TTL) 0
     violations; the unreplicated-dedup mutation caught on 20/20 seeds in a scripted
     failover retry (a double apply) and in random runs (tables differ or double apply).
   - Security: client ids are guessable; sessions must be bound to authenticated
     clients (P13).
   - Committed 7448643 (milestone C approved 2026-12-30 with the in-flight cap and the
     no-op documentation).
   Final P6 acceptance on 7448643 (2026-12-30):
   - Read simulator 1,000 seeds lease mode and 1,000 readindex mode: 0 violations
     (lease 39,089 / ReadIndex 15,437 / follower 238,101 reads; readindex mode 51,981 /
     123,857). Session simulator 1,000 seeds plus 200 with a 1.5 s TTL: 0 violations
     (101,403 requests answered, 1,082 unknown outcomes retried, 455 expiries of which
     82 after an unknown outcome; duplicate entries reaching apply-time dedup do not
     occur under random faults: covered by the scripted scenario and cluster tests).
   - Stress, 30 seeds each, image 4bd957cd1b1d: p shape `--reads any` 30/30
     linearizable, 0 violation, 0 inconclusive, 0 error (`artifacts/stress/20261230-102246`);
     item-a 30/30, 0 item (a) only (`20261230-103637`); p 30/30 (`20261230-105058`).
     The stress runner gained `--reads primary|any`.
   - Containers (single process, coverage, leak check): python:3.11, 3.12, 3.13 each
     2183 passed, 4 skipped, exit 0; 0 leak-check failures (3.11: one Ring item (r)
     non-strict xfail did not xpass).
   - Gate: lint ok; 2183 passed, 4 skipped, 10 xfailed, 2 xpassed.
   Merged as PR #34 (a792e21).
8. `test/session-setup-writes` (test-only): CI run 52690729000 on `main` (windows py3.13)
   failed `test_reads_from_the_leader_and_a_follower_see_the_latest_write[lease]`: its
   setup `SET` got `-ERR write outcome unknown (the leader stepped down)` (lease expired
   under load). Setup writes that only put data in place now go through `setup_write`
   (tests/test_leader_recovery.py: SESSION OPEN, then REQ), so an unknown outcome is
   retried with the same seq and applied at most once; tests that check write replies
   still write directly. The tests that need one stable leader (test_raft_reads.py's
   cluster tests, the first test_raft.py cluster test) also use `STEADY_LEADER_TIMEOUT_MS`.
   Reproduced with a 1.5 s loop freeze after the proposal: a direct SET gets the CI
   reply, the session write ends `+OK` with one REQ entry on every node.
   Verification: the 15 affected tests (18 cases) 30/30 on Windows while the full suite
   ran alongside (6 rounds, all passed), 30/30 in python:3.11 and 3.13 containers; gate
   (CI's lint: ruff 0.17.7, mypy 2.5.0) lint ok, 2184 passed.
   See flaky_tests.md.
9. `test/suite-raft-timing`: CI run 52699756972 (windows) failed three more tests on lease
   step-downs (an in-process cluster's shared event loop stalled past the 1 s lease).
   In-process test clusters now default to `TEST_RAFT_TIMING` (tests/test_leader_recovery.py):
   T_min 4 s, H 300 ms, margin 1 s, so a 3 s lease, and node-a's first timeout 300-600 ms
   through the new optional setting `raft_first_election_timeout_ms` (unset: 20-40% of T_min
   as before; production defaults unchanged). `steer_election`, `wait_for_leader` and
   `election_bound` scale with T_min. Tests that measure lease, election, stickiness or
   failover timing pin `PRODUCTION_RAFT_TIMING`. Results: with loop stalls of 0.8-2.0 s
   injected, the three CI tests failed 20/20 + 5/20 before (167 lease step-downs) and passed
   20/20 after (0 step-downs); 10 loaded full-suite rounds on Windows 0 failures; cluster
   setup median ~0.5 s before and after; single-process wall time 640 s -> 790 s (+23%,
   paired runs). Also fixed two test setups the loaded rounds exposed (flaky_tests.md).
   Merged as PR #36.
10. `fix/stop-client-handlers` (product): CI run 52739296777 (windows py3.12) found a real
   leak: `test_stop_is_not_held_up_by_a_client_that_does_not_read` errored at teardown
   with `run_server.<locals>._client_connected` still running. Root cause: nothing tracked
   the client handler tasks; `Server.wait_closed()` waits for the connections' transports,
   not their tasks, so a handler blocked in `drain()` to a non-reading client was aborted
   but still ending after `stop()` returned. Now `ClientConnections`
   (src/miniredis/client_connections.py) maps each connection to its handler task: stop()
   stops admitting connections first, closes them (flush), waits up to 1 s, then aborts
   and cancels the rest (bounded 1 s) and returns only once every handler has ended. The
   HTTP gateway had the same pattern (a client that never sends its request) and uses the
   same tracker (`GatewayServer`). Regression tests (node and gateway): without the fix
   the node test fails 5/5 in python:3.12 and on Windows (one `_client_connected` task
   pending right after stop()); with it 30/30 on Windows and in python:3.12 and 3.13; gate
   (CI's lint) 2190 passed. Merged as PR #37.
11. P7 on `feat/p7-snapshots` (plan approved 2026-12-30). Decisions: cut the log only up
   to the *previous* snapshot; the snapshot carries the committed VoterConfig (adopted
   only if its version is higher); REPAIR on Raft nodes refused (`-ERR REPAIR refused:
   Raft nodes catch up through InstallSnapshot`); defaults: 16 MiB segments, snapshot
   at 64 MiB of log or 100k entries, 1,000 trailing entries. Corrections: capture
   shares no mutable object with live state (nested state as tuples); snapshots hold
   only committed state (capture asserts applied == commit; an async leader stops
   applying early until its commit catches up: `NodeLog.hold_speculative`); a snapshot
   being streamed is pinned until its stream ends.
   Milestone 1 (done): segmented ledger (`ledger_segments.py`; `ledger.jsonl` stays
   segment 0, then `ledger-NNNNNN.jsonl`, each opened by a chain-neutral v3 header);
   `state_snapshot.py` (one versioned interface; every attribute declared replicated or
   node-local, checked by a test), `state_snapshot_codec.py` (binary, sha256, local
   trailer anchoring the ledger), `state_snapshot_files.py` (worker thread: temp, fsync,
   rename, dir fsync, streamed read-back), `compaction.py` (trigger, cut, restart from
   the newest valid snapshot with fallback, VERIFY anchor). VERIFY JSON gains `segments`
   and `snapshot` only when present (golden unchanged). Follower catch-up still uses
   SyncSnapshot until milestone 2.
   Pause (scripts/bench_snapshot.py, artifacts/bench/snapshot-pause-*.json; 16-byte
   keys, 100-byte values): capture 2 ms / 9 ms / 16-32 ms at 10k / 100k / 1M keys (an
   unlucky gen-2 GC during capture adds 70-590 ms: GC, which can land on any
   allocation on the loop, not something capture adds); write on the
   thread 30 ms / 92 ms / 0.8-0.9 s; loop lag during the write at 1M keys max 27 ms
   over 10 runs (was 81-182 ms: the read-back copied the 133 MB file holding the GIL;
   now hashed in 1 MiB pieces). No HAMT, no sliced serialization needed.
   Bounded resources (scripts/bench_compaction.py, artifacts/bench/compaction-*.json;
   one node, 100 keys overwritten, 16 pipelined clients): data directory on the branch
   flat at 95-110 MB from 300k to 2M writes, restart 3.1 / 2.8 / 3.7 s at 500k / 1M /
   2M; on `main` 46 MB per 100k writes, growing (233 MB at 500k), restart 19.9 s at
   500k; 467 MB at 1M (restart 45.9 s) and 935 MB at 2M (restart 119.9 s), both
   measured while other work ran on the machine (inflated, the trend holds). Restart on the branch is the hash-chain scan of the kept segments
   (two snapshot intervals plus up to one segment), bounded by the thresholds. Writes
   on the branch are ~8x faster in this run: `main` rebuilds a 10,000-entry index on
   every apply (`RaftLog.compact(KEEP_ENTRIES)`); the branch compacts the in-memory log
   only at a cut. Found and fixed while measuring: after a restart the byte trigger
   counted the whole kept log as new growth (an immediate, harmless extra snapshot).
   Milestone 1 committed (3f7633b), approved 2026-12-30 with the file layout and the
   VERIFY fields. Fix before milestone 2: the async hold is bounded. It starts only
   while the commit is moving (it moved within `snapshot_hold_ms`) and lasts at most
   `snapshot_hold_ms` (default 500, validated below the 2 s write timeout). Then the
   held writes are applied and answered at once, and the next hold waits for a backoff
   (from `snapshot_hold_ms`, doubling to 30 s) and for the commit to move again. The
   trigger is also checked on early applies, each entry counted once. Test: both
   followers cut off right after a commit, 60 async writes all `+OK`, at most one bounded
   wait, no snapshot; a follower back, the snapshot is taken. Removing the timer (writes
   fail) or the gating (24 holds in 60 writes) fails it.
   Milestone 2 (InstallSnapshot and consolidation):
   - `InstallSnapshot` (client-streaming, 1 MiB chunks, header in the first, no resume):
     the leader streams its latest durable snapshot (pinned for the stream; one is
     taken first if none covers the log's base); the follower installs only a newer
     one, keeps the entries after it if it holds its last entry, refuses AppendEntries
     while installing, answers busy while an M17 global snapshot records, and writes
     the merged state as its own snapshot (`replication/install_service.py`,
     `replication/snapshot_sender.py`). `AppendEntriesReply.needs_snapshot` replaces the
     `install_snapshot` flag and the history-mismatch round trip.
   - Removed on Raft nodes: SyncSnapshot via the reconciler, the leader-requested
     Merkle re-sync, `guarded_repair` (REPAIR refused), checkpoint/repair records, the
     session fields of SyncSnapshot and Merkle. Kept for Bully/Ring: SyncSnapshot,
     Merkle, v1 checkpoint/repair records, `_sync_from`.
   - Simulator `testing/raft_snapshot_sim.py` + `raft_snapshot_scenarios.py`: 1,000
     seeds clean; six mutations (cut before durable, older install, no session table,
     overlapping replay after install and after restart, uncommitted snapshot, unpinned
     stream) each caught on 20/20 seeds by a scripted window, four also by random runs.
   - Found by the gate and fixed: on Windows, deleting a pinned snapshot when a broken
     stream ended raised PermissionError (the chunk generator still held the file) and
     ended that follower's sender for good (4/18 runs of the compaction cluster test
     under load). Chunks now open the file per piece, a refused delete is retried by the
     next prune, and a sender survives any error (32/32 after; regression tests).
   - Chaos tooling: `--sessions` (writes as REQ in client sessions, an unknown outcome
     re-sent with its seq and recorded as one operation) and `--snapshot-entries` /
     `--snapshot-trailing` through Compose; the stress report counts InstallSnapshots.
   - Gate p7g: lint ok; 2,275 passed. One earlier gate failure,
     `test_returning_old_primary_does_not_override_the_new_leader`, did not reproduce in
     7 runs (2 under load); its log shows gRPC bytes on a RESP port: the harness port
     race already seen in P5.
   - Stress (2026-12-31, commit a84cb12, image `miniredis:chaos` 2a4f8e67e3c5, seeds
     1-30, 130 s, one run at a time, sessions, snapshot every 300 entries keeping 50):
     p `--reads any` 30/30 linearizable, 61 InstallSnapshots, 3,918 session retries
     (`artifacts/stress/20261231-090219`); item-a (5 nodes) 30/30, 243 installs, 2,829
     retries (`20261231-101855`); p 30/30, 111 installs, 4,907 retries
     (`20261231-113912`). 0 violations, 0 inconclusive, 0 errors.
   - Containers (leak check on): 3.11, 3.12, 3.13 each 2,275 passed, 4 skipped,
     10 xfailed, 2 xpassed, exit 0. The first 3.13 attempt failed in `pip install`
     before any test ran; the rerun passed.
   - Checked for the M2 report: the bounded hold is unchanged by M2 (22 tests; removing
     its timer fails the async-stall test). Mid-install crash points (writing, written,
     renamed, durable, header written, header not durable, torn header) and streams
     broken by either side's crash recover consistently (16 tests, 3/3). Random
     simulator runs, 100 seeds per mutation: cut before durable 2, older install 29,
     no session table 70, overlapping replay 67, uncommitted snapshot 3, unpinned
     stream 43; the two rare ones rely on their scripted scenarios (20/20).
     `test_returning_old_primary_does_not_override_the_new_leader`: 30/30 on main and
     30/30 on the branch.
   - Snapshot-stream backoff (approved 2026-12-31): a follower down for 20 s used to get
     139 InstallSnapshot attempts (one per 0.15 s, each reading the first 1 MiB chunk
     and logging a warning). A failed stream (down, broken, busy, refused, bad checksum)
     now backs off per follower, 0.15 s doubling to 5 s with +-20% jitter
     (`snapshot_sender.StreamBackoff`). Only progress resets it: a completed install or
     a successful AppendEntries. A refusal no longer continues at once from the
     follower's hint: it waits out the backoff. The first failure is logged, then at
     most one summary line per 30 s. AppendEntries retries keep the fixed 0.15 s.
     `tests/test_snapshot_backoff.py`: at most 10 streams in a 20 s outage (measured 9),
     at most 6 in 6 s against a follower that answers busy, refuses or fails the
     checksum (measured 5 each); then the install completes and the backoff resets.
   - The on-demand snapshot for a follower (none covers the log's base) goes through
     `Compactor.trigger`, so the committed-only rule and the bounded hold apply
     (`test_the_snapshot_a_follower_needs_is_taken_by_the_trigger_committed_state_only`).
   - `artifacts/` added to `.dockerignore` (already in `.gitignore`): the build context
     drops from 6,069 MiB to 25 MiB after the stress runs.
   - Stress smoke on 69c65e5 (the backoff), seeds 1-5 per shape, same settings: 15/15
     linearizable, 0 inconclusive; InstallSnapshots 9 / 38 / 22 (p `--reads any`,
     item-a, p) against 10 / 38 / 22 on a84cb12 for the same seeds. Full stress and
     containers ran on a84cb12.
   - PR CI run 52946894347 failed three tests, none caused by P7's product code:
     the refusal backoff test (mine: it counted connection failures after node-c's
     restart and backoff carried over from setup; now it checks each reply's kind, the
     doubling backoff and the gaps, keeping the upper bounds; 199/200 under load, the
     other a harness port race); `test_participant_voting_no_aborts_everywhere` (a bug
     on main, also in runs 52703652680 and 52119769529: recovery counted an abort it
     only repeated after reading a stale in-doubt list; the decision was always right;
     fixed in 7b8c985); `test_zero_simulated_latency_preserves_normal_replication` (a
     fixed 0.1 s sleep; now a condition wait). Peer channels already cap gRPC's
     reconnect backoff at 1 s: after a 30 s outage node-c was reached in 0.7-5.3 s.
   - PR CI run 52963367975 hit the 20-minute job limit (ubuntu py3.12 finished 2,285
     passed in 19:31, then was cancelled; windows was at 95%). The seeded simulator
     sweeps dominate (about 11-18 s per 100-seed batch on CI, 30 batches). Now
     `MINIREDIS_SIM_SEEDS` sets the seeds per simulator (`tests/sim_seeds.py`): unset
     (local gate) runs all 1,000; PR/push CI sets 200, rotating with the run number
     (`MINIREDIS_SIM_SEED_OFFSET`) so five runs cover all 1,000; the nightly workflow
     runs a `simulators` job with 1,000 (py3.11 and 3.13). The read and session sweeps
     (140 and 60 seeds) and every scripted scenario and mutation test run in full.
     Thresholds scale per seed, checked on all 50 possible 20-seed slices from
     per-seed stats (`truncations > 0` is asserted on full batches only). Locally the
     five simulator files take 45 s at 200 seeds against 145 s at 1,000. Test jobs'
     timeout raised to 30 minutes. No pytest-xdist (the harness port race).
   - PR CI run 52972332959 (windows py3.11 and 3.12): teardown leak of a Merkle repair
     channel (`sync.py` `_merkle_repair`). P7 did not change the channel's lifecycle; the
     error never appeared on main; P7 moved `test_gap_is_repaired_...` to Bully, which
     exposed it. Cause: the primary stopped while node-b's repair had a session open; the
     repair's `finally` waited (up to 1 s) to end the session on the gone primary, and
     node-b's stop cancelled the reconciler task during that wait, skipping the close.
     The close now sits in its own `finally`, after the best-effort session end. The repair
     runs in the reconciler task, which `node.stop()` cancels and awaits (cleanup bounded:
     session end 1 s). Regression `test_a_node_stopped_mid_repair_closes_its_channel` holds
     MerkleNodes on an event (no sleeps): fails 6/6 without the fix, passes 5/5 with it.
   - PR CI run 52984025192 (sim sweeps passed on the new seeds), two test races, no P7
     regression. (1) `test_reachable_undecided_coordinator_aborts_despite_a_down_participant`
     (ubuntu py3.11, macos py3.13): the same line failed the same way on main (runs
     52692898126, 52703652680, since P6's follower reads). A restarted node-b learned ABORT
     over the 2PC RPC before the leader's first LeaderHeartbeat reached it, so its unlocked
     read got `TRYAGAIN no leader elected yet` (reproduced by holding LeaderHeartbeat and
     AppendEntries to node-b). Locked-key reads are answered before the read barrier. Now
     `_follow_the_primary` waits until the read nodes follow the one primary; also before
     the reads in the same test after node-a's return, and in
     `test_removed_participant_does_not_lock_keys_forever`. Startup is not slower: first
     leader median 0.47 s on main vs 0.56 s on P7 (ranges 0.38-0.60 / 0.36-0.64), node
     restart 7-13 ms both, 10 runs each. (2)
     `test_concurrent_async_writes_share_the_leaders_fsyncs` (windows py3.11): 0.69 s
     against a 0.6 s wall-time bound, with the fsync count check passing. Leader fsyncs for
     the 20 writes: 2 on main and 2 on P7 in 10/10 runs each (also 10/10 under 6 CPU
     burners); about 0.13 s. The test now asserts the count only (at most half the writes;
     one each in a row would be 20); no wall-time check.

## P9 throughput: decisions

- Plan approved 2027-01-01. M1 measures only (`scripts/bench_throughput.py`, open loop,
  benchmark-only counters in `scripts/bench_node.py`); targets are picked together after
  the M1 report. Each later optimization is its own commit, measured before/after with
  the same benchmark, and reverted if the gain is not real.
- M2 commit-lock design: compare (a) the lock only for planning and append, with the
  planning checks seeing pending writes (shadow state, rolled back on step-down), against
  (b) the checks (2PC key locks, fencing watermark, session dedup) evaluated in
  deterministic apply in log order, the reply coming from the apply result. Preferred:
  (b) unless 2PC locks or fencing make it impossible. Brought with the M1 report, not coded.
- Follower-side ReadIndex batching (M2 candidate), rule recorded 2027-01-01: a read may use
  only the result of a ReadIndex request **sent after that read arrived**. Reads arriving
  while a ReadIndex RPC is in flight wait for the next round and never join the in-flight
  one (joining could miss a write that completed before the read arrived). The leader's
  read-index rounds already follow this rule (`RaftCore.confirmed_since(since)`). The read
  simulator gets a mutation for it: a follower that lets a new read join an in-flight
  ReadIndex round must be caught by the linearizability check.
- Fix with M1 (asked 2027-01-01): a follower read whose ReadIndex RPC times out or fails
  says so instead of "leader ... unreachable"; "unreachable" stays for a leader the
  follower cannot reach at all. Ask before changing any golden reply.
- M1 done 2027-01-01: [p9_baseline.md](p9_baseline.md) (numbers, CPU per write, ranked
  bottlenecks, M2 candidates) and [p9_commit_lock_design.md](p9_commit_lock_design.md)
  (recommends (b)). The "unreachable" fix landed without a golden change (the golden case
  is the fault-filter path). Measuring notes: this machine's SSD has slow-fsync phases
  (2-5 ms instead of ~0.8 ms) that halve the write ceiling while the commit lock exists,
  so compare before/after runs back to back and repeat them; profile with nonblocking
  py-spy only (`--native` pauses the target: ~23 instead of ~210 writes/s).
  `--fsync batch` still fsyncs before the ack (it only waits a 2 ms window); `interval`
  is the policy that can lose acknowledged writes.
- M2 plan (approved 2027-01-01), one commit per stage, each measured: M2a checks into
  deterministic apply (commit lock kept); M2b narrow the commit lock + leader batching +
  commit index on the next message (coalescing delay of a few ms when the leader goes
  idle, never waiting for the heartbeat); M2c commit records ride along with the next
  fsync (four safety checks + simulator mutation); M2d AppendEntries pipelining; M2e
  follower-side ReadIndex batching (the in-flight rule above, with its mutation); M2f
  `gc.freeze()` after startup and snapshot load, measured with 1M keys.
- M2 measuring rule: compare by **ceiling**, 3 repeats, interleaved A/B/A/B runs (so slow
  SSD phases hit both sides), report the spread (`bench_throughput.py ab`).
- 2PC key locks (decided 2027-01-01): they stay a leader admission check at plan time
  (today's semantics). They cannot be a deterministic apply check: PREPARE locks keys when
  its RPC reaches each node, not at a log position. Fencing, DEL/EXPIRE of a missing key
  and the session table are decided at apply; WATCH is re-checked after a log barrier.
- Before M2 (asked 2027-01-01): faulthandler in the server entry point too; a benchmark
  node's log ends with an exit line on a normal interpreter exit, and the harness reports
  a dead node's decoded exit code and whether its log shows a native crash or no exit line
  (killed from outside). Fail-stop logs at error level and halts without exiting.

- After M2b (decided 2027-01-01, from the leader profile at ~2,900 writes/s,
  [p9_m2.md](p9_m2.md#leader-profile-at-2900-writess-and-the-batch-cap)): **M2c dropped**:
  commit records cost about 4 us of event-loop time per write (1.6% of the loop) and the
  leader already does 0.097 fsyncs per write. **M2d dropped without building it**: throughput
  is bound by the leader's CPU with about 30 entries per AppendEntries at the ceiling, and
  pipelining would add replication complexity and a new simulator module for a small latency
  gain. Raising the batch cap from 64 to 256 or 1,024 entries gave no measurable gain.
- Admission control (decided 2027-01-01): a Raft leader refuses writes past
  `max_writes_in_flight` (appended, not answered) with a retryable `-TRYAGAIN server busy`;
  reads and 2PC decisions are never refused. Default 512, chosen by goodput within 1 s (3
  interleaved rounds against no bound and 1,024, generator cap raised to 4,096): without a
  bound the overloaded leader lost leadership repeatedly and answered almost nothing within
  1 s. The smart client (and the HTTP gateway through it) retries with exponential backoff
  and jitter, at the same leader. Sizing rule in the README; a delay-based bound is item (u).
- Overload freeze (found 2027-01-01): a benchmark node froze under overload because the
  benchmark's stats lock was taken again by its GC callback on the thread that already held
  it (`scripts/bench_node.py`), not a product bug and not paging (node working sets stayed
  under 230 MB). Fixed with a lock-free GC hook (2993348). Product code takes no locks in GC
  callbacks, `__del__`, weakref finalizers or signal handlers (it has none of them).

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

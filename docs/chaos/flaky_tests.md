# Flaky tests

Every intermittently failing test found so far. P3 analyses each one; until then a
test is either fixed (test-only bug), marked `xfail(strict=False)`, or left as is.

Rates are from the runs recorded here, not a measured distribution, unless stated.

| Test | Where seen | Failure rate | Suspected cause | Status |
|---|---|---|---|---|
| `test_leader_recovery.py::test_old_primary_restart_rejoins_as_replica_and_catches_up[ring-async]` | Local, on `main` and on `hardening/p1-p3` | ~5%: 2/25 on `main`, 1/25 on the branch | The rejoined node ends one wall-clock epoch above the failover epoch: the ring election takes its epoch from the wall clock (suspicion (b)) | `xfail(strict=False)` (fdfffe1) |
| `test_leader_recovery.py::test_old_primary_restart_rejoins_as_replica_and_catches_up[ring-quorum]` | P1 runs on `hardening/p1-p3` | Not measured; assumed ~5% like ring-async | Same as ring-async (suspicion (b)) | `xfail(strict=False)` (5b01ef6) |
| `test_smart_client.py::test_write_with_unknown_outcome_is_not_retried` | Local, under full-suite load | Not recorded | Test bug: the fake server counted every connection that closed without ROLE/MEMBERS/SET as a read, so `reads` went above 4 | Fixed, test-only (13ab976); 40/40 under full-suite load |
| `test_snapshot.py::test_snapshots_during_concurrent_writes_are_consistent_cuts` | Windows CI only, 3 runs: 49091175026 (windows-latest / py3.12), 49094875939 (windows-latest / py3.11), 49099416336 (windows-latest / py3.11, on 5090cf6, with 0ed240b) | 1 cell of 9 on each of those three runs; the first passed on re-run; 0 failures on Linux or macOS | Peer traffic stalling under the write load; two symptoms. (1) Snapshot markers not delivered within the 5 s snapshot deadline. In run 49091175026 the client's 5 s timeout hid this behind a bare `TimeoutError`. (2) The writer's `SET` on node-a refused with `-ERR minority partition, refusing writes`: node-a's write gate lost its majority (run 49094875939, before 0ed240b). Run 49099416336 showed both in one run: the `SNAPSHOT` initiated on node-a returned `-ERR SNAPSHOT snap-node-a-7d56ab3b3d90 FAILED: node-a: INCOMPLETE; channel node-b->node-a: marker not received; channel node-c->node-a: marker not received; node-b: INCOMPLETE (collection aborted: snapshot already failed); channel node-a->node-b: marker not received; channel node-c->node-b: marker not received; node-c: INCOMPLETE (collection aborted: snapshot already failed); channel node-a->node-c: marker not received; channel node-b->node-c: marker not received` (test_snapshot.py:319), and the writer task then failed with `-ERR minority partition, refusing writes` (test_snapshot.py:309). No marker reached any node on any channel | Client timeout raised to deadline + 10 s (0ed240b), so the server's reason is reported; not xfailed; P3 item 2 |
| `test_membership.py::test_join_learner_catches_up_then_becomes_voter` | Local full suite, Windows 11, py3.11 | 1 of 4 local full-suite runs; 0/5 alone, 0/1 with its own file | Unknown; load-dependent (the assertion was not captured) | No change |
| `test_leader_recovery.py::test_isolated_configured_primary_never_self_promotes` | CI run 49094875939, macos-latest / py3.13 | 1 cell of 9 | Test harness issue: `assert 0 == 1` on `max_concurrent_primaries`. That value comes from a background sampler that counts a node only when it is primary and its write gate is open, but the preceding `_wait_until` checked only role and follow state, so the assertion could run before the sampler had seen node-a write-authorized | **Fixed (test harness issue).** The test now waits (10 s deadline) until the sampler has seen node-a accept writes; the `== 1` safety assertion is unchanged. 30/30 under full-suite load |
| `test_membership.py::test_split_brain_safety_after_join` | CI run 49094875939, ubuntu-latest / py3.12 | 1 cell of 9 | Test harness issue: `OSError: [Errno 98] address already in use` binding node-d's client port. `_free_ports()` binds port 0, closes the sockets, and returns the numbers; node-d's ports are picked when the cluster is created but bound only after the core nodes bootstrap, and another socket (e.g. an outgoing connection's ephemeral port) can take one in between | **Fixed (test harness issue).** `LocalCluster.start()` retries a bind conflict with fresh ports (up to 4 attempts) on a node's first start, when no running node was configured with its old ports; server code unchanged. Covered by `test_harness_moves_a_node_off_a_port_taken_before_its_first_start`. 30/30 under full-suite load |
| Any test: pytest process did not exit after the test passed | Local, Windows 11, py3.11: one single-test run of `test_isolated_configured_primary_never_self_promotes` (outside the full suite) | 1 hang in about 60 single-test runs in this session; 0/30 in a rerun with a stack-dump deadline | Unknown. The test printed `.` (passed) but the process stayed alive for 17+ minutes without the summary line, and pytest-timeout did not fire, so the hang was after the per-test timeout's coverage: session teardown (the session-scoped event loop closing) or interpreter shutdown. No stack was captured | No change; P3 item 4 |
| `test_snapshot.py::test_in_flight_writes_are_recorded_as_channel_state` | CI run 49102525718, windows-latest / py3.12 (on 059f1a0) | 1 cell of 9 | Timing assumption: `assert [2, 3] == [1, 2, 3]` for the in-flight messages on node-a->node-b. The test relies on 150 ms simulated latency keeping node-a's three writes on the wire until node-b records; on the slow runner write 1 arrived first. The consistent-cut assertion itself passed | No change; P3 item 5 |
| `test_merkle.py::test_divergent_replica_is_corrected_key_by_key`, `test_merkle.py::test_repair_command_fixes_corrupted_and_dropped_keys`, `test_persistence.py::test_replicated_writes_build_identical_chains`, `test_persistence.py::test_concurrent_clients_get_contiguous_logged_sequences` | CI run 49102525718, windows-latest / py3.13 (on 059f1a0), all four in the same run | 1 cell of 9 (4 tests in it) | `-ERR minority partition, refusing writes` (the last one as `assert False` over refused writes). In each test all three in-process nodes logged `lost cluster majority` at once. All nodes share one event loop, so a loop stall that times out every health probe at once is more likely than a real partition. Same symptom as the snapshot write-load test | No change; P3 item 6 |
| `test_history_recorder.py::test_error_replies_timeouts_and_lost_connections` (added in P3) | CI run 49132940326 (on 3034992): all three py3.12 cells (ubuntu, macos, windows) | 3 of 9 cells, every py3.12 cell; 0 on 3.11 and 3.13 | Test bug, deterministic on 3.12: the scripted server's handler returned on EOF without closing its writer, and Python 3.12's `Server.wait_closed()` waits for every connection, so the `finally` block hung until pytest-timeout (60 s; on Windows the thread timeout ended the job). Reproduced in a `python:3.12-slim` container | **Fixed, test-only**: the handler closes the writer on every exit. 4/4 on 3.12 in the container |
| `test_membership.py::test_join_refused_without_majority`, `test_membership.py::test_election_with_four_voters[ring]` | CI run 49132940326 (on 3034992), ubuntu-latest / py3.11; CI run 49135763746 (on 1826ddc), ubuntu-latest / py3.13 | 1 cell of 9 in each run | Test harness issue. `OSError: [Errno 98] ... address already in use` when node-d starts. The retry's note in run 49135763746: `gave up on attempt 1/4: ... conflicts=['node-d'], movable={'node-d': False}`. `MemberCluster.__init__` picks node-d's ports with its own `_free_ports(2)` call after `LocalCluster` has picked and released the core nodes' ports, so node-d can be handed a port a core node is configured with. The core node binds it first; the retry then refuses to move node-d, because a running node's config holds that port | **Fixed (test harness issue).** `LocalCluster` now picks every node's ports, node-d included, in one `_free_ports()` call that keeps each socket bound until all are picked, and the start retry skips ports already assigned in the cluster. Covered by `test_harness_gives_every_node_its_own_ports`. 30/30 of each test under full-suite load, 0 bind conflicts |
| `test_transactions.py::test_removed_participant_does_not_lock_keys_forever`, `test_transactions.py::test_snapshot_fallback_past_a_missed_commit_releases_its_keys` | CI run 49135763746 (on 1826ddc), windows-latest / py3.12 | 1 cell of 9 (both tests in it) | `assert b'-ERR leave ...: not primary' == b'+OK'` and `assert b'-ERR minority partition, refusing writes' == b'+OK'`; every node logged `lost cluster majority` around the failures. Same symptom as item (k) | No change; item (k) |
| `test_membership.py::test_learner_takes_part_in_locks_and_snapshots` | CI run 49337982349 (on bf05298), macos-latest / py3.13 | 1 cell of 9 | Product defect, item (q) (baseline_report.md): node-b recorded the snapshot before it learned of the newly joined learner node-d, then node-d's marker raised `KeyError: 'node-d'` at `snapshot.py:185`, so `assert 'FAILED' == 'COMPLETED'` (test_membership.py:552) | Not xfailed; `tests/known_items/test_snapshot_markers.py` reproduces it deterministically; fix in P7 |

The snapshot write-load test (item (k)) did not fail on CI runs 49132940326 (passed in 8
cells; the windows-latest / py3.12 job ended at the recorder hang before reaching it) and
49135763746 (9 of 9 cells). It failed on CI run 49137965870 (on 5e26c0e), windows-latest /
py3.11, 1 cell of 9: the writer's `SET` on node-a got `-ERR minority partition, refusing
writes` (`assert b'-ERR minority partition, refusing writes' == b'+OK'`,
test_snapshot.py:309, raised at `writes = await task`, test_snapshot.py:322). The captured
log shows node-a and node-c `lost cluster majority`, a failed time synchronization and two
`PRIMARY SUSPECTED DOWN`, with no partition injected. This confirms item (k), symptom (2):
the write gate closes on every node after one missed probe round; no marker error was
reported this time.

## Watch list (timing-sensitive, not yet seen failing)

- `test_replication.py::test_nonzero_simulated_latency_delays_quorum_rpc` and `test_gateway.py::test_unavailable_cluster_returns_503`. If either fails on CI, widen the margin: the test should prove a delay is applied, not its exact size.

## P3 results

Investigated in P3; see [baseline_report.md](baseline_report.md), section 3 (items (b), (k), (l), (m)):

- The post-session hang is gRPC aio shutdown run by `gc.collect()` in `pytest_unconfigure`
  after the session loop closed (item (l)); it reproduced in 7 of 30 runs of the join-learner
  and snapshot write-load tests under load and is the "load-dependent failure" of
  `test_join_learner_catches_up_then_becomes_voter`. Cause: `Node.stop()` cancels an
  in-flight peer RPC and closes its channel without waiting for the completion (product
  code, first fix after P3). `tests/conftest.py` now drains gRPC before the session loop
  ends: 0 hangs in 60 runs under load.
- `test_in_flight_writes_are_recorded_as_channel_state` reproduced (1 of 15 under load).
- The all-nodes-minority symptom: one missed 0.5 s probe round closes the gate, and all
  in-process nodes share one event loop (item (k)).
- The ring rejoin cases: wall-clock ring epochs (item (b)).

## P3 investigation list (before P3)

The two test harness races (isolated-primary sampler, `_free_ports()` EADDRINUSE) are fixed and no longer on this list.

1. Ring election epoch from the wall clock: a rejoined node can end one epoch above the failover epoch (suspicion (b)). Covers both `ring-*` rejoin cases.
2. Snapshot markers not delivered under write load (`test_snapshots_during_concurrent_writes_are_consistent_cuts`); the same test also saw node-a's write gate drop to minority under that load.
3. `test_join_learner_catches_up_then_becomes_voter` failing under full-suite load: capture the assertion first.
4. pytest process not exiting after a passed test (session teardown or interpreter shutdown): rerun with a `faulthandler.dump_traceback_later` deadline to capture the stacks.
5. `test_in_flight_writes_are_recorded_as_channel_state`: depends on simulated latency outlasting three writes; decide whether the test should force the in-flight window instead of timing it.
6. In-process clusters losing majority on every node at once on Windows CI (four merkle/persistence tests in one run, and the snapshot write-load test): measure event-loop stalls (e.g. loop.slow_callback_duration / blocking fsync on the loop) before changing timeouts.

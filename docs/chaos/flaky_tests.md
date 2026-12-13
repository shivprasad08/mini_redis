# Flaky tests

Every intermittently failing test found so far. P3 analyses each one; until then a
test is either fixed (test-only bug), marked `xfail(strict=False)`, or left as is.

Rates are from the runs recorded here, not a measured distribution, unless stated.

| Test | Where seen | Failure rate | Suspected cause | Status |
|---|---|---|---|---|
| `test_leader_recovery.py::test_old_primary_restart_rejoins_as_replica_and_catches_up[ring-async]` | Local, on `main` and on `hardening/p1-p3` | ~5%: 2/25 on `main`, 1/25 on the branch | The rejoined node ends one wall-clock epoch above the failover epoch: the ring election takes its epoch from the wall clock (suspicion (b)) | `xfail(strict=False)` (9be8a40) |
| `test_leader_recovery.py::test_old_primary_restart_rejoins_as_replica_and_catches_up[ring-quorum]` | P1 runs on `hardening/p1-p3` | Not measured; assumed ~5% like ring-async | Same as ring-async (suspicion (b)) | `xfail(strict=False)` (408c3d7) |
| `test_smart_client.py::test_write_with_unknown_outcome_is_not_retried` | Local, under full-suite load | Not recorded | Test bug: the fake server counted every connection that closed without ROLE/MEMBERS/SET as a read, so `reads` went above 4 | Fixed, test-only (d07ab33); 40/40 under full-suite load |
| `test_snapshot.py::test_snapshots_during_concurrent_writes_are_consistent_cuts` | CI run 49091175026, windows-latest / py3.12; CI run 49094875939, windows-latest / py3.11 | 1 cell of 9 on each of those two runs; passed on re-run | Two symptoms. Run 49091175026: snapshot markers not delivered within the 5 s snapshot deadline while the writer task keeps writing; the test client also timed out at 5 s, so the server's FAILED reason was hidden behind a bare `TimeoutError`. Run 49094875939 (before d66141d): the writer's `SET` on node-a got `-ERR minority partition, refusing writes`, i.e. node-a's write gate lost its majority under load. Both point to peer traffic stalling under the write load | Client timeout raised to deadline + 10 s (d66141d), so a snapshot failure shows the reason; not xfailed |
| `test_membership.py::test_join_learner_catches_up_then_becomes_voter` | Local full suite, Windows 11, py3.11 | 1 of 4 local full-suite runs; 0/5 alone, 0/1 with its own file | Unknown; load-dependent (the assertion was not captured) | No change |
| `test_leader_recovery.py::test_isolated_configured_primary_never_self_promotes` | CI run 49094875939, macos-latest / py3.13 | 1 cell of 9 | Test harness issue: `assert 0 == 1` on `max_concurrent_primaries`. That value comes from a background sampler that counts a node only when it is primary and its write gate is open, but the preceding `_wait_until` checked only role and follow state, so the assertion could run before the sampler had seen node-a write-authorized | **Fixed (test harness issue).** The test now waits (10 s deadline) until the sampler has seen node-a accept writes; the `== 1` safety assertion is unchanged. 30/30 under full-suite load |
| `test_membership.py::test_split_brain_safety_after_join` | CI run 49094875939, ubuntu-latest / py3.12 | 1 cell of 9 | Test harness issue: `OSError: [Errno 98] address already in use` binding node-d's client port. `_free_ports()` binds port 0, closes the sockets, and returns the numbers; node-d's ports are picked when the cluster is created but bound only after the core nodes bootstrap, and another socket (e.g. an outgoing connection's ephemeral port) can take one in between | **Fixed (test harness issue).** `LocalCluster.start()` retries a bind conflict with fresh ports (up to 4 attempts) on a node's first start, when no running node was configured with its old ports; server code unchanged. Covered by `test_harness_moves_a_node_off_a_port_taken_before_its_first_start`. 30/30 under full-suite load |
| Any test: pytest process did not exit after the test passed | Local, Windows 11, py3.11: one single-test run of `test_isolated_configured_primary_never_self_promotes` (outside the full suite) | 1 hang in about 60 single-test runs in this session; 0/30 in a rerun with a stack-dump deadline | Unknown. The test printed `.` (passed) but the process stayed alive for 17+ minutes without the summary line, and pytest-timeout did not fire, so the hang was after the per-test timeout's coverage: session teardown (the session-scoped event loop closing) or interpreter shutdown. No stack was captured | No change; P3 item 4 |

## Watch list (timing-sensitive, not yet seen failing)

- `test_replication.py::test_nonzero_simulated_latency_delays_quorum_rpc` and `test_gateway.py::test_unavailable_cluster_returns_503`. If either fails on CI, widen the margin: the test should prove a delay is applied, not its exact size.

## P3 investigation list

The two test harness races (isolated-primary sampler, `_free_ports()` EADDRINUSE) are fixed and no longer on this list.

1. Ring election epoch from the wall clock: a rejoined node can end one epoch above the failover epoch (suspicion (b)). Covers both `ring-*` rejoin cases.
2. Snapshot markers not delivered under write load (`test_snapshots_during_concurrent_writes_are_consistent_cuts`); the same test also saw node-a's write gate drop to minority under that load.
3. `test_join_learner_catches_up_then_becomes_voter` failing under full-suite load: capture the assertion first.
4. pytest process not exiting after a passed test (session teardown or interpreter shutdown): rerun with a `faulthandler.dump_traceback_later` deadline to capture the stacks.

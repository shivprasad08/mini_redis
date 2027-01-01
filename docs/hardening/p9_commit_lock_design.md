# P9 M2: taking the quorum wait out of the commit lock (design options, not coded)

Today `WritePath.commit` (Raft path) holds the commit lock across: the planning checks,
`LogReplicator.propose` (ledger append), **the wait for the quorum commit**, the apply and
the reply. One write at a time pays a full replication round trip plus the leader's and
the followers' fsyncs (M1: lock hold about 4 ms, ceiling about 250 writes/s at 3 nodes,
1.00 entry per AppendEntries, 2 leader fsyncs per write). Both options below keep the lock
only around planning and the append, so many writes are in flight and the replicator can
batch them. They differ in where the state checks run.

## What the checks are today

| Check | Where it runs today | Replicated / deterministic? |
|---|---|---|
| Not primary, write gate, halted, shutting down | `plan` on the leader | Leader-local, about the leader itself: stays on the leader in both options |
| 2PC key locks (`d.locked(key)`) | `plan` on the leader only; followers never check locks when they apply | **No.** Locks are node-local: PREPARE is a direct RPC to each participant, written to that node's own ledger as a txn record (not a Raft entry), and `participant.locks` changes when the RPC arrives, at a different log position on each node |
| Fencing watermark (FENCED_SET) | `plan` (fast path, message "stale fencing token X (current high-water mark is Y)") **and** `store.fenced_set` at apply, which raises `WriteRejected`: "logged and replicated: replay and replicas reach the same refusal" | **Yes**, already enforced in apply (the watermark is replicated store state) |
| Session dedup (REQ) | `_session_check` in `plan` (a cached reply needs no entry) **and** the session table at apply (a REQ whose sequence number has a cached reply applies nothing and returns it) | **Yes**, already enforced in apply |
| DEL / EXPIRE of a missing key | `plan` answers `:0` without an entry | Existence is replicated state; apply already returns the count |
| Expiry deadline | computed in `plan` from the leader clock, carried in the entry | Deterministic (the entry carries the deadline) |
| WATCH (EXEC) | coordinator checks `store.version(k)` before PREPARE, outside the commit lock | **No** as stored: the version tuple includes a node-local `_generation` |

## Option (a): lock for planning + append; checks see pending writes (shadow state)

The leader keeps a shadow overlay: committed store + the effect of every appended but not
yet applied entry (existence per key, watermarks, session sequence numbers and cached
replies, expiry). `plan` checks against the overlay; `propose` appends and releases the
lock; the reply comes when the entry applies.

- **Step-down:** the overlay is dropped at once (the new leader's log decides); pending
  writes answer "outcome unknown" (unchanged semantics, more of them in flight). An
  entry truncated by the next leader must never have influenced a reply: it did not,
  replies still come from apply, only admission used the overlay.
- **Correctness risks:** the overlay is a second implementation of the write semantics
  (existence after DEL/SET/EXPIRE, expiry at the log's clock, watermark order, session
  windows); any drift gives a wrong admission (e.g. `:0` for a DEL whose key a pending
  SET creates, or a FENCED_SET refused against a pending watermark that is later
  truncated). Leader-only code, so replicas cannot catch it. Overlay GC on apply and on
  truncation.
- **Replies/goldens:** none change if the overlay is exact.
- **Simulators/tests:** the simulators must model the overlay and step-down rollback;
  mutations: overlay not rolled back, overlay missing an op kind. New tests per command
  for pending-state admission.
- **Gain:** same as (b) for throughput; slightly fewer log entries (no-op writes stay
  out of the log).

## Option (b): checks in deterministic apply, in log order on every replica

The leader proposes without state pre-checks (only the leader-local ones above); each
entry's outcome is computed by the same apply code on every replica; the client's reply
is the leader's apply result. Conflicting writes are both logged; the later one fails at
apply.

- **Fencing:** already works this way (apply raises `WriteRejected` on every replica).
  The plan-time fast path goes; to keep the golden replies (`tests/golden/replies.json`:
  three "stale fencing token ... (current high-water mark is ...)" replies) the apply
  refusal must use the plan-time wording (today it says "...: current high-water mark
  is ..."). A refused FENCED_SET becomes a log entry.
- **Sessions:** already deduplicated at apply; the plan-time fast path can stay as an
  optimization (it only answers from the committed table) or go. A retry of a pending
  REQ is a second entry that applies nothing and returns the cached reply (correct).
- **DEL / EXPIRE of a missing key:** always proposed; apply returns `:0`. Reply
  unchanged, but it becomes a log entry (sequence numbers in tests that count entries
  shift; the "not recorded in the session table" special case disappears, which is
  simpler).
- **2PC key locks: cannot move into apply as they are.** Lock state is node-local and
  not ordered by the log, so a follower evaluating "is this key locked" at apply would
  answer differently from the leader. Two ways out:
  1. keep the lock check as a **leader-side admission check** at `plan` time. This is
     today's semantics exactly: today followers never check locks either, and a
     PREPARE (which does not take the commit lock) can already lock a key between a
     write's plan and its commit. What widens is the number of writes already past
     their check when a PREPARE arrives; those apply before the TXN entry (which is
     ordered after them), so no prepared value becomes visible;
  2. move PREPARE / DECIDE into the log (locks taken and released at log positions on
     every replica). That is a 2PC redesign on top of a single Raft group, out of
     scope for P9.
  So (b) is possible with 2PC locks kept as a leader admission check (1).

  **Decided after M2b (approved): no pending-keys set.** The question was whether
  PREPARE must refuse or wait while a key has a write admitted but not yet applied. It
  need not. Log order is append order, and that write was appended before PREPARE, so it
  is before the transaction's TXN entry in every replica's log and applies first
  everywhere: the transaction is serialized after it. Nothing observes the key in
  between: a write admitted after PREPARE, and a read of the key, are refused until the
  decision. The one decision that reads values, the WATCH check, waits until every entry
  appended before PREPARE has applied (the M2a barrier). A pending-keys set would make
  PREPARE refuse or wait on exactly the writes the log already orders first. Evidence:
  the `raft_txn_sim` simulator (no lost update on seeds 1-300; the no-barrier and
  no-lock mutations caught on every seed of the scripted scenario) and
  `tests/test_inflight_ordering.py`; details in
  [p9_m2.md](p9_m2.md#ordering-with-many-writes-in-flight).
- **WATCH (to verify in M2, likely pre-existing):** EXEC checks watched versions
  before PREPARE, outside the commit lock, and the TXN entry is appended later under
  the lock. A write already past its plan when EXEC checks (today at most the lock
  holder) applies after the check and before the TXN: the transaction commits although
  a watched key changed after WATCH. Pipelining widens this from one write to all
  pending writes, so M2 must close it either way: check WATCH at the TXN entry's apply
  against a replicated per-key stamp (the log position of the key's last write, which
  is deterministic; the current version tuple is not), or make EXEC wait until every
  entry appended before its check has applied. A test that reproduces the window comes
  first.
- **Correctness risks:** the leader's reply must come from the same apply code the
  followers run (today the leader runs its command closure, followers a generic apply;
  they are assumed equal). (b) forces one implementation, which removes that drift
  rather than adding one. Log volume grows for refused and no-op writes (negligible in
  the benchmark; bounded by the client's request rate).
- **Replies/goldens:** unchanged if the fencing refusal keeps the plan-time wording;
  more "outcome unknown" at step-down (more writes in flight, same semantics).
- **Simulators/tests:** a cheap, strong invariant: every replica computes the same
  result for every entry (replies compared across replicas in the simulators);
  mutations: a leader-only check that differs from apply, a reply computed from the
  leader closure instead of the replicated apply. Tests that assert "nothing appended"
  for DEL/EXPIRE of a missing key or a stale token change.
- **Gain** (numbers from [p9_baseline.md](p9_baseline.md)): today the lock is held for
  the entry fsync, the quorum round trip (two RPC hops and the followers' fsync) and the
  apply: about 3.8 ms per write when fsyncs take ~0.8 ms, so the ceiling is ~265 writes/s
  (3 nodes, 100 B), and it falls to ~140/s in phases when this SSD's fsyncs take 2-5 ms.
  With the lock covering plan + append only (tens to hundreds of microseconds), writes
  overlap their quorum waits and replication batches by itself: `--write-mode async`,
  which already releases the client before the quorum, is the nearest measured stand-in
  and reached 1,276 writes/s with 2.8 entries per AppendEntries. The next bound is then
  the leader's CPU: ~3.3 ms per write at 150/s with one entry per AppendEntries, ~1 ms
  per write in the async run. So the lock change and batching have to land together;
  batching (one append, one fsync, one AppendEntries per batch) is what lowers the CPU
  per write.

## Recommendation

(b), with the 2PC lock check kept as a leader admission check (today's semantics), the
fencing refusal text aligned with the plan-time wording (no golden change), and the WATCH
window reproduced by a test and closed in the same milestone. (a) adds a second,
leader-only implementation of the write semantics that nothing cross-checks.

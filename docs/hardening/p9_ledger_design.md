# P9: ledger writes, design for review

## Decisions (approved 2027-01-02)

1. **a2: yes, with sampling.** The full per-record check also runs inline on 1 of every
   64 own records, on the encoded line re-parsed as replay reads it, so a systematic
   encoding bug surfaces within seconds. Fast path only for records this node builds from
   its own state (op, commit, truncate, txn). Checkpoints and repairs keep the full check.
   `MINIREDIS_LEDGER_SELF_CHECK=1` checks every record: on in one local gate part and on
   CI's py3.13 jobs.
2. **a3 skipped.** (b) drains the whole queue per iteration into one write call and one
   flush (group commit).
3. **One thread per ledger for write and fsync.** In interval mode, writes wait behind a
   slow fsync. Acknowledgements there wait only for the write, so they wait for the fsync
   too while one is running.

Added to (b):

- Readers (InstallSnapshot streaming, VERIFY, compaction) read only up to the published
  written offset.
- Rotation (thread) is coordinated with segment deletion (loop), so a segment is never
  deleted mid-write or right after rotation. Pinned snapshot files are still respected.
  Test: compaction while the writer is busy.
- Report the maximum writer-queue depth under the stall tests. All record kinds go
  through the queue.
- Fail-stop reaches the loop via `call_soon_threadsafe`, and the node halts promptly.
  Tested.
- a4: replies are byte-identical to today's (goldens unchanged).

Status: approved 2027-01-02 with the decisions below; built in the order a1 + a2, a4, (b), all three done (results in [p9_m2.md](p9_m2.md#ledger-b-writes-and-fsyncs-on-one-writer-thread)). Added during (b), approved: a follower's AppendEntries success waits until everything it appended is durable, entries a resent request only matched included.

The leader profile at ~2,900 writes/s ([p9_m2.md](p9_m2.md#leader-profile-at-2900-writess-and-the-batch-cap))
puts the ledger at ~27% of the leader's event loop, about 60 us per write, the largest
single cost. This document proposes two independent changes, reported separately:

- **(a) In-place CPU savings**: same threads, same file format, less work per record.
- **(b) A writer thread**: the ledger's system calls (write, flush, fsync) leave the
  event loop, so a stalled disk cannot stall heartbeats and replies.

The per-write asyncio overhead (~20 us) is folded into (a) as item a4, as asked.

## Today

`WriteLedger._append` (synchronous, on the event loop, in commit order):

1. `record_hash(payload)`: canonical JSON of the record without its hash, then sha256.
2. `check_record(self._state.copy(), ...)`: the full replay verifier on the node's own
   record: field set, format version, **the hash again** (a third JSON encode and a
   second sha256), prev link, epoch/seq order, base64 decode of key and value, and the
   chain-state advance (`ledger_log.advance`) on a copy of the state.
3. `canonical_json({**payload, "hash": digest})`: the second encode, for the line.
4. `file.write(line)`; `file.flush()`: one `WriteFile` per record.
5. `GroupCommit.wrote(end)`: the fsync thread picks it up; the fsync runs off the loop.

Around it, per Raft write: `LogReplicator.propose` spawns a `_when_durable` task that
awaits `GroupCommit.wait` (a future per entry), and the write path waits for the commit
with `asyncio.wait_for(asyncio.shield(future), timeout)` (a timer, a shield future and
a wrapper task per write).

Measured (microbenchmark, one record of a 100 B SET, 20,000 entries, commit record every
30; the profile's per-write costs in brackets):

| Part | Alone | Profile at 2,868/s |
|---|---|---|
| Whole `append_op` | 32.5 us | ~47 us (entry records) |
| Re-check of own record (`copy` + `check_record`) | 17.2 us | |
| Hash input encode + sha256 | 5.1 us | |
| Second encode (the line) | 5.2 us | |
| `write` + `flush` per record | 5.7 us | ~22 us (9.9% leaf) |
| Per-entry durability task | | ~9 us (3.9%) |
| Commit wait's `wait_for` + `shield` | | ~12 us (5.5%) |

The flush costs four times more under load than alone. The likely reason (not verified):
on Windows a `WriteFile` to a file whose `FlushFileBuffers` is running on the fsync thread
waits for it. If so, the event loop already blocks on the disk today, if briefly.

## (a) In-place savings

### a1. Encode once

Canonical JSON has sorted keys, so the line equals the hash input with
`"hash":"<hex>",` inserted before the first key that sorts after `"hash"`. Encode the
payload once, hash it, splice. Measured 6.8 us instead of 10.3 us, byte-identical
output (asserted in the microbenchmark). The splice point is found at the top level of
the encoded object only. For record kinds whose fields before the splice point are all
scalars (op, commit, truncate: the hot path), a search for `"<key>":` cannot match inside
a value. Other kinds (checkpoint, repair, txn) keep the double encode: they are rare.

Saving: ~3.5 us per record.

### a2. A trusted append for the node's own records

The node builds its records itself from its own state, so re-running the replay
verifier on each one checks the code, not the data. Proposed fast path for the node's own
records:

- **Kept** (cheap, and the ones that protect the chain): the ledger is open and not
  failed; `prev` is the current head; epoch/seq order (same epoch: seq + 1; new epoch:
  seq 1, never older); the chain-state advance (`ledger_log.advance`).
- **Dropped at write time**: the field-set check, the format-version check, the hash
  recompute, the base64 decode round trip. They stay in replay and `VERIFY`, which still
  check every record in full. So a bug that wrote a bad record would make the node refuse
  to start (fail closed), not be silently accepted.
- **No state copy**: the checks run before anything changes; only after the write
  succeeds does the state advance, in place. A failed check raises before the write, as
  today. A failed write leaves the state as it was, as today.

To keep the dropped checks exercised:

- A property test builds every record kind through the fast path, with random
  contents, and runs the full `check_record` on each. Each must pass and produce the same
  chain state.
- `MINIREDIS_LEDGER_SELF_CHECK=1` makes the fast path also run the full check. One gate
  part runs with it on.

Saving: ~15 us per record. More under load: `state.copy()` copies the uncommitted tail,
which grows with the writes in flight (hundreds at the bound).

### a3. One flush per loop iteration instead of per record

Buffer the records and flush once per event-loop iteration (`call_soon` on the first
buffered record), and before every fsync plan. The rule: **no acknowledgement of a
record before it is flushed**. It holds because:

- `always` and `batch` already acknowledge only after the fsync that covers the record,
  and the fsync plan flushes first.
- `interval` acknowledges without waiting for the fsync. Today "survives a process crash"
  rests on the per-record flush. With a3, `GroupCommit.wait` flushes first when it does
  not wait for the fsync.
- Other readers of the file flush first: `VERIFY` already does. Rotation writes the new
  segment's first record after a flush. Compaction deletes only whole retired segments.

A crash loses only unflushed, unacknowledged records. The torn-tail repair at open is
unchanged: a crash mid-write can tear the last record, as it can today.

Saving: ~4.5 us alone, up to ~20 us under load. **Recommendation: do not build a3 on its
own.** (b) gives the same batching and takes the flush off the loop entirely. a3 only
makes sense if (b) is rejected.

### a4. Per-write asyncio overhead

- **Durable-position callback instead of a task per entry.** `GroupCommit` calls
  registered callbacks once per completed fsync with the new durable offset. The
  replicator keeps a deque of `(end_offset, entry)` in append order. On the callback it
  pops every entry at or below the offset and moves `_durable` to the last one still in
  the log (the identity check `_when_durable` does today, for entries dropped by
  `drop_unsent`). One call per fsync instead of a task and a future per entry.
- **One shared deadline instead of `wait_for` + `shield` per write.** Commit deadlines
  are in proposal order (same timeout for all). The write path awaits the entry's own
  future directly. One timer, set to the oldest deadline, fails each overdue waiter with
  `OutcomeUnknown` and re-arms for the next.
  - The entry stays in the log and still applies if it commits later, exactly as with
    `shield` today: only the waiting client stops waiting.
  - `_apply_own` must not set a result on a future that timed out (a one-line guard).
  - `commit_ordered` (2PC decisions) uses the same deadline queue.

Saving: ~20 us per write (the 3.9% + 5.5% above).

**Total for a1 + a2 + a4: ~38 us of the leader's ~320 us per write, about 12%.** With
(b) as well: ~50-60 us. These are estimates, not measurements. Each change will be
measured on its own.

## (b) A writer thread

### What moves and what does not

- **Moves to the thread:** the system calls: `write`, `flush`, `fsync`, and the
  segment rotation's file operations. The thread replaces `GroupCommit`'s fsync thread:
  one thread per ledger does write, then fsync, in a loop.
- **Stays on the event loop:** building the record, the hash chain, the encode, and the
  chain-state advance.
  - The hash chain and the in-memory log must advance in the same synchronous step as the
    append ("callers append and apply with no await in between").
  - JSON encoding and sha256 on records this small (~300 B) hold the GIL. hashlib
    releases it only above 2 KB. So moving that CPU work to a thread would gain no
    parallelism and add GIL hand-offs: a busy thread can delay the loop by the 5 ms
    switch interval.
  - The thread does almost no Python work (a queue get, a `b"".join`, system calls that
    release the GIL), so it rarely holds the GIL.

### Protocol

1. The loop appends as today up to the encoded line, then puts `(line, end_offset)` on a
   `queue.SimpleQueue` and advances the state. The `written` offset (logical, as today)
   advances on the loop.
2. The thread takes everything queued, writes it in one `write` in queue order, then
   fsyncs. The policy is unchanged: `always` fsyncs at once, `batch` waits its window.
3. After the write it publishes `flushed = offset`; after the fsync, `durable = offset`.
   Each goes to the loop with one `call_soon_threadsafe` per batch, which releases the
   waiters and calls the durable callbacks (a4).
4. Rotation is a queued command: the thread writes up to it, fsyncs the old segment,
   creates the new file, fsyncs the directory, then continues. Same order as
   `GroupCommit.rotate` today, now in one thread.
5. `close()` queues a stop command, then waits for the thread to write and fsync
   everything before it.

### Safety points (from the review request)

- **Records are written in exact hash-chain order.** One producer, the event loop,
  enqueues in append order from the synchronous append. There is one consumer thread and
  a FIFO queue. Nothing else writes the file.
- **Acknowledgements only after the thread wrote and fsynced.** Every acknowledgement
  (client replies, follower AppendEntries acks, 2PC votes and decisions, checkpoints,
  repairs) waits on `GroupCommit.wait`. That now returns only once the published
  `durable` offset covers the record (`always`, `batch`) or `flushed` does (`interval`,
  which keeps "survives a process crash"). The leader counts its own copy for the commit
  only from the durable callback.
- **A write error in the thread is fail-stop before any acknowledgement.**
  - The thread stops at the first failed `write` or `fsync`. It never writes a later
    record, never publishes an offset past the failure, and posts `fail(reason)` to the
    loop.
  - `fail` fails every waiter, refuses later appends and halts the node
    (`miniredis.fail_stop`), as today.
  - Records appended between the failure and the loop hearing of it are never written and
    never acknowledged.
  - Records before the failure that were durable have been acknowledged legitimately.
- **Reads before durability are unchanged.** Under quorum an entry applies only once
  committed, with the leader's own copy counted after its fsync. The approved
  read-before-durable window (single node, async mode) stays as documented.
- **Error timing is the one change.** A write error now surfaces after `append` has
  returned, not during it. For Raft this is the same as an fsync failure today: the entry
  may already have been sent to followers, and it is never acknowledged by this node. The
  lab modes' plan-time paths (`replica_servicer`, Bully and Ring) see the same: their
  acknowledgement already waits on the durability wait.

### Tests

Crash and failure tests:

- **Order:** many concurrent appends of every kind (entries, commit, truncate, txn,
  checkpoint, a rotation in the middle) pass `VERIFY`, and the file order equals the
  append order.
- **Acknowledgement after fsync:** with a gated fsync, no client reply, follower ack or
  2PC vote leaves before the gate opens, then all do.
- **Write error:** the n-th thread write raises `OSError`. Nothing at or after it is
  acknowledged, the node halts, and on restart every acknowledged write is present.
- **fsync error:** the same, with the fsync failing.
- **Process kill mid-stream:** a subprocess node is killed while writing at load.
  - On restart every acknowledged write is present.
  - A torn tail is moved aside.
  - The chain verifies.
  - Repeated for each fsync policy, including "interval survives a process kill".
- **Lease under stalls:** a leader whose fsync is delayed by 250 ms keeps its lease and
  leadership, with no election and no step-down, while writes just wait. A second case
  delays the thread's `write` by 250 ms. That case stalls the event loop today, so it
  fails before (b) and passes after.

For (a):

- The property test and the self-check gate part (a2).
- An interval-policy process-kill test (a3, only if built alone).
- The deadline-queue and durable-callback unit tests (a4):
  - a timed-out waiter gets `OutcomeUnknown` and its entry still applies later;
  - a dropped entry is never counted durable;
  - the existing simulators and ordering tests unchanged.

## Order and measurement

1. a2 + a1: one commit. Measured by leader CPU per write (profile) and write ceiling,
   3 interleaved rounds against the commit before.
2. a4: one commit, measured the same way.
3. (b): one commit, with the crash tests and the lease test above, measured by ceiling
   and by goodput within 1 s past the ceiling (the admission-control benchmark).

Each is reverted if its gain is not real.

## Questions

1. a2 moves the full per-record check from write time to replay and `VERIFY`, with a
   property test and a self-check gate part instead. Acceptable?
2. Skip a3 in favour of (b), as recommended?
3. For (b), a single thread per ledger doing both write and fsync, replacing the fsync
   thread, rather than a second thread?

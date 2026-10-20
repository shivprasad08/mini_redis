# Merkle repair vs full snapshot — measured results

- **Date:** 2026-10-20 11:34 India Standard Time
- **OS:** Windows-10-10.0.26300-SP0
- **Python:** 3.11.9
- **CPU:** Intel(R) Core(TM) Ultra 7 155H (22 logical cores)
- **Method:** `python scripts/merkle_benchmark.py` — in-process 3-node cluster (asyncio + gRPC over localhost, no data directory so no fsync); values are 37 bytes, keys 10 bytes. The replica is diverged directly in its store (2/3 of the chosen keys changed, 1/3 deleted) and repaired 3 times per row; medians are shown (duration min–max in brackets). Every repair was checked to end with the replica's Merkle root equal to the primary's.
- **Bytes** are the serialized protobuf sizes of the responses the replica receives (Merkle: MerkleBegin + MerkleNodes + MerkleBucket; full: one SyncSnapshotResponse); request bytes and gRPC/HTTP-2 framing are not counted.

| Keys | Divergent | Hashes compared | Leaf buckets compared | Buckets differing | Keys transferred (Merkle) | Bytes (Merkle) | Duration (Merkle) | Keys (full) | Bytes (full) | Duration (full) | Bytes saved |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 1% (10 keys) | 129 | 112 | 9 | 41 | 6,779 | 6.3 ms (5.9–12.7) | 1,000 | 53,099 | 5.2 ms (4.6–5.4) | 87% |
| 1,000 | 10% (100 keys) | 273 | 256 | 82 | 376 | 29,819 | 8.0 ms (7.1–8.1) | 1,000 | 53,099 | 5.1 ms (4.4–6.6) | 44% |
| 10,000 | 1% (100 keys) | 273 | 256 | 89 | 3,575 | 199,420 | 44.3 ms (44.1–47.2) | 10,000 | 530,100 | 52.5 ms (47.6–77.6) | 62% |
| 10,000 | 10% (1,000 keys) | 273 | 256 | 252 | 9,885 | 534,743 | 90.0 ms (77.0–100.2) | 10,000 | 530,100 | 59.7 ms (47.0–65.7) | -1% |

Merkle repair transfers whole buckets: with 256 buckets, a divergent key costs its whole bucket (on average keys/256 entries), and every differing middle node costs 16 leaf hashes. Once most buckets contain a divergent key, Merkle repair transfers about as much as a full snapshot plus the hashes.

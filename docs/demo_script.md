# Live demo script

Rehearsed on 2026-10-20 (Windows 11, Docker Desktop) against the real dashboard; every step below was run
and the screenshots in [`docs/screenshots/`](screenshots/) were captured with headless Chromium (Playwright)
at that point — they are unedited.

Conventions: run all commands from the repository root. Always stop *services* (`docker compose stop <service>`),
never containers directly. Node client ports: node-a 6380, node-b 6381, node-c 6382, node-d 6383. Dashboard:
http://127.0.0.1:8080/.

## 0. Preparation (before the audience arrives)

```powershell
docker compose up --build -d                              # 3 nodes + gateway
docker compose --profile extra build node-d               # make sure the optional node-d image is current too
docker compose ps                                          # node-a/b/c healthy, gateway up
```

Open the dashboard. The primary is not always node-a: after earlier failovers it is whichever card shows
**★ PRIMARY**. Note which node it is — call it `<primary>` below.

## 1. Cluster overview — `01_cluster_healthy.png`

- **Point at:** three node cards (one ★ PRIMARY, two REPLICA, all with the same epoch and lag 0); every
  *Merkle root* says **= primary**; the *Membership* table shows three ● ALIVE voters, *config epoch … · 3 voters,
  majority 2*; the *Transactions (2PC)* table.
- **Say:** one primary takes writes and replicates them over ordered gRPC links; gossip tracks who is alive; the
  voter configuration decides majorities.

## 2. Key-value, ledger and snapshot — `02_keyvalue_put_get_verify_snapshot.png`

Key-Value tab: key `course`, value `distributed-systems`, click **PUT**, then **GET**; click **Verify ledgers**;
click **Take snapshot**.

- **Expected:** `PUT /kv/course → HTTP 200`, `GET … → HTTP 200` with the value; ✔ for every node in the ledger
  check (records and chain head per node); snapshot **COMPLETED**, *6/6 channels closed*, the same sequence and key
  count on every node.
- **Note:** chain heads are equal only while nodes share the same history (2PC records are node-local) — each
  node's own chain is what `VERIFY` proves.

## 3. Two-key transaction (2PC) — `03a…`, `03b…`, `03c…`

Key-Value tab → *Two-key transfer*: `acct:alice` 40, `acct:bob` 160 → **Run transfer**.

- **Expected:** **✔ COMMITTED on every node**; the Cluster tab's Transactions table shows the txid, ✓ COMMITTED,
  a YES vote from every node.

Stop one **replica** service (not `<primary>`; here node-b):

```powershell
docker compose stop node-b
```

Run the transfer again (alice 30 / bob 170).

- **Expected:** **✖ ABORTED … node-b unreachable** after up to `--txn-timeout-ms` (2 s); in the table: ✕ ABORTED,
  votes `YES, YES, NO: node-b unreachable`; node-b's card is **✖ DOWN** and the membership table shows it
  SUSPECT → DEAD. Nobody's balances changed.
- **Say:** 2PC needs every participant — unlike quorum writes, one down node aborts every transaction.

```powershell
docker compose start node-b
```

Wait until node-b's card is REPLICA again, run the transfer (alice 20 / bob 180): **✔ COMMITTED** again.

## 4. Failover — `04a…`, `04b…`, `04c…`

Read `<primary>` from the banner (here node-c), then stop only that service:

```powershell
docker compose stop node-c
```

- **Expected (within ~5 s):** the banner names a new ★ PRIMARY (here node-b) with a **higher election epoch**;
  node-c's card is DOWN; writes and transfers work against the new primary.

```powershell
docker compose start node-c
```

- **Expected:** node-c returns as **REPLICA**, *Follows* the new primary, same epoch, lag 0 — it does not take
  leadership back.

## 5. Gossip membership: join and leave — `05a…`, `05b…`

```powershell
docker compose --profile extra up --build -d node-d
```

- **Expected:** a fourth card for node-d (REPLICA, root = primary); the membership table shows four ● ALIVE
  VOTERs and *config epoch … · 4 voters, majority 3* (node-d joined as a learner, caught up, then was promoted).

```powershell
python -m miniredis.cli_client --port 6383
mini-redis> LEAVE
```

- **Expected:** `OK`; *3 voters, majority 2*; node-d marked ↩ LEFT. Then stop it:

```powershell
docker compose --profile extra stop node-d
```

## 6. Merkle anti-entropy repair — `06_merkle_repair_before.png`, `06_merkle_repair.png`

Restart with the demo-only debug commands enabled (they are off by default):

```powershell
$env:DEBUG_COMMANDS = "1"; docker compose up -d; Remove-Item Env:DEBUG_COMMANDS
```

Diverge a **replica** (here node-b on 6381) without replication:

```powershell
python -m miniredis.cli_client --port 6381
mini-redis> DEBUG CORRUPT bulk40 corrupted
mini-redis> DEBUG CORRUPT bulk41 corrupted
mini-redis> DEBUG CORRUPT bulk42 corrupted
mini-redis> DEBUG DROP bulk30
mini-redis> DEBUG DROP bulk31
```

(Use keys that exist — in the rehearsal they came from an earlier bulk load; any `SET` keys work.)

- **Expected:** node-b's card: *Merkle root* **≠ primary (diverged)**.

Click **Repair node-b now** on node-b's card.

- **Expected:** **✓ 5/256 buckets differed · 17 key(s), 3618 bytes transferred (full snapshot ≈ 5918 bytes) ·
  5 key(s) changed · ~14 ms** (rehearsal numbers); the root changes to **= primary** on every card.
- **Say:** the replica compared hash trees with a frozen view of the primary and fetched only the differing buckets.

Turn the debug commands off again:

```powershell
docker compose up -d
```

## Fallbacks during the live demo

- A card shows **✖ DOWN** right after `start`: wait for one or two 2-second refreshes.
- A transfer aborts with *no vote … within 2000 ms* right after a restart: run it again once the card is REPLICA.
- Clean slate (deletes all stored data): `docker compose down -v`, then step 0.

# market-data-recorder

Records live order books from two crypto derivatives venues into ClickHouse,
reconstructs the book from snapshot plus diffs, and measures how much of that
can actually be trusted.

This is a credible v1, not a production system. It is built in the open over
five evenings, and the limits are documented as carefully as the features.

**Status: evening 1 of 5** — capture, reconstruction, schema, first measured
run. See [the plan](#the-plan).

## What this is for

An order book is never sent whole. The exchange sends one snapshot and then a
stream of diffs: *this price now has this size*, with size zero meaning the
level is gone. The client rebuilds the book locally and applies every diff in
order.

That makes the interesting failure mode a silent one. Miss a single diff and
the book is wrong from that point on — no error, no exception, just numbers
that are quietly incorrect. Any strategy backtested on that book inherits the
error without knowing. Most of the engineering here is about detecting that,
and about being honest when it cannot be detected.

## Quick start

Requires Python 3.13+ and Docker.

```bash
cp .env.example .env            # edit if your ClickHouse is not local
docker compose up -d            # ClickHouse on 127.0.0.1:8123
python -m venv .venv && ./.venv/bin/pip install -r requirements-dev.txt
./.venv/bin/python -m mdr.schema          # create database and tables
./.venv/bin/python -m mdr.recorder --duration 60   # record for a minute
./.venv/bin/python scripts/measure.py              # report what landed
```

To check the feeds without touching the database:

```bash
./.venv/bin/python -m mdr.recorder --no-db --duration 60
```

To record for an evening without the Mac falling asleep mid-run:

```bash
caffeinate -i ./.venv/bin/python -m mdr.recorder --duration 3600
```

## What it records

| Venue | Instrument | Channel | Depth | Rate |
|---|---|---|---|---|
| OKX | BTC-USDT-SWAP | `books` | 400 per side | ~10 msg/s |
| Bybit | BTCUSDT (linear) | `orderbook.50` | 50 per side | ~35 msg/s |

Three tables:

* **`raw_messages`** — every websocket frame, byte for byte. This is the
  ground truth. Evening 3's deterministic replay reads this, not the
  reconstructed book, so the reconstruction can be changed and re-run against
  identical input.
* **`book_snapshots`** — the reconstructed top 25 levels per side after every
  book message, with the sequence numbers and checksum state that produced it.
* **`feed_events`** — connects, disconnects, sequence gaps, crossed books,
  recorded as they happen rather than inferred afterwards.

## How correct is the book?

**Neither public feed allows checksum validation.** OKX's `books` channel sends
a `checksum` field that is always `0` (579/579 messages measured); the channels
carrying a real CRC32 need login and VIP4/VIP5 tiers. Bybit sends no checksum
at all. Both were measured rather than taken from the documentation.

What replaces it is stronger than it sounds. Both venues publish a small
**full-snapshot** channel on the same websocket — OKX `books5`, Bybit
`orderbook.1` — and OKX's carries a `seqId` from the same sequence space as its
diff channel. Matching the two **by sequence number rather than by arrival
time** removes the race entirely, so any disagreement is a reconstruction bug
and nothing else:

```
okx: snapshots landing on a reconstructed sequence: 357/357
     exact sequence, full match         357/357 (100.00%)
```

Every OKX `books5` snapshot agreed with the reconstruction on all five levels
per side, price and size. That is a checksum-grade proof obtained a different
way — bounded to the **top 5 levels**, not all 400.

Bybit cannot be aligned: its two topics are throttled independently and never
emit on the same sequence, so **Bybit remains unverified**. The evidence there
is consistent with a correct book without demonstrating one.

The asymmetry the project started with survives, for a different reason than
expected: not that OKX has a checksum and Bybit does not, but that OKX
publishes a snapshot channel that can be aligned by sequence and Bybit does
not. Full detail, including what each method does and does not prove, in
**[docs/correctness.md](docs/correctness.md)**.

```bash
./.venv/bin/python scripts/snapshot_check.py --venue okx --seconds 60
```

## Schema decisions

* **Prices and sizes are `Decimal64(8)`, not floats.** At BTC's price a
  `Float32` resolves to about 0.008 against a 0.1 tick, which is *probably*
  fine rather than correct. Decimals also keep evening 3's byte-identical
  replay honest, since float arithmetic invites rounding drift.
* **The book stores the exchange's original strings** next to the parsed
  Decimals. CRC32 checksums are computed over price and size strings exactly as
  transmitted, and re-formatting `"0.10"` into `"0.1"` breaks the checksum on a
  book that is correct.
* **`DoubleDelta` before `ZSTD` on timestamps and sequence numbers.** These are
  near-arithmetic sequences and that is where the compression actually comes
  from: the sequence columns cost about 0.3 bytes per row.
* **Bytes per row is reported, never a compression ratio.** A ratio can be made
  to look like anything by choosing a fat uncompressed baseline.
* **`ORDER BY` deliberately excludes `recv_ns`.** A message re-delivered after
  a reconnect arrives at a different wall-clock time but is the same message,
  and sorting on arrival time would stop it ever being deduplicated. A minmax
  skip index on `recv_ns` restores time-range pruning.
* **`msg_hash` is in the sort key.** Bybit resets `u` to 1 when its service
  restarts, so two genuinely different messages can share a sequence number;
  including a content hash means they are never collapsed into one.

### On idempotent writes

`ReplacingMergeTree` deduplicates **at merge time, not at insert time**. Until
a merge runs, a plain `count()` can exceed `count() FINAL`, so it is a backstop
rather than a guarantee.

The real work is done by insert deduplication tokens: each batch is hashed from
its own contents and sent as `insert_deduplication_token`, so re-inserting an
identical batch after a reconnect is rejected by the server rather than
silently merged away later. Queries that must not see duplicates still need
`FINAL`. Evening 2 measures how many duplicates actually appear after a forced
reconnect instead of assuming the answer.

## Configuration

Everything host-specific lives in `config.toml` and is overridable by
environment variables (`.env.example` lists them): ClickHouse host, ports,
database, credentials, the data directory, retention, depth and batch sizes.
Moving this to a server is a config change, not a code change.

## Measurements

From a 24.6 minute continuous run, 69,640 messages, BTC on both venues:

| | OKX BTC-USDT-SWAP | Bybit BTCUSDT |
|---|---|---|
| Messages/s | 9.97 | 37.16 |
| Over the wire | 54.9 MB/hour | 40.0 MB/hour |
| Sequence gaps | 0 | 0 |
| Crossed books | 0 | 0 |
| Average spread | 0.1001 (one tick) | 0.1009 (one tick) |

| Table | Bytes/row on disk | Uncompressed |
|---|---|---|
| `raw_messages` | 109.3 | 613.8 |
| `book_snapshots` | 40.2 | 894.0 |

**On-disk growth: 24.2 MiB/hour** for both venues combined, against ~95 MB/hour
arriving over the wire — a 3.7x reduction, and the reason the schema work was
worth doing. This is a quiet-market figure and therefore a floor.

The run ended at 24.6 minutes rather than the hour requested: both websockets
dropped in the same millisecond with a keepalive ping timeout, which points to
a local network interruption rather than two independent exchange disconnects.
With no reconnection logic yet, one feed ending stops the recorder. That is
evening 2's entire subject, and it is left in the record rather than re-run
until a clean hour happened to appear.

Full numbers, each printed next to the exact query that produced it, in
[reports/evening1.md](reports/evening1.md). Regenerate at any time:

```bash
./.venv/bin/python scripts/measure.py --out reports/evening1.md
```

## Limits

Stated plainly, because a recorder that oversells itself is worse than no
recorder.

* **No checksum validation is possible.** See above and
  [docs/correctness.md](docs/correctness.md).
* **One instrument per venue.** BTC only, so far.
* **Recording stops when the Mac sleeps.** Runs use `caffeinate -i`, but a lid
  close or a forced sleep still interrupts the feed. Those gaps are logged to
  `feed_events` rather than hidden.
* **Wall-clock receive timestamps.** `recv_ns` comes from the system clock and
  is subject to NTP steps. It is a record of local arrival order, not a latency
  measurement, and nothing here claims to measure exchange latency.
* **No reconnection yet.** A disconnect ends the session. Evening 2.
* **A failed insert loses that batch.** If ClickHouse is unreachable the batch
  is logged and dropped rather than retried or spooled to disk. The count of
  failed batches is printed at the end of every run, so the loss is visible
  rather than silent, but it is still loss. Evening 2.
* **Quiet-market figures.** The throughput and disk numbers are a floor, not a
  typical value. A volatile hour will be considerably larger.

## The plan

1. **Capture and reconstruct** — websocket clients, book reconstruction,
   ClickHouse schema, first measured run. *(done)*
2. **Durability** — reconnect with backoff, gap detection and re-snapshot
   recovery, idempotent writes measured under a forced reconnect, stale-feed
   alerting, and the OKX snapshot-channel check wired into the recorder so the
   match rate is recorded continuously rather than sampled by a script.
3. **Deterministic replay** — the same input producing byte-identical output
   across runs, with proof.
4. **A strategy with a cost model** — maker/taker fees, signal-to-order
   latency, queue position, against a zero-cost instant-fill baseline.
5. **Measurement and write-up** — every number with its command.

Later: reimplementing the book reconstruction in C++ and benchmarking it
against the Python, then moving the recorder to a dedicated server.

## Licence

MIT. See [LICENSE](LICENSE).

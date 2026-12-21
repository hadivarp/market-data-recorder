# How correct is the reconstructed book?

An order book is not sent over the wire. An exchange sends one snapshot and
then a stream of diffs — "this price now has this size", with size zero meaning
the level is gone — and the client rebuilds the book locally. The failure mode
is silent: drop one diff and the book is wrong from that moment on, with no
error raised and no obvious symptom. Everything below is about how much can
actually be proven, and where the proof runs out.

## What each venue provides

| | OKX `books` (BTC-USDT-SWAP) | Bybit `orderbook.50` (BTCUSDT linear) |
|---|---|---|
| Depth | 400 levels per side | 50 levels per side |
| Rate (measured) | ~10 msg/s | ~35 msg/s |
| Sequence | `seqId` + `prevSeqId`: each update names its predecessor | `u`: must increase by exactly one |
| Checksum | field present, **always 0** | **none** |

The difference in the sequence column matters. OKX chains its updates
explicitly, so a dropped message is *provable*: the `prevSeqId` of the message
that arrives will not match the `seqId` of the message before it. Bybit's `u`
only has to increment, so the same inference is available but weaker — it
relies on the assumption that `u` never skips for any reason other than loss.

## The checksum finding

The plan for this project assumed OKX's checksum would prove book correctness
on at least one venue. It does not, on the public endpoint.

Every message on the public `books` channel carries a `checksum` field whose
value is `0`. Measured 2026-12-19 against
`wss://ws.okx.com:8443/ws/v5/public`: 579/579 messages in one 60-second run and
243/243 in another, including the initial snapshot.

The OKX channels that do carry a real CRC32 are `books-l2-tbt` and
`books50-l2-tbt`. Subscribing to either without credentials returns:

```
{"event":"error","code":"60011","msg":"Please log in"}
```

and they additionally require VIP4 and VIP5 account tiers, which are earned
through trading volume. They are not reachable for this project.

To reproduce:

```bash
python -m mdr.recorder --no-db --duration 60
```

The summary reports `checksum match n/a` with every message counted as
`absent`. The CRC32 implementation in `mdr/okx.py` is kept — it is the
documented algorithm and the string handling it requires is the reason the
book stores exchange-formatted strings at all — but on the public endpoint
there is nothing to compare it against.

**So neither venue proves book correctness by checksum.** The original claim
that "only OKX proves book correctness" is wrong, and the weaker claim that
replaces it is below.

### Why the strings still matter

OKX computes its CRC32 over the price and size strings exactly as transmitted.
Parsing `"0.10"` into a `Decimal` and formatting it back yields `"0.1"` — the
same number, a different string, and a failed checksum on a book that is
perfectly correct. `mdr/book.py` therefore stores the original strings
alongside the Decimals, and `tests/test_book.py` pins that behaviour. This
costs nothing and means the checksum path is correct if credentials ever make
it usable.

## What is used instead

Three independent signals, none of which is a checksum, and all of which are
measured rather than assumed.

### 1. Sequence continuity

Every book message is checked against its predecessor before being applied, and
any break is written to `feed_events` as it happens. On OKX this is a real
proof of no message loss; on Bybit it is an inference. Neither detects a book
that was corrupted by *our own* misapplication of a correctly received message.

### 2. Crossed-book detection

A real venue never quotes a best bid at or above its best ask. If the
reconstruction drops a diff that removed a level, the book usually crosses
within seconds. This catches a large class of reconstruction bugs for free and
works identically on both venues.

Over the recorded run: **zero crossed books on either venue.** The average
spread is 0.1000 on both, which is exactly one tick for these instruments —
the expected state of a liquid market and a strong sign the top of book is
being tracked correctly.

### 3. The venue's own snapshot channel (the strong one)

Both venues publish a small **full-snapshot** channel on the same public
websocket, carrying no diffs at all. Subscribing to it alongside the diff feed
gives a continuous second opinion from the exchange itself.

Verified on the public endpoints before relying on it, 2026-12-19:

| | OKX `books5` | Bybit `orderbook.1` |
|---|---|---|
| Really a snapshot? | yes - no `action` field at all (161/161 messages), always exactly 5 levels per side | yes - every message typed `"snapshot"` (486/486) |
| Depth | 5 levels per side | top of book only |
| Rate | ~8/s | ~24/s |
| Alignable with the diff feed? | **yes** - `seqId` is drawn from the same space as `books` | **no** - see below |

That alignment is the whole point. Matching by *sequence number* rather than by
arrival time removes the race that limits the REST method entirely: the two
observations describe the same instant by construction, so any disagreement is
a reconstruction bug and nothing else.

This check now runs **inside the recorder**, continuously, on the same
websocket connection as the diff feed. Results are aggregated per minute into
the `snapshot_checks` table, and any exact mismatch is written to
`feed_events` the moment it happens. `scripts/snapshot_check.py` remains for
ad-hoc runs.

Before relying on either channel, run:

```bash
python -m mdr.verify_channels --seconds 30
```

which confirms against the live endpoint that each channel really sends full
snapshots, and reports whether its sequence numbers can be lined up with the
diff feed's. Measured 2026-12-20: OKX `books5` 255/255 messages with no
`action` field and 5 levels per side, 255/255 landing on a diff sequence
(100%); Bybit `orderbook.1` 479/479 typed `snapshot`, 0/479 landing on a diff
sequence (0%).

**OKX result — an exact proof.** `scripts/snapshot_check.py --venue okx`:

```
okx: 395 diff messages, 357 snapshot messages, compared at depth 5
  snapshots landing on a reconstructed sequence: 357/357
  exact sequence, full match         357/357 (100.00%)
```

Every `books5` snapshot landed on a `seqId` for which a reconstructed state was
held, and every one agreed on all five levels per side, price and size. This is
the checksum-grade statement the project was supposed to get from the CRC32,
obtained a different way, and it costs one extra subscription.

Its limit is depth: it proves the **top 5 levels**, not all 400.

**Bybit result — inconclusive.** The two topics cannot be aligned. The `u` on
`orderbook.1` is per-topic and numbers differently from `orderbook.50`'s
(30.5e6 against 15.8e6 at the same moment). The `seq` field *is* the
cross-topic sequence and does share a space — but the channels are throttled
independently, so they never emit on the same `seq`:

```
bybit: 675 diff messages, 618 snapshot messages, compared at depth 1
  snapshots landing on a reconstructed sequence: 0/618
  nearest below, full match           57/618 (  9.22%)
  nearest below, prices only         584/618 ( 94.50%)
  nearest above, full match          349/618 ( 56.47%)
  either neighbour, full match       385/618 ( 62.30%)
```

Reading that honestly: the **price** at the top of book agrees ~95% of the
time against the preceding reconstructed state, while a full price-and-size
match against that one state occurs under 10% of the time.

The convenient explanation is that the two channels are simply out of step, so
the size differs without the book being wrong. That is a hypothesis, and it
was tested rather than asserted — see below. **Bybit remains unverified**: the
test supports the timing explanation strongly but does not close it.

#### Testing the timing explanation

If the book is correct and only the timing differs, a snapshot that fails to
match the nearest preceding state should match some *nearby* state exactly, at
a small and consistent offset. If the book is wrong, no neighbour will match,
and the disagreement will persist.

`scripts/snapshot_lag.py` searches the reconstructed states within ±10
positions of the nearest one. OKX is the control: its snapshots are known to
match exactly at offset 0, so the method must report that, and it does —
1023/1023 (100.00%) at offset 0, no other offset used.

Bybit, two independent runs of four minutes each:

```
bybit: 5283 snapshots, 5282 resolved (window +/-10 states, depth 1)
  exact match at the nearest state (offset 0):  504/5282 ( 9.54%)
  exact match at SOME nearby state:            3903/5282 (73.89%)
  no match anywhere in the window:             1379/5282 (26.11%)
    of those, prices still agreed:             1200/1379
  offset of the matching state:
     -1     116
     +0     504
     +1    3146   <- dominant
     +2      39
  consecutive runs of non-matching snapshots:
    runs total        976
    isolated (len 1)  763 (78.2% of runs)
    longest run       16
```

What this establishes:

* The dominant offset is **+1**: `orderbook.1` is typically one `orderbook.50`
  state ahead of the nearest preceding one. That is a measured lag, not a
  guess, and it is why comparing against a single state scores so poorly.
* **73.9%** of snapshots match a neighbouring state **exactly**, on price and
  size.
* Failures are **isolated**: 78.2% of non-matching runs are a single snapshot,
  and the longest run is 16, under a second at ~20 snapshots/s.

That last point is the load-bearing one. A book that had actually missed a
diff would diverge and *stay* diverged until the next snapshot resynced it,
producing long runs and a collapsing match rate. Instead the reconstruction
re-matches the venue's own snapshot exactly, within one state, thousands of
times, and the failures do not cluster. A wrong book cannot do that.

What this does **not** establish: 26% of snapshots match no state within ±10,
and there is no verified mechanism for them. One candidate, explicitly
untested, is that `orderbook.1` and `orderbook.50` are produced by different
aggregation paths, so some top-of-book states the former reports never
materialise as a state of the latter at all. That would produce exactly this
pattern, but it has not been demonstrated and should not be repeated as
though it had.

So: strong evidence for the timing explanation and against a reconstruction
error, falling short of proof. Bybit is still the venue this project cannot
verify.

### 4. REST snapshot cross-check (the fallback)

`scripts/crosscheck.py` compares the reconstructed book against the venue's
REST endpoint. It reaches deeper than the snapshot channel (25 levels rather
than 5) but is limited by a race that cannot be closed:

* OKX's `/api/v5/market/books` returns no sequence id at all.
* Bybit's `/v5/market/orderbook` returns a `u` that numbers in yet another
  space from the websocket `u` (REST ~3.98e6 against websocket ~1.57e7).

Position is also the wrong unit: one price level created near the top shifts
every index below it, so comparing by index reported ~50% disagreement for
books differing by a single level. Prices are therefore compared as a set,
restricted to the price range both sides cover.

Measured, 4 probes per venue:

| venue | price ladder agreement | size agreement |
|---|---|---|
| OKX | 98%, 98%, 100% (and one 19% outlier) | 88-96% |
| Bybit | 84-90% | 65-94% |

The OKX outlier is the race: the local book sat ~3.5 USD below the REST book,
meaning the price moved further than 25 levels deep during the round trip.

## What this adds up to

Honestly stated:

* **No checksum validation is possible** on either public feed.
* **OKX's top 5 levels are proven correct**, continuously and exactly, by
  matching `books5` snapshots against the reconstruction by sequence number:
  357/357 messages, 100%. Depths beyond 5 are not covered by this.
* **Bybit is unverified.** Its snapshot channel cannot be aligned with its
  diff channel. Testing the timing explanation showed a measured one-state
  lag, 73.9% of snapshots matching a neighbouring state exactly, and failures
  arriving as isolated singletons rather than sustained divergence — strong
  evidence for a correct book, short of proof, with 26% of snapshots still
  unexplained.
* **No message loss was detected** on either venue: zero sequence gaps across
  69,640 recorded messages.
* **No structural corruption was detected**: zero crossed books, and an average
  spread of exactly one tick on both venues.

So the asymmetry the project started with survives, but for a different reason
than expected. It is not that OKX has a checksum and Bybit does not - neither
has a usable one. It is that OKX publishes a snapshot channel that can be
aligned with its diff channel by sequence number, and Bybit does not.

For OKX that is a proof, bounded to the top 5 levels. For Bybit it remains four
failures to disprove correctness rather than a proof of it - and a recorder
that blurred that distinction would be the kind of system that looks fine right
up until the moment it has been quietly wrong for a week.

## What the durability checks prove, and what they do not

Evening 2 added four mechanisms aimed at not losing data. Each is worth being
precise about, because "the recorder stayed up" and "the data is complete" are
different claims.

### Reconnect with backoff and jitter

**Proves:** the recorder survives a dropped connection without human
intervention, and does not reconnect in lockstep with every other client the
venue dropped at the same moment (that is what the jitter is for).

**Does not prove:** that nothing was missed. Messages published while
disconnected are gone — neither venue replays history on reconnect. Every
reconnect therefore throws the book away and rebuilds it from a fresh
snapshot, because a book carried across a disconnect has an unknown number of
missing diffs in it.

Measured with `--chaos-reconnect`: 4 forced disconnects per venue, 4 clean
recoveries, backoff delays of 0.7s / 0.9s / 0.9s / 1.3s showing the jitter.

### Sequence gap detection and re-snapshot

**Proves:** that a missed message is noticed rather than silently absorbed.
On OKX this is airtight — `prevSeqId` must name the `seqId` we last saw. On
Bybit it rests on the assumption that `u` never skips for any reason other
than loss.

**Does not prove:** that the book was right before the gap, or that no message
was lost in a way the venue's own numbering hides. It also cannot recover the
missed messages themselves; it only stops a corrupted book being carried
forward.

Note that a re-snapshot after a *reconnect* is routine and proves nothing
about message loss, so the two are counted separately: `resnapshots` counts
every rebuild, `gaps_recovered` counts only rebuilds that followed a detected
sequence gap.

### The watchdog

**Proves:** that a silent feed is reported with the start and end of the
silence, and that a silence caused by the Mac sleeping is labelled as such
rather than blamed on the network. The distinction is made by comparing the
wall clock against the monotonic clock: if wall time advanced much further,
the host was suspended.

**Does not prove:** that a feed which is still sending messages is sending
*correct* ones. A venue could stream a stale book indefinitely and the
watchdog would see a healthy feed. That is what the snapshot check is for.

### Duplicate handling

**Proves**, measured by `scripts/duplicate_test.py`:

| stage | count() | count() FINAL | duplicates visible |
| --- | --- | --- | --- |
| before | 298134 | 298134 | 0 |
| first insert of 500 rows (token T) | 298634 | 298134 | 500 |
| retry of the same batch, SAME token T | 298634 | 298134 | 500 |
| same rows again, DIFFERENT token | 299134 | 298134 | 1000 |
| after OPTIMIZE TABLE ... FINAL | 298134 | 298134 | 0 |

* An insert retried under the same deduplication token is rejected by the
  server: the retry added **0 rows**.
* Without the token, the same retry added **500 duplicate rows**.
* `FINAL` hid every duplicate from queries before any merge ran.
* A merge removed them from storage entirely.

**Does not prove** that duplicates cannot occur. `FINAL` costs query time and
is easy to forget; the deduplication window is finite
(`non_replicated_deduplication_window = 1000`), so a retry delayed past a
thousand intervening inserts would not be caught.

And a result worth stating plainly because it contradicts the obvious guess:
**a reconnect does not create duplicates.** Four forced reconnects produced
**0 duplicate rows**, because both venues' sequence numbers advance across a
disconnect and nothing is re-delivered. The real duplicate risk is an insert
retried after an ambiguous failure, which is what the token addresses.

### The write-ahead spool

**Proves:** that a ClickHouse outage costs latency rather than data. A batch
that cannot be written after retries is written to a file and replayed when
the database answers again, and the token makes that replay safe even if the
original insert had actually succeeded.

**Does not prove:** that nothing can be lost. Rows still buffered in memory
when the process is killed are gone, up to `batch_max_seconds` of them. This
was added after 2026-12-19, when ClickHouse stopped underneath a running
recorder and 17 batches were logged and dropped.

## What deterministic replay proves, and what it does not

**Proves:** that rebuilding the book from `raw_messages` gives byte-identical
output every time, and that the offline rebuild agrees exactly with what the
live recorder computed at the time.

Two claims, kept apart deliberately, because determinism without fidelity
would mean reliably reproducing the wrong book:

* *Determinism* — two replays of the same window, from two independent
  database reads, produced the same digest over every individual state. OKX
  2195 states, Bybit 9833 states, and a window spanning a real 93-second
  outage, all identical.
* *Fidelity* — replayed states compared against the `book_snapshots` rows the
  live recorder wrote: **1801/1801 and 8056/8056, all 25 levels on both
  sides, 100.0000%**.

**Does not prove** that the recorded book was right in the first place. Replay
is downstream of recording: if a diff never arrived, replay reproduces its
absence faithfully. The claims about whether the book matched the exchange
remain the ones above — exact on OKX at depth 5, unverified on Bybit.

It also cannot re-run the snapshot check against history. The venues'
snapshot channels are consumed live and not written to `raw_messages`, so that
comparison exists only at recording time.

**On gaps.** Replay never bridges one. Where the recorded stream breaks, the
book is discarded and the replay waits for the next recorded snapshot, exactly
as the live recorder did. In a window containing a real 93-second outage, 871
live rows could not be reproduced because the replay had no anchor to rebuild
from — the honest outcome, and the reason the recorder now writes a snapshot
every 15 minutes as a replay anchor. Before that change, two days of recording
produced 14 anchors per venue with a 7.6 hour gap between consecutive ones.

## Next steps

* Investigate whether Bybit's `orderbook.200` or `orderbook.500` topics share a
  sequence with `orderbook.50`, which would give Bybit the alignment it
  currently lacks.
* Spool rows at the point they are produced rather than at flush time, so a
  killed process loses nothing at all rather than up to one batch.
* Extend the OKX proof below depth 5 - no public channel offers this, so the
  honest answer may remain "the top 5 are proven and the rest are not".

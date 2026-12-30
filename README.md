# market-data-recorder

Records live order books from two crypto derivatives venues into ClickHouse,
reconstructs the book from snapshot plus diffs, and measures how much of that
can actually be trusted.

This is a credible v1, not a production system. It is built in the open over
five evenings, and the limits are documented as carefully as the features.

**Status: evening 5 of 5 — finished.**
Results page: **[hadivarp.github.io/market-data-recorder](https://hadivarp.github.io/market-data-recorder/)**

### The headline

**A strategy that earns on paper loses before a single fee is paid, once the
fills are realistic.**

A queue-imbalance signal makes money on both venues if you assume every order
fills instantly and costs nothing. Charge base-tier fees, apply signal-to-order
latency, and require that a resting order fills only when trades actually print
through its price, and the same signal over the same events loses on both —
before a single fee is charged.

Over 24 hours, in USDT on a 0.01 BTC clip, at the chosen 50 ms latency:

| | Bybit BTCUSDT | OKX BTC-USDT-SWAP |
|---|---|---|
| On paper — zero cost, instant fills | **+387.99** | **+188.48** |
| Realistic fills, before any fee | **−124.13** | **−181.71** |
| After fees | **−731.57** | **−693.70** |
| Share of the paper profit surviving | **none** (−189%) | **none** (−368%) |

Fees are not what breaks it. Fees turn a loss into a bigger loss. What breaks
it is *which* orders fill: a resting bid fills when sellers keep printing
through it, which is exactly when the price is about to be lower. A backtest
that assumes its fills measures the trades you wanted, not the trades you would
have got — and here the two have opposite signs.

This was confirmed once, on 24 hours of recorded data, against parameters
frozen and committed before that data existed. See
[the confirmation result](#the-confirmation-result) and
[what this does not establish](#what-this-result-does-not-establish).

See [the plan](#the-plan).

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

To confirm the venues' snapshot channels really send snapshots:

```bash
./.venv/bin/python -m mdr.verify_channels --seconds 30
```

To prove the recovery path works, by breaking the connections on purpose:

```bash
./.venv/bin/python -m mdr.recorder --duration 150 --chaos-reconnect 30
./.venv/bin/python scripts/durability_report.py
```

To record for an evening without the Mac falling asleep mid-run:

```bash
caffeinate -i ./.venv/bin/python -m mdr.recorder --duration 3600
```

## Running it as a service

The recorder runs under launchd with `KeepAlive`, so whatever stops it starts
it again. Installing, and the three commands for day-to-day use:

```bash
./scripts/install_service.sh         # install and start
./scripts/uninstall_service.sh       # remove it entirely
```

```bash
# status: is it running, and is data actually landing?
./.venv/bin/python scripts/health_check.py

# stop
launchctl bootout "gui/$UID/com.hadivarp.mdrec"

# start
launchctl bootstrap "gui/$UID" ~/Library/LaunchAgents/com.hadivarp.mdrec.plist

# restart, picking up code changes
launchctl kickstart -k "gui/$UID/com.hadivarp.mdrec"

# what it is doing right now
tail -f logs/service.log
```

`health_check.py` is the one to trust, because "the process is running" and
"data is being recorded" are different claims. It checks the docker daemon,
the ClickHouse container, the launchd job, the spool backlog and the age of
the newest row per venue, and exits non-zero if any of them is wrong:

```
market-data-recorder health at 2026-12-26 08:49:48
  docker daemon        up
  clickhouse container Up 20 minutes (healthy)
  launchd service      state = running, pid = 665
  spool backlog        0 batches
  last row bybit            4.2s ago
  last row okx              4.3s ago

recording normally
```

`launchctl bootout` is a stop that sticks: launchd will not restart the job
until it is bootstrapped again. That is the right way to stop it, and killing
the process is not, because `KeepAlive` just brings it back.

## What it records

Three channels per venue, on one connection each:

| Venue | Instrument | Book channel | Snapshot channel | Trades channel |
|---|---|---|---|---|
| OKX | BTC-USDT-SWAP | `books` (400/side) | `books5` | `trades` |
| Bybit | BTCUSDT (linear) | `orderbook.50` | `orderbook.1` | `publicTrade` |

Four tables:

* **`raw_messages`** — every websocket frame, byte for byte, tagged with the
  channel it arrived on. This is the ground truth. Evening 3's deterministic
  replay reads this, not the reconstructed book, so the reconstruction can be
  changed and re-run against identical input. Because the table now holds
  three channels per venue, every reader must filter on `channel`: feeding the
  snapshot channel or the trade prints to the book engine would reproduce a
  book that was never recorded.
* **`book_snapshots`** — the reconstructed top 25 levels per side after every
  book message, with the sequence numbers and checksum state that produced it.
* **`trades`** — public trade prints, one row each: price, size, and the
  aggressor's side. The book says what was offered; this says what was
  actually done. Evening 4's fill rule cannot be stated without it.
* **`feed_events`** — connects, disconnects, sequence gaps, crossed books,
  recorded as they happen rather than inferred afterwards.

The venue's own snapshot channel is stored as well as compared against. An
incomparable snapshot is still the venue's statement of what the book was, and
keeping it means a disagreement can be investigated after the fact rather than
only counted at the time.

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
emit on the same sequence, so **Bybit remains unverified**.

The obvious excuse — that the two channels are merely out of step — was tested
rather than assumed. `scripts/snapshot_lag.py` searches for an exact match
among the reconstructed states near each snapshot, with OKX as a control
(1023/1023 at offset 0, confirming the method). Bybit shows a measured
one-state lag: **73.9% of snapshots match a neighbouring state exactly**,
overwhelmingly at offset +1, and failures arrive as **isolated singletons**
(78.2% of runs have length 1, longest 16). A book that had lost a diff would
diverge and stay diverged, so this is strong evidence for a correct book — but
26% of snapshots match no nearby state at all, with no verified mechanism, so
it is evidence and not proof.

The asymmetry the project started with survives, for a different reason than
expected: not that OKX has a checksum and Bybit does not, but that OKX
publishes a snapshot channel that can be aligned by sequence and Bybit does
not. Full detail, including what each method does and does not prove, in
**[docs/correctness.md](docs/correctness.md)**.

```bash
./.venv/bin/python scripts/snapshot_check.py --venue okx --seconds 60
```

## Not losing data

A recorder that stops at the first network blip records anecdotes. Four
mechanisms, each of which writes what it observed to `feed_events` as it
happened rather than leaving it to be reconstructed afterwards.

**Reconnect with exponential backoff and jitter.** A dropped connection is
retried, 1s, 2s, 4s and so on to a cap of 60s, each delay randomised by ±30%.
The jitter is not decoration: without it, every client a venue drops at the
same instant retries at the same instants afterwards, and the reconnect storm
is self-inflicted. Every reconnect rebuilds the book from a fresh snapshot,
because a book carried across a disconnect has an unknown number of missing
diffs in it.

**Sequence gap detection and recovery.** OKX chains updates explicitly
(`prevSeqId` must name the `seqId` we last saw); Bybit's `u` must increment by
one. On a break, the book is thrown away, a fresh snapshot is requested, and
diffs are ignored until it arrives. Raw messages keep being recorded
throughout — only the reconstruction waits.

**A watchdog** that reports a silent feed with the start and end of the
silence. If wall-clock time advanced much further than the monotonic clock,
the Mac was asleep, and that is recorded as `host_suspended` rather than
disguised as a network fault. Waking from sleep forces a rebuild too.

**A write-ahead spool.** On 2026-12-19 ClickHouse stopped underneath a running
recorder and 17 batches were logged and dropped. Now a failed insert is
retried, and a batch that still cannot be written is spooled to a file and
replayed when the database answers again. A database outage costs latency, not
data.

### What the duplicate measurements showed

A reconnect looks like it should re-deliver messages and create duplicates.
Measured over four forced disconnects per venue: **0 duplicate rows**. Both
venues' sequence numbers advance across a disconnect, so nothing is resent.

The real risk is an insert retried after an ambiguous failure — the rows
arrived, the acknowledgement did not:

| stage | count() | count() FINAL | duplicates visible |
| --- | --- | --- | --- |
| before | 298134 | 298134 | 0 |
| first insert of 500 rows (token T) | 298634 | 298134 | 500 |
| retry of the same batch, SAME token T | 298634 | 298134 | 500 |
| same rows again, DIFFERENT token | 299134 | 298134 | 1000 |
| after `OPTIMIZE TABLE ... FINAL` | 298134 | 298134 | 0 |

The deduplication token rejected the retry outright — **0 rows added**.
Without it the same retry added **500 duplicates**. `FINAL` hid them from
queries before any merge, and a merge removed them from storage. Reproduce
with `python scripts/duplicate_test.py`.

What this does *not* prove is set out in
[docs/correctness.md](docs/correctness.md): the deduplication window is
finite, and `FINAL` costs query time and is easy to forget.

## Deterministic replay

A backtest computed from a book that cannot be rebuilt identically is not a
result, it is an anecdote. The replay engine reads `raw_messages` back and
rebuilds the book step by step, exactly as the live recorder did.

```bash
# print the top of book every 45 seconds of recorded time
./.venv/bin/python -m mdr.replay --exchange okx \
    --start '2026-12-21 06:35:00' --end '2026-12-21 06:38:00' --every 45

# prove determinism and check against the live book
./.venv/bin/python scripts/replay_verify.py --exchange okx \
    --start '2026-12-21 06:35:00' --end '2026-12-21 06:38:00'
```

Three things make it deterministic:

* **A total order on the input**, `(recv_ns, seq, msg_hash)`. Timestamps alone
  are not enough — two messages can share a nanosecond — so the sequence
  number and then a content hash break ties. The hash is content-derived
  rather than Python's per-process salted `hash()`, so the order is the same
  in every process. The read uses `FINAL`, so a replay does not depend on
  whether a merge happened to have run.
* **No floating point.** Levels are carried as the exchange's own strings all
  the way through, so there is no rounding for two runs to disagree about.
* **No clock and no randomness** anywhere in the engine. Its output is a
  function of the rows it is given and nothing else.

### Measured

| window | states | determinism | match vs live book |
|---|---|---|---|
| OKX, 3 min | 2195 | identical digest | **1801/1801 (100.0000%)** |
| Bybit, 3 min | 9833 | identical digest | **8056/8056 (100.0000%)** |
| OKX, across a real 93 s outage | 1194 | identical digest | 1194/1194 (100.0000%) |

Determinism is checked by replaying twice from two **independent database
reads** and comparing a digest of every individual state, not just a final
hash — a final hash alone would not say where two runs diverged.

### Gaps are not bridged

Where the recorded stream has a sequence break, the replay does what the live
recorder did: discards the book and waits for the next recorded snapshot.
Carrying the old book across the gap would make the replay smooth and wrong.

In the window containing the real 93-second outage, 871 live rows could not be
reproduced. That is not a mismatch — it is the replay refusing to invent a
book it had no anchor for. Starting the same window after the re-snapshot
gives 0 skipped and 0 rows unaccounted for in either direction.

### Replay anchors

Venues send a snapshot only when you subscribe. Measured over two days of
recording: **14 snapshots per venue, with a 7.6 hour gap** between consecutive
ones — so replaying a ten-minute window could mean replaying from hours
earlier. The recorder now requests a fresh snapshot every 15 minutes
(`resnapshot_interval_s`) purely as a replay anchor, and the replay's search
backwards for one is capped so it can never silently replay hours of history.

## A strategy with a cost model

The question is not whether a signal predicts anything. It is how much of what
it predicts survives fees, latency and the queue. So the strategy exists in two
versions over the same events, and the number worth reporting is the ratio
between them.

**The signal.** Queue imbalance over the top *k* levels:
`(bid size − ask size) / (bid size + ask size)`. Above a threshold it quotes
passively on the heavy side; below the negative of it, the other way.

**The strategy.** Post a limit order at the touch. On a fill, hold for a fixed
time, then close with a market order. Entry is maker, exit is taker.

### The fill rule

A resting order fills only when trades print through its price, after the
queue ahead of it at entry has been used up. Deliberately pessimistic in four
ways:

1. The queue ahead is measured when the order arrives and never credited back.
   Real queues also shrink by cancellation, so this waits longer than reality.
2. Only trades on the aggressing side that print at or through our price count.
   A resting bid is consumed by sells; buys lifting the ask are irrelevant to
   it.
3. If the level the order joined disappears without trades printing through it,
   the order is cancelled rather than assumed filled.
4. Latency applies to the order, not to the signal: the book that decides which
   queue is joined is the book at arrival, not the book that triggered the
   order.

It assumes zero market impact — our order is never in the recorded book — which
is an approximation, and a stated one.

### Fees

Base-tier (VIP 0 / regular Lv1) perpetual rates, as published, in basis points
of notional:

| Venue | Maker | Taker | Source | Read |
|---|---|---|---|---|
| OKX | 2.0 bps (0.020%) | 5.0 bps (0.050%) | [okx.com/fees](https://www.okx.com/fees) | 2026-12-26 |
| Bybit | 2.0 bps (0.020%) | 5.5 bps (0.055%) | [Bybit help centre](https://www.bybit.com/en/help-center/article/Perpetual-Futures-Contract-Fees-Explained) | 2026-12-26 |

No rebates, no VIP tier, no maker-negative assumptions. A round trip therefore
costs 7.0 bps on OKX and 7.5 bps on Bybit, which at a BTC price near 48,900 is
about 0.34 and 0.37 USDT on a 0.01 BTC clip. The move has to beat that before
anything is left.

Latency is evaluated at **0, 50 and 200 ms**, applied each way. Zero is not
realistic and is there as the limit case.

### The baseline

The same signal at the same instants, filled instantly at the touch, no queue,
no latency, no fees. It is not a strategy anyone can trade; it is the
denominator. The costed run divided by it is the answer to "what share of the
paper profit survives".

### The window split, fixed before running

Parameters are chosen on an earlier window and the chosen set is then run
**once** on a later window that had no influence on the choice:

* **Earlier window — the first 60% of the recorded period.** The parameter grid
  is searched here: imbalance depth (1, 3, 5), threshold (0.2, 0.3, 0.4, 0.5),
  hold (1, 3, 10 s), maximum rest (2, 5, 15 s), and whether the order is pulled
  when the touch moves past it (yes, no). 216 sets.
* **Later window — the remaining 40%.** The chosen set runs here once, at each
  of the three latencies, against the baseline.

Parameters are chosen at **50 ms**, once, rather than separately at each
latency, so that three evaluations are not presented as three independent
results.

A set that never trades scores exactly zero, which beats every set that traded
and lost. Left alone the search would therefore answer "do not trade" whenever
the strategy is unprofitable, and the later window would then confirm a
strategy that was never run. So a set must make at least 20 round trips on the
earlier window to be eligible, and the unconstrained winner is reported next to
it. If the unconstrained winner is the no-trade set, that is the finding.

```bash
./.venv/bin/python scripts/backtest.py --exchange bybit \
    --start '2026-12-26 06:00:00' --end '2026-12-26 12:00:00' \
    --out reports/evening4_bybit.md
```

A loss here is a result, not a failure to be tuned away. The grid will always
find something that worked on the window it was searched over, which is exactly
why the number that counts comes from the window it did not see.

### What the result was

Run once on 2026-12-26, 06:00–07:55 UTC. Earlier window 1.15 h, later window
0.77 h. Full reports: [reports/evening4_bybit.md](reports/evening4_bybit.md)
and [reports/evening4_okx.md](reports/evening4_okx.md).

The later window, at the chosen 50 ms latency, in USDT on a 0.01 BTC clip:

| | Bybit | OKX |
|---|---|---|
| Round trips | 40 | 24 |
| Fill rate | 3.0% | 6.3% |
| Gross PnL | **−2.83** | **−2.63** |
| Fees | 14.14 | 8.24 |
| Net PnL | **−16.97** | **−10.88** |
| Zero-cost baseline, net | +9.10 over 749 round trips | +4.75 over 247 round trips |
| Share of the baseline surviving | **none** | **none** |

**The costed run is losing before the first fee is charged.** That is the
finding, and it is not the one the exercise was set up to measure. Fees were
expected to be the obstacle: the baseline earns 0.25 bps (Bybit) and 0.39 bps
(OKX) per round trip against round-trip costs of 7.5 and 7.0 bps, so the
signal is worth roughly a twentieth of what it costs to act on, and that alone
settles it.

But gross PnL is negative too, and the baseline's is positive on the same
signal over the same events. The difference between them is the fill rule. A
resting bid fills when sellers print through it — which is when the price is
about to fall — so the orders that do fill are selected against. The zero-cost
baseline never sees this, because it fills whether or not anybody traded. **A
backtest that assumes fills measures the trades you wanted, not the trades you
would have got**, and here the two have opposite signs.

Fill rates are 3–6%, and most orders die because the touch moved rather than
because they timed out. Latency barely matters next to that: 0 ms, 50 ms and
200 ms all lose, and the spread between them is inside what forty fills can
produce by chance.

So the honest summary is that this strategy does not work, for two independent
reasons, either of which is sufficient. It is a small sample — under an hour
of judging, on one session of one day, on a laptop that was off for the
previous 85 hours — and the sample is too small to size the loss. It is not
too small to see that nothing survives.

### The confirmation run, fixed 2026-12-26 before its data existed

Under an hour of judging is not enough to size a loss. So the parameters
chosen above are **frozen as of 2026-12-26**, written here and committed
before the data they will be judged on was recorded:

| | Bybit BTCUSDT | OKX BTC-USDT-SWAP |
|---|---|---|
| Imbalance depth | 5 | 3 |
| Threshold | 0.4 | 0.4 |
| Hold seconds | 3.0 | 10.0 |
| Max rest seconds | 2.0 | 15.0 |
| Pull order when the touch moves | yes | yes |

**The rule, as first written on 2026-12-26:** evaluated once on the next 24
hours of *continuous* data. Not re-chosen, not re-searched, not re-split.

### Amendment, 2026-12-27 — written before any of its data existed

**What changed.** The requirement is no longer 24 contiguous hours. It is now:

> Evaluated once on the next 24 hours of clean data, made of segments of at
> least 2 hours each with no gap over 120s inside a segment, starting from
> **2026-12-27 07:00:00 UTC**. Gaps between segments are allowed and are not
> traded across.

**Why.** 24 unbroken hours is not achievable on this machine. It is a laptop:
it sleeps when the lid closes and it is shut down overnight. Across every day
of recording the longest unbroken stretch has been a few hours, and the
original rule was never once satisfiable. A rule that cannot be met is not a
strict rule, it is an abandoned one — the frozen parameters would simply never
have been tested.

**This is a loosening, and it is recorded as one.** Three things keep it from
being a way to pick a flattering window:

* It was written and committed on 2026-12-27 **before any qualifying data
  existed**. The anchor is 07:00 UTC that day, after the commit, so no
  already-recorded hour could be chosen to suit it.
* **The parameters did not change.** The table above still holds, still frozen
  on 2026-12-26. Only how the evaluation data is assembled changed.
* Segments are taken **strictly in time order**, never on merit. The first
  qualifying segment is used, then the next, until 24 hours of clean time has
  accumulated; the final one is cut so the total is exactly 24.00 hours rather
  than however long that stretch happened to run.

**No position is held across a segment boundary.** Each segment is simulated
by its own `Simulator`, so no position, resting order or queue estimate
survives a gap. A position still open when a segment ends is dropped and
counted as `unfinished` in the report rather than being closed at an invented
price or carried into data recorded hours later. The test suite checks this
both ways: that the segmented run produces no round trip spanning a boundary,
and that the same events concatenated *would* have produced one, so the
boundary is doing real work.

A stretch of recording shorter than 2 hours is skipped entirely and never
traded. Each chosen segment is then re-checked with the independent gap test
written for the original rule; if the two disagree the run refuses, because
that would mean the segment query is wrong.

```bash
./.venv/bin/python scripts/backtest.py --exchange bybit --confirm \
    --out reports/evening4_confirm_bybit.md
```

`--confirm` takes no window. `--start` and `--end` are ignored if passed,
because accepting one would put back the single degree of freedom the rule
exists to remove. A run with less than 24 hours of clean data available is
refused outright, naming how much has accumulated, rather than being shortened
or waived. If the parameters above ever change, the date changes with them and
the run that used the old ones stays published as it is.

### The confirmation result

Run once on 2026-12-30 over **24.00 hours** of clean data assembled from three
segments, anchored at 2026-12-27 07:00:00 UTC. No search, no re-split, no
parameter touched. Full reports:
[reports/evening4_confirm_bybit.md](reports/evening4_confirm_bybit.md) and
[reports/evening4_confirm_okx.md](reports/evening4_confirm_okx.md).

The segments, taken strictly in time order and identical on both venues:

| # | from (UTC) | to (UTC) | hours |
|---|---|---|---|
| 1 | 2026-12-27 07:00:00 | 2026-12-27 19:03:02 | 12.05 |
| 2 | 2026-12-28 05:04:45 | 2026-12-28 16:43:10 | 11.64 |
| 3 | 2026-12-29 05:09:16 | 2026-12-29 05:27:49 | 0.31 (cut to reach exactly 24h) |
| | | **total** | **24.00** |

At the chosen 50 ms latency, in USDT on a 0.01 BTC clip, beside the first run:

| | Bybit, first run (0.77 h) | Bybit, confirmation (24.00 h) | OKX, first run (0.77 h) | OKX, confirmation (24.00 h) |
|---|---|---|---|---|
| Round trips | 40 | 1,661 | 24 | 1,494 |
| Fill rate | 3.0% | 3.1% | 6.3% | 9.8% |
| Gross PnL | **−2.83** | **−124.13** | **−2.63** | **−181.71** |
| Fees | 14.14 | 607.44 | 8.24 | 511.99 |
| Net PnL | **−16.97** | **−731.57** | **−10.88** | **−693.70** |
| Zero-cost baseline, net | +9.10 (749 trips) | +387.99 (25,580 trips) | +4.75 (247 trips) | +188.48 (8,000 trips) |
| Share of the baseline surviving | **none** (−186.5%) | **none** (−188.6%) | **none** (−228.8%) | **none** (−368.1%) |
| Baseline edge per round trip | 0.248 bps | 0.310 bps | 0.393 bps | 0.481 bps |
| Costed net per round trip | −8.658 bps | −8.992 bps | −9.249 bps | −9.481 bps |

**It holds, on 37× the Bybit sample and 62× the OKX sample.** The per-trade
figures barely move: Bybit's costed loss goes −8.66 → −8.99 bps, OKX's −9.25 →
−9.48 bps. The small-sample caveat on the first run was warranted, but it was
not hiding anything.

Gross PnL is still negative before a single fee, while the baseline's is
positive on the same signal over the same events. That is the finding, and it
survived the only test that could have overturned it.

### Latency does not help, and more of it hurts

The obvious expectation is that added latency costs fills. The opposite
happens. A slower order joins a queue that has already been partly eaten, so
it sits closer to the front and fills *more* often — and every one of those
extra fills loses money.

| Latency | Bybit fill rate | Bybit net PnL | OKX fill rate | OKX net PnL |
|---|---|---|---|---|
| 0 ms | 2.1% | −718.98 | 6.7% | −604.95 |
| 50 ms *(chosen)* | 3.1% | −731.57 | 9.8% | −693.70 |
| 200 ms | 4.3% | −838.54 | 11.5% | −710.02 |

The best of the six costed runs is still a heavy loss, so the ranking is a
detail inside a result that does not change. The two venues diverge where the
book does: OKX fills three times as often because its touch moves less, with
78% of OKX cancellations being "the touch moved away" against Bybit's 52%.
More fills, more adverse selection, a worse share of baseline.

#### The queue assumption behind that finding

Part of this effect is an artefact of our own queue model, and it is worth
being exact about how much.

When an order arrives, the simulator takes the **displayed size at the touch
at that moment** as the queue ahead of it. During the latency window that size
has already been eaten into by prints, so a later order inherits a shorter
queue purely by being late. A real book is not so kind: some of what left the
queue would have been replaced by orders that joined in the meantime and would
still sit ahead of us. A public feed shows net displayed size, not who joined
when, so it cannot tell us how much.

What it can do is bound it. Re-running each latency with **all** of the
latency-window volume added back to the queue — the pessimistic extreme, which
assumes every unit that traded away was replaced by one still ahead of us —
gives the other end of the bracket. The truth lies between the two:

| | Bybit 0→200 ms | OKX 0→200 ms |
|---|---|---|
| Extra filled round trips, as published | +287 (1,644 → 1,931) | +299 (1,271 → 1,570) |
| Extra filled round trips, charged | +222 (→ 1,866) | +265 (→ 1,536) |
| **Share of the extra fills the assumption explains** | **23%** | **11%** |
| Share of the *fill-rate* rise it explains | 5% | 4% |

So **roughly a tenth to a quarter** of the latency effect at 200 ms is this
assumption, and the rest is not. The direction survives the pessimistic bound
on both venues: more latency still means more fills and a bigger loss.

The two measures differ because the fill-rate denominator moves too — far
fewer orders are placed at higher latency (Bybit 77,385 → 44,687) — which is a
selection effect, not a queue effect. Both are given rather than the more
flattering one.

**The 0→50 ms step does not survive.** On Bybit it is +17 round trips out of
1,644, and under the bound it becomes −17 — fewer fills than at zero latency.
Net PnL does the same: −718.98, −717.38, −817.48, so 50 ms stops being the
middle of an ordered series and becomes marginally the best. That step is
entirely inside what this assumption can account for and should not be read as
a finding. Only the 200 ms gap is bigger than the model's own uncertainty.

Full runs:
[reports/evening4_queue_sensitivity_bybit.md](reports/evening4_queue_sensitivity_bybit.md)
and
[reports/evening4_queue_sensitivity_okx.md](reports/evening4_queue_sensitivity_okx.md),
reproduced with:

```bash
./.venv/bin/python scripts/backtest.py --exchange bybit --confirm \
    --queue-sensitivity --out reports/evening4_queue_sensitivity_bybit.md
```

The published confirmation above is unchanged by any of this: the charge is
opt-in, and the sensitivity run reproduces the confirmation's own table
exactly.

### What this result does not establish

* **The host is a laptop.** It sleeps and is shut down overnight. The 24
  confirmation hours are three daytime segments, not a full day: a market that
  trades continuously, sampled during office hours. Overnight and weekend
  regimes are absent entirely.
* **The data has holes, and they are not random.** An 85-hour outage and
  recurring nightly gaps. Missing data correlated with time of day biases a
  result rather than merely thinning it.
* **One strategy, one signal, two symbols.** Queue imbalance at the touch,
  passive entry, taker exit, on BTC perpetuals. This says nothing about other
  signals, other horizons, other instruments, or a strategy whose edge is not
  measured in fractions of a basis point.
* **Base-tier fees.** No rebates, no VIP tier, no maker-negative assumption. A
  market maker paying a rebate instead of 2 bps faces different arithmetic —
  though the gross loss before fees would still be there.
* **Queue position is estimated, not known.** It comes from visible depth at
  the moment the order arrives. Real queue position depends on hidden orders,
  on cancellations ahead of you, and on who joined the queue while the order
  was in flight — none of which a public feed shows. For the headline result
  the estimate errs conservative, since ignoring cancellations makes fills
  harder. For the *latency* comparison it errs the other way, and
  [how much](#the-queue-assumption-behind-that-finding) is measured rather
  than asserted.
* **No live trading.** Not one order was sent. This is a simulation over
  recorded data, and a simulation that says no is still a simulation.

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
* **This records only while the laptop is on.** See below: the largest gap so
  far is 85 hours.
* **Wall-clock receive timestamps.** `recv_ns` comes from the system clock and
  is subject to NTP steps. It is a record of local arrival order, not a latency
  measurement, and nothing here claims to measure exchange latency.
* **Messages published while disconnected are lost.** Neither venue replays
  history on reconnect, so a gap is a gap. The recorder detects and reports
  it, rebuilds the book, and carries on; it cannot recover the missing
  messages, and nothing here pretends otherwise.
* **Up to one batch can be lost if the process is killed.** Rows buffered in
  memory at that moment are gone — at most `batch_max_seconds` of them. The
  spool protects against the database failing, not against the recorder
  being killed.
* **Replay reproduces what was recorded, not what the exchange had.** If a
  message never arrived, no replay can recover it; the gap is reported rather
  than filled.
* **Quiet-market figures.** The throughput and disk numbers are a floor, not a
  typical value. A volatile hour will be considerably larger.

### The 85-hour gap, and why a laptop is the wrong host

Between **2026-12-22 15:57:17 UTC and 2026-12-26 04:59:59 UTC the recorder was
down for 85.0 hours.** Both venues stop within 0.4 seconds of each other,
which makes it the host rather than anything either exchange did: the Mac was
off or asleep over the holiday. Coverage across that period is **1.6%**.

It is not the only one. Every night of recording so far ends somewhere around
15:00–16:00 UTC and resumes around 05:00–06:30 UTC, in gaps of 14 to 16 hours,
for the same reason.

Nothing in `feed_events` marks the 85-hour gap. The last rows are routine
15-minute replay anchors at 15:57:14, then silence until the reconnect. The
watchdog did not miss it; the watchdog was not running. **A process that is
dead logs nothing**, which is a limit of in-process monitoring generally, and
the reason `scripts/durability_report.py` now derives gaps from the recorded
timestamps as well as from `feed_events`:

```bash
./.venv/bin/python scripts/durability_report.py --since '2026-12-22 15:00:00' \
    --out reports/restart_gap_20261226.md
```

Everything downstream inherits this. A strategy evaluated on this data is
evaluated on office-hours fragments of a market that trades continuously, and
an overnight regime simply does not appear in it.

The durability work was real and none of it was the problem: the recorder
restarts on its own, spools through database outages and rebuilds the book
after every gap. It did exactly that at 04:59:59 without being asked. But
**continuous recording needs a host that is always on**, and no amount of
supervision inside the process substitutes for one. Moving to a small
always-on server is the fix, and until then the coverage figures above are
what the data actually is.

## The plan

1. **Capture and reconstruct** — websocket clients, book reconstruction,
   ClickHouse schema, first measured run. *(done)*
2. **Durability** — reconnect with backoff and jitter, gap detection and
   re-snapshot recovery, duplicate behaviour measured under forced reconnects
   and forced insert retries, stale-feed and host-sleep alerting, a
   write-ahead spool, and the snapshot-channel check running continuously
   inside the recorder. *(done)*
3. **Deterministic replay** — the same input producing byte-identical output
   across runs, with proof, and cross-checked against the live book. *(done)*
4. **A strategy with a cost model** — maker/taker fees, signal-to-order
   latency, queue position, against a zero-cost instant-fill baseline.
   *(done — it loses, twice over: see above)*
5. **Measurement and write-up** — every number with its command, a results
   page, and the confirmation run evaluated once.
   *(done — see [the headline](#the-headline))*

Later: reimplementing the book reconstruction in C++ and benchmarking it
against the Python. Moving the recorder to an always-on server has stopped
being a "later" item — see the 85-hour gap above.

## Licence

MIT. See [LICENSE](LICENSE).

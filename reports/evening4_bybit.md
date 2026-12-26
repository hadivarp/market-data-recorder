Generated 2026-12-26T07:58:42+00:00

# Evening 4: bybit BTCUSDT

### The split

Parameters were chosen on the earlier window and the chosen set was then run once on the later window. The later window did not influence the choice, so its number is the result and the earlier window's is not.

| window | from (UTC) | to (UTC) | length | book events | trade prints |
| --- | --- | --- | --- | --- | --- |
| earlier (chooses) | 2026-12-26 06:00:00 | 2026-12-26 07:09:00 | 1.15 h | 148879 | 51617 |
| later (judges) | 2026-12-26 07:09:00 | 2026-12-26 07:55:00 | 0.77 h | 98560 | 57791 |
| total | 2026-12-26 06:00:00 | 2026-12-26 07:55:00 | 1.92 h | 247439 | 109408 |

### The cost model

| item | value |
| --- | --- |
| maker fee | 2.0 bps of notional |
| taker fee | 5.5 bps of notional |
| order size | 0.01 (x 1 BTC per unit) |
| entry | passive limit at the touch, maker fee |
| exit | market order at the opposite touch, taker fee |
| fill rule | trades must print through our price, after the queue ahead at entry is used up |
| cancel | after 2.0s resting, or when the touch moves past our price |
| parameters chosen at | 50 ms latency |

### Parameters chosen on the earlier window

| parameter | chosen | searched |
| --- | --- | --- |
| imbalance depth | 5 | 1, 3, 5 |
| threshold | 0.4 | 0.2, 0.3, 0.4, 0.5 |
| hold seconds | 3.0 | 1.0, 3.0, 10.0 |
| max rest seconds | 2.0 | 2.0, 5.0, 15.0 |
| pull order when touch moves | True | true, false |

The grid held 216 parameter sets, of which 62 made at least 20 round trips on the earlier window and were eligible. The eligible winner netted -7.8934 over 20 round trips; the worst set in the grid netted -17.7350.

Ignoring the eligibility rule, the best set in the whole grid netted -3.1319 over 8 round trips (depth 1, threshold 0.5, hold 3.0s). That set trades so rarely that it is really the no-trade answer: when every parameter set loses money, the highest score belongs to whichever one stays out of the market. That is a finding about the strategy, not a parameter choice, which is why the eligibility rule exists.

A grid searched this way will always find something that worked on the window it was searched over, which is exactly why the number that counts comes from the later window.

### Result on the later window

PnL is in USDT for one clip of 0.01 BTC per trade, round trip.

**Small sample: the later window is only 0.77 hours long.** A handful of round trips over a few hours of one session is an indication, not an estimate. The spread between the latencies in particular is within what this few fills can produce by chance, and a single trade either way moves the totals. Treat the direction of the result as the finding and the magnitude as provisional; a continuously recorded week would be needed to say more, which the recorder cannot produce on a laptop that sleeps.

| run | signals | orders | filled | fill rate | round trips | gross PnL | fees | net PnL | share of baseline |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| costed, 0ms latency | 1660 | 1660 | 32 | 1.9% | 32 | -2.2280 | 11.7823 | -14.0103 | -154.0% |
| costed, 50ms latency | 1312 | 1312 | 40 | 3.0% | 40 | -2.8316 | 14.1377 | -16.9693 | -186.5% |
| costed, 200ms latency | 1159 | 1159 | 38 | 3.3% | 38 | -3.5740 | 13.9945 | -17.5685 | -193.1% |
| zero-cost baseline | 750 | 750 | 750 | 100.0% | 749 | 9.0980 | 0.0000 | 9.0980 | 100.0% |

### Why the orders that did not fill did not fill

| run | orders | filled | cancelled: timed out | cancelled: touch moved | partially filled |
| --- | --- | --- | --- | --- | --- |
| 0ms latency | 1660 | 32 | 841 | 786 | 0 |
| 50ms latency | 1312 | 40 | 810 | 463 | 2 |
| 200ms latency | 1159 | 38 | 765 | 355 | 0 |

Loaded 356847 events in 7.1s; searched 216 parameter sets.

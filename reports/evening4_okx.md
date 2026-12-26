Generated 2026-12-26T07:58:59+00:00

# Evening 4: okx BTC-USDT-SWAP

### The split

Parameters were chosen on the earlier window and the chosen set was then run once on the later window. The later window did not influence the choice, so its number is the result and the earlier window's is not.

| window | from (UTC) | to (UTC) | length | book events | trade prints |
| --- | --- | --- | --- | --- | --- |
| earlier (chooses) | 2026-12-26 06:00:00 | 2026-12-26 07:09:00 | 1.15 h | 40900 | 35757 |
| later (judges) | 2026-12-26 07:09:00 | 2026-12-26 07:55:00 | 0.77 h | 27176 | 39820 |
| total | 2026-12-26 06:00:00 | 2026-12-26 07:55:00 | 1.92 h | 68076 | 75577 |

### The cost model

| item | value |
| --- | --- |
| maker fee | 2.0 bps of notional |
| taker fee | 5.0 bps of notional |
| order size | 1 (x 0.01 BTC per unit) |
| entry | passive limit at the touch, maker fee |
| exit | market order at the opposite touch, taker fee |
| fill rule | trades must print through our price, after the queue ahead at entry is used up |
| cancel | after 15.0s resting, or when the touch moves past our price |
| parameters chosen at | 50 ms latency |

### Parameters chosen on the earlier window

| parameter | chosen | searched |
| --- | --- | --- |
| imbalance depth | 3 | 1, 3, 5 |
| threshold | 0.4 | 0.2, 0.3, 0.4, 0.5 |
| hold seconds | 10.0 | 1.0, 3.0, 10.0 |
| max rest seconds | 15.0 | 2.0, 5.0, 15.0 |
| pull order when touch moves | True | true, false |

The grid held 216 parameter sets, of which 23 made at least 20 round trips on the earlier window and were eligible. The eligible winner netted -8.5637 over 20 round trips; the worst set in the grid netted -12.0937.

Ignoring the eligibility rule, the best set in the whole grid netted -3.4598 over 9 round trips (depth 3, threshold 0.5, hold 10.0s). That set trades so rarely that it is really the no-trade answer: when every parameter set loses money, the highest score belongs to whichever one stays out of the market. That is a finding about the strategy, not a parameter choice, which is why the eligibility rule exists.

A grid searched this way will always find something that worked on the window it was searched over, which is exactly why the number that counts comes from the later window.

### Result on the later window

PnL is in USDT for one clip of 0.01 BTC per trade, round trip.

**Small sample: the later window is only 0.77 hours long and the costed run makes at most 28 round trips in it.** A handful of round trips over a few hours of one session is an indication, not an estimate. The spread between the latencies in particular is within what this few fills can produce by chance, and a single trade either way moves the totals. Treat the direction of the result as the finding and the magnitude as provisional; a continuously recorded week would be needed to say more, which the recorder cannot produce on a laptop that sleeps.

| run | signals | orders | filled | fill rate | round trips | gross PnL | fees | net PnL | share of baseline |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| costed, 0ms latency | 420 | 420 | 21 | 5.0% | 21 | -2.6060 | 7.2152 | -9.8212 | -206.6% |
| costed, 50ms latency | 380 | 380 | 24 | 6.3% | 24 | -2.6330 | 8.2441 | -10.8771 | -228.8% |
| costed, 200ms latency | 357 | 357 | 28 | 7.8% | 28 | -4.4820 | 9.6203 | -14.1023 | -296.7% |
| zero-cost baseline | 248 | 248 | 248 | 100.0% | 247 | 4.7530 | 0.0000 | 4.7530 | 100.0% |

### Why the orders that did not fill did not fill

| run | orders | filled | cancelled: timed out | cancelled: touch moved | partially filled |
| --- | --- | --- | --- | --- | --- |
| 0ms latency | 420 | 21 | 87 | 311 | 0 |
| 50ms latency | 380 | 24 | 84 | 271 | 0 |
| 200ms latency | 357 | 28 | 77 | 251 | 0 |

Loaded 143653 events in 1.7s; searched 216 parameter sets.

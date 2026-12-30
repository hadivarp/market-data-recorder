Generated 2026-12-30T07:03:33+00:00

# Evening 4 confirmation: bybit BTCUSDT

### What this is

The parameters below were frozen on 2026-12-26, chosen on a 1.15 hour window and judged on a 0.77 hour one. That was too short to size a loss, so they were written into the README with a rule for evaluating them once on data that did not yet exist, and committed before it did. That rule was amended on 2026-12-27 to the segmented form described below, also before any of its data existed; the segments section states it exactly. No search was run here and no parameter was touched.

| parameter | frozen value |
| --- | --- |
| imbalance depth | 5 |
| threshold | 0.4 |
| hold seconds | 3.0 |
| max rest seconds | 2.0 |
| pull order when touch moves | True |
| frozen on | 2026-12-26 |

### The segments

The rule was amended on 2026-12-27, before any of this data existed, from 24 contiguous hours to 24 hours of clean data assembled from segments of at least 2 hours with no internal gap over 120s. The reason is in the README: this Mac sleeps and is shut down overnight, so 24 unbroken hours never happens. Segments are taken strictly in time order from 2026-12-27 07:00:00 UTC, never chosen on merit, and **no position is carried across a boundary**: each segment is simulated by its own Simulator.

| # | from (UTC) | to (UTC) | hours | note |
| --- | --- | --- | --- | --- |
| 1 | 2026-12-27 07:00:00 | 2026-12-27 19:03:02 | 12.05 |  |
| 2 | 2026-12-28 05:04:45 | 2026-12-28 16:43:10 | 11.64 |  |
| 3 | 2026-12-29 05:09:16 | 2026-12-29 05:27:49 | 0.31 | cut to reach exactly 24h |
|  |  | **total** | **24.00** |  |

Every stretch of recording in the range was long enough to qualify.

### Result

PnL is in USDT for one clip of 0.01 BTC per trade, round trip.

| run | signals | orders | filled | fill rate | round trips | gross PnL | fees | net PnL | share of baseline |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| costed, 0ms latency | 77385 | 77385 | 1644 | 2.1% | 1644 | -117.5292 | 601.4503 | -718.9795 | -185.3% |
| costed, 50ms latency | 53892 | 53892 | 1661 | 3.1% | 1661 | -124.1297 | 607.4370 | -731.5667 | -188.6% |
| costed, 200ms latency | 44687 | 44687 | 1931 | 4.3% | 1931 | -134.2038 | 704.3340 | -838.5378 | -216.1% |
| zero-cost baseline | 25583 | 25583 | 25583 | 100.0% | 25580 | 387.9860 | 0.0000 | 387.9860 | 100.0% |

### Why the orders that did not fill did not fill

| run | orders | filled | cancelled: timed out | cancelled: touch moved | partially filled |
| --- | --- | --- | --- | --- | --- |
| 0ms latency | 77385 | 1644 | 25150 | 50605 | 16 |
| 50ms latency | 53892 | 1661 | 24295 | 27950 | 16 |
| 200ms latency | 44687 | 1931 | 21987 | 20792 | 25 |

### Sensitivity: the queue credit a late order gets

The published runs above take the **displayed size at the moment the order arrives** as the queue ahead of it. During the latency window that size has already been eaten into by prints, so a later order inherits a shorter queue purely by being late, and that is part of why added latency raises the fill rate here. In a real book, some of what left the queue would have been replaced by orders that still sit ahead of us, and the feed cannot show which.

The rows below add **all** of that volume back, which is the pessimistic bound: it assumes every unit that traded away during the latency window was replaced by one still ahead of us. The truth is somewhere between the two, and the pair brackets it.

| latency | fill rate, as published | fill rate, charged | round trips, published | round trips, charged | net PnL, published | net PnL, charged |
| --- | --- | --- | --- | --- | --- | --- |
| 0ms | 2.1% | 2.1% | 1644 | 1644 | -718.9795 | -718.9795 |
| 50ms | 3.1% | 3.0% | 1661 | 1627 | -731.5667 | -717.3842 |
| 200ms | 4.3% | 4.2% | 1931 | 1866 | -838.5378 | -817.4828 |

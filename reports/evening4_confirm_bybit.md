Generated 2026-12-30T06:05:49+00:00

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

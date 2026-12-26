Generated 2026-12-26T05:28:14+00:00
Covering data recorded since 2026-12-22 15:00:00 UTC

### Coverage: how much of the elapsed time is actually recorded

Covered time is the sum of the intervals between consecutive messages that are 10 seconds or less apart: the periods the feed was demonstrably alive. Anything else is a gap, whatever caused it. The live rate is computed over covered time only, so a long outage does not quietly depress it into looking like a slow feed.

```sql
SELECT exchange,
       count()                                   AS rows,
       toDateTime64(min(recv_ns) / 1e9, 0)       AS first_row,
       toDateTime64(max(recv_ns) / 1e9, 0)       AS last_row,
       round(max(span_s) / 3600, 2)              AS elapsed_hours,
       round(sumIf(delta_s, delta_s <= 10) / 3600, 2) AS covered_hours,
       concat(toString(round(sumIf(delta_s, delta_s <= 10) / max(span_s) * 100, 2)), '%')
                                                 AS coverage,
       round(count() / sumIf(delta_s, delta_s <= 10), 2) AS rows_per_s_live
FROM (
    SELECT exchange,
           recv_ns,
           (recv_ns - lagInFrame(recv_ns, 1, recv_ns)
                OVER (PARTITION BY exchange ORDER BY recv_ns)) / 1e9 AS delta_s,
           (max(recv_ns) OVER (PARTITION BY exchange)
              - min(recv_ns) OVER (PARTITION BY exchange)) / 1e9     AS span_s
    FROM market_data.raw_messages
    WHERE recv_ns >= toUnixTimestamp(toDateTime('2026-12-22 15:00:00', 'UTC')) * 1000000000
)
GROUP BY exchange
ORDER BY exchange
```

| exchange | rows | first_row | last_row | elapsed_hours | covered_hours | coverage | rows_per_s_live |
| --- | --- | --- | --- | --- | --- | --- | --- |
| bybit | 213254 | 2026-12-22 15:00:00 | 2026-12-26 05:28:09 | 86.47 | 1.4 | 1.62% | 42.2 |
| okx | 51131 | 2026-12-22 15:00:00 | 2026-12-26 05:28:09 | 86.47 | 1.42 | 1.64% | 10.01 |

### Gaps in the recorded stream, found from the data itself

Independent of what the recorder believed at the time: consecutive messages more than 10 seconds apart, derived from the stored timestamps. A quiet feed and a dead feed look the same here, which is why the recorder also logs its own view in feed_events.

```sql
SELECT exchange,
       countIf(delta_s > 10)                  AS gaps_over_10s,
       countIf(delta_s > 60)                  AS gaps_over_60s,
       round(max(delta_s), 1)                 AS longest_gap_s,
       round(sumIf(delta_s, delta_s > 10), 1) AS total_gap_s
FROM (
    -- The third argument makes the first row of each feed compare against
    -- itself, so it yields a delta of zero rather than the whole epoch.
    SELECT exchange,
           (recv_ns - lagInFrame(recv_ns, 1, recv_ns)
                OVER (PARTITION BY exchange ORDER BY recv_ns)) / 1e9 AS delta_s
    FROM market_data.raw_messages
    WHERE recv_ns >= toUnixTimestamp(toDateTime('2026-12-22 15:00:00', 'UTC')) * 1000000000
)
WHERE delta_s > 0
GROUP BY exchange
ORDER BY exchange
```

| exchange | gaps_over_10s | gaps_over_60s | longest_gap_s | total_gap_s |
| --- | --- | --- | --- | --- |
| bybit | 6 | 1 | 306161.9 | 306236.1 |
| okx | 2 | 1 | 306162.5 | 306179.5 |

### What the recorder reported while it was happening

Connections, re-snapshots, sequence gaps, stale feeds and host suspends, counted from feed_events.

```sql
SELECT exchange, event, count() AS n
FROM market_data.feed_events
WHERE recv_ns >= toUnixTimestamp(toDateTime('2026-12-22 15:00:00', 'UTC')) * 1000000000
GROUP BY exchange, event
ORDER BY exchange, n DESC
```

| exchange | event | n |
| --- | --- | --- |
| bybit | control_subscribe | 17 |
| bybit | resnapshot_applied | 10 |
| bybit | connected | 6 |
| bybit | resnapshot_requested | 5 |
| bybit | connection_closed | 5 |
| bybit | reconnect_wait | 5 |
| bybit | control_unsubscribe | 5 |
| bybit | disconnected | 5 |
| bybit | snapshot_applied | 1 |
| okx | control_subscribe | 6 |
| okx | resnapshot_applied | 5 |
| okx | control_unsubscribe | 5 |
| okx | resnapshot_requested | 5 |
| okx | connected | 1 |
| okx | snapshot_applied | 1 |

### The longest gaps, taken from the recorded timestamps

The gaps above, listed individually with the times they span. This reads the stored timestamps rather than feed_events, so it still sees an outage in which the recorder itself was not running and therefore wrote no event about it. That is the case the watchdog cannot cover: a process that is dead logs nothing.

```sql
SELECT exchange,
       toDateTime64(prev_ns / 1e9, 1)  AS gap_start,
       toDateTime64(recv_ns / 1e9, 1)  AS gap_end,
       round(delta_s, 1)               AS seconds,
       round(delta_s / 3600, 2)        AS hours
FROM (
    SELECT exchange,
           recv_ns,
           lagInFrame(recv_ns, 1, recv_ns)
                OVER (PARTITION BY exchange ORDER BY recv_ns) AS prev_ns,
           (recv_ns - lagInFrame(recv_ns, 1, recv_ns)
                OVER (PARTITION BY exchange ORDER BY recv_ns)) / 1e9 AS delta_s
    FROM market_data.raw_messages
    WHERE recv_ns >= toUnixTimestamp(toDateTime('2026-12-22 15:00:00', 'UTC')) * 1000000000
)
WHERE delta_s > 60
ORDER BY delta_s DESC, exchange
LIMIT 40
```

| exchange | gap_start | gap_end | seconds | hours |
| --- | --- | --- | --- | --- |
| okx | 2026-12-22 15:57:17.900000 | 2026-12-26 05:00:00.300000 | 306162.5 | 85.05 |
| bybit | 2026-12-22 15:57:17.900000 | 2026-12-26 04:59:59.800000 | 306161.9 | 85.04 |

### Gaps with start and end times

Every silence the watchdog closed out, and every suspend it detected.

```sql
SELECT exchange, event,
       toDateTime64(gap_start_ns / 1e9, 0) AS gap_start,
       toDateTime64(gap_end_ns / 1e9, 0)   AS gap_end,
       round(gap_ms / 1000, 1)             AS seconds,
       substring(detail, 1, 70)            AS detail
FROM market_data.feed_events
WHERE gap_ms > 0 AND recv_ns >= toUnixTimestamp(toDateTime('2026-12-22 15:00:00', 'UTC')) * 1000000000
ORDER BY gap_start_ns DESC
LIMIT 40
```

_(no rows)_

### Sequence gaps detected and recovered

A sequence gap means a message was missed. Recovery means the book was thrown away and rebuilt from a fresh snapshot rather than carried forward with a hole in it.

```sql
SELECT exchange,
       countIf(event = 'sequence_gap')          AS gaps_detected,
       countIf(event = 'resnapshot_requested')  AS resnapshots_requested,
       countIf(event = 'resnapshot_applied')    AS resnapshots_applied,
       countIf(event = 'connected')             AS connections,
       countIf(event = 'connect_failed')        AS connect_failures
FROM market_data.feed_events
WHERE recv_ns >= toUnixTimestamp(toDateTime('2026-12-22 15:00:00', 'UTC')) * 1000000000
GROUP BY exchange
ORDER BY exchange
```

| exchange | gaps_detected | resnapshots_requested | resnapshots_applied | connections | connect_failures |
| --- | --- | --- | --- | --- | --- |
| bybit | 0 | 5 | 10 | 6 | 0 |
| okx | 0 | 5 | 5 | 1 | 0 |

### Duplicate rows

ReplacingMergeTree deduplicates at merge time, so a plain count() can exceed count() FINAL until a merge runs. This is that gap, measured.

```sql
SELECT 'raw_messages' AS table,
       (SELECT count() FROM market_data.raw_messages)       AS rows_plain,
       (SELECT count() FROM market_data.raw_messages FINAL) AS rows_final,
       (SELECT count() FROM market_data.raw_messages)
         - (SELECT count() FROM market_data.raw_messages FINAL) AS duplicates
UNION ALL
SELECT 'book_snapshots',
       (SELECT count() FROM market_data.book_snapshots),
       (SELECT count() FROM market_data.book_snapshots FINAL),
       (SELECT count() FROM market_data.book_snapshots)
         - (SELECT count() FROM market_data.book_snapshots FINAL)
```

| table | rows_plain | rows_final | duplicates |
| --- | --- | --- | --- |
| raw_messages | 5474044 | 5474044 | 0 |
| book_snapshots | 5473068 | 5473068 | 0 |

### Snapshot check: reconstruction against the venue's own snapshot channel

Exact means the snapshot's sequence named a state we reconstructed, so the two describe the same instant and a difference is a real defect. Approximate means the channels never emit on the same sequence, so the nearest preceding state is used and a size difference may just be the book moving. See docs/correctness.md.

```sql
SELECT exchange,
       any(snapshot_channel) AS channel,
       any(depth)            AS depth,
       sum(exact_checks)     AS n_exact,
       sum(exact_matches)    AS n_exact_ok,
       if(sum(exact_checks) = 0, 'n/a',
          concat(toString(round(sum(exact_matches) / sum(exact_checks) * 100, 4)), '%')
       ) AS exact_match_rate,
       sum(approx_checks)    AS n_approx,
       if(sum(approx_checks) = 0, 'n/a',
          concat(toString(round(sum(approx_price_matches) / sum(approx_checks) * 100, 2)), '%')
       ) AS approx_price_rate,
       if(sum(approx_checks) = 0, 'n/a',
          concat(toString(round(sum(approx_full_matches) / sum(approx_checks) * 100, 2)), '%')
       ) AS approx_full_rate
FROM market_data.snapshot_checks
WHERE window_start_ns >= toUnixTimestamp(toDateTime('2026-12-22 15:00:00', 'UTC')) * 1000000000
GROUP BY exchange
ORDER BY exchange
```

| exchange | channel | depth | n_exact | n_exact_ok | exact_match_rate | n_approx | approx_price_rate | approx_full_rate |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| bybit | orderbook.1 | 1 | 0 | 0 | n/a | 222305 | 93.55% | 7.68% |
| okx | books5 | 5 | 48268 | 48268 | 100% | 0 | n/a | n/a |

### Anything that broke

Crossed books and snapshot mismatches are the two signals that mean the reconstruction is actually wrong, as opposed to interrupted.

```sql
SELECT
    (SELECT count() FROM market_data.book_snapshots
      WHERE length(bid_px) > 0 AND length(ask_px) > 0 AND bid_px[1] >= ask_px[1]
        AND recv_ns >= toUnixTimestamp(toDateTime('2026-12-22 15:00:00', 'UTC')) * 1000000000) AS crossed_books,
    (SELECT count() FROM market_data.feed_events
      WHERE event = 'snapshot_mismatch' AND recv_ns >= toUnixTimestamp(toDateTime('2026-12-22 15:00:00', 'UTC')) * 1000000000) AS snapshot_mismatches,
    (SELECT count() FROM market_data.feed_events
      WHERE event = 'undecodable' AND recv_ns >= toUnixTimestamp(toDateTime('2026-12-22 15:00:00', 'UTC')) * 1000000000) AS undecodable_messages,
    (SELECT count() FROM market_data.feed_events
      WHERE event = 'crossed_book' AND recv_ns >= toUnixTimestamp(toDateTime('2026-12-22 15:00:00', 'UTC')) * 1000000000) AS crossed_book_events
```

| crossed_books | snapshot_mismatches | undecodable_messages | crossed_book_events |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 0 |

### Write-ahead spool

Batches that could not be written are spooled here and replayed when ClickHouse answers again. A non-empty spool means the database is currently unreachable, not that data was lost.

```bash
ls -1 ./.data/spool/*.json | wc -l
```

| metric | value |
| --- | --- |
| spool directory | .data/spool |
| batches awaiting replay | 0 |

### ClickHouse footprint

| metric | value |
| --- | --- |
| container memory | 2.208GiB / 7.663GiB |

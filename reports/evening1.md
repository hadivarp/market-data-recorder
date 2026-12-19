Generated 2026-12-19T12:28:12+00:00

### Rows captured, and the wall-clock window they cover

Each feed's own first and last receive timestamp, so the rate is per feed rather than an average across two feeds of different speeds.

```sql
SELECT exchange,
       symbol,
       count()                                   AS rows,
       round((max(recv_ns) - min(recv_ns)) / 1e9, 1) AS window_s,
       round(count() / ((max(recv_ns) - min(recv_ns)) / 1e9), 2) AS rows_per_s
FROM market_data.raw_messages
GROUP BY exchange, symbol
ORDER BY exchange
```

| exchange | symbol | rows | window_s | rows_per_s |
| --- | --- | --- | --- | --- |
| bybit | BTCUSDT | 54911 | 1477.7 | 37.16 |
| okx | BTC-USDT-SWAP | 14729 | 1477.9 | 9.97 |

### Bytes per row on disk, per table

Bytes on disk divided by rows. Reported instead of a compression ratio: a ratio can be made to look like anything by choosing a fat uncompressed baseline, whereas bytes/row is what actually fills a disk.

```sql
SELECT table,
       sum(rows)                                          AS row_count,
       formatReadableSize(sum(bytes_on_disk))             AS on_disk,
       formatReadableSize(sum(data_uncompressed_bytes))   AS uncompressed,
       round(sum(bytes_on_disk) / sum(rows), 2)           AS bytes_per_row,
       round(sum(data_uncompressed_bytes) / sum(rows), 2) AS uncompressed_per_row
FROM system.parts
WHERE active AND database = 'market_data'
GROUP BY table
ORDER BY table
```

| table | row_count | on_disk | uncompressed | bytes_per_row | uncompressed_per_row |
| --- | --- | --- | --- | --- | --- |
| book_snapshots | 69640 | 2.67 MiB | 59.37 MiB | 40.16 | 894.01 |
| feed_events | 11 | 2.87 KiB | 1.18 KiB | 267.0 | 110.09 |
| raw_messages | 69640 | 7.26 MiB | 40.76 MiB | 109.3 | 613.78 |

### Bytes per row by column (raw_messages)

Where the bytes actually go. The payload column dominates; the DoubleDelta-coded timestamp and sequence columns are nearly free.

```sql
SELECT column,
       formatReadableSize(sum(column_data_compressed_bytes))   AS compressed,
       round(sum(column_data_compressed_bytes) / sum(rows), 3) AS col_bytes_per_row
FROM system.parts_columns
WHERE active AND database = 'market_data' AND table = 'raw_messages'
GROUP BY column
ORDER BY sum(column_data_compressed_bytes) DESC
```

| column | compressed | col_bytes_per_row |
| --- | --- | --- |
| payload | 6.28 MiB | 94.559 |
| msg_hash | 543.02 KiB | 7.985 |
| recv_ns | 282.86 KiB | 4.159 |
| aux_seq | 71.00 KiB | 1.044 |
| exch_ms | 28.22 KiB | 0.415 |
| seq | 21.99 KiB | 0.323 |
| prev_seq | 21.96 KiB | 0.323 |
| symbol | 551.00 B | 0.008 |
| channel | 545.00 B | 0.008 |
| msg_type | 531.00 B | 0.008 |
| exchange | 525.00 B | 0.008 |

### Projected disk growth per hour

Extrapolated from the measured window. A quiet-market figure and therefore a floor, not a typical value.

```sql
SELECT round(sum(bytes_on_disk) / 1048576, 1) AS mib_total,
       round((SELECT (max(recv_ns) - min(recv_ns)) / 1e9 FROM market_data.raw_messages) / 3600, 3)
           AS hours_measured,
       round(sum(bytes_on_disk) / 1048576
             / ((SELECT (max(recv_ns) - min(recv_ns)) / 1e9 FROM market_data.raw_messages) / 3600), 1)
           AS mib_per_hour
FROM system.parts
WHERE active AND database = 'market_data'
```

| mib_total | hours_measured | mib_per_hour |
| --- | --- | --- |
| 9.9 | 0.411 | 24.2 |

### Duplicates visible without FINAL

ReplacingMergeTree deduplicates at merge time, not at insert time, so a plain count() can exceed count() with FINAL until a merge happens. This is the measurement of that gap, not an assumption about it.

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
| raw_messages | 69640 | 69640 | 0 |
| book_snapshots | 69640 | 69640 | 0 |

### Feed health: sequence gaps, checksums, reconnects

Recorded as the run happens rather than reconstructed afterwards.

```sql
SELECT exchange, event, count() AS n
FROM market_data.feed_events
GROUP BY exchange, event
ORDER BY exchange, event
```

| exchange | event | n |
| --- | --- | --- |
| bybit | connected | 1 |
| bybit | connection_closed | 1 |
| bybit | control_subscribe | 1 |
| bybit | disconnected | 1 |
| bybit | snapshot_applied | 1 |
| okx | connected | 1 |
| okx | connection_closed | 1 |
| okx | control_notice | 1 |
| okx | control_subscribe | 1 |
| okx | disconnected | 1 |
| okx | snapshot_applied | 1 |

### Checksum coverage

Both venues report 'absent'. OKX's public books channel sends a checksum field that is always 0; Bybit sends none at all. See docs/correctness.md.

```sql
SELECT exchange, checksum_state, count() AS n
FROM market_data.book_snapshots
GROUP BY exchange, checksum_state
ORDER BY exchange
```

| exchange | checksum_state | n |
| --- | --- | --- |
| bybit | absent | 54911 |
| okx | absent | 14729 |

### Book integrity: crossed books and sequence continuity

A crossed book (best bid at or above best ask) cannot occur on a real venue, so any count above zero means the reconstruction is wrong.

```sql
SELECT exchange,
       count()                               AS rows,
       countIf(bid_px[1] >= ask_px[1])       AS crossed,
       countIf(length(bid_px) < 25)          AS thin_bid_side,
       uniqExact(seq)                        AS distinct_seq,
       max(book_bid_levels)                  AS deepest_bid_book
FROM market_data.book_snapshots
WHERE update_type = 'update'
GROUP BY exchange
ORDER BY exchange
```

| exchange | rows | crossed | thin_bid_side | distinct_seq | deepest_bid_book |
| --- | --- | --- | --- | --- | --- |
| bybit | 54910 | 0 | 0 | 54910 | 50 |
| okx | 14728 | 0 | 0 | 14728 | 400 |

### Spread, in ticks

A sanity check on the reconstruction: BTC perpetuals on both venues quote a 0.1 tick, and a liquid market sits at or near one tick.

```sql
SELECT exchange,
       round(avg(ask_px[1] - bid_px[1]), 4) AS avg_spread,
       min(ask_px[1] - bid_px[1])           AS min_spread,
       quantile(0.99)(ask_px[1] - bid_px[1]) AS p99_spread
FROM market_data.book_snapshots
WHERE update_type = 'update' AND length(bid_px) > 0 AND length(ask_px) > 0
GROUP BY exchange
ORDER BY exchange
```

| exchange | avg_spread | min_spread | p99_spread |
| --- | --- | --- | --- |
| bybit | 0.1009 | 0.10000000 | 0.10000000 |
| okx | 0.1001 | 0.10000000 | 0.10000000 |

### ClickHouse footprint

```bash
docker stats --no-stream --format '{{.MemUsage}}' mdr-clickhouse
docker exec mdr-clickhouse du -sh /var/lib/clickhouse
```

| metric | value |
| --- | --- |
| container memory | 1.44GiB / 7.663GiB |
| data directory | 375M	/var/lib/clickhouse |

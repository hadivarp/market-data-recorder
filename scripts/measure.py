"""Produce the numbers for the evening report, each with the query behind it.

Every figure printed here is accompanied by the exact command that produced
it, so a reader can rerun it rather than take the number on trust.

    python scripts/measure.py                 # print to stdout
    python scripts/measure.py --out reports/evening1.md
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mdr.ch import connect  # noqa: E402
from mdr.config import load_config  # noqa: E402

CONTAINER = "mdr-clickhouse"


def md_table(columns: list[str], rows: list[tuple]) -> str:
    if not rows:
        return "_(no rows)_"
    head = "| " + " | ".join(columns) + " |"
    rule = "| " + " | ".join("---" for _ in columns) + " |"
    body = [
        "| " + " | ".join("" if v is None else str(v) for v in row) + " |" for row in rows
    ]
    return "\n".join([head, rule, *body])


def shell(command: list[str]) -> str:
    try:
        return subprocess.run(
            command, capture_output=True, text=True, timeout=30
        ).stdout.strip()
    except Exception as exc:  # pragma: no cover
        return f"(failed: {exc})"


QUERIES: list[tuple[str, str, str]] = [
    (
        "Rows captured, and the wall-clock window they cover",
        "Each feed's own first and last receive timestamp, so the rate is per "
        "feed rather than an average across two feeds of different speeds.",
        """
SELECT exchange,
       symbol,
       count()                                   AS rows,
       round((max(recv_ns) - min(recv_ns)) / 1e9, 1) AS window_s,
       round(count() / ((max(recv_ns) - min(recv_ns)) / 1e9), 2) AS rows_per_s
FROM {db}.raw_messages
GROUP BY exchange, symbol
ORDER BY exchange
""",
    ),
    (
        "Bytes per row on disk, per table",
        "Bytes on disk divided by rows. Reported instead of a compression "
        "ratio: a ratio can be made to look like anything by choosing a fat "
        "uncompressed baseline, whereas bytes/row is what actually fills a disk.",
        """
SELECT table,
       sum(rows)                                          AS row_count,
       formatReadableSize(sum(bytes_on_disk))             AS on_disk,
       formatReadableSize(sum(data_uncompressed_bytes))   AS uncompressed,
       round(sum(bytes_on_disk) / sum(rows), 2)           AS bytes_per_row,
       round(sum(data_uncompressed_bytes) / sum(rows), 2) AS uncompressed_per_row
FROM system.parts
WHERE active AND database = '{db}'
GROUP BY table
ORDER BY table
""",
    ),
    (
        "Bytes per row by column (raw_messages)",
        "Where the bytes actually go. The payload column dominates; the "
        "DoubleDelta-coded timestamp and sequence columns are nearly free.",
        """
SELECT column,
       formatReadableSize(sum(column_data_compressed_bytes))   AS compressed,
       round(sum(column_data_compressed_bytes) / sum(rows), 3) AS col_bytes_per_row
FROM system.parts_columns
WHERE active AND database = '{db}' AND table = 'raw_messages'
GROUP BY column
ORDER BY sum(column_data_compressed_bytes) DESC
""",
    ),
    (
        "Projected disk growth per hour",
        "Extrapolated from the measured window. A quiet-market figure and "
        "therefore a floor, not a typical value.",
        """
SELECT round(sum(bytes_on_disk) / 1048576, 1) AS mib_total,
       round((SELECT (max(recv_ns) - min(recv_ns)) / 1e9 FROM {db}.raw_messages) / 3600, 3)
           AS hours_measured,
       round(sum(bytes_on_disk) / 1048576
             / ((SELECT (max(recv_ns) - min(recv_ns)) / 1e9 FROM {db}.raw_messages) / 3600), 1)
           AS mib_per_hour
FROM system.parts
WHERE active AND database = '{db}'
""",
    ),
    (
        "Duplicates visible without FINAL",
        "ReplacingMergeTree deduplicates at merge time, not at insert time, so "
        "a plain count() can exceed count() with FINAL until a merge happens. "
        "This is the measurement of that gap, not an assumption about it.",
        """
SELECT 'raw_messages' AS table,
       (SELECT count() FROM {db}.raw_messages)       AS rows_plain,
       (SELECT count() FROM {db}.raw_messages FINAL) AS rows_final,
       (SELECT count() FROM {db}.raw_messages)
         - (SELECT count() FROM {db}.raw_messages FINAL) AS duplicates
UNION ALL
SELECT 'book_snapshots',
       (SELECT count() FROM {db}.book_snapshots),
       (SELECT count() FROM {db}.book_snapshots FINAL),
       (SELECT count() FROM {db}.book_snapshots)
         - (SELECT count() FROM {db}.book_snapshots FINAL)
""",
    ),
    (
        "Feed health: sequence gaps, checksums, reconnects",
        "Recorded as the run happens rather than reconstructed afterwards.",
        """
SELECT exchange, event, count() AS n
FROM {db}.feed_events
GROUP BY exchange, event
ORDER BY exchange, event
""",
    ),
    (
        "Checksum coverage",
        "Both venues report 'absent'. OKX's public books channel sends a "
        "checksum field that is always 0; Bybit sends none at all. See "
        "docs/correctness.md.",
        """
SELECT exchange, checksum_state, count() AS n
FROM {db}.book_snapshots
GROUP BY exchange, checksum_state
ORDER BY exchange
""",
    ),
    (
        "Book integrity: crossed books and sequence continuity",
        "A crossed book (best bid at or above best ask) cannot occur on a real "
        "venue, so any count above zero means the reconstruction is wrong.",
        """
SELECT exchange,
       count()                               AS rows,
       countIf(bid_px[1] >= ask_px[1])       AS crossed,
       countIf(length(bid_px) < 25)          AS thin_bid_side,
       uniqExact(seq)                        AS distinct_seq,
       max(book_bid_levels)                  AS deepest_bid_book
FROM {db}.book_snapshots
WHERE update_type = 'update'
GROUP BY exchange
ORDER BY exchange
""",
    ),
    (
        "Spread, in ticks",
        "A sanity check on the reconstruction: BTC perpetuals on both venues "
        "quote a 0.1 tick, and a liquid market sits at or near one tick.",
        """
SELECT exchange,
       round(avg(ask_px[1] - bid_px[1]), 4) AS avg_spread,
       min(ask_px[1] - bid_px[1])           AS min_spread,
       quantile(0.99)(ask_px[1] - bid_px[1]) AS p99_spread
FROM {db}.book_snapshots
WHERE update_type = 'update' AND length(bid_px) > 0 AND length(ask_px) > 0
GROUP BY exchange
ORDER BY exchange
""",
    ),
]


def main() -> None:
    parser = argparse.ArgumentParser(description="Measure the recorded data.")
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()

    cfg = load_config()
    client = connect(cfg)
    db = cfg.clickhouse.database

    out: list[str] = []
    out.append(f"Generated {datetime.now(timezone.utc).isoformat(timespec='seconds')}")
    out.append("")

    for title, note, sql in QUERIES:
        query = sql.format(db=db).strip()
        result = client.query(query)
        out.append(f"### {title}")
        out.append("")
        out.append(note)
        out.append("")
        out.append("```sql")
        out.append(query)
        out.append("```")
        out.append("")
        out.append(md_table(list(result.column_names), result.result_rows))
        out.append("")

    out.append("### ClickHouse footprint")
    out.append("")
    out.append("```bash")
    out.append(f"docker stats --no-stream --format '{{{{.MemUsage}}}}' {CONTAINER}")
    out.append(f"docker exec {CONTAINER} du -sh /var/lib/clickhouse")
    out.append("```")
    out.append("")
    mem = shell(["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", CONTAINER])
    du = shell(["docker", "exec", CONTAINER, "du", "-sh", "/var/lib/clickhouse"])
    out.append(md_table(["metric", "value"], [("container memory", mem), ("data directory", du)]))
    out.append("")

    text = "\n".join(out)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text)
        print(f"written to {args.out}")
    else:
        print(text)


if __name__ == "__main__":
    main()

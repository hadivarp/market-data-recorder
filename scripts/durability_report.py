"""Report what the durability machinery actually did, with its queries.

Answers the evening 2 questions in one command: how long it stayed up, what
gaps appeared and whether they were recovered, how many duplicate rows exist,
how well the reconstruction matched the venues' own snapshots, and what broke.

    python scripts/durability_report.py --out reports/evening2.md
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

QUERIES: list[tuple[str, str, str]] = [
    (
        "Coverage: how much of the elapsed time is actually recorded",
        "Covered time is the sum of the intervals between consecutive messages "
        "that are 10 seconds or less apart: the periods the feed was demonstrably "
        "alive. Anything else is a gap, whatever caused it. The live rate is "
        "computed over covered time only, so a long outage does not quietly "
        "depress it into looking like a slow feed.",
        """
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
    FROM {db}.raw_messages
    WHERE {where}
)
GROUP BY exchange
ORDER BY exchange
""",
    ),
    (
        "Gaps in the recorded stream, found from the data itself",
        "Independent of what the recorder believed at the time: consecutive "
        "messages more than 10 seconds apart, derived from the stored "
        "timestamps. A quiet feed and a dead feed look the same here, which is "
        "why the recorder also logs its own view in feed_events.",
        """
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
    FROM {db}.raw_messages
    WHERE {where}
)
WHERE delta_s > 0
GROUP BY exchange
ORDER BY exchange
""",
    ),
    (
        "What the recorder reported while it was happening",
        "Connections, re-snapshots, sequence gaps, stale feeds and host "
        "suspends, counted from feed_events.",
        """
SELECT exchange, event, count() AS n
FROM {db}.feed_events
WHERE {where}
GROUP BY exchange, event
ORDER BY exchange, n DESC
""",
    ),
    (
        "The longest gaps, taken from the recorded timestamps",
        "The gaps above, listed individually with the times they span. This "
        "reads the stored timestamps rather than feed_events, so it still sees "
        "an outage in which the recorder itself was not running and therefore "
        "wrote no event about it. That is the case the watchdog cannot cover: "
        "a process that is dead logs nothing.",
        """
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
    FROM {db}.raw_messages
    WHERE {where}
)
WHERE delta_s > 60
ORDER BY delta_s DESC, exchange
LIMIT 40
""",
    ),
    (
        "Gaps with start and end times",
        "Every silence the watchdog closed out, and every suspend it detected.",
        """
SELECT exchange, event,
       toDateTime64(gap_start_ns / 1e9, 0) AS gap_start,
       toDateTime64(gap_end_ns / 1e9, 0)   AS gap_end,
       round(gap_ms / 1000, 1)             AS seconds,
       substring(detail, 1, 70)            AS detail
FROM {db}.feed_events
WHERE gap_ms > 0 AND {where}
ORDER BY gap_start_ns DESC
LIMIT 40
""",
    ),
    (
        "Sequence gaps detected and recovered",
        "A sequence gap means a message was missed. Recovery means the book "
        "was thrown away and rebuilt from a fresh snapshot rather than carried "
        "forward with a hole in it.",
        """
SELECT exchange,
       countIf(event = 'sequence_gap')          AS gaps_detected,
       countIf(event = 'resnapshot_requested')  AS resnapshots_requested,
       countIf(event = 'resnapshot_applied')    AS resnapshots_applied,
       countIf(event = 'connected')             AS connections,
       countIf(event = 'connect_failed')        AS connect_failures
FROM {db}.feed_events
WHERE {where}
GROUP BY exchange
ORDER BY exchange
""",
    ),
    (
        "Duplicate rows",
        "ReplacingMergeTree deduplicates at merge time, so a plain count() can "
        "exceed count() FINAL until a merge runs. This is that gap, measured.",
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
        "Snapshot check: reconstruction against the venue's own snapshot channel",
        "Exact means the snapshot's sequence named a state we reconstructed, so "
        "the two describe the same instant and a difference is a real defect. "
        "Approximate means the channels never emit on the same sequence, so the "
        "nearest preceding state is used and a size difference may just be the "
        "book moving. See docs/correctness.md.",
        """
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
FROM {db}.snapshot_checks
WHERE {window_where}
GROUP BY exchange
ORDER BY exchange
""",
    ),
    (
        "Anything that broke",
        "Crossed books and snapshot mismatches are the two signals that mean "
        "the reconstruction is actually wrong, as opposed to interrupted.",
        """
SELECT
    (SELECT count() FROM {db}.book_snapshots
      WHERE length(bid_px) > 0 AND length(ask_px) > 0 AND bid_px[1] >= ask_px[1]
        AND {where}) AS crossed_books,
    (SELECT count() FROM {db}.feed_events
      WHERE event = 'snapshot_mismatch' AND {where}) AS snapshot_mismatches,
    (SELECT count() FROM {db}.feed_events
      WHERE event = 'undecodable' AND {where}) AS undecodable_messages,
    (SELECT count() FROM {db}.feed_events
      WHERE event = 'crossed_book' AND {where}) AS crossed_book_events
""",
    ),
]


def md_table(columns: list[str], rows: list[tuple]) -> str:
    if not rows:
        return "_(no rows)_"
    head = "| " + " | ".join(columns) + " |"
    rule = "| " + " | ".join("---" for _ in columns) + " |"
    body = ["| " + " | ".join("" if v is None else str(v) for v in r) + " |" for r in rows]
    return "\n".join([head, rule, *body])


def main() -> None:
    parser = argparse.ArgumentParser(description="Report on durability.")
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument(
        "--since", default=None, metavar="'YYYY-MM-DD HH:MM:SS'",
        help="only consider data recorded at or after this UTC time",
    )
    args = parser.parse_args()

    cfg = load_config()
    client = connect(cfg)
    db = cfg.clickhouse.database

    # Applied inside each query's own WHERE/subquery via a shared predicate, so
    # one run can be reported on without the previous days diluting it.
    if args.since:
        cutoff = (
            f"toUnixTimestamp(toDateTime('{args.since}', 'UTC')) * 1000000000"
        )
        where = f"recv_ns >= {cutoff}"
        window_where = f"window_start_ns >= {cutoff}"
    else:
        where, window_where = "1", "1"

    out = [f"Generated {datetime.now(timezone.utc).isoformat(timespec='seconds')}"]
    if args.since:
        out.append(f"Covering data recorded since {args.since} UTC")
    out.append("")
    for title, note, sql in QUERIES:
        query = sql.format(db=db, where=where, window_where=window_where).strip()
        result = client.query(query)
        out += [f"### {title}", "", note, "", "```sql", query, "```", "",
                md_table(list(result.column_names), result.result_rows), ""]

    spool = Path(cfg.writer.spool_dir).expanduser()
    pending = sorted(spool.glob("*.json")) if spool.exists() else []
    out += [
        "### Write-ahead spool",
        "",
        "Batches that could not be written are spooled here and replayed when "
        "ClickHouse answers again. A non-empty spool means the database is "
        "currently unreachable, not that data was lost.",
        "",
        "```bash",
        f"ls -1 {cfg.writer.spool_dir}/*.json | wc -l",
        "```",
        "",
        md_table(["metric", "value"], [
            ("spool directory", str(spool)),
            ("batches awaiting replay", len(pending)),
        ]),
        "",
    ]

    mem = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", CONTAINER],
        capture_output=True, text=True,
    ).stdout.strip()
    out += ["### ClickHouse footprint", "", md_table(
        ["metric", "value"], [("container memory", mem or "(unavailable)")]), ""]

    text = "\n".join(out)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text)
        print(f"written to {args.out}")
    else:
        print(text)


if __name__ == "__main__":
    main()

"""ClickHouse schema.

Kept as Python rather than a .sql file so retention (and anything else
host-specific) stays driven by config.toml instead of being baked into a
checked-in DDL file. `python -m mdr.schema --print` dumps the SQL.

Design notes that the README expands on:

* Prices and sizes are Decimal64(8), not Float. At BTC's price a Float32 has
  roughly 0.008 resolution against a 0.1 tick, which is "probably fine" rather
  than correct, and floats invite rounding drift in replay.
* Timestamps and sequence numbers are near-arithmetic sequences, so DoubleDelta
  before ZSTD is where most of the compression actually comes from.
* ORDER BY deliberately excludes recv_ns. A message re-delivered after a
  reconnect arrives at a different wall-clock time but is the same message, and
  including recv_ns in the sort key would stop ReplacingMergeTree from ever
  collapsing it. A minmax skip index on recv_ns restores time-range pruning.
* msg_hash is in the sort key so that two genuinely different messages that
  happen to share a sequence number (Bybit resets `u` to 1 on a service
  restart) are never collapsed into one.
* ReplacingMergeTree only deduplicates at merge time. It is a backstop, not a
  guarantee: insert deduplication tokens do the real work at insert time, and
  queries that must not see duplicates need FINAL.
"""

from __future__ import annotations

import argparse

from .config import Config, load_config

# Shared per-table settings. non_replicated_deduplication_window must be > 0
# for insert_deduplication_token to have any effect on a non-Replicated table.
_DEDUP_SETTINGS = "index_granularity = 8192, non_replicated_deduplication_window = 1000"


def _ttl(retention_days: int, column: str = "recv_ns") -> str:
    if retention_days <= 0:
        return ""
    return (
        f"\nTTL toDateTime(intDiv({column}, 1000000000)) "
        f"+ INTERVAL {retention_days} DAY DELETE"
    )


def statements(cfg: Config) -> list[str]:
    db = cfg.clickhouse.database
    retention = cfg.storage.retention_days

    raw_messages = f"""
CREATE TABLE IF NOT EXISTS {db}.raw_messages
(
    exchange    LowCardinality(String),
    symbol      LowCardinality(String),
    channel     LowCardinality(String),
    msg_type    LowCardinality(String),

    recv_ns     Int64  CODEC(DoubleDelta, ZSTD(3)),
    exch_ms     Int64  CODEC(DoubleDelta, ZSTD(3)),

    seq         Int64  CODEC(DoubleDelta, ZSTD(3)),
    prev_seq    Int64  CODEC(DoubleDelta, ZSTD(3)),
    aux_seq     Int64  CODEC(DoubleDelta, ZSTD(3)),

    msg_hash    UInt64 CODEC(ZSTD(3)),
    payload     String CODEC(ZSTD(3)),

    INDEX idx_recv_ns recv_ns TYPE minmax GRANULARITY 4
)
ENGINE = ReplacingMergeTree
PARTITION BY toDate(toDateTime(intDiv(recv_ns, 1000000000)))
ORDER BY (exchange, symbol, channel, seq, msg_hash){_ttl(retention)}
SETTINGS {_DEDUP_SETTINGS}
""".strip()

    book_snapshots = f"""
CREATE TABLE IF NOT EXISTS {db}.book_snapshots
(
    exchange            LowCardinality(String),
    symbol              LowCardinality(String),
    update_type         LowCardinality(String),

    recv_ns             Int64  CODEC(DoubleDelta, ZSTD(3)),
    exch_ms             Int64  CODEC(DoubleDelta, ZSTD(3)),
    seq                 Int64  CODEC(DoubleDelta, ZSTD(3)),
    prev_seq            Int64  CODEC(DoubleDelta, ZSTD(3)),
    src_hash            UInt64 CODEC(ZSTD(3)),

    bid_px              Array(Decimal64(8)) CODEC(ZSTD(3)),
    bid_sz              Array(Decimal64(8)) CODEC(ZSTD(3)),
    ask_px              Array(Decimal64(8)) CODEC(ZSTD(3)),
    ask_sz              Array(Decimal64(8)) CODEC(ZSTD(3)),

    depth               UInt16,
    book_bid_levels     UInt32 CODEC(ZSTD(3)),
    book_ask_levels     UInt32 CODEC(ZSTD(3)),

    checksum_state      LowCardinality(String),
    checksum_expected   Int64  CODEC(ZSTD(3)),

    INDEX idx_recv_ns recv_ns TYPE minmax GRANULARITY 4
)
ENGINE = ReplacingMergeTree
PARTITION BY toDate(toDateTime(intDiv(recv_ns, 1000000000)))
ORDER BY (exchange, symbol, seq, src_hash){_ttl(retention)}
SETTINGS {_DEDUP_SETTINGS}
""".strip()

    # Append-only observations about the feeds themselves: connects, gaps,
    # checksum mismatches, stale feeds. Evening 2 leans on this table; it is
    # created now so disconnects tonight are recorded rather than lost.
    feed_events = f"""
CREATE TABLE IF NOT EXISTS {db}.feed_events
(
    exchange        LowCardinality(String),
    symbol          LowCardinality(String),
    event           LowCardinality(String),

    recv_ns         Int64  CODEC(DoubleDelta, ZSTD(3)),
    seq             Int64  CODEC(DoubleDelta, ZSTD(3)),
    prev_seq        Int64  CODEC(DoubleDelta, ZSTD(3)),
    expected_seq    Int64  CODEC(DoubleDelta, ZSTD(3)),

    session_id      String CODEC(ZSTD(3)),
    detail          String CODEC(ZSTD(3)),

    -- A gap has a start and an end, not just a moment. Zero means the event
    -- is not a gap.
    gap_start_ns    Int64  DEFAULT 0 CODEC(DoubleDelta, ZSTD(3)),
    gap_end_ns      Int64  DEFAULT 0 CODEC(DoubleDelta, ZSTD(3)),
    gap_ms          Int64  DEFAULT 0 CODEC(ZSTD(3))
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(intDiv(recv_ns, 1000000000)))
ORDER BY (exchange, symbol, recv_ns, event){_ttl(retention)}
SETTINGS index_granularity = 8192
""".strip()

    # Public trade prints. The book says what was offered; this says what was
    # actually done, which is what the evening 4 fill rule needs: a resting
    # order is only filled by trades printing through its price. `side` is the
    # aggressor's side, so a resting bid is consumed by rows with side='sell'.
    trades = f"""
CREATE TABLE IF NOT EXISTS {db}.trades
(
    exchange    LowCardinality(String),
    symbol      LowCardinality(String),

    recv_ns     Int64  CODEC(DoubleDelta, ZSTD(3)),
    exch_ms     Int64  CODEC(DoubleDelta, ZSTD(3)),

    trade_id    String CODEC(ZSTD(3)),
    side        LowCardinality(String),
    price       Decimal64(8) CODEC(ZSTD(3)),
    size        Decimal64(8) CODEC(ZSTD(3)),

    msg_hash    UInt64 CODEC(ZSTD(3)),

    INDEX idx_recv_ns recv_ns TYPE minmax GRANULARITY 4
)
ENGINE = ReplacingMergeTree
PARTITION BY toDate(toDateTime(intDiv(recv_ns, 1000000000)))
ORDER BY (exchange, symbol, exch_ms, trade_id){_ttl(retention)}
SETTINGS {_DEDUP_SETTINGS}
""".strip()

    # Continuous comparison of the reconstruction against the venue's own
    # snapshot channel, aggregated per window so the table stays small. One
    # row per feed per summary interval; individual mismatches also go to
    # feed_events.
    snapshot_checks = f"""
CREATE TABLE IF NOT EXISTS {db}.snapshot_checks
(
    exchange              LowCardinality(String),
    symbol                LowCardinality(String),
    snapshot_channel      LowCardinality(String),
    session_id            String CODEC(ZSTD(3)),

    window_start_ns       Int64 CODEC(DoubleDelta, ZSTD(3)),
    window_end_ns         Int64 CODEC(DoubleDelta, ZSTD(3)),
    depth                 UInt16,

    -- Exact: the snapshot's sequence matched a reconstructed state, so the
    -- two describe the same instant and a difference is a real defect.
    exact_checks          UInt32 CODEC(ZSTD(3)),
    exact_matches         UInt32 CODEC(ZSTD(3)),

    -- Approximate: the channels never emit on the same sequence, so the
    -- nearest preceding state is used and a size difference may just be the
    -- book moving in between.
    approx_checks         UInt32 CODEC(ZSTD(3)),
    approx_price_matches  UInt32 CODEC(ZSTD(3)),
    approx_full_matches   UInt32 CODEC(ZSTD(3)),

    snapshots_unmatched   UInt32 CODEC(ZSTD(3))
)
ENGINE = MergeTree
PARTITION BY toDate(toDateTime(intDiv(window_start_ns, 1000000000)))
ORDER BY (exchange, symbol, window_start_ns){_ttl(retention, "window_start_ns")}
SETTINGS index_granularity = 8192
""".strip()

    # Columns added after the first deployment. ClickHouse ignores these when
    # the column is already present.
    migrations = [
        f"ALTER TABLE {db}.feed_events ADD COLUMN IF NOT EXISTS "
        f"gap_start_ns Int64 DEFAULT 0 CODEC(DoubleDelta, ZSTD(3))",
        f"ALTER TABLE {db}.feed_events ADD COLUMN IF NOT EXISTS "
        f"gap_end_ns Int64 DEFAULT 0 CODEC(DoubleDelta, ZSTD(3))",
        f"ALTER TABLE {db}.feed_events ADD COLUMN IF NOT EXISTS "
        f"gap_ms Int64 DEFAULT 0 CODEC(ZSTD(3))",
    ]

    return [
        f"CREATE DATABASE IF NOT EXISTS {db}",
        raw_messages,
        book_snapshots,
        feed_events,
        snapshot_checks,
        trades,
        *migrations,
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description="Create or print the schema.")
    parser.add_argument("--print", action="store_true", help="print SQL, do not apply")
    args = parser.parse_args()

    cfg = load_config()
    sql = statements(cfg)
    if args.print:
        print(";\n\n".join(sql) + ";")
        return

    from .ch import connect

    # Connect without selecting a database: the first statement creates it.
    client = connect(cfg, database=None)
    for statement in sql:
        client.command(statement)
    print(f"schema applied to database '{cfg.clickhouse.database}'")
    for row in client.query(
        "SELECT name FROM system.tables WHERE database = %(db)s ORDER BY name",
        parameters={"db": cfg.clickhouse.database},
    ).result_rows:
        print(f"  {row[0]}")


if __name__ == "__main__":
    main()

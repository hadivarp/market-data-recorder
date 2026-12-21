"""Replay spooled batches into ClickHouse.

The recorder spools a batch to disk when the database is unreachable, and
replays it after its next successful insert. That self-heals only while a
recorder is running. If the process dies while the spool is full - which is
exactly what happened on 2026-12-20, when Docker Desktop's Resource Saver
stopped the engine and the recorder stopped 39 minutes later - the data sits
on disk until something drains it.

This is that something. It is safe to run at any time, including while the
recorder is running: every batch carries the deduplication token it was
written with, so a batch that was somehow already inserted is rejected rather
than duplicated.

    python scripts/replay_spool.py            # drain everything
    python scripts/replay_spool.py --dry-run  # just report what is waiting
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mdr.ch import _revive, connect  # noqa: E402
from mdr.config import load_config  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay spooled batches.")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--spool-dir", default=None)
    args = parser.parse_args()

    cfg = load_config()
    spool = Path(args.spool_dir or cfg.writer.spool_dir).expanduser()
    files = sorted(spool.glob("*.json"))
    if not files:
        print(f"{spool}: nothing to replay")
        return

    by_table: Counter[str] = Counter()
    rows_by_table: Counter[str] = Counter()
    for path in files:
        table = path.name.split("-")[0]
        by_table[table] += 1

    print(f"{spool}: {len(files)} batches waiting")
    for table, count in sorted(by_table.items()):
        print(f"  {table:<16} {count} batches")
    if args.dry_run:
        return

    client = connect(cfg)
    database = cfg.clickhouse.database
    replayed = failed = 0

    for index, path in enumerate(files, 1):
        try:
            payload = json.loads(path.read_text())
            rows = _revive(payload["table"], payload["columns"], payload["rows"])
        except Exception as exc:
            print(f"  [{index}/{len(files)}] {path.name}: unreadable ({exc}), left in place")
            failed += 1
            continue
        try:
            client.insert(
                table=payload["table"],
                data=rows,
                column_names=payload["columns"],
                database=database,
                settings={"insert_deduplication_token": payload["token"]},
            )
        except Exception as exc:
            print(f"  [{index}/{len(files)}] {path.name}: insert failed ({exc})")
            failed += 1
            continue
        rows_by_table[payload["table"]] += len(rows)
        replayed += 1
        path.unlink()
        if index % 25 == 0 or index == len(files):
            print(f"  [{index}/{len(files)}] replayed")

    print()
    print(f"replayed {replayed} batches, {failed} failed")
    for table, count in sorted(rows_by_table.items()):
        print(f"  {table:<16} {count} rows")


if __name__ == "__main__":
    main()

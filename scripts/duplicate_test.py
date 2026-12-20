"""Measure what actually produces duplicate rows, and what removes them.

ReplacingMergeTree deduplicates at merge time, not at insert time. That makes
it a backstop rather than a guarantee: until a merge runs, a plain count() can
exceed count() FINAL. This script measures the gap instead of assuming it.

Two different things are tested, because they are not the same risk:

1. **A reconnect.** Intuitively this should re-deliver messages and create
   duplicates. Measured separately by running the recorder with
   --chaos-reconnect; see the README.

2. **An insert retried after an ambiguous failure.** This is where duplicates
   really come from: the batch reached ClickHouse, the acknowledgement did
   not, and the writer sends it again. Reproduced here directly.

For each, the numbers reported are: rows before, rows after, duplicates
visible without FINAL, duplicates visible with FINAL, and what is left once a
merge has run.

    python scripts/duplicate_test.py
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mdr.ch import connect, dedup_token  # noqa: E402
from mdr.config import load_config  # noqa: E402
from mdr.recorder import RAW_COLUMNS  # noqa: E402

TABLE = "raw_messages"


def counts(client, db: str) -> tuple[int, int]:
    plain = client.query(f"SELECT count() FROM {db}.{TABLE}").result_rows[0][0]
    final = client.query(f"SELECT count() FROM {db}.{TABLE} FINAL").result_rows[0][0]
    return plain, final


def row(label: str, plain: int, final: int) -> str:
    return f"| {label} | {plain} | {final} | {plain - final} |"


def main() -> None:
    parser = argparse.ArgumentParser(description="Measure duplicate behaviour.")
    parser.add_argument("--rows", type=int, default=500, help="rows to replay")
    args = parser.parse_args()

    cfg = load_config()
    client = connect(cfg)
    db = cfg.clickhouse.database

    columns = ", ".join(RAW_COLUMNS)
    sample = client.query(
        f"SELECT {columns} FROM {db}.{TABLE} ORDER BY recv_ns DESC LIMIT {args.rows}"
    ).result_rows
    if not sample:
        print("no rows recorded yet; run the recorder first")
        return
    batch = [list(r) for r in sample]
    hash_index = RAW_COLUMNS.index("msg_hash")
    original_token = dedup_token(TABLE, batch, hash_index)

    lines = [
        "| stage | count() | count() FINAL | duplicates visible |",
        "| --- | --- | --- | --- |",
    ]

    plain0, final0 = counts(client, db)
    lines.append(row("before", plain0, final0))

    # The sampled rows were originally written inside differently grouped
    # batches, so this token has never been seen. Send it once to establish
    # it, exactly as the writer would.
    token = f"{original_token}-dup-test-{time.time_ns()}"
    client.insert(
        table=TABLE, data=batch, column_names=RAW_COLUMNS, database=db,
        settings={"insert_deduplication_token": token},
    )
    plain1, final1 = counts(client, db)
    lines.append(row(f"first insert of {len(batch)} rows (token T)", plain1, final1))

    # 1. The real test: the same batch under the SAME token. This is a retry
    #    after an ambiguous failure, where the rows reached ClickHouse but the
    #    acknowledgement did not. It must not land twice.
    client.insert(
        table=TABLE, data=batch, column_names=RAW_COLUMNS, database=db,
        settings={"insert_deduplication_token": token},
    )
    plain2, final2 = counts(client, db)
    lines.append(row("retry of the same batch, SAME token T", plain2, final2))

    # 2. The same rows under a different token: what a retry would do with no
    #    deduplication at all, which is what the token is buying.
    client.insert(
        table=TABLE, data=batch, column_names=RAW_COLUMNS, database=db,
        settings={"insert_deduplication_token": f"{token}-different"},
    )
    plain3, final3 = counts(client, db)
    lines.append(row("same rows again, DIFFERENT token", plain3, final3))

    # 3. Force the merge that ReplacingMergeTree would eventually do anyway.
    client.command(f"OPTIMIZE TABLE {db}.{TABLE} FINAL")
    plain4, final4 = counts(client, db)
    lines.append(row("after OPTIMIZE TABLE ... FINAL", plain4, final4))

    print("\n".join(lines))
    print()
    print(f"dedup token blocked the retry:        "
          f"{'YES' if plain2 == plain1 else f'NO - {plain2 - plain1} duplicate rows landed'}")
    print(f"without the token, the retry landed:  {plain3 - plain2} duplicate rows")
    print(f"FINAL hid duplicates before any merge:"
          f" {'YES' if final3 == final0 else f'NO - {final3 - final0} leaked through'}")
    print(f"merge removed them from storage:      "
          f"{'YES' if plain4 == final4 == final0 else f'NO - plain={plain4}, final={final4}'}")


if __name__ == "__main__":
    main()

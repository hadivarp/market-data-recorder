"""Prove the replay is deterministic, and check it against the live book.

Two separate claims, which are easy to confuse:

1. **Determinism.** Replaying the same window twice produces byte-identical
   output. This is checked by replaying twice from two independent database
   reads and comparing a digest of every single book state, not just a final
   hash - a final hash alone would not say *where* two runs diverged.

2. **Fidelity.** The replayed states match what the live recorder wrote into
   book_snapshots at the time. This is the stronger and more interesting
   claim: it says the offline rebuild agrees with the online one.

Determinism without fidelity would mean reliably reproducing the wrong book.

    python scripts/replay_verify.py --start '...' --end '...' --exchange okx
"""

from __future__ import annotations

import argparse
import sys
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mdr.ch import connect  # noqa: E402
from mdr.config import load_config  # noqa: E402
from mdr.replay import Replayer, fetch_rows, to_ns, window_digest  # noqa: E402


def replay_once(cfg, exchange, symbol, start_ns, end_ns, depth):
    """Fetch and replay from scratch. A fresh client each time, deliberately:
    reusing one would hide a query that is only deterministic by luck."""
    client = connect(cfg)
    rows, anchor_ns = fetch_rows(cfg, exchange, symbol, start_ns, end_ns, client=client)
    replayer = Replayer(exchange, symbol, depth=depth)
    states = list(replayer.run(rows))
    return rows, states, replayer, anchor_ns


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify replay determinism and fidelity.")
    parser.add_argument("--exchange", default="okx")
    parser.add_argument("--symbol", default=None)
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--depth", type=int, default=None)
    args = parser.parse_args()

    cfg = load_config()
    symbol = args.symbol or ("BTC-USDT-SWAP" if args.exchange == "okx" else "BTCUSDT")
    depth = args.depth or cfg.recorder.depth
    start_ns, end_ns = to_ns(args.start), to_ns(args.end)

    print(f"{args.exchange}:{symbol}  {args.start} -> {args.end} UTC  depth {depth}")

    # ---------------------------------------------------------- determinism
    rows_a, states_a, rep_a, anchor = replay_once(
        cfg, args.exchange, symbol, start_ns, end_ns, depth)
    rows_b, states_b, rep_b, _ = replay_once(
        cfg, args.exchange, symbol, start_ns, end_ns, depth)

    digest_a, count_a = window_digest(states_a)
    digest_b, count_b = window_digest(states_b)

    print(f"\nmessages read        {len(rows_a)} / {len(rows_b)}")
    print(f"anchored             {(start_ns - anchor) / 1e9:.0f}s before the window")
    print(f"book states rebuilt  {count_a} / {count_b}")
    print(f"window digest run 1  {digest_a}")
    print(f"window digest run 2  {digest_b}")

    identical = digest_a == digest_b and count_a == count_b
    first_divergence = None
    if count_a == count_b:
        for i, (x, y) in enumerate(zip(states_a, states_b)):
            if x.canonical() != y.canonical():
                first_divergence = i
                identical = False
                break
    else:
        identical = False

    print(f"\nDETERMINISM: {'IDENTICAL' if identical else 'DIVERGED'}")
    if first_divergence is not None:
        print(f"  first difference at state {first_divergence}")
        print(f"    run 1: {states_a[first_divergence].canonical()[:160]!r}")
        print(f"    run 2: {states_b[first_divergence].canonical()[:160]!r}")

    s = rep_a.stats
    print(f"  snapshots applied  {s.snapshots}")
    print(f"  updates applied    {s.updates_applied}")
    print(f"  updates skipped    {s.updates_skipped}")
    print(f"  sequence gaps      {s.sequence_gaps} (book discarded, never bridged)")

    # ------------------------------------------------------------- fidelity
    client = connect(cfg)
    db = cfg.clickhouse.database
    live = client.query(
        f"SELECT seq, bid_px, bid_sz, ask_px, ask_sz FROM {db}.book_snapshots FINAL "
        f"WHERE exchange = %(exchange)s AND symbol = %(symbol)s "
        f"AND recv_ns >= %(start_ns)s AND recv_ns <= %(end_ns)s",
        parameters={"exchange": args.exchange, "symbol": symbol,
                    "start_ns": start_ns, "end_ns": end_ns},
    ).result_rows
    live_by_seq = {int(r[0]): r[1:] for r in live}

    in_window = [st for st in states_a if start_ns <= st.recv_ns <= end_ns]
    compared = matched = 0
    price_only = 0
    missing_live = 0
    mismatches: list[str] = []

    for state in in_window:
        stored = live_by_seq.pop(state.seq, None)
        if stored is None:
            missing_live += 1
            continue
        compared += 1
        bid_px, bid_sz, ask_px, ask_sz = stored
        replay_sides = (
            [Decimal(v) for v in state.bid_px], [Decimal(v) for v in state.bid_sz],
            [Decimal(v) for v in state.ask_px], [Decimal(v) for v in state.ask_sz],
        )
        live_sides = (
            [Decimal(v) for v in bid_px], [Decimal(v) for v in bid_sz],
            [Decimal(v) for v in ask_px], [Decimal(v) for v in ask_sz],
        )
        if replay_sides == live_sides:
            matched += 1
        else:
            if replay_sides[0] == live_sides[0] and replay_sides[2] == live_sides[2]:
                price_only += 1
            if len(mismatches) < 5:
                mismatches.append(
                    f"seq={state.seq}\n"
                    f"      replay bid {state.bid_px[:3]} {state.bid_sz[:3]}\n"
                    f"      live   bid {[str(v) for v in bid_px[:3]]} "
                    f"{[str(v) for v in bid_sz[:3]]}"
                )

    print(f"\nFIDELITY vs the live book_snapshots table")
    print(f"  replayed states inside the window   {len(in_window)}")
    print(f"  live rows inside the window         {len(live)}")
    print(f"  compared on matching seq            {compared}")
    if compared:
        print(f"  identical (all {depth} levels, both sides)  "
              f"{matched}/{compared} ({matched / compared * 100:.4f}%)")
        if matched != compared:
            print(f"    of the rest, prices agreed        {price_only}")
    print(f"  replayed but absent from the table  {missing_live}")
    print(f"  in the table but not replayed       {len(live_by_seq)}")
    for example in mismatches:
        print(f"    {example}")


if __name__ == "__main__":
    main()

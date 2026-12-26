"""Evening 4: run the passive strategy over recorded data and report honestly.

The discipline the report depends on is the split. Parameters are chosen on an
earlier window and the chosen set is then run once on a later window that had
no influence on the choice. The later window's number is the result; the
earlier window's number is only how the parameters were picked.

    python scripts/backtest.py --exchange bybit \\
        --start '2026-12-26 06:00:00' --end '2026-12-26 10:00:00' \\
        --out reports/evening4.md

Fee rates are the published base-tier rates, passed in explicitly rather than
guessed at: see the README for the source and the date they were read.
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from mdr.ch import connect  # noqa: E402
from mdr.config import load_config  # noqa: E402
from mdr.replay import to_ns  # noqa: E402
from mdr.strategy import (  # noqa: E402
    BookEvent, Costs, Params, Result, TradeEvent, precompute_imbalance, run_window,
)

# Published base-tier (VIP 0 / regular Lv1) perpetual fees, in basis points.
# Read 2026-12-26; the README carries the source URLs.
FEES = {
    "okx": Costs(maker_bps=Decimal("2.0"), taker_bps=Decimal("5.0")),
    "bybit": Costs(maker_bps=Decimal("2.0"), taker_bps=Decimal("5.5")),
}

# One OKX BTC-USDT-SWAP contract is 0.01 BTC; Bybit quotes size in BTC
# directly. Both are traded here in the same 0.01 BTC clip so the two venues'
# PnL figures mean the same thing.
CONTRACT_SIZE = {"okx": Decimal("0.01"), "bybit": Decimal("1")}
ORDER_QTY = {"okx": Decimal("1"), "bybit": Decimal("0.01")}

DEFAULT_SYMBOL = {"okx": "BTC-USDT-SWAP", "bybit": "BTCUSDT"}

# The parameter grid searched on the earlier window.
GRID_DEPTHS = (1, 3, 5)
GRID_THRESHOLDS = (0.2, 0.3, 0.4, 0.5)
GRID_HOLDS = (1.0, 3.0, 10.0)
GRID_MAX_REST = (2.0, 5.0, 15.0)
# Whether an order is pulled when the touch moves past it. Searched rather
# than assumed, because it is the single biggest influence on the fill rate
# and it would otherwise be impossible to tell a finding from a house rule.
GRID_REQUOTE = (True, False)

# Latencies the chosen parameters are evaluated at, in seconds.
LATENCIES = (0.0, 0.050, 0.200)

# Parameters are chosen at this latency, once, so that the choice is not made
# three times over and then reported as three independent results.
SELECTION_LATENCY = 0.050

MAX_DEPTH = max(GRID_DEPTHS)

# Below either of these the report says plainly that the sample is small.
MIN_COMFORTABLE_HOURS = 6.0
MIN_COMFORTABLE_TRADES = 30


def load_events(cfg, exchange: str, symbol: str, start_ns: int, end_ns: int, client):
    """Read the book and the trade tape for one window, merged in time order.

    Trades sort before book updates at the same nanosecond. A trade is the
    cause of the book update that follows it, so processing the book first
    would let the touch move away and cancel an order on the very event that
    should have filled it.
    """
    db = cfg.clickhouse.database
    params = {
        "exchange": exchange, "symbol": symbol,
        "start_ns": start_ns, "end_ns": end_ns, "depth": MAX_DEPTH,
    }

    book_rows = client.query(
        f"SELECT recv_ns, "
        f"arraySlice(bid_px, 1, %(depth)s), arraySlice(bid_sz, 1, %(depth)s), "
        f"arraySlice(ask_px, 1, %(depth)s), arraySlice(ask_sz, 1, %(depth)s) "
        f"FROM {db}.book_snapshots FINAL "
        f"WHERE exchange = %(exchange)s AND symbol = %(symbol)s "
        f"AND recv_ns >= %(start_ns)s AND recv_ns < %(end_ns)s "
        f"ORDER BY recv_ns, seq",
        parameters=params,
    ).result_rows

    trade_rows = client.query(
        f"SELECT recv_ns, side, price, size "
        f"FROM {db}.trades FINAL "
        f"WHERE exchange = %(exchange)s AND symbol = %(symbol)s "
        f"AND recv_ns >= %(start_ns)s AND recv_ns < %(end_ns)s "
        f"ORDER BY recv_ns, trade_id",
        parameters=params,
    ).result_rows

    events: list[tuple[int, int, str, object]] = []
    for recv_ns, bid_px, bid_sz, ask_px, ask_sz in book_rows:
        book = precompute_imbalance(
            BookEvent(
                ts_ns=int(recv_ns),
                bid_px=list(bid_px), bid_sz=list(bid_sz),
                ask_px=list(ask_px), ask_sz=list(ask_sz),
            ),
            MAX_DEPTH,
        )
        events.append((int(recv_ns), 1, "book", book))
    for recv_ns, side, price, size in trade_rows:
        events.append((int(recv_ns), 0, "trade", TradeEvent(
            ts_ns=int(recv_ns), side=str(side), price=price, size=size,
        )))

    events.sort(key=lambda e: (e[0], e[1]))
    return [(ts, kind, payload) for ts, _, kind, payload in events], \
        len(book_rows), len(trade_rows)


def search(
    events, exchange: str, latency_s: float, min_trades: int
) -> tuple[Params, list[tuple], tuple]:
    """Grid search on the earlier window.

    Returns the chosen parameters, the whole sorted table, and the
    unconstrained winner.

    A set that never trades scores exactly zero, which beats every set that
    traded and lost. Left alone, the search therefore answers "do not trade"
    whenever the strategy is unprofitable, and the later window then confirms
    a strategy that was never run. So eligibility requires a minimum number of
    round trips, and the unconstrained winner is reported alongside: if it is
    the no-trade set, that is the more interesting of the two answers.
    """
    costs = FEES[exchange]
    qty, contract = ORDER_QTY[exchange], CONTRACT_SIZE[exchange]
    rows = []
    for depth in GRID_DEPTHS:
        for threshold in GRID_THRESHOLDS:
            for hold_s in GRID_HOLDS:
                for max_rest_s in GRID_MAX_REST:
                    for requote in GRID_REQUOTE:
                        params = Params(
                            depth=depth, threshold=threshold, hold_s=hold_s,
                            max_rest_s=max_rest_s, latency_s=latency_s,
                            cancel_on_touch_move=requote,
                        )
                        result = run_window(events, params, costs, qty, contract)
                        rows.append((params, result))
    rows.sort(key=lambda r: (-r[1].net_pnl, -len(r[1].trades)))
    unconstrained = rows[0]
    eligible = [r for r in rows if len(r[1].trades) >= min_trades]
    if not eligible:
        raise SystemExit(
            f"no parameter set made at least {min_trades} round trips on the "
            f"earlier window (the most any set made was "
            f"{max(len(r[1].trades) for r in rows)}). Either the window is too "
            f"short or the fill rule admits too little; do not pick a winner "
            f"from sets that barely traded."
        )
    return eligible[0][0], rows, unconstrained


def evaluate(events, exchange: str, chosen: Params) -> dict:
    """Run the chosen parameters on the later window, costed and not."""
    costs = FEES[exchange]
    qty, contract = ORDER_QTY[exchange], CONTRACT_SIZE[exchange]
    out: dict[str, Result] = {}
    for latency in LATENCIES:
        params = Params(
            depth=chosen.depth, threshold=chosen.threshold, hold_s=chosen.hold_s,
            max_rest_s=chosen.max_rest_s, latency_s=latency,
            cancel_on_touch_move=chosen.cancel_on_touch_move,
        )
        out[f"costed_{int(latency * 1000)}ms"] = run_window(
            events, params, costs, qty, contract
        )
    out["baseline"] = run_window(
        events,
        Params(
            depth=chosen.depth, threshold=chosen.threshold, hold_s=chosen.hold_s,
            max_rest_s=chosen.max_rest_s, latency_s=0.0,
            cancel_on_touch_move=chosen.cancel_on_touch_move,
        ),
        Costs.zero(), qty, contract, instant=True,
    )
    return out


def md_table(columns: list[str], rows: list[tuple]) -> str:
    head = "| " + " | ".join(columns) + " |"
    rule = "| " + " | ".join("---" for _ in columns) + " |"
    body = ["| " + " | ".join(str(v) for v in r) + " |" for r in rows]
    return "\n".join([head, rule, *body])


def q(value: Decimal, places: str = "0.0001") -> str:
    return str(Decimal(value).quantize(Decimal(places)))


def survival(costed: Decimal, baseline: Decimal) -> str:
    """What share of the zero-cost profit is left after costs.

    Only meaningful when the baseline made money. When the baseline loses, the
    ratio is arithmetic without meaning, so it is not printed as a percentage.
    """
    if baseline == 0:
        return "n/a (baseline flat)"
    if baseline < 0:
        return "n/a (baseline lost money)"
    return f"{costed / baseline * 100:.1f}%"


def describe(result: Result) -> dict:
    return {
        "trades": len(result.trades),
        "signals": result.signals,
        "orders": result.orders_placed,
        "filled": result.orders_filled,
        "fill_rate": f"{result.fill_rate * 100:.1f}%",
        "gross": q(result.gross_pnl),
        "fees": q(result.fees_paid),
        "net": q(result.net_pnl),
        "wins": result.wins,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Backtest the evening 4 strategy.")
    parser.add_argument("--exchange", default="bybit", choices=sorted(FEES))
    parser.add_argument("--symbol", default=None)
    parser.add_argument("--start", required=True, help="UTC 'YYYY-MM-DD HH:MM:SS'")
    parser.add_argument("--end", required=True, help="UTC 'YYYY-MM-DD HH:MM:SS'")
    parser.add_argument(
        "--split", type=float, default=0.6,
        help="fraction of the window used to choose parameters (default 0.6)",
    )
    parser.add_argument(
        "--min-trades", type=int, default=20,
        help="round trips a parameter set must make on the earlier window to "
             "be eligible (default 20)",
    )
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()

    symbol = args.symbol or DEFAULT_SYMBOL[args.exchange]
    start_ns, end_ns = to_ns(args.start), to_ns(args.end)
    split_ns = start_ns + int((end_ns - start_ns) * args.split)

    cfg = load_config()
    client = connect(cfg)

    began = time.monotonic()
    earlier, e_books, e_trades = load_events(
        cfg, args.exchange, symbol, start_ns, split_ns, client
    )
    later, l_books, l_trades = load_events(
        cfg, args.exchange, symbol, split_ns, end_ns, client
    )
    loaded = time.monotonic() - began
    if not earlier or not later:
        raise SystemExit(
            f"not enough data: earlier={len(earlier)} events, later={len(later)} events"
        )

    earlier_hours = (split_ns - start_ns) / 1e9 / 3600
    later_hours = (end_ns - split_ns) / 1e9 / 3600

    chosen, grid, unconstrained = search(
        earlier, args.exchange, SELECTION_LATENCY, args.min_trades
    )
    results = evaluate(later, args.exchange, chosen)

    costs = FEES[args.exchange]
    split_at = datetime.fromtimestamp(split_ns / 1e9, timezone.utc)
    out: list[str] = [
        f"Generated {datetime.now(timezone.utc).isoformat(timespec='seconds')}",
        "",
        f"# Evening 4: {args.exchange} {symbol}",
        "",
        "### The split",
        "",
        "Parameters were chosen on the earlier window and the chosen set was "
        "then run once on the later window. The later window did not "
        "influence the choice, so its number is the result and the earlier "
        "window's is not.",
        "",
        md_table(
            ["window", "from (UTC)", "to (UTC)", "length", "book events",
             "trade prints"],
            [
                ("earlier (chooses)", args.start, f"{split_at:%Y-%m-%d %H:%M:%S}",
                 f"{earlier_hours:.2f} h", e_books, e_trades),
                ("later (judges)", f"{split_at:%Y-%m-%d %H:%M:%S}", args.end,
                 f"{later_hours:.2f} h", l_books, l_trades),
                ("total", args.start, args.end,
                 f"{earlier_hours + later_hours:.2f} h",
                 e_books + l_books, e_trades + l_trades),
            ],
        ),
        "",
        "### The cost model",
        "",
        md_table(
            ["item", "value"],
            [
                ("maker fee", f"{costs.maker_bps} bps of notional"),
                ("taker fee", f"{costs.taker_bps} bps of notional"),
                ("order size", f"{ORDER_QTY[args.exchange]} "
                               f"(x {CONTRACT_SIZE[args.exchange]} BTC per unit)"),
                ("entry", "passive limit at the touch, maker fee"),
                ("exit", "market order at the opposite touch, taker fee"),
                ("fill rule", "trades must print through our price, after the "
                              "queue ahead at entry is used up"),
                ("cancel", f"after {chosen.max_rest_s}s resting"
                           + (", or when the touch moves past our price"
                              if chosen.cancel_on_touch_move else
                              " (the order is left in place when the touch moves)")),
                ("parameters chosen at", f"{int(SELECTION_LATENCY * 1000)} ms latency"),
            ],
        ),
        "",
        "### Parameters chosen on the earlier window",
        "",
        md_table(
            ["parameter", "chosen", "searched"],
            [
                ("imbalance depth", chosen.depth, ", ".join(map(str, GRID_DEPTHS))),
                ("threshold", chosen.threshold,
                 ", ".join(map(str, GRID_THRESHOLDS))),
                ("hold seconds", chosen.hold_s, ", ".join(map(str, GRID_HOLDS))),
                ("max rest seconds", chosen.max_rest_s,
                 ", ".join(map(str, GRID_MAX_REST))),
                ("pull order when touch moves", chosen.cancel_on_touch_move,
                 "true, false"),
            ],
        ),
        "",
        f"The grid held {len(grid)} parameter sets, of which "
        f"{sum(1 for r in grid if len(r[1].trades) >= args.min_trades)} made at "
        f"least {args.min_trades} round trips on the earlier window and were "
        f"eligible. The eligible winner netted "
        f"{q([r for r in grid if len(r[1].trades) >= args.min_trades][0][1].net_pnl)} "
        f"over {len([r for r in grid if len(r[1].trades) >= args.min_trades][0][1].trades)} "
        f"round trips; the worst set in the grid netted {q(grid[-1][1].net_pnl)}.",
        "",
        f"Ignoring the eligibility rule, the best set in the whole grid netted "
        f"{q(unconstrained[1].net_pnl)} over {len(unconstrained[1].trades)} round "
        f"trips (depth {unconstrained[0].depth}, threshold "
        f"{unconstrained[0].threshold}, hold {unconstrained[0].hold_s}s). "
        + ("That set trades so rarely that it is really the no-trade answer: "
           "when every parameter set loses money, the highest score belongs to "
           "whichever one stays out of the market. That is a finding about the "
           "strategy, not a parameter choice, which is why the eligibility rule "
           "exists."
           if len(unconstrained[1].trades) < args.min_trades else
           "That set is also eligible, so the eligibility rule changed nothing."),
        "",
        "A grid searched this way will always find something that worked on "
        "the window it was searched over, which is exactly why the number that "
        "counts comes from the later window.",
        "",
        "### Result on the later window",
        "",
        "PnL is in USDT for one clip of 0.01 BTC per trade, round trip.",
        "",
    ]

    # Said in the report rather than left for the reader to work out from the
    # window length, because a thin sample is the first thing that should be
    # known about a result and the easiest thing to skip past.
    judged = max(
        (len(results[f"costed_{int(l * 1000)}ms"].trades) for l in LATENCIES),
        default=0,
    )
    cautions = []
    if later_hours < MIN_COMFORTABLE_HOURS:
        cautions.append(
            f"the later window is only {later_hours:.2f} hours long"
        )
    if judged < MIN_COMFORTABLE_TRADES:
        cautions.append(
            f"the costed run makes at most {judged} round trips in it"
        )
    if cautions:
        out += [
            f"**Small sample: {' and '.join(cautions)}.** A handful of round "
            f"trips over a few hours of one session is an indication, not an "
            f"estimate. The spread between the latencies in particular is "
            f"within what this few fills can produce by chance, and a single "
            f"trade either way moves the totals. Treat the direction of the "
            f"result as the finding and the magnitude as provisional; a "
            f"continuously recorded week would be needed to say more, which "
            f"the recorder cannot produce on a laptop that sleeps.",
            "",
        ]

    rows = []
    baseline = results["baseline"]
    for key in [f"costed_{int(l * 1000)}ms" for l in LATENCIES] + ["baseline"]:
        r = results[key]
        d = describe(r)
        label = "zero-cost baseline" if key == "baseline" else \
            f"costed, {key.split('_')[1]} latency"
        rows.append((
            label, d["signals"], d["orders"], d["filled"], d["fill_rate"],
            d["trades"], d["gross"], d["fees"], d["net"],
            survival(r.net_pnl, baseline.net_pnl),
        ))
    out += [
        md_table(
            ["run", "signals", "orders", "filled", "fill rate", "round trips",
             "gross PnL", "fees", "net PnL", "share of baseline"],
            rows,
        ),
        "",
        "### Why the orders that did not fill did not fill",
        "",
    ]

    reason_rows = []
    for key in [f"costed_{int(l * 1000)}ms" for l in LATENCIES]:
        r = results[key]
        reason_rows.append((
            f"{key.split('_')[1]} latency", r.orders_placed, r.orders_filled,
            r.orders_cancelled_timeout, r.orders_cancelled_level_gone,
            r.partial_fills,
        ))
    out += [
        md_table(
            ["run", "orders", "filled", "cancelled: timed out",
             "cancelled: touch moved", "partially filled"],
            reason_rows,
        ),
        "",
        f"Loaded {len(earlier) + len(later)} events in {loaded:.1f}s; "
        f"searched {len(grid)} parameter sets.",
        "",
    ]

    text = "\n".join(out)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text)
        print(f"written to {args.out}")
    else:
        print(text)


if __name__ == "__main__":
    main()

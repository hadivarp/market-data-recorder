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
import heapq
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
    BookEvent, Costs, Params, Result, TradeEvent, merge_results,
    precompute_imbalance, run_window,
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

# --------------------------------------------------------------- confirmation
#
# Frozen 2026-12-26 from the search on 06:00-07:09 UTC that day, and evaluated
# on 06:00-07:55 (reports/evening4_bybit.md, reports/evening4_okx.md). That
# judging window was 0.77 hours, which is too short to size a loss.
#
# These are now fixed. --confirm runs exactly these, with no search of any
# kind, once, over 24 hours of continuous recording. Changing a number here
# after seeing a confirmation result would turn the confirmation into another
# search, so if they change, the date above changes with them and the run that
# used the old ones stays published as it is.
FROZEN_ON = "2026-12-26"
FROZEN_PARAMS = {
    "bybit": Params(
        depth=5, threshold=0.4, hold_s=3.0, max_rest_s=2.0,
        latency_s=SELECTION_LATENCY, cancel_on_touch_move=True,
    ),
    "okx": Params(
        depth=3, threshold=0.4, hold_s=10.0, max_rest_s=15.0,
        latency_s=SELECTION_LATENCY, cancel_on_touch_move=True,
    ),
}

# What counts as clean data for the confirmation, enforced rather than
# asserted: no gap between consecutive messages longer than this.
CONTINUOUS_MAX_GAP_S = 120.0
CONFIRM_HOURS = 24.0

# ------------------------------------------------ amendment of 2026-12-27
#
# The original rule asked for 24 *contiguous* hours. That cannot happen on
# this Mac: it sleeps and is shut down overnight, and in the days since
# recording began the longest unbroken stretch has been a few hours. A rule
# that can never be satisfied is not a strict rule, it is an abandoned one,
# and leaving it in place would have meant the frozen parameters were never
# tested at all.
#
# So the requirement is now 24 hours of clean data assembled from segments,
# each at least SEGMENT_MIN_HOURS long with no internal gap over
# CONTINUOUS_MAX_GAP_S. Gaps *between* segments are allowed and are never
# traded across: each segment is simulated by its own Simulator, so no
# position, resting order or queue estimate survives a boundary.
#
# Amended before any of the data it applies to existed. The anchor below is
# the moment the amendment was committed, rounded up to the next clean hour,
# so no already-recorded data could be chosen to suit it.
AMENDED_ON = "2026-12-27"
CONFIRM_FROM = "2026-12-27 07:00:00"   # UTC
SEGMENT_MIN_HOURS = 2.0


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


def stream_events(cfg, exchange: str, symbol: str, start_ns: int, end_ns: int,
                  client, depth: int):
    """Yield the merged event stream without holding the window in memory.

    The 1.9 hour run loaded 356,847 events at once, which was fine. Twenty-four
    hours is more than an order of magnitude beyond that, on a machine that has
    already had background work killed for memory pressure, so the confirmation
    reads in blocks and merges them as it goes. Each simulation re-reads rather
    than sharing one materialised list: four passes over the database cost
    seconds, and the alternative costs gigabytes.
    """
    db = cfg.clickhouse.database
    params = {
        "exchange": exchange, "symbol": symbol,
        "start_ns": start_ns, "end_ns": end_ns, "depth": depth,
    }

    # One connection per stream. heapq.merge advances both generators at once,
    # so both row streams are open together, and clickhouse-connect puts a
    # client's queries in one session: a second concurrent query on it fails
    # with SESSION_IS_LOCKED. A small window hid this by returning everything
    # in a single block, which closed the first stream before the second
    # opened; 24 hours of data does not.
    def books():
        book_client = connect(cfg)
        with book_client.query_row_block_stream(
            f"SELECT recv_ns, "
            f"arraySlice(bid_px, 1, %(depth)s), arraySlice(bid_sz, 1, %(depth)s), "
            f"arraySlice(ask_px, 1, %(depth)s), arraySlice(ask_sz, 1, %(depth)s) "
            f"FROM {db}.book_snapshots FINAL "
            f"WHERE exchange = %(exchange)s AND symbol = %(symbol)s "
            f"AND recv_ns >= %(start_ns)s AND recv_ns < %(end_ns)s "
            f"ORDER BY recv_ns, seq",
            parameters=params,
        ) as stream:
            for block in stream:
                for recv_ns, bid_px, bid_sz, ask_px, ask_sz in block:
                    yield (int(recv_ns), 1, "book", precompute_imbalance(
                        BookEvent(
                            ts_ns=int(recv_ns),
                            bid_px=list(bid_px), bid_sz=list(bid_sz),
                            ask_px=list(ask_px), ask_sz=list(ask_sz),
                        ), depth,
                    ))
        book_client.close()

    def trades():
        trade_client = connect(cfg)
        with trade_client.query_row_block_stream(
            f"SELECT recv_ns, side, price, size FROM {db}.trades FINAL "
            f"WHERE exchange = %(exchange)s AND symbol = %(symbol)s "
            f"AND recv_ns >= %(start_ns)s AND recv_ns < %(end_ns)s "
            f"ORDER BY recv_ns, trade_id",
            parameters=params,
        ) as stream:
            for block in stream:
                for recv_ns, side, price, size in block:
                    yield (int(recv_ns), 0, "trade", TradeEvent(
                        ts_ns=int(recv_ns), side=str(side),
                        price=price, size=size,
                    ))
        trade_client.close()

    # Trades before book updates at the same nanosecond, as in load_events.
    merged = heapq.merge(books(), trades(), key=lambda e: (e[0], e[1]))
    for ts, _, kind, payload in merged:
        yield (ts, kind, payload)


def continuity(cfg, exchange: str, symbol: str, start_ns: int, end_ns: int,
               client) -> tuple[float, int, float, float]:
    """How continuous the window actually is.

    Returns the longest gap between consecutive messages, how many exceed the
    limit, and the silence at each end.

    The leading and trailing silences are not a detail. Gaps are measured
    between rows that exist, so a window whose first twenty-two hours contain
    no rows at all has no gap in it: the first row simply compares against
    itself. Checking only the internal gaps passed a 24 hour window lying
    almost entirely inside the 85 hour outage.
    """
    db = cfg.clickhouse.database
    row = client.query(
        f"SELECT max(delta_s), countIf(delta_s > %(max_gap)s), "
        f"       min(recv_ns), max(recv_ns) FROM ("
        f"  SELECT recv_ns, (recv_ns - lagInFrame(recv_ns, 1, recv_ns) OVER "
        f"    (ORDER BY recv_ns)) / 1e9 AS delta_s "
        f"  FROM {db}.raw_messages "
        f"  WHERE exchange = %(exchange)s AND symbol = %(symbol)s "
        f"  AND recv_ns >= %(start_ns)s AND recv_ns < %(end_ns)s"
        f")",
        parameters={
            "exchange": exchange, "symbol": symbol,
            "start_ns": start_ns, "end_ns": end_ns,
            "max_gap": CONTINUOUS_MAX_GAP_S,
        },
    ).result_rows
    if not row or row[0][2] is None:
        # No rows at all: the whole window is one silence.
        span = (end_ns - start_ns) / 1e9
        return span, 1, span, span
    longest, over, first_ns, last_ns = row[0]
    lead = (int(first_ns) - start_ns) / 1e9
    trail = (end_ns - int(last_ns)) / 1e9
    return float(longest), int(over), lead, trail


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


def continuity_verdict(longest_gap: float, gaps: int, lead: float,
                       trail: float, max_gap: float = CONTINUOUS_MAX_GAP_S
                       ) -> str | None:
    """None if the window counts as continuous, otherwise why it does not.

    Separate from the query so the rule can be tested without a database. The
    edge silences matter as much as the internal gaps: a window with no rows
    in its first twenty-two hours contains no gap at all, because a gap needs
    two rows to sit between.
    """
    if gaps or longest_gap > max_gap:
        return (f"{gaps} internal gap(s) longer than {max_gap:.0f}s, the "
                f"longest {longest_gap:.1f}s")
    if lead > max_gap or trail > max_gap:
        return (f"{lead:.1f}s of silence before the first message and "
                f"{trail:.1f}s after the last")
    return None


def clean_segments(cfg, exchange: str, symbol: str, from_ns: int, client,
                   max_gap_s: float = CONTINUOUS_MAX_GAP_S
                   ) -> list[tuple[int, int, int]]:
    """Maximal runs of recording with no internal gap longer than max_gap_s.

    Returns (first_ns, last_ns, rows) per run, in time order, for everything
    recorded at or after from_ns. A new run starts wherever the step between
    consecutive messages exceeds the limit, which is found by giving every row
    a segment number equal to the count of over-long steps before it.
    """
    db = cfg.clickhouse.database
    rows = client.query(
        f"SELECT min(recv_ns), max(recv_ns), count() FROM ("
        f"  SELECT recv_ns, sum(broke) OVER ("
        f"    ORDER BY recv_ns ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"
        f"  ) AS seg FROM ("
        f"    SELECT recv_ns, if((recv_ns - lagInFrame(recv_ns, 1, recv_ns) OVER "
        f"      (ORDER BY recv_ns)) / 1e9 > %(max_gap)s, 1, 0) AS broke "
        f"    FROM {db}.raw_messages "
        f"    WHERE exchange = %(exchange)s AND symbol = %(symbol)s "
        f"    AND recv_ns >= %(from_ns)s"
        f"  )"
        f") GROUP BY seg ORDER BY min(recv_ns)",
        parameters={
            "exchange": exchange, "symbol": symbol,
            "from_ns": from_ns, "max_gap": max_gap_s,
        },
    ).result_rows
    return [(int(a), int(b), int(c)) for a, b, c in rows]


def choose_segments(
    segments: list[tuple[int, int, int]],
    need_hours: float = CONFIRM_HOURS,
    min_hours: float = SEGMENT_MIN_HOURS,
) -> tuple[list[tuple[int, int, bool]], float, list[tuple[int, int, float]]]:
    """Take qualifying segments in order until need_hours of clean time.

    Returns the chosen (start_ns, end_ns, truncated) spans, the hours they
    add up to, and the segments skipped for being too short.

    Segments are taken strictly in time order, never selected on merit: the
    whole point of a pre-registered rule is that no choice is left to be made
    once the data exists. The final segment is cut so the total is exactly
    need_hours, which keeps the evaluated length fixed rather than letting it
    depend on how long the last stretch happened to run.
    """
    chosen: list[tuple[int, int, bool]] = []
    skipped: list[tuple[int, int, float]] = []
    total = 0.0
    for first_ns, last_ns, _rows in segments:
        hours = (last_ns - first_ns) / 1e9 / 3600
        if hours < min_hours:
            skipped.append((first_ns, last_ns, hours))
            continue
        remaining = need_hours - total
        if hours >= remaining:
            cut_ns = first_ns + int(remaining * 3600 * 1e9)
            chosen.append((first_ns, cut_ns, True))
            total = need_hours
            break
        # +1ns so the exclusive end used by the queries includes the last row.
        chosen.append((first_ns, last_ns + 1, False))
        total += hours
    return chosen, total, skipped


def run_confirmation(cfg, client, exchange: str, symbol: str,
                     out: Path | None, sensitivity: bool = False) -> None:
    """Run the frozen parameters once, over 24 hours of clean data.

    There is no search here and no split, and no window to pass in: the start
    is the anchor fixed in the amendment, and the segments follow from the
    data. The parameters were chosen on 2026-12-26 and written down before
    this data existed; this only asks what they do on it.
    """
    from_ns = to_ns(CONFIRM_FROM)
    segments = clean_segments(cfg, exchange, symbol, from_ns, client)
    chosen, hours, skipped = choose_segments(segments)

    if hours < CONFIRM_HOURS - 0.01:
        qualifying = sum(
            (b - a) / 1e9 / 3600 for a, b, _ in segments
            if (b - a) / 1e9 / 3600 >= SEGMENT_MIN_HOURS
        )
        raise SystemExit(
            f"only {qualifying:.2f} hours of clean data have accumulated since "
            f"{CONFIRM_FROM} UTC, in {len(chosen)} qualifying segment(s); the "
            f"rule amended on {AMENDED_ON} requires {CONFIRM_HOURS:.0f}. "
            f"{len(skipped)} segment(s) were too short to count "
            f"(under {SEGMENT_MIN_HOURS:.0f}h). Wait for more rather than "
            f"lowering the bar."
        )

    # Belt and braces: the segments came from one query, so check each one
    # again with the independent gap check written for the original rule. If
    # the two disagree, the segment query has a bug and the run must not
    # proceed on data it has mis-described.
    for index, (seg_start, seg_end, _truncated) in enumerate(chosen, 1):
        longest_gap, gaps, _lead, _trail = continuity(
            cfg, exchange, symbol, seg_start, seg_end, client
        )
        if gaps or longest_gap > CONTINUOUS_MAX_GAP_S:
            raise SystemExit(
                f"segment {index} was selected as clean but the independent "
                f"check found {gaps} gap(s) over {CONTINUOUS_MAX_GAP_S:.0f}s, "
                f"the longest {longest_gap:.1f}s. The two checks disagree, so "
                f"the segment query is wrong; fix it rather than running on it."
            )

    # A segment with no trade prints cannot fill a resting order, so the
    # strategy would report zero round trips and a zero PnL that looked like
    # a result rather than like missing data. Found on 2026-12-22 data, where
    # the book was recorded but the trade tape had not been added yet.
    db = cfg.clickhouse.database
    for index, (seg_start, seg_end, _truncated) in enumerate(chosen, 1):
        prints = client.query(
            f"SELECT count() FROM {db}.trades "
            f"WHERE exchange = %(exchange)s AND symbol = %(symbol)s "
            f"AND recv_ns >= %(a)s AND recv_ns < %(b)s",
            parameters={"exchange": exchange, "symbol": symbol,
                        "a": seg_start, "b": seg_end},
        ).result_rows[0][0]
        if not prints:
            raise SystemExit(
                f"segment {index} contains no trade prints. Without them no "
                f"resting order can fill, and the run would report zero round "
                f"trips as though that were a finding. This is missing data, "
                f"not a result."
            )

    frozen = FROZEN_PARAMS[exchange]
    costs = FEES[exchange]
    qty, contract = ORDER_QTY[exchange], CONTRACT_SIZE[exchange]
    depth = max(GRID_DEPTHS)

    def across_segments(params: Params, costs_used: Costs, instant: bool,
                        charged: bool = False) -> Result:
        """One fresh Simulator per segment, so nothing crosses a boundary."""
        return merge_results(
            run_window(
                stream_events(cfg, exchange, symbol, seg_start, seg_end, client, depth),
                params, costs_used, qty, contract, instant=instant,
                charge_latency_depletion=charged,
            )
            for seg_start, seg_end, _truncated in chosen
        )

    def costed(latency: float, charged: bool = False) -> Result:
        return across_segments(
            Params(
                depth=frozen.depth, threshold=frozen.threshold,
                hold_s=frozen.hold_s, max_rest_s=frozen.max_rest_s,
                latency_s=latency,
                cancel_on_touch_move=frozen.cancel_on_touch_move,
            ),
            costs, instant=False, charged=charged,
        )

    results: dict[str, Result] = {}
    for latency in LATENCIES:
        results[f"costed_{int(latency * 1000)}ms"] = costed(latency)
    if sensitivity:
        for latency in LATENCIES:
            results[f"charged_{int(latency * 1000)}ms"] = costed(
                latency, charged=True
            )
    results["baseline"] = across_segments(
        Params(
            depth=frozen.depth, threshold=frozen.threshold,
            hold_s=frozen.hold_s, max_rest_s=frozen.max_rest_s,
            latency_s=0.0, cancel_on_touch_move=frozen.cancel_on_touch_move,
        ),
        Costs.zero(), instant=True,
    )

    baseline = results["baseline"]
    lines = [
        f"Generated {datetime.now(timezone.utc).isoformat(timespec='seconds')}",
        "",
        f"# Evening 4 confirmation: {exchange} {symbol}",
        "",
        "### What this is",
        "",
        f"The parameters below were frozen on {FROZEN_ON}, chosen on a 1.15 "
        f"hour window and judged on a 0.77 hour one. That was too short to "
        f"size a loss, so they were written into the README with a rule for "
        f"evaluating them once on data that did not yet exist, and committed "
        f"before it did. That rule was amended on {AMENDED_ON} to the "
        f"segmented form described below, also before any of its data "
        f"existed; the segments section states it exactly. No search was run "
        f"here and no parameter was touched.",
        "",
        md_table(
            ["parameter", "frozen value"],
            [
                ("imbalance depth", frozen.depth),
                ("threshold", frozen.threshold),
                ("hold seconds", frozen.hold_s),
                ("max rest seconds", frozen.max_rest_s),
                ("pull order when touch moves", frozen.cancel_on_touch_move),
                ("frozen on", FROZEN_ON),
            ],
        ),
        "",
        "### The segments",
        "",
        f"The rule was amended on {AMENDED_ON}, before any of this data "
        f"existed, from 24 contiguous hours to {CONFIRM_HOURS:.0f} hours of "
        f"clean data assembled from segments of at least "
        f"{SEGMENT_MIN_HOURS:.0f} hours with no internal gap over "
        f"{CONTINUOUS_MAX_GAP_S:.0f}s. The reason is in the README: this Mac "
        f"sleeps and is shut down overnight, so 24 unbroken hours never "
        f"happens. Segments are taken strictly in time order from "
        f"{CONFIRM_FROM} UTC, never chosen on merit, and **no position is "
        f"carried across a boundary**: each segment is simulated by its own "
        f"Simulator.",
        "",
        md_table(
            ["#", "from (UTC)", "to (UTC)", "hours", "note"],
            [
                (
                    i + 1,
                    f"{datetime.fromtimestamp(a / 1e9, timezone.utc):%Y-%m-%d %H:%M:%S}",
                    f"{datetime.fromtimestamp(b / 1e9, timezone.utc):%Y-%m-%d %H:%M:%S}",
                    f"{(b - a) / 1e9 / 3600:.2f}",
                    "cut to reach exactly 24h" if truncated else "",
                )
                for i, (a, b, truncated) in enumerate(chosen)
            ] + [("", "", "**total**", f"**{hours:.2f}**", "")],
        ),
        "",
        (f"{len(skipped)} stretch(es) of recording were skipped for being "
         f"under {SEGMENT_MIN_HOURS:.0f} hours and were not traded at all."
         if skipped else
         "Every stretch of recording in the range was long enough to qualify."),
        "",
        "### Result",
        "",
        "PnL is in USDT for one clip of 0.01 BTC per trade, round trip.",
        "",
    ]

    rows = []
    for key in [f"costed_{int(l * 1000)}ms" for l in LATENCIES] + ["baseline"]:
        r = results[key]
        label = "zero-cost baseline" if key == "baseline" else \
            f"costed, {key.split('_')[1]} latency"
        rows.append((
            label, r.signals, r.orders_placed, r.orders_filled,
            f"{r.fill_rate * 100:.1f}%", len(r.trades), q(r.gross_pnl),
            q(r.fees_paid), q(r.net_pnl), survival(r.net_pnl, baseline.net_pnl),
        ))
    lines += [
        md_table(
            ["run", "signals", "orders", "filled", "fill rate", "round trips",
             "gross PnL", "fees", "net PnL", "share of baseline"],
            rows,
        ),
        "",
        "### Why the orders that did not fill did not fill",
        "",
        md_table(
            ["run", "orders", "filled", "cancelled: timed out",
             "cancelled: touch moved", "partially filled"],
            [(
                f"{int(l * 1000)}ms latency",
                results[f"costed_{int(l * 1000)}ms"].orders_placed,
                results[f"costed_{int(l * 1000)}ms"].orders_filled,
                results[f"costed_{int(l * 1000)}ms"].orders_cancelled_timeout,
                results[f"costed_{int(l * 1000)}ms"].orders_cancelled_level_gone,
                results[f"costed_{int(l * 1000)}ms"].partial_fills,
            ) for l in LATENCIES],
        ),
        "",
    ]

    if sensitivity:
        lines += [
            "### Sensitivity: the queue credit a late order gets",
            "",
            "The published runs above take the **displayed size at the moment "
            "the order arrives** as the queue ahead of it. During the latency "
            "window that size has already been eaten into by prints, so a "
            "later order inherits a shorter queue purely by being late, and "
            "that is part of why added latency raises the fill rate here. In "
            "a real book, some of what left the queue would have been "
            "replaced by orders that still sit ahead of us, and the feed "
            "cannot show which.",
            "",
            "The rows below add **all** of that volume back, which is the "
            "pessimistic bound: it assumes every unit that traded away during "
            "the latency window was replaced by one still ahead of us. The "
            "truth is somewhere between the two, and the pair brackets it.",
            "",
            md_table(
                ["latency", "fill rate, as published", "fill rate, charged",
                 "round trips, published", "round trips, charged",
                 "net PnL, published", "net PnL, charged"],
                [(
                    f"{int(l * 1000)}ms",
                    f"{results[f'costed_{int(l * 1000)}ms'].fill_rate * 100:.1f}%",
                    f"{results[f'charged_{int(l * 1000)}ms'].fill_rate * 100:.1f}%",
                    len(results[f"costed_{int(l * 1000)}ms"].trades),
                    len(results[f"charged_{int(l * 1000)}ms"].trades),
                    q(results[f"costed_{int(l * 1000)}ms"].net_pnl),
                    q(results[f"charged_{int(l * 1000)}ms"].net_pnl),
                ) for l in LATENCIES],
            ),
            "",
        ]

    text = "\n".join(lines)
    if out:
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(text)
        print(f"written to {out}")
    else:
        print(text)


def main() -> None:
    parser = argparse.ArgumentParser(description="Backtest the evening 4 strategy.")
    parser.add_argument("--exchange", default="bybit", choices=sorted(FEES))
    parser.add_argument("--symbol", default=None)
    # Not required: --confirm fixes its own window from the amended rule, and
    # accepting one there would reintroduce the choice the rule removes.
    parser.add_argument("--start", help="UTC 'YYYY-MM-DD HH:MM:SS' (search runs only)")
    parser.add_argument("--end", help="UTC 'YYYY-MM-DD HH:MM:SS' (search runs only)")
    parser.add_argument(
        "--split", type=float, default=0.6,
        help="fraction of the window used to choose parameters (default 0.6)",
    )
    parser.add_argument(
        "--min-trades", type=int, default=20,
        help="round trips a parameter set must make on the earlier window to "
             "be eligible (default 20)",
    )
    parser.add_argument(
        "--confirm", action="store_true",
        help="run the frozen parameters once over 24 hours of clean data "
             "assembled from segments: no search, no split, and no window to "
             "pass in. The start is fixed in the amendment and --start/--end "
             "are ignored, so the window cannot be chosen after the fact",
    )
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument(
        "--queue-sensitivity", action="store_true",
        help="with --confirm, also run each latency with the latency-window "
             "depletion charged back to the queue, as a pessimistic bound",
    )
    args = parser.parse_args()

    symbol = args.symbol or DEFAULT_SYMBOL[args.exchange]
    cfg = load_config()
    client = connect(cfg)

    if args.confirm:
        # Deliberately ignores --start/--end. Letting the confirmation window
        # be passed in would put back the one degree of freedom the rule
        # exists to remove.
        if args.start or args.end:
            print("note: --start/--end are ignored by --confirm; the window "
                  f"is fixed by the rule, from {CONFIRM_FROM} UTC")
        run_confirmation(cfg, client, args.exchange, symbol, args.out,
                         sensitivity=args.queue_sensitivity)
        return

    if not args.start or not args.end:
        raise SystemExit("--start and --end are required unless --confirm is used")
    start_ns, end_ns = to_ns(args.start), to_ns(args.end)
    split_ns = start_ns + int((end_ns - start_ns) * args.split)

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
            d["trades"], r.unfinished, d["gross"], d["fees"], d["net"],
            survival(r.net_pnl, baseline.net_pnl),
        ))
    out += [
        md_table(
            ["run", "signals", "orders", "filled", "fill rate", "round trips",
             "dropped at a boundary", "gross PnL", "fees", "net PnL",
             "share of baseline"],
            rows,
        ),
        "",
        "*Dropped at a boundary* counts positions still open when a segment "
        "ended. They are not closed at an invented price and not carried into "
        "the next segment, so they contribute no PnL at all; the entry fee "
        "they paid is not counted either, which flatters the strategy very "
        "slightly.",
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

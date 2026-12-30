"""The fill rule is the whole claim of evening 4, so it is tested directly.

Every test here builds a book and a trade tape by hand, so what fills and what
does not is a property of the rule rather than of whatever the market happened
to do.
"""

from decimal import Decimal

from mdr.strategy import (
    BookEvent, Costs, Params, Simulator, TradeEvent, imbalance, run_window,
)

D = Decimal
SECOND = 1_000_000_000

# Fees used by the tests; the real ones live in the backtest script.
COSTS = Costs(maker_bps=D("2.0"), taker_bps=D("5.5"))


def book(ts_s, bid_px="100", bid_sz="10", ask_px="101", ask_sz="1"):
    """A one-level book. The default leans bid-heavy, so it signals a buy."""
    return BookEvent(
        ts_ns=int(ts_s * SECOND),
        bid_px=[D(bid_px)], bid_sz=[D(bid_sz)],
        ask_px=[D(ask_px)], ask_sz=[D(ask_sz)],
    )


def trade(ts_s, side, price, size):
    return TradeEvent(
        ts_ns=int(ts_s * SECOND), side=side, price=D(price), size=D(size)
    )


def stream(*items):
    """Merge book and trade objects into the engine's event list."""
    events = []
    for item in items:
        kind = "book" if isinstance(item, BookEvent) else "trade"
        events.append((item.ts_ns, kind, item))
    events.sort(key=lambda e: e[0])
    return events


def params(**kwargs):
    base = dict(depth=1, threshold=0.3, hold_s=1.0, max_rest_s=5.0, latency_s=0.0)
    base.update(kwargs)
    return Params(**base)


# ------------------------------------------------------------------- the signal

def test_imbalance_is_signed_and_bounded():
    assert imbalance(book(0, bid_sz="10", ask_sz="0"), 1) == 1.0
    assert imbalance(book(0, bid_sz="0", ask_sz="10"), 1) == -1.0
    assert imbalance(book(0, bid_sz="5", ask_sz="5"), 1) == 0.0


def test_imbalance_needs_both_sides():
    empty = BookEvent(ts_ns=0, bid_px=[], bid_sz=[], ask_px=[D(1)], ask_sz=[D(1)])
    assert imbalance(empty, 1) is None


# --------------------------------------------------------------- the fill rule

def test_no_trades_means_no_fill():
    """An order that nothing traded against does not fill, however long it rests."""
    events = stream(book(0), book(1), book(2), book(3))
    result = run_window(events, params(max_rest_s=1.0), COSTS, qty=D("1"))
    assert result.orders_placed >= 1
    assert result.orders_filled == 0
    assert result.orders_cancelled_timeout >= 1
    assert result.net_pnl == 0


def test_queue_ahead_must_be_used_up_first():
    """Sells smaller than the queue ahead of us fill nothing.

    The order joins behind 10 units at the touch. Nine units trade. Nothing of
    ours has traded, because we are still behind one unit of the queue.
    """
    events = stream(
        book(0, bid_sz="10"),
        trade(0.1, "sell", "100", "9"),
        book(0.2, bid_sz="10"),
    )
    result = run_window(events, params(), COSTS, qty=D("1"))
    assert result.orders_placed == 1
    assert result.orders_filled == 0


def test_fills_once_trades_print_through_the_queue():
    """Eleven units trade against a queue of ten: the eleventh is ours."""
    events = stream(
        book(0, bid_sz="10"),
        trade(0.1, "sell", "100", "11"),
        book(0.2, bid_sz="10"),
        book(2.0, bid_sz="10"),
    )
    result = run_window(events, params(hold_s=1.0), COSTS, qty=D("1"))
    assert result.orders_filled == 1
    assert result.qty_filled == D("1")
    assert len(result.trades) == 1
    assert result.trades[0].entry.liquidity == "maker"
    assert result.trades[0].exit.liquidity == "taker"


def test_fill_is_capped_at_the_order_size():
    """A hundred units trading does not fill more than we asked for."""
    events = stream(
        book(0, bid_sz="10"),
        trade(0.1, "sell", "100", "100"),
        book(0.2, bid_sz="10"),
        book(2.0, bid_sz="10"),
    )
    result = run_window(events, params(), COSTS, qty=D("1"))
    assert result.qty_filled == D("1")


def test_partial_fill_is_carried_and_exited():
    """Ten and a half units against a queue of ten half-fills a one-unit order."""
    events = stream(
        book(0, bid_sz="10"),
        trade(0.1, "sell", "100", "10.5"),
        book(0.2, bid_sz="10"),
        book(5.0, bid_sz="10"),
        book(9.0, bid_sz="10"),
    )
    result = run_window(events, params(hold_s=1.0, max_rest_s=2.0), COSTS, qty=D("1"))
    assert result.qty_filled == D("0.5")
    assert result.partial_fills == 1
    assert len(result.trades) == 1
    assert result.trades[0].entry.qty == D("0.5")
    assert result.trades[0].exit.qty == D("0.5")


def test_wrong_side_trades_do_not_fill_a_bid():
    """Aggressive buys lift the ask; they never consume a resting bid."""
    events = stream(
        book(0, bid_sz="10"),
        trade(0.1, "buy", "100", "100"),
        book(0.2, bid_sz="10"),
    )
    result = run_window(events, params(), COSTS, qty=D("1"))
    assert result.orders_filled == 0


def test_trades_above_our_price_do_not_fill_us():
    """A sell printing at 101 traded against someone else, higher up the book."""
    events = stream(
        book(0, bid_px="100", bid_sz="10"),
        trade(0.1, "sell", "101", "100"),
        book(0.2, bid_px="100", bid_sz="10"),
    )
    result = run_window(events, params(), COSTS, qty=D("1"))
    assert result.orders_filled == 0


def test_order_is_cancelled_when_the_touch_moves_past_it():
    """The level we joined is gone and nothing printed through it."""
    events = stream(
        book(0, bid_px="100", bid_sz="10"),
        book(0.5, bid_px="100.5", bid_sz="10"),
    )
    result = run_window(events, params(max_rest_s=60.0), COSTS, qty=D("1"))
    assert result.orders_cancelled_level_gone == 1
    assert result.orders_filled == 0


# ------------------------------------------------------------------- latency

def test_latency_decides_which_queue_is_joined():
    """The order joins the book as of its arrival, not as of the signal.

    The touch improves between the signal and the arrival, so a latency of
    half a second buys into a different, larger queue, and the same tape then
    leaves the order unfilled.
    """
    tape = [
        book(0, bid_px="100", bid_sz="10"),
        book(0.6, bid_px="100", bid_sz="30"),
        trade(0.7, "sell", "100", "11"),
        book(0.8, bid_px="100", bid_sz="30"),
        book(3.0, bid_px="100", bid_sz="30"),
    ]
    instant = run_window(stream(*tape), params(latency_s=0.0), COSTS, qty=D("1"))
    delayed = run_window(stream(*tape), params(latency_s=0.5), COSTS, qty=D("1"))
    assert instant.orders_filled == 1     # joined behind 10, 11 traded
    assert delayed.orders_filled == 0     # joined behind 30, 11 is not enough


# --------------------------------------------------------------------- costs

def test_maker_and_taker_fees_are_both_charged():
    events = stream(
        book(0, bid_px="100", bid_sz="10"),
        trade(0.1, "sell", "100", "11"),
        book(0.2, bid_px="100", bid_sz="10"),
        book(2.0, bid_px="100", bid_sz="10"),
    )
    result = run_window(events, params(), COSTS, qty=D("1"))
    entry, exit_ = result.trades[0].entry, result.trades[0].exit
    # 100 * 1 * 2.0 / 10000 and 100 * 1 * 5.5 / 10000
    assert entry.fee == D("0.02")
    assert exit_.fee == D("0.055")
    assert result.fees_paid == D("0.075")


def test_contract_size_scales_the_fee():
    """OKX quotes size in contracts of 0.01 BTC, so the notional is smaller."""
    events = stream(
        book(0, bid_px="100", bid_sz="10"),
        trade(0.1, "sell", "100", "11"),
        book(0.2, bid_px="100", bid_sz="10"),
        book(2.0, bid_px="100", bid_sz="10"),
    )
    result = run_window(
        events, params(), COSTS, qty=D("1"), contract_size=D("0.01")
    )
    assert result.trades[0].entry.fee == D("0.0002")


def test_baseline_fills_instantly_and_pays_nothing():
    """The zero-cost run takes every signal, with no queue and no fee."""
    events = stream(book(0), book(1), book(2), book(3))
    costed = run_window(events, params(max_rest_s=0.5), COSTS, qty=D("1"))
    baseline = run_window(
        events, params(), Costs.zero(), qty=D("1"), instant=True
    )
    assert costed.orders_filled == 0          # nothing traded, so nothing filled
    assert baseline.orders_filled >= 1        # the baseline does not need trades
    assert baseline.fees_paid == 0


def test_baseline_pnl_is_the_touch_to_touch_move():
    """Buy at the bid, sell at the bid one hold later, no costs in between."""
    events = stream(
        book(0, bid_px="100", bid_sz="10", ask_px="101", ask_sz="1"),
        book(2, bid_px="105", bid_sz="10", ask_px="106", ask_sz="1"),
    )
    result = run_window(
        events, params(hold_s=1.0), Costs.zero(), qty=D("1"), instant=True
    )
    assert result.trades[0].gross == D("5")
    assert result.net_pnl == D("5")


def test_a_losing_window_is_reported_as_a_loss():
    """Nothing in the accounting floors the result at zero."""
    events = stream(
        book(0, bid_px="100", bid_sz="10", ask_px="101", ask_sz="1"),
        book(2, bid_px="90", bid_sz="10", ask_px="91", ask_sz="1"),
    )
    result = run_window(
        events, params(hold_s=1.0), Costs.zero(), qty=D("1"), instant=True
    )
    assert result.net_pnl == D("-10")


def test_simulator_ends_flat_or_holding_but_never_double_books():
    """One position at a time: no second order while one is live."""
    events = stream(
        book(0, bid_sz="10"),
        trade(0.1, "sell", "100", "11"),
        *[book(0.2 + i * 0.1, bid_sz="10") for i in range(20)],
    )
    sim = Simulator(params(hold_s=10.0), COSTS, qty=D("1"))
    result = sim.run(events)
    assert result.orders_placed == 1


def test_contract_size_scales_the_pnl_not_only_the_fee():
    """A 100 point move on one OKX contract is 1 USDT, not 100.

    One BTC-USDT-SWAP contract is 0.01 BTC. Leaving the multiplier out of the
    PnL while keeping it in the fee would be exactly right on Bybit, whose
    multiplier is 1, and a hundred times wrong on OKX.
    """
    events = stream(
        book(0, bid_px="100", bid_sz="10", ask_px="101", ask_sz="1"),
        book(2, bid_px="200", bid_sz="10", ask_px="201", ask_sz="1"),
    )
    okx = run_window(
        events, params(hold_s=1.0), Costs.zero(), qty=D("1"),
        contract_size=D("0.01"), instant=True,
    )
    bybit = run_window(
        events, params(hold_s=1.0), Costs.zero(), qty=D("1"),
        contract_size=D("1"), instant=True,
    )
    assert bybit.trades[0].gross == D("100")
    assert okx.trades[0].gross == D("1")


# ------------------------------------------- the queue credit a late order gets

def _late_order_stream():
    """A signal at t=0, 6 units eaten from the bid during a 200ms latency.

    The bid starts with 10 resting. Between the signal and the order arriving
    at t=0.2, sellers print 6 through it, so the displayed size at arrival is
    4. After arrival another 5 print through.
    """
    return stream(
        book(0, bid_sz="10"),
        trade(0.05, "sell", "100", "6"),
        book(0.2, bid_sz="4"),
        trade(0.5, "sell", "100", "5"),
        book(1.0, bid_sz="4"),
        book(3.0, bid_sz="4"),
    )


def test_a_late_order_inherits_the_shortened_queue_by_default():
    """The published model: queue ahead is the displayed size at arrival."""
    result = run_window(
        _late_order_stream(), params(latency_s=0.2, max_rest_s=5.0),
        Costs.zero(), D(1), D(1),
    )
    # Queue ahead is 4, and 5 printed through after arrival, so it fills.
    assert result.orders_filled == 1


def test_charging_the_depletion_back_stops_that_fill():
    """The pessimistic bound: the 6 eaten during the latency window count."""
    result = run_window(
        _late_order_stream(), params(latency_s=0.2, max_rest_s=5.0),
        Costs.zero(), D(1), D(1), charge_latency_depletion=True,
    )
    # Queue ahead becomes 4 + 6 = 10, and only 5 printed through, so it does not.
    assert result.orders_filled == 0


def test_the_depletion_charge_does_nothing_at_zero_latency():
    """With no latency window there is nothing to charge back."""
    events = _late_order_stream()
    plain = run_window(events, params(latency_s=0.0), Costs.zero(), D(1), D(1))
    charged = run_window(
        events, params(latency_s=0.0), Costs.zero(), D(1), D(1),
        charge_latency_depletion=True,
    )
    assert plain.orders_filled == charged.orders_filled
    assert plain.orders_placed == charged.orders_placed

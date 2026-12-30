"""A passive strategy with a cost model, and the baseline it is measured against.

Evening 4. The question is not "does this signal predict anything" but "how
much of what it predicts survives contact with fees, latency and the queue".
So everything here exists in two versions that run over the same events:

* **costed** — the order is sent, arrives a latency later, joins the back of
  the queue at the touch, and fills only when trades print through its price
  after the queue ahead of it at entry has been used up. Entry pays the maker
  fee, the exit is a market order paying the taker fee.
* **zero-cost baseline** — the same signal at the same instants, filled
  instantly at the touch, no fees, no queue, no latency.

The baseline is not a strategy anyone can trade. It is the number the costed
run is divided by, and the division is the result worth reporting.

The fill rule is deliberately pessimistic in three ways:

1. The queue ahead is measured at entry and never credited back. Real queues
   shrink by cancellation as well as by execution, and ignoring that means
   waiting longer than reality for a fill.
2. Only trades on the aggressing side that print at or through our price count
   toward it, because those are the only ones that provably traded against the
   resting side we joined.
3. If the level we joined disappears without trades printing through it, the
   order is cancelled rather than assumed filled.

The simulation assumes zero market impact: our order is never in the recorded
book, so the recorded book is what it would have been without us. At the sizes
here that is a reasonable approximation and a stated one.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from typing import Iterable

# One side of one top-of-book observation.
BPS = Decimal("10000")


@dataclass(frozen=True)
class Costs:
    """Fee rates in basis points of notional. See the README for sources."""

    maker_bps: Decimal
    taker_bps: Decimal

    @staticmethod
    def zero() -> "Costs":
        return Costs(maker_bps=Decimal(0), taker_bps=Decimal(0))


@dataclass(frozen=True)
class Params:
    """What the earlier window chooses and the later window is judged on."""

    depth: int = 1           # book levels entering the imbalance
    threshold: float = 0.3   # |imbalance| needed to quote
    hold_s: float = 5.0      # how long a filled position is held
    max_rest_s: float = 2.0  # give up on an unfilled order after this
    latency_s: float = 0.0   # signal to exchange, each way
    # Whether to pull the order when the touch moves past it. A maker that
    # wants to be at the touch re-quotes; one that is content to sit deeper in
    # the book waits. The two give very different fill rates, so which one is
    # being measured should be a searched choice rather than an assumption.
    cancel_on_touch_move: bool = True


@dataclass
class BookEvent:
    ts_ns: int
    bid_px: list[Decimal]
    bid_sz: list[Decimal]
    ask_px: list[Decimal]
    ask_sz: list[Decimal]
    # Imbalance by depth, precomputed once at load. A grid search re-reads the
    # same book events for every parameter set, and summing Decimal sizes on
    # each pass is most of the cost of the search.
    imb: tuple[float | None, ...] = ()


@dataclass
class TradeEvent:
    ts_ns: int
    side: str  # the aggressor's side
    price: Decimal
    size: Decimal


class State(Enum):
    FLAT = "flat"
    PENDING_ENTRY = "pending_entry"   # order sent, not yet at the exchange
    RESTING = "resting"               # order in the book, waiting for a fill
    HOLDING = "holding"               # filled, waiting out the hold
    PENDING_EXIT = "pending_exit"     # market order sent, not yet arrived


@dataclass
class Fill:
    ts_ns: int
    side: str          # "buy" | "sell", our side
    price: Decimal
    qty: Decimal
    liquidity: str     # "maker" | "taker"
    fee: Decimal


@dataclass
class Trade:
    """One completed round trip."""

    entry: Fill
    exit: Fill
    direction: str     # "long" | "short"
    # Base units per unit of quantity. Quantities are in the venue's own
    # units, and on OKX one BTC-USDT-SWAP contract is 0.01 BTC, so a PnL that
    # left this out would be a hundred times too large there and exactly right
    # on Bybit, which is the kind of error that survives a sanity check on one
    # venue.
    contract_size: Decimal = Decimal(1)

    @property
    def gross(self) -> Decimal:
        move = (self.exit.price - self.entry.price) if self.direction == "long" \
            else (self.entry.price - self.exit.price)
        return move * self.exit.qty * self.contract_size

    @property
    def fees(self) -> Decimal:
        return self.entry.fee + self.exit.fee

    @property
    def net(self) -> Decimal:
        return self.gross - self.fees


@dataclass
class Result:
    trades: list[Trade] = field(default_factory=list)
    signals: int = 0            # times the signal asked for a quote
    orders_placed: int = 0
    orders_filled: int = 0      # orders that got any fill at all
    orders_cancelled_timeout: int = 0
    orders_cancelled_level_gone: int = 0
    partial_fills: int = 0
    qty_requested: Decimal = Decimal(0)
    qty_filled: Decimal = Decimal(0)
    # Times the stream ended with an order resting or a position open. Such a
    # position is never carried into the next stream, and never counted as a
    # round trip, so it is counted here instead of disappearing.
    unfinished: int = 0
    segments: int = 1

    @property
    def gross_pnl(self) -> Decimal:
        return sum((t.gross for t in self.trades), Decimal(0))

    @property
    def fees_paid(self) -> Decimal:
        return sum((t.fees for t in self.trades), Decimal(0))

    @property
    def net_pnl(self) -> Decimal:
        return sum((t.net for t in self.trades), Decimal(0))

    @property
    def wins(self) -> int:
        return sum(1 for t in self.trades if t.net > 0)

    @property
    def fill_rate(self) -> float:
        return self.orders_filled / self.orders_placed if self.orders_placed else 0.0


def imbalance(book: BookEvent, depth: int) -> float | None:
    """Queue imbalance over the top `depth` levels, in [-1, 1].

    Positive means more size resting on the bid than the ask, which is the
    conventional short-horizon pressure signal. None when either side is
    missing, because an imbalance against an empty side is not information.
    """
    if book.imb:
        return book.imb[depth - 1] if depth <= len(book.imb) else None
    bids = book.bid_sz[:depth]
    asks = book.ask_sz[:depth]
    if not bids or not asks:
        return None
    bid_total = float(sum(bids))
    ask_total = float(sum(asks))
    total = bid_total + ask_total
    if total <= 0:
        return None
    return (bid_total - ask_total) / total


def precompute_imbalance(book: BookEvent, max_depth: int) -> BookEvent:
    """Attach the imbalance at every depth up to max_depth."""
    values: list[float | None] = []
    for depth in range(1, max_depth + 1):
        bids, asks = book.bid_sz[:depth], book.ask_sz[:depth]
        if not bids or not asks:
            values.append(None)
            continue
        bid_total, ask_total = float(sum(bids)), float(sum(asks))
        total = bid_total + ask_total
        values.append((bid_total - ask_total) / total if total > 0 else None)
    book.imb = tuple(values)
    return book


def _fee(price: Decimal, qty: Decimal, rate_bps: Decimal, contract_size: Decimal) -> Decimal:
    """Fee on one fill, in quote currency.

    qty is in the venue's own units, so the contract size converts it to base
    units before the notional is computed. For Bybit that multiplier is 1; for
    OKX's BTC-USDT-SWAP one contract is 0.01 BTC.
    """
    return price * qty * contract_size * rate_bps / BPS


class Simulator:
    """Runs one parameter set over one window, costed or not.

    `instant` switches the whole friction model off in one place rather than
    through scattered conditionals: no latency, no queue, no fees. That makes
    the baseline provably the same code path and the same signal, differing
    only in what it is charged.
    """

    def __init__(
        self,
        params: Params,
        costs: Costs,
        qty: Decimal,
        contract_size: Decimal = Decimal(1),
        instant: bool = False,
        charge_latency_depletion: bool = False,
    ) -> None:
        self.params = params
        self.costs = costs
        self.qty = qty
        self.contract_size = contract_size
        self.instant = instant
        # Sensitivity only, never the published run. See _arrive_entry.
        self.charge_latency_depletion = charge_latency_depletion

        self.state = State.FLAT
        self.result = Result()

        # Live order, when there is one.
        self._side = ""              # our side: "buy" | "sell"
        self._order_px: Decimal | None = None
        self._queue_ahead = Decimal(0)
        self._traded_through = Decimal(0)
        self._filled = Decimal(0)
        self._rest_since_ns = 0
        self._entry_fill: Fill | None = None
        self._hold_until_ns = 0
        self._effective_ns = 0       # when a pending action lands
        # Prints seen between the signal and the order arriving, kept only
        # when charge_latency_depletion is on.
        self._prints_while_pending: list[tuple[str, Decimal, Decimal]] = []

    # ------------------------------------------------------------------ driving

    def run(self, events: list[tuple[int, str, object]]) -> Result:
        """Process one merged, time-ordered stream of book and trade events."""
        book: BookEvent | None = None
        for ts_ns, kind, payload in events:
            if kind == "book":
                book = payload  # type: ignore[assignment]
                self._on_book(book, ts_ns)
            else:
                if book is not None:
                    self._on_trade(payload, ts_ns, book)  # type: ignore[arg-type]
        if self.state is not State.FLAT:
            # The stream ended mid-order or mid-position. Nothing is carried
            # forward and no round trip is invented from it; it is recorded so
            # that what was dropped is visible in the report.
            self.result.unfinished += 1
        return self.result

    # ------------------------------------------------------------------- events

    def _on_book(self, book: BookEvent, ts_ns: int) -> None:
        if self.state is State.PENDING_ENTRY and ts_ns >= self._effective_ns:
            self._arrive_entry(book, ts_ns)
        if self.state is State.PENDING_EXIT and ts_ns >= self._effective_ns:
            self._arrive_exit(book, ts_ns)
        if self.state is State.RESTING:
            self._check_resting(book, ts_ns)
        if self.state is State.HOLDING and ts_ns >= self._hold_until_ns:
            self._send_exit(ts_ns)
            # With no latency the exit lands on the event that triggered it,
            # rather than waiting for whichever book update happens to be next.
            if self.state is State.PENDING_EXIT and ts_ns >= self._effective_ns:
                self._arrive_exit(book, ts_ns)
        if self.state is State.FLAT:
            self._maybe_signal(book, ts_ns)

    @property
    def _latency_ns(self) -> int:
        """The baseline has no latency, whatever the parameter set says."""
        return 0 if self.instant else int(self.params.latency_s * 1e9)

    def _on_trade(self, trade: TradeEvent, ts_ns: int, book: BookEvent) -> None:
        """A print only matters while we are resting in the book."""
        if self.charge_latency_depletion and self.state is State.PENDING_ENTRY:
            self._prints_while_pending.append(
                (trade.side, trade.price, trade.size)
            )
        if self.state is not State.RESTING or self._order_px is None:
            return
        # A resting bid is consumed by aggressive sells at or below its price;
        # a resting ask by aggressive buys at or above it.
        if self._side == "buy":
            if trade.side != "sell" or trade.price > self._order_px:
                return
        else:
            if trade.side != "buy" or trade.price < self._order_px:
                return

        self._traded_through += trade.size
        available = self._traded_through - self._queue_ahead
        if available <= 0:
            return
        fillable = min(self.qty - self._filled, available - self._filled)
        if fillable <= 0:
            return
        self._record_entry_fill(fillable, ts_ns)

    # -------------------------------------------------------------------- order

    def _maybe_signal(self, book: BookEvent, ts_ns: int) -> None:
        value = imbalance(book, self.params.depth)
        if value is None:
            return
        if value >= self.params.threshold:
            side = "buy"
        elif value <= -self.params.threshold:
            side = "sell"
        else:
            return
        if not book.bid_px or not book.ask_px:
            return

        self.result.signals += 1
        self._side = side
        if self.instant:
            # No latency, no queue: the baseline is filled at the touch it saw.
            price = book.bid_px[0] if side == "buy" else book.ask_px[0]
            self.result.orders_placed += 1
            self.result.qty_requested += self.qty
            self._order_px = price
            self._filled = Decimal(0)
            self._record_entry_fill(self.qty, ts_ns)
            return

        self.state = State.PENDING_ENTRY
        self._effective_ns = ts_ns + self._latency_ns
        self._prints_while_pending = []
        # With no latency the order is in the book on the event that produced
        # the signal, rather than on whichever book update happens to be next.
        if ts_ns >= self._effective_ns:
            self._arrive_entry(book, ts_ns)

    def _arrive_entry(self, book: BookEvent, ts_ns: int) -> None:
        """The order reaches the exchange and joins the back of the queue."""
        if self._side == "buy":
            if not book.bid_px:
                self.state = State.FLAT
                return
            price, queue = book.bid_px[0], book.bid_sz[0]
        else:
            if not book.ask_px:
                self.state = State.FLAT
                return
            price, queue = book.ask_px[0], book.ask_sz[0]

        if self.charge_latency_depletion:
            # The displayed size at arrival has already been eaten into by
            # prints during the latency window, so a later order inherits a
            # shorter queue purely because it was late. Adding that volume
            # back removes the credit; it is the pessimistic bound, because
            # it assumes every order that left the queue was replaced by one
            # that still sits ahead of us.
            want = "sell" if self._side == "buy" else "buy"
            for t_side, t_px, t_sz in self._prints_while_pending:
                if t_side != want:
                    continue
                through = t_px <= price if self._side == "buy" else t_px >= price
                if through:
                    queue += t_sz

        self._order_px = price
        self._queue_ahead = queue
        self._traded_through = Decimal(0)
        self._filled = Decimal(0)
        self._rest_since_ns = ts_ns
        self.state = State.RESTING
        self.result.orders_placed += 1
        self.result.qty_requested += self.qty

    def _check_resting(self, book: BookEvent, ts_ns: int) -> None:
        """Cancel an order that has waited too long or lost its level."""
        if self._order_px is None:
            return
        best = (book.bid_px[0] if self._side == "buy" else book.ask_px[0]) \
            if (book.bid_px and book.ask_px) else None
        if best is not None and self.params.cancel_on_touch_move:
            # The touch moved past our price: the level we joined is gone, and
            # no trade printed through it, so we were not filled.
            gone = best > self._order_px if self._side == "buy" else best < self._order_px
            if gone:
                self._cancel(ts_ns, "level_gone")
                return
        if (ts_ns - self._rest_since_ns) / 1e9 >= self.params.max_rest_s:
            self._cancel(ts_ns, "timeout")

    def _cancel(self, ts_ns: int, reason: str) -> None:
        if reason == "timeout":
            self.result.orders_cancelled_timeout += 1
        else:
            self.result.orders_cancelled_level_gone += 1
        if self._filled > 0:
            # Part of the order traded before the rest was pulled, so there is
            # a real position to carry and exit.
            self.result.partial_fills += 1
            self.state = State.HOLDING
            return
        self._reset()

    def _record_entry_fill(self, qty: Decimal, ts_ns: int) -> None:
        price = self._order_px
        assert price is not None
        rate = self.costs.maker_bps
        fee = _fee(price, qty, rate, self.contract_size)
        first = self._filled == 0
        self._filled += qty
        self.result.qty_filled += qty
        if first:
            self.result.orders_filled += 1
            self._entry_fill = Fill(
                ts_ns=ts_ns, side=self._side, price=price, qty=qty,
                liquidity="maker", fee=fee,
            )
        else:
            # Same price level, so averaging is exact rather than approximate.
            assert self._entry_fill is not None
            self._entry_fill.qty += qty
            self._entry_fill.fee += fee

        # The hold is measured from the first fill, so a slow partial fill
        # does not silently extend the time the position is exposed.
        if first:
            self._hold_until_ns = ts_ns + int(self.params.hold_s * 1e9)
        if self._filled >= self.qty:
            self.state = State.HOLDING

    def _send_exit(self, ts_ns: int) -> None:
        self.state = State.PENDING_EXIT
        self._effective_ns = ts_ns + self._latency_ns

    def _arrive_exit(self, book: BookEvent, ts_ns: int) -> None:
        """Close the position with a market order against the opposite touch."""
        entry = self._entry_fill
        if entry is None:
            self._reset()
            return
        if self._side == "buy":
            if not book.bid_px:
                return
            price = book.bid_px[0]
            exit_side = "sell"
        else:
            if not book.ask_px:
                return
            price = book.ask_px[0]
            exit_side = "buy"

        qty = entry.qty
        fee = _fee(price, qty, self.costs.taker_bps, self.contract_size)
        exit_fill = Fill(
            ts_ns=ts_ns, side=exit_side, price=price, qty=qty,
            liquidity="taker", fee=fee,
        )
        self.result.trades.append(Trade(
            entry=entry, exit=exit_fill,
            direction="long" if self._side == "buy" else "short",
            contract_size=self.contract_size,
        ))
        self._reset()

    def _reset(self) -> None:
        self.state = State.FLAT
        self._side = ""
        self._order_px = None
        self._queue_ahead = Decimal(0)
        self._traded_through = Decimal(0)
        self._filled = Decimal(0)
        self._entry_fill = None
        self._hold_until_ns = 0
        self._effective_ns = 0


def merge_results(results: Iterable[Result]) -> Result:
    """Add up per-segment results.

    Each segment is simulated by its own Simulator, so no position, resting
    order or queue estimate survives a boundary. Summing the finished round
    trips afterwards is the only thing that crosses it.
    """
    merged = Result(segments=0)
    for result in results:
        merged.trades.extend(result.trades)
        merged.signals += result.signals
        merged.orders_placed += result.orders_placed
        merged.orders_filled += result.orders_filled
        merged.orders_cancelled_timeout += result.orders_cancelled_timeout
        merged.orders_cancelled_level_gone += result.orders_cancelled_level_gone
        merged.partial_fills += result.partial_fills
        merged.qty_requested += result.qty_requested
        merged.qty_filled += result.qty_filled
        merged.unfinished += result.unfinished
        merged.segments += result.segments
    merged.trades.sort(key=lambda t: t.entry.ts_ns)
    return merged


def run_window(
    events: list[tuple[int, str, object]],
    params: Params,
    costs: Costs,
    qty: Decimal,
    contract_size: Decimal = Decimal(1),
    instant: bool = False,
    charge_latency_depletion: bool = False,
) -> Result:
    return Simulator(
        params=params, costs=costs, qty=qty,
        contract_size=contract_size, instant=instant,
        charge_latency_depletion=charge_latency_depletion,
    ).run(events)

"""Order book reconstruction from a snapshot plus a stream of diffs.

An exchange sends one full snapshot and then only what changed: "this price
now has this size", where size 0 means the level is gone. The book below is
only as correct as every message that was applied to it, which is why the
sequence checks in the feed adapters and OKX's checksum matter so much.

Each level stores the exchange's **original price and size strings** next to
the parsed Decimals. OKX computes its CRC32 over the strings exactly as it
sent them, so re-formatting a parsed Decimal ("0.10" becoming "0.1") breaks the
checksum on a book that is in fact correct. The strings are the checksum input;
the Decimals are for ordering and for the numeric columns in ClickHouse.
"""

from __future__ import annotations

from decimal import Decimal

ZERO = Decimal(0)

# A level as the book stores it: (price string, size string) as received.
Level = tuple[str, str]


class OrderBook:
    """A full-depth book for one instrument on one venue."""

    __slots__ = ("bids", "asks", "ready")

    def __init__(self) -> None:
        # price (Decimal, for ordering) -> (price string, size string)
        self.bids: dict[Decimal, Level] = {}
        self.asks: dict[Decimal, Level] = {}
        self.ready = False

    def clear(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.ready = False

    def apply_snapshot(self, bids, asks) -> None:
        self.clear()
        self._apply_side(self.bids, bids)
        self._apply_side(self.asks, asks)
        self.ready = True

    def apply_update(self, bids, asks) -> None:
        self._apply_side(self.bids, bids)
        self._apply_side(self.asks, asks)

    @staticmethod
    def _apply_side(side: dict[Decimal, Level], levels) -> None:
        for level in levels:
            price_s = level[0]
            size_s = level[1]
            price = Decimal(price_s)
            if Decimal(size_s) == ZERO:
                side.pop(price, None)
            else:
                side[price] = (price_s, size_s)

    def top(self, depth: int) -> tuple[list[Level], list[Level]]:
        """Best `depth` levels per side: bids high to low, asks low to high."""
        bids = [self.bids[p] for p in sorted(self.bids, reverse=True)[:depth]]
        asks = [self.asks[p] for p in sorted(self.asks)[:depth]]
        return bids, asks

    @property
    def best_bid(self) -> Decimal | None:
        return max(self.bids) if self.bids else None

    @property
    def best_ask(self) -> Decimal | None:
        return min(self.asks) if self.asks else None

    def is_crossed(self) -> bool:
        """True if the best bid is at or above the best ask.

        A real book is never crossed, so this means our reconstruction is
        wrong (a dropped or misapplied diff). On OKX the checksum catches this
        anyway; on Bybit, which sends no checksum, this is one of the few
        self-contained correctness signals available.
        """
        bid, ask = self.best_bid, self.best_ask
        return bid is not None and ask is not None and bid >= ask

    def __len__(self) -> int:
        return len(self.bids) + len(self.asks)

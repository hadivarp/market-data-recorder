"""Continuous comparison of the reconstructed book against a snapshot channel.

Both venues publish a small full-snapshot channel next to their diff feed
(OKX `books5`, Bybit `orderbook.1`), verified by `python -m mdr.verify_channels`.
Comparing the two is the nearest thing to a checksum available on the public
endpoints, since neither venue sends a usable one.

How good the comparison is depends entirely on whether the two channels ever
emit on the same sequence number:

* **Exact** (OKX): the snapshot's `seqId` names a state we reconstructed, so
  the two describe the same instant by construction. A difference is a
  reconstruction bug and cannot be anything else.
* **Approximate** (Bybit): the two topics are throttled independently and
  never emit on the same sequence (measured 0/479), so the snapshot is
  compared against the most recent preceding state. The price at the top of
  book should still agree; the size at that price changes several times a
  second, so a size difference is the channels being out of step rather than
  evidence of a defect. Prices and sizes are therefore counted separately.
"""

from __future__ import annotations

import bisect
from collections import OrderedDict
from dataclasses import dataclass, field
from decimal import Decimal

Level = tuple[Decimal, Decimal]


@dataclass
class CheckCounters:
    exact_checks: int = 0
    exact_matches: int = 0
    approx_checks: int = 0
    approx_price_matches: int = 0
    approx_full_matches: int = 0
    unmatched: int = 0

    def reset(self) -> None:
        self.exact_checks = 0
        self.exact_matches = 0
        self.approx_checks = 0
        self.approx_price_matches = 0
        self.approx_full_matches = 0
        self.unmatched = 0

    @property
    def exact_rate(self) -> float | None:
        return None if not self.exact_checks else self.exact_matches / self.exact_checks

    @property
    def approx_price_rate(self) -> float | None:
        if not self.approx_checks:
            return None
        return self.approx_price_matches / self.approx_checks


def as_levels(rows, depth: int) -> list[Level]:
    return [(Decimal(r[0]), Decimal(r[1])) for r in rows[:depth]]


def compare(local: list[Level], remote: list[Level]) -> tuple[bool, bool]:
    """Return (prices agree, prices and sizes agree).

    Only the levels both sides carry are compared: the snapshot channel may be
    shallower than the reconstruction near the edge of the book, and that is a
    difference in depth rather than a disagreement about content.
    """
    n = min(len(local), len(remote))
    if n == 0:
        return False, False
    price_ok = all(local[i][0] == remote[i][0] for i in range(n))
    full_ok = price_ok and all(local[i][1] == remote[i][1] for i in range(n))
    return price_ok, full_ok


class SnapshotComparator:
    """Holds recent reconstructed states and checks snapshots against them."""

    def __init__(self, depth: int, history: int = 20000) -> None:
        self.depth = depth
        self.history = history
        self.states: OrderedDict[int, tuple[list[Level], list[Level]]] = OrderedDict()
        self.keys: list[int] = []
        self.counters = CheckCounters()
        self.mismatches: list[str] = field(default_factory=list)  # type: ignore[assignment]
        self.mismatches = []

    def record(self, seq: int, bids, asks) -> None:
        """Remember the reconstructed top of book at this sequence."""
        if seq < 0:
            return
        if seq in self.states:
            return
        self.states[seq] = (
            [(Decimal(p), Decimal(s)) for p, s in bids[: self.depth]],
            [(Decimal(p), Decimal(s)) for p, s in asks[: self.depth]],
        )
        self.keys.append(seq)
        while len(self.keys) > self.history:
            self.states.pop(self.keys.pop(0), None)

    def check(self, seq: int, remote_bids, remote_asks) -> str:
        """Compare one snapshot. Returns the outcome as a short label."""
        remote = (as_levels(remote_bids, self.depth), as_levels(remote_asks, self.depth))

        if seq in self.states:
            local = self.states[seq]
            _, full_bid = compare(local[0], remote[0])
            _, full_ask = compare(local[1], remote[1])
            self.counters.exact_checks += 1
            if full_bid and full_ask:
                self.counters.exact_matches += 1
                return "exact_match"
            self._note(seq, "exact", local, remote)
            return "exact_mismatch"

        index = bisect.bisect_right(self.keys, seq) - 1
        if index < 0:
            self.counters.unmatched += 1
            return "unmatched"

        local = self.states[self.keys[index]]
        price_bid, full_bid = compare(local[0], remote[0])
        price_ask, full_ask = compare(local[1], remote[1])
        self.counters.approx_checks += 1
        if price_bid and price_ask:
            self.counters.approx_price_matches += 1
        if full_bid and full_ask:
            self.counters.approx_full_matches += 1
        elif not (price_bid and price_ask):
            self._note(seq, "approx", local, remote)
        return "approx_match" if (full_bid and full_ask) else "approx_differs"

    def _note(self, seq: int, kind: str, local, remote) -> None:
        if len(self.mismatches) < 20:
            self.mismatches.append(
                f"seq={seq} {kind} local_bid={local[0][:2]} snap_bid={remote[0][:2]} "
                f"local_ask={local[1][:2]} snap_ask={remote[1][:2]}"
            )

    def drain_mismatches(self) -> list[str]:
        out, self.mismatches = self.mismatches, []
        return out

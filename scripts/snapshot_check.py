"""Validate a reconstructed book against the venue's own snapshot channel.

This is a strictly stronger check than the REST cross-check in
scripts/crosscheck.py, and it exists because neither venue offers a usable
checksum (see docs/correctness.md).

Both venues publish a small full-snapshot channel on the same public
websocket, carrying no diffs at all:

* OKX `books5`   - the top 5 levels, pushed complete every time.
* Bybit `orderbook.1` - top of book, every message typed "snapshot".

Verified on the public endpoints, 2026-12-19:

* OKX books5 messages carry no `action` field (161/161), always exactly 5
  levels per side, and a `seqId` drawn from the same sequence space as the
  `books` diff channel.
* Bybit orderbook.1 messages are type "snapshot" (486/486). Their `u` is
  per-topic and NOT comparable to orderbook.50's `u`, but their `seq` is the
  cross-topic sequence and does share orderbook.50's space.

That shared sequence is what makes this better than polling REST: the two
observations can be matched by sequence number rather than by arrival time, so
there is no race to tolerate. Comparing like with like, a disagreement is a
reconstruction bug and nothing else.

What is reported:

* exact   - a snapshot whose sequence we also hold a reconstructed state for,
            compared directly.
* nearest - no state at that exact sequence (the two channels are throttled
            independently, so they do not emit on identical sequences), so the
            most recent state at or below it is used. Weaker: the book may
            have moved in between.

Usage:
    python scripts/snapshot_check.py --venue okx --seconds 60
"""

from __future__ import annotations

import argparse
import asyncio
import bisect
import sys
from collections import OrderedDict
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import orjson  # noqa: E402
import websockets  # noqa: E402

from mdr import bybit, okx  # noqa: E402
from mdr.book import OrderBook  # noqa: E402

HISTORY = 20000  # reconstructed states retained, keyed by sequence


class Stats:
    """Counts kept separately for prices and sizes, and per matching mode.

    Prices and sizes are counted apart because they fail for different
    reasons. A wrong price ladder is a reconstruction bug. A wrong size at a
    correct price, when the two channels cannot be aligned exactly, is the
    channels being throttled independently.
    """

    def __init__(self) -> None:
        self.snapshots = 0
        self.diffs = 0
        self.exact = 0
        self.unmatched = 0
        self.counts: dict[str, int] = {}
        self.examples: list[str] = []

    def bump(self, key: str, by: int = 1) -> None:
        self.counts[key] = self.counts.get(key, 0) + by

    def record(self, detail: str) -> None:
        if len(self.examples) < 4:
            self.examples.append(detail)

    def _line(self, label: str, hit: str, total: str) -> str:
        h, t = self.counts.get(hit, 0), self.counts.get(total, 0)
        if not t:
            return f"  {label:<34} n/a"
        return f"  {label:<34} {h}/{t} ({h / t * 100:6.2f}%)"

    def report(self, venue: str, depth: int) -> None:
        print(f"\n{venue}: {self.diffs} diff messages, {self.snapshots} snapshot messages, "
              f"compared at depth {depth}")
        print(f"  snapshots landing on a reconstructed sequence: {self.exact}/{self.snapshots}")
        if self.exact:
            print(self._line("exact sequence, full match", "exact_full", "exact_n"))
            print(self._line("exact sequence, prices only", "exact_px", "exact_n"))
        print(self._line("nearest below, full match", "floor_full", "near_n"))
        print(self._line("nearest below, prices only", "floor_px", "near_n"))
        print(self._line("nearest above, full match", "ceil_full", "near_n"))
        print(self._line("either neighbour, full match", "either_full", "near_n"))
        if self.unmatched:
            print(f"  unmatched (no reconstructed state nearby): {self.unmatched}")
        for example in self.examples:
            print(f"      {example}")


def levels_of(rows, depth: int) -> list[tuple[Decimal, Decimal]]:
    return [(Decimal(r[0]), Decimal(r[1])) for r in rows[:depth]]


def resolve_pending(pending, states, keys, newest: int, stats: "Stats") -> None:
    """Compare snapshots that the newly arrived state now brackets.

    A snapshot whose sequence sits between two reconstructed states cannot be
    judged until the state above it exists, so it waits here. Agreement with
    either neighbour means the book is correct and the two channels are simply
    out of step; agreement with neither is a genuine disagreement.
    """
    still_pending = []
    for sequence, remote in pending:
        if sequence > newest:
            still_pending.append((sequence, remote))
            continue
        below = bisect.bisect_right(keys, sequence) - 1
        above = bisect.bisect_left(keys, sequence)
        if below < 0 or above >= len(keys):
            stats.unmatched += 1
            continue
        stats.bump("near_n")
        floor_full, floor_px, detail = compare(states[keys[below]], remote)
        ceil_full, _, _ = compare(states[keys[above]], remote)
        stats.bump("floor_full", floor_full)
        stats.bump("floor_px", floor_px)
        stats.bump("ceil_full", ceil_full)
        stats.bump("either_full", int(bool(floor_full or ceil_full)))
        if not (floor_full or ceil_full):
            stats.record(f"seq={sequence} (neither neighbour) {detail}")
    pending[:] = still_pending


def compare(local, remote) -> tuple[int, int, str]:
    """Return (full match, price-only match, description of any difference)."""
    full, prices = 1, 1
    parts = []
    for side, (mine, theirs) in enumerate(zip(local, remote)):
        n = min(len(mine), len(theirs))
        if mine[:n] != theirs[:n]:
            full = 0
            name = "bid" if side == 0 else "ask"
            parts.append(f"{name} local={mine[:n]} snap={theirs[:n]}")
        if [p for p, _ in mine[:n]] != [p for p, _ in theirs[:n]]:
            prices = 0
    return full, prices, "; ".join(parts)


def book_levels(book: OrderBook, depth: int) -> tuple[list, list]:
    bids, asks = book.top(depth)
    return (
        [(Decimal(p), Decimal(s)) for p, s in bids],
        [(Decimal(p), Decimal(s)) for p, s in asks],
    )


async def run(venue: str, seconds: float, depth: int) -> Stats:
    stats = Stats()
    book = OrderBook()
    states: OrderedDict[int, tuple] = OrderedDict()
    keys: list[int] = []
    pending: list[tuple[int, tuple]] = []

    if venue == "okx":
        url = okx.WS_URL
        subs = [
            okx.subscribe_payload("books", "BTC-USDT-SWAP"),
            okx.subscribe_payload("books5", "BTC-USDT-SWAP"),
        ]
    else:
        url = bybit.WS_URL
        subs = [
            bybit.subscribe_payload("orderbook.50", "BTCUSDT"),
            bybit.subscribe_payload("orderbook.1", "BTCUSDT"),
        ]

    async with websockets.connect(url, max_size=32 * 1024 * 1024) as ws:
        for payload in subs:
            await ws.send(orjson.dumps(payload).decode())

        deadline = asyncio.get_event_loop().time() + seconds
        while asyncio.get_event_loop().time() < deadline:
            try:
                frame = await asyncio.wait_for(ws.recv(), timeout=5)
            except asyncio.TimeoutError:
                break
            if frame in ("pong", "ping"):
                continue
            message = orjson.loads(frame)

            if venue == "okx":
                channel = (message.get("arg") or {}).get("channel")
                data = message.get("data")
                if not data:
                    continue
                entry = data[0]
                if channel == "books":
                    parsed = okx.parse(message)
                    if parsed.msg_type == "snapshot":
                        book.apply_snapshot(parsed.bids, parsed.asks)
                    elif book.ready:
                        book.apply_update(parsed.bids, parsed.asks)
                    else:
                        continue
                    stats.diffs += 1
                    sequence = parsed.seq
                    states[sequence] = book_levels(book, depth)
                    keys.append(sequence)
                    resolve_pending(pending, states, keys, sequence, stats)
                    continue
                if channel != "books5" or not book.ready:
                    continue
                sequence = int(entry["seqId"])
                remote = (levels_of(entry["bids"], depth), levels_of(entry["asks"], depth))
            else:
                topic = message.get("topic") or ""
                data = message.get("data")
                if not data:
                    continue
                if topic.startswith("orderbook.50"):
                    parsed = bybit.parse(message)
                    if parsed.msg_type == "snapshot":
                        book.apply_snapshot(parsed.bids, parsed.asks)
                    elif book.ready:
                        book.apply_update(parsed.bids, parsed.asks)
                    else:
                        continue
                    stats.diffs += 1
                    sequence = parsed.aux_seq  # cross-topic sequence, not `u`
                    states[sequence] = book_levels(book, depth)
                    keys.append(sequence)
                    resolve_pending(pending, states, keys, sequence, stats)
                    continue
                if not topic.startswith("orderbook.1.") or not book.ready:
                    continue
                sequence = int(data["seq"])
                remote = (levels_of(data["b"], depth), levels_of(data["a"], depth))

            stats.snapshots += 1
            while len(states) > HISTORY:
                states.popitem(last=False)
                keys.pop(0)

            if sequence in states:
                stats.exact += 1
                stats.bump("exact_n")
                full, prices, detail = compare(states[sequence], remote)
                stats.bump("exact_full", full)
                stats.bump("exact_px", prices)
                if not full:
                    stats.record(f"seq={sequence} (exact) {detail}")
                continue

            # The sequence falls between two reconstructed states. The state
            # above it has not arrived yet, so the comparison is deferred until
            # a later diff brackets it.
            pending.append((sequence, remote))

    stats.unmatched += len(pending)
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate book against snapshot channel.")
    parser.add_argument("--venue", choices=["okx", "bybit"], required=True)
    parser.add_argument("--seconds", type=float, default=60)
    parser.add_argument("--depth", type=int, default=None,
                        help="default: 5 for OKX books5, 1 for Bybit orderbook.1")
    args = parser.parse_args()

    depth = args.depth or (5 if args.venue == "okx" else 1)
    print(f"{args.venue}: validating reconstruction against the snapshot channel "
          f"for {args.seconds:.0f}s")
    stats = asyncio.run(run(args.venue, args.seconds, depth))
    stats.report(args.venue, depth)


if __name__ == "__main__":
    main()

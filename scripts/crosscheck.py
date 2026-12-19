"""Cross-check a reconstructed book against an independent REST snapshot.

With no usable checksum on either public feed (see docs/correctness.md), this
is the strongest available statement about book correctness: rebuild the book
from the websocket stream, then ask the exchange's REST endpoint for the same
book and compare.

Two things make the comparison harder than it looks.

1. The race. The book moves constantly and a REST round trip takes tens to
   hundreds of milliseconds, so the two never describe the same instant.
   Neither venue lets that be eliminated: OKX's /api/v5/market/books returns no
   sequence id at all, and Bybit's /v5/market/orderbook returns a `u` that,
   measured on 2026-12-19, numbers in a different space from the websocket `u`
   on orderbook.50 (REST ~3.98e6 against websocket ~1.57e7 at the same moment).

2. Position is the wrong unit. One price level created near the top shifts
   every index below it, so a positional comparison reports ~50% disagreement
   for a book that differs by a single level. Prices are therefore compared as
   a set, not by index.

What is reported:

* price ladder: how much of the set of price levels is shared, counted only
  within the price range both sides cover (the 25th level sits at a different
  price on each side, and that boundary is an artefact, not a defect).
* sizes: of the price levels present in both, how many carry the same size.

A dropped or misapplied diff corrupts the ladder and keeps it corrupted. Sizes
differ constantly from the race alone, so size agreement is the weaker signal
and is reported separately rather than mixed in.

Usage:
    python scripts/crosscheck.py --venue bybit --probes 5
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import urllib.request
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import orjson  # noqa: E402
import websockets  # noqa: E402

from mdr import bybit, okx  # noqa: E402
from mdr.book import OrderBook  # noqa: E402


def fetch(url: str) -> dict:
    # OKX answers an unidentified client with 403.
    request = urllib.request.Request(
        url, headers={"User-Agent": "market-data-recorder/0.1"}
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read())


def to_map(rows, depth: int) -> dict[Decimal, Decimal]:
    return {Decimal(r[0]): Decimal(r[1]) for r in rows[:depth]}


def compare_side(local: dict, remote: dict, is_bid: bool) -> dict[str, int]:
    """Set comparison restricted to the price range both sides cover."""
    if not local or not remote:
        return {"shared": 0, "total": 0, "size_match": 0, "size_total": 0}

    if is_bid:  # bids run downwards; the shallower floor wins
        bound = max(min(local), min(remote))
        local = {p: s for p, s in local.items() if p >= bound}
        remote = {p: s for p, s in remote.items() if p >= bound}
    else:  # asks run upwards
        bound = min(max(local), max(remote))
        local = {p: s for p, s in local.items() if p <= bound}
        remote = {p: s for p, s in remote.items() if p <= bound}

    shared = set(local) & set(remote)
    union = set(local) | set(remote)
    size_match = sum(1 for p in shared if local[p] == remote[p])
    return {
        "shared": len(shared),
        "total": len(union),
        "size_match": size_match,
        "size_total": len(shared),
    }


VENUES = {
    "okx": {
        "adapter": okx,
        "symbol": "BTC-USDT-SWAP",
        "channel": "books",
        "rest": "https://www.okx.com/api/v5/market/books?instId={symbol}&sz=400",
        "extract": lambda p: (p["data"][0]["bids"], p["data"][0]["asks"]),
        "every": 60,
    },
    "bybit": {
        "adapter": bybit,
        "symbol": "BTCUSDT",
        "channel": "orderbook.50",
        "rest": bybit.REST_SNAPSHOT_URL + "?category=linear&symbol={symbol}&limit=50",
        "extract": lambda p: (p["result"]["b"], p["result"]["a"]),
        "every": 300,
    },
}


def _pct(hit: int, total: int) -> str:
    return f"{hit}/{total} ({hit / total * 100:5.1f}%)" if total else "n/a"


async def cross_check(
    venue: str, symbol: str, probes: int, depth: int, verbose: bool = False
) -> dict:
    spec = VENUES[venue]
    adapter = spec["adapter"]
    url = spec["rest"].format(symbol=symbol)
    book = OrderBook()
    totals = {"shared": 0, "total": 0, "size_match": 0, "size_total": 0}
    applied = 0
    done = 0

    async with websockets.connect(adapter.WS_URL, max_size=32 * 1024 * 1024) as ws:
        await ws.send(orjson.dumps(adapter.subscribe_payload(spec["channel"], symbol)).decode())
        while done < probes:
            message = adapter.parse(orjson.loads(await ws.recv()))
            if message.kind != "book":
                continue
            if message.msg_type == "snapshot":
                book.apply_snapshot(message.bids, message.asks)
            elif book.ready:
                book.apply_update(message.bids, message.asks)
            else:
                continue
            applied += 1
            if applied < 20 or applied % spec["every"] != 0:
                continue

            remote = await asyncio.to_thread(fetch, url)
            remote_bids, remote_asks = spec["extract"](remote)
            local_bids, local_asks = book.top(depth)

            probe = dict.fromkeys(totals, 0)
            sides = (
                (dict((Decimal(p), Decimal(s)) for p, s in local_bids),
                 to_map(remote_bids, depth), True),
                (dict((Decimal(p), Decimal(s)) for p, s in local_asks),
                 to_map(remote_asks, depth), False),
            )
            for local_map, remote_map, is_bid in sides:
                for key, value in compare_side(local_map, remote_map, is_bid).items():
                    probe[key] += value
            for key, value in probe.items():
                totals[key] += value
            done += 1
            print(f"  probe {done}: price ladder {_pct(probe['shared'], probe['total'])}, "
                  f"sizes {_pct(probe['size_match'], probe['size_total'])}")
            if verbose:
                missing = set(sides[0][1]) - set(sides[0][0])
                extra = set(sides[0][0]) - set(sides[0][1])
                if missing or extra:
                    print(f"      bid levels in REST only: {sorted(missing, reverse=True)[:4]}")
                    print(f"      bid levels local only:   {sorted(extra, reverse=True)[:4]}")
    return totals


def main() -> None:
    parser = argparse.ArgumentParser(description="Cross-check book against REST.")
    parser.add_argument("--venue", choices=sorted(VENUES), required=True)
    parser.add_argument("--symbol", default=None)
    parser.add_argument("--probes", type=int, default=5)
    parser.add_argument("--depth", type=int, default=25)
    parser.add_argument("--verbose", action="store_true", help="show differing levels")
    args = parser.parse_args()

    symbol = args.symbol or VENUES[args.venue]["symbol"]
    print(f"{args.venue}:{symbol} REST cross-check, {args.probes} probes, depth {args.depth}")
    totals = asyncio.run(
        cross_check(args.venue, symbol, args.probes, args.depth, args.verbose)
    )
    print(f"  overall price ladder: {_pct(totals['shared'], totals['total'])}")
    print(f"  overall sizes:        {_pct(totals['size_match'], totals['size_total'])}")


if __name__ == "__main__":
    main()

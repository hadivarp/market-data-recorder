"""Test whether snapshot mismatches are timing or a wrong book.

Bybit's `orderbook.1` snapshots rarely match the reconstructed book exactly on
size, while agreeing on price ~96% of the time. The convenient explanation is
that the two channels are throttled independently and are simply out of step.
That is a hypothesis, and this script is the test of it.

The hypothesis makes a falsifiable prediction. If the book is correct and only
the timing differs, then a snapshot that does not match the nearest preceding
state should match some *nearby* state exactly, at a small and fairly
consistent offset. If the book is actually wrong, no neighbour will match, and
the disagreement will persist across the whole neighbourhood.

So for every snapshot this searches the reconstructed states within +/-K
positions of the nearest one and reports where, if anywhere, an exact match is
found.

OKX is included as a control. Its snapshots match exactly at offset 0, so the
method should report offset 0 for essentially all of them. A control that
fails means the method is broken, not the venue.

    python scripts/snapshot_lag.py --venue bybit --seconds 240
"""

from __future__ import annotations

import argparse
import asyncio
import bisect
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import orjson  # noqa: E402
import websockets  # noqa: E402

from mdr import bybit, okx  # noqa: E402
from mdr.book import OrderBook  # noqa: E402

VENUES = {
    "okx": {
        "adapter": okx, "symbol": "BTC-USDT-SWAP",
        "diff": "books", "snap": "books5", "depth": 5,
    },
    "bybit": {
        "adapter": bybit, "symbol": "BTCUSDT",
        "diff": "orderbook.50", "snap": "orderbook.1", "depth": 1,
    },
}


def levels(rows, depth: int) -> list[tuple[Decimal, Decimal]]:
    return [(Decimal(r[0]), Decimal(r[1])) for r in rows[:depth]]


def same(a, b) -> bool:
    n = min(len(a), len(b))
    return n > 0 and a[:n] == b[:n]


def prices_same(a, b) -> bool:
    n = min(len(a), len(b))
    return n > 0 and [p for p, _ in a[:n]] == [p for p, _ in b[:n]]


async def run(venue: str, seconds: float, window: int) -> dict:
    spec = VENUES[venue]
    adapter = spec["adapter"]
    depth = spec["depth"]
    symbol = spec["symbol"]

    book = OrderBook()
    keys: list[int] = []
    states: list[tuple[list, list]] = []
    pending: list[tuple[int, list, list]] = []

    offsets: Counter[int] = Counter()
    never_match: list[str] = []
    # Outcomes in sequence order. A wrong book diverges and stays diverged, so
    # failures would come in long runs; timing noise gives isolated ones.
    outcomes: list[bool] = []
    stats = {
        "snapshots": 0, "resolved": 0, "matched_any": 0, "matched_at_zero": 0,
        "never_matched": 0, "price_ok_at_best": 0, "unresolvable": 0,
    }

    def resolve(force: bool = False) -> None:
        still = []
        for seq, rb, ra in pending:
            i = bisect.bisect_right(keys, seq) - 1
            if i < 0:
                stats["unresolvable"] += 1
                continue
            # Wait until enough later states exist to look forward.
            if not force and i + window >= len(keys):
                still.append((seq, rb, ra))
                continue
            lo, hi = max(0, i - window), min(len(keys) - 1, i + window)
            best = None
            for j in range(lo, hi + 1):
                lb, la = states[j]
                if same(lb, rb) and same(la, ra):
                    offset = j - i
                    if best is None or abs(offset) < abs(best):
                        best = offset
            stats["resolved"] += 1
            outcomes.append(best is not None)
            if best is None:
                stats["never_matched"] += 1
                lb, la = states[i]
                if prices_same(lb, rb) and prices_same(la, ra):
                    stats["price_ok_at_best"] += 1
                if len(never_match) < 6:
                    never_match.append(
                        f"seq={seq} nearest_local_bid={lb[:1]} snap_bid={rb[:1]} "
                        f"nearest_local_ask={la[:1]} snap_ask={ra[:1]}"
                    )
            else:
                stats["matched_any"] += 1
                offsets[best] += 1
                if best == 0:
                    stats["matched_at_zero"] += 1
        pending[:] = still

    async with websockets.connect(adapter.WS_URL, max_size=32 * 1024 * 1024) as ws:
        for channel in (spec["diff"], spec["snap"]):
            await ws.send(orjson.dumps(adapter.subscribe_payload(channel, symbol)).decode())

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
                if channel == spec["diff"]:
                    parsed = adapter.parse(message)
                    if parsed.msg_type == "snapshot":
                        book.apply_snapshot(parsed.bids, parsed.asks)
                    elif book.ready:
                        book.apply_update(parsed.bids, parsed.asks)
                    else:
                        continue
                    seq = parsed.seq
                elif channel == spec["snap"]:
                    if not book.ready:
                        continue
                    stats["snapshots"] += 1
                    pending.append((int(entry["seqId"]),
                                    levels(entry["bids"], depth),
                                    levels(entry["asks"], depth)))
                    resolve()
                    continue
                else:
                    continue
            else:
                topic = message.get("topic") or ""
                data = message.get("data")
                if not data:
                    continue
                if topic.startswith(spec["diff"]):
                    parsed = adapter.parse(message)
                    if parsed.msg_type == "snapshot":
                        book.apply_snapshot(parsed.bids, parsed.asks)
                    elif book.ready:
                        book.apply_update(parsed.bids, parsed.asks)
                    else:
                        continue
                    seq = parsed.aux_seq  # the cross-topic sequence
                elif topic.startswith(spec["snap"] + "."):
                    if not book.ready:
                        continue
                    stats["snapshots"] += 1
                    pending.append((int(data["seq"]),
                                    levels(data["b"], depth),
                                    levels(data["a"], depth)))
                    resolve()
                    continue
                else:
                    continue

            if seq < 0:
                continue
            bids, asks = book.top(depth)
            keys.append(seq)
            states.append(([(Decimal(p), Decimal(s)) for p, s in bids],
                           [(Decimal(p), Decimal(s)) for p, s in asks]))

    resolve(force=True)

    runs: Counter[int] = Counter()
    current = 0
    for matched in outcomes:
        if matched:
            if current:
                runs[current] += 1
            current = 0
        else:
            current += 1
    if current:
        runs[current] += 1

    return {"stats": stats, "offsets": offsets, "never_match": never_match,
            "window": window, "depth": depth, "runs": runs}


def report(venue: str, result: dict) -> None:
    s = result["stats"]
    resolved = s["resolved"]
    print(f"\n{venue}: {s['snapshots']} snapshots seen, {resolved} resolved "
          f"(window +/-{result['window']} states, depth {result['depth']})")
    if not resolved:
        print("  nothing resolved")
        return
    pct = lambda n: f"{n}/{resolved} ({n / resolved * 100:.2f}%)"  # noqa: E731
    print(f"  exact match at the nearest state (offset 0): {pct(s['matched_at_zero'])}")
    print(f"  exact match at SOME nearby state:            {pct(s['matched_any'])}")
    print(f"  no match anywhere in the window:             {pct(s['never_matched'])}")
    if s["never_matched"]:
        print(f"    of those, prices still agreed:             "
              f"{s['price_ok_at_best']}/{s['never_matched']}")
    print("  offset of the matching state (negative = our book is behind):")
    for offset, count in sorted(result["offsets"].items()):
        bar = "#" * max(1, round(count / max(result["offsets"].values()) * 40))
        print(f"    {offset:+3d}  {count:6d}  {bar}")
    runs = result.get("runs") or Counter()
    if runs:
        total_runs = sum(runs.values())
        longest = max(runs)
        singles = runs.get(1, 0)
        print("  consecutive runs of non-matching snapshots:")
        print(f"    runs total        {total_runs}")
        print(f"    isolated (len 1)  {singles} ({singles / total_runs * 100:.1f}% of runs)")
        print(f"    longest run       {longest}")
        for length in sorted(runs)[:8]:
            print(f"      length {length:3d}  x{runs[length]}")
        print("  a book that is genuinely wrong diverges and stays diverged,")
        print("  so sustained runs would be the signature of a real defect.")
    for example in result["never_match"]:
        print(f"      {example}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--venue", choices=sorted(VENUES) + ["both"], default="both")
    parser.add_argument("--seconds", type=float, default=240)
    parser.add_argument("--window", type=int, default=10)
    args = parser.parse_args()

    venues = sorted(VENUES) if args.venue == "both" else [args.venue]
    for venue in venues:
        report(venue, asyncio.run(run(venue, args.seconds, args.window)))


if __name__ == "__main__":
    main()

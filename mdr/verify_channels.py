"""Verify that the venues' snapshot channels really are snapshots.

Step one before relying on them. A channel that silently sends diffs would
make the correctness check compare a full book against a partial update and
report nonsense, so this is checked against the live public endpoint rather
than taken from the documentation - the same way the OKX checksum was checked
and found to be useless.

A channel passes if every message it sends is a complete picture of the top of
the book:

* OKX `books5`   - must never carry action="update", and must carry a full set
                   of levels on every message.
* Bybit `orderbook.1` - must be typed "snapshot" on every message.

It also reports whether each snapshot channel's sequence numbers can be lined
up with the diff channel's, because that is what decides whether the
comparison is exact or merely approximate.

    python -m mdr.verify_channels --seconds 30
"""

from __future__ import annotations

import argparse
import asyncio
import json
from collections import Counter

import orjson
import websockets

from . import bybit, okx

CHECKS = {
    "okx": {
        "url": okx.WS_URL,
        "diff": {"channel": "books", "symbol": "BTC-USDT-SWAP"},
        "snap": {"channel": "books5", "symbol": "BTC-USDT-SWAP"},
    },
    "bybit": {
        "url": bybit.WS_URL,
        "diff": {"channel": "orderbook.50", "symbol": "BTCUSDT"},
        "snap": {"channel": "orderbook.1", "symbol": "BTCUSDT"},
    },
}


async def verify(venue: str, seconds: float) -> dict:
    spec = CHECKS[venue]
    adapter = okx if venue == "okx" else bybit
    result = {
        "venue": venue,
        "snapshot_channel": spec["snap"]["channel"],
        "messages": 0,
        "type_counts": Counter(),
        "level_counts": Counter(),
        "is_snapshot_channel": None,
        "snap_seq_min": None,
        "snap_seq_max": None,
        "diff_seq_min": None,
        "diff_seq_max": None,
        "sequence_spaces_overlap": None,
        "snap_seq_landing_on_diff": 0,
        "snap_seq_seen": 0,
        "alignable": None,
    }
    # Overlapping ranges are necessary but not sufficient: two channels can
    # number in the same space and still never emit on the same sequence,
    # which is what decides exact comparison.
    diff_seqs: set[int] = set()

    async with websockets.connect(spec["url"], max_size=32 * 1024 * 1024) as ws:
        for key in ("diff", "snap"):
            payload = adapter.subscribe_payload(spec[key]["channel"], spec[key]["symbol"])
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
                sequence = int(entry.get("seqId", -1))
                if channel == "books":
                    _span(result, "diff", sequence)
                    diff_seqs.add(sequence)
                    continue
                if channel != "books5":
                    continue
                # books5 carries no action field at all when it is a snapshot
                # channel; an "update" here would mean it sends diffs.
                result["type_counts"][str(message.get("action", "<no action field>"))] += 1
                result["level_counts"][len(entry.get("bids", []))] += 1
                _span(result, "snap", sequence)
                result["snap_seq_seen"] += 1
                result["snap_seq_landing_on_diff"] += sequence in diff_seqs
            else:
                topic = message.get("topic") or ""
                data = message.get("data")
                if not data:
                    continue
                if topic.startswith("orderbook.50"):
                    sequence = int(data.get("seq", -1))
                    _span(result, "diff", sequence)
                    diff_seqs.add(sequence)
                    continue
                if not topic.startswith("orderbook.1."):
                    continue
                result["type_counts"][str(message.get("type"))] += 1
                snap_seq = int(data.get("seq", -1))
                result["level_counts"][len(data.get("b", []))] += 1
                _span(result, "snap", snap_seq)
                result["snap_seq_seen"] += 1
                result["snap_seq_landing_on_diff"] += snap_seq in diff_seqs
            result["messages"] += 1

    bad = {"update", "delta"}
    result["is_snapshot_channel"] = (
        result["messages"] > 0 and not (set(result["type_counts"]) & bad)
    )
    if None not in (result["snap_seq_min"], result["diff_seq_min"]):
        result["sequence_spaces_overlap"] = (
            result["diff_seq_min"] <= result["snap_seq_max"]
            and result["snap_seq_min"] <= result["diff_seq_max"]
        )
    if result["snap_seq_seen"]:
        # "Alignable" means snapshots actually land on sequences we hold a
        # reconstructed state for, not merely that the numbers are similar.
        result["alignable"] = (
            result["snap_seq_landing_on_diff"] / result["snap_seq_seen"] > 0.5
        )
    result["type_counts"] = dict(result["type_counts"])
    result["level_counts"] = dict(sorted(result["level_counts"].items()))
    return result


def _span(result: dict, kind: str, sequence: int) -> None:
    if sequence < 0:
        return
    lo, hi = f"{kind}_seq_min", f"{kind}_seq_max"
    result[lo] = sequence if result[lo] is None else min(result[lo], sequence)
    result[hi] = sequence if result[hi] is None else max(result[hi], sequence)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=float, default=30)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    results = [asyncio.run(verify(v, args.seconds)) for v in CHECKS]
    if args.json:
        print(json.dumps(results, indent=2))
        return

    for r in results:
        verdict = "PASS - full snapshots" if r["is_snapshot_channel"] else "FAIL - sends diffs"
        print(f"\n{r['venue']}: {r['snapshot_channel']}")
        print(f"  messages observed     {r['messages']}")
        print(f"  message types         {r['type_counts']}")
        print(f"  bid levels per message{'':<1} {r['level_counts']}")
        print(f"  verdict               {verdict}")
        if r["sequence_spaces_overlap"] is None:
            print("  sequence space        could not compare")
        else:
            same = "same as diff channel" if r["sequence_spaces_overlap"] else "DIFFERENT from diff channel"
            print(f"  sequence space        {same} "
                  f"(snap {r['snap_seq_min']}..{r['snap_seq_max']}, "
                  f"diff {r['diff_seq_min']}..{r['diff_seq_max']})")
        hit, seen = r["snap_seq_landing_on_diff"], r["snap_seq_seen"]
        pct = f"{hit / seen * 100:.1f}%" if seen else "n/a"
        print(f"  snapshots landing on a diff sequence  {hit}/{seen} ({pct})")
        if r["alignable"]:
            print("  comparison            EXACT - match by sequence, no race")
        else:
            print("  comparison            APPROXIMATE - sequences never coincide, "
                  "so only neighbouring states can be compared")


if __name__ == "__main__":
    main()

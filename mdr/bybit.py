"""Bybit v5 linear `orderbook.50` adapter.

Bybit sends no checksum. The only correctness signals available in the stream
itself are:

* `u`, an update id that must increase by exactly one between deltas;
* `seq`, a cross-topic sequence used to order messages, not to prove depth;
* a `snapshot` frame, which resets the book.

That is strictly weaker than OKX. Sequence continuity proves no message was
dropped in transit; it does not prove the book is right, because a
misapplication on our side leaves the sequence perfectly intact. The README
says so plainly, and evening 2 adds periodic REST snapshot cross-checks as the
nearest available substitute.
"""

from __future__ import annotations

import os

from .feed import NO_SEQ, ParsedMessage, Trade

WS_URL = os.environ.get("MDR_BYBIT_WS_URL", "wss://stream.bybit.com/v5/public/linear")
REST_SNAPSHOT_URL = os.environ.get(
    "MDR_BYBIT_REST_URL", "https://api.bybit.com/v5/market/orderbook"
)

EXCHANGE = "bybit"


def subscribe_payload(channel: str, symbol: str) -> dict:
    return {"op": "subscribe", "args": [f"{channel}.{symbol}"]}


def unsubscribe_payload(channel: str, symbol: str) -> dict:
    return {"op": "unsubscribe", "args": [f"{channel}.{symbol}"]}


def parse(message: dict) -> ParsedMessage:
    """Normalise one decoded Bybit frame."""
    op = message.get("op")
    if op is not None:
        detail = message.get("ret_msg") or message.get("retMsg") or ""
        return ParsedMessage(kind="control", msg_type=str(op), detail=str(detail))

    topic = message.get("topic")
    data = message.get("data")
    if not topic or not data:
        return ParsedMessage(kind="ignore", msg_type=str(message.get("type", "")))

    frame_type = message.get("type", "snapshot")
    return ParsedMessage(
        kind="book",
        msg_type="snapshot" if frame_type == "snapshot" else "update",
        symbol=str(data.get("s", "")),
        exch_ms=int(message.get("ts", 0) or 0),
        seq=int(data.get("u", NO_SEQ)),
        prev_seq=NO_SEQ,  # Bybit does not name the predecessor; u-1 is implied.
        aux_seq=int(data.get("seq", NO_SEQ)),
        bids=data.get("b", []),
        asks=data.get("a", []),
        checksum=None,
    )


def sequence_gap(previous_seq: int, message: ParsedMessage) -> str | None:
    """Return a description of the sequence break, or None if continuous.

    `u` must advance by exactly one between deltas. A `u` of 1 means the
    exchange restarted the service and a fresh snapshot follows, so it is a
    reset rather than a gap.
    """
    if message.msg_type == "snapshot" or previous_seq == NO_SEQ:
        return None
    if message.seq == 1:
        return None
    if message.seq != previous_seq + 1:
        return f"expected u={previous_seq + 1}, got {message.seq}"
    return None


def parse_trades(message: dict) -> list[Trade]:
    """Normalise a Bybit `publicTrade` frame.

    `S` is the taker's side, so "Buy" means a taker lifted the ask. `i` is the
    venue's trade id and `T` the exchange timestamp in milliseconds; the frame
    carries its own `ts` as well, but the per-trade `T` is the one that belongs
    to the print.
    """
    trades: list[Trade] = []
    for entry in message.get("data") or []:
        price, size = entry.get("p"), entry.get("v")
        if price is None or size is None:
            continue
        trades.append(Trade(
            trade_id=str(entry.get("i", "")),
            exch_ms=int(entry.get("T", 0) or 0),
            side=str(entry.get("S", "")).lower(),
            price=str(price),
            size=str(size),
        ))
    return trades

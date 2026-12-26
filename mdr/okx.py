"""OKX v5 public `books` channel adapter.

The `books` channel is a 400-level book. It provides `seqId` / `prevSeqId`,
so every update names its predecessor and a dropped message is provable rather
than merely suspected.

It does NOT provide a usable checksum. Measured on 2026-12-19 against
wss://ws.okx.com:8443/ws/v5/public, every `books` message carries a `checksum`
field whose value is 0 (243/243 messages, and 579/579 in a separate 60-second
run). The OKX channels that do carry a real CRC32 are `books-l2-tbt` and
`books50-l2-tbt`, and both answer an unauthenticated subscribe with
`60011 Please log in`; they additionally require VIP4/VIP5 account tiers.

The CRC32 implementation below is kept because it is the documented algorithm
and costs nothing to retain, but on the public endpoint it has no input to
verify against. See docs/correctness.md for what is used instead.
"""

from __future__ import annotations

import os
import zlib

from .book import OrderBook
from .feed import NO_SEQ, ParsedMessage, Trade

# OKX sends a notice on connect that port 8443 is being retired in favour of
# 443. Caught by recording control messages to feed_events rather than by
# reading release notes.
WS_URL = os.environ.get("MDR_OKX_WS_URL", "wss://ws.okx.com:443/ws/v5/public")
CHECKSUM_DEPTH = 25

EXCHANGE = "okx"


def subscribe_payload(channel: str, symbol: str) -> dict:
    return {"op": "subscribe", "args": [{"channel": channel, "instId": symbol}]}


def checksum_input(book: OrderBook, depth: int = CHECKSUM_DEPTH) -> str:
    """Build the exact string OKX runs CRC32 over.

    Levels are interleaved bid, ask, bid, ask ... each contributing
    "price:size" using the strings as the exchange sent them. When one side is
    shorter than `depth`, its missing entries are simply skipped.
    """
    bids, asks = book.top(depth)
    parts: list[str] = []
    for i in range(depth):
        if i < len(bids):
            parts.append(bids[i][0])
            parts.append(bids[i][1])
        if i < len(asks):
            parts.append(asks[i][0])
            parts.append(asks[i][1])
    return ":".join(parts)


def compute_checksum(book: OrderBook, depth: int = CHECKSUM_DEPTH) -> int:
    """CRC32 of the checksum input, as a signed 32-bit integer like OKX sends."""
    value = zlib.crc32(checksum_input(book, depth).encode())
    return value - 0x100000000 if value >= 0x80000000 else value


def _checksum_or_none(value) -> int | None:
    if value is None:
        return None
    value = int(value)
    return None if value == 0 else value


def unsubscribe_payload(channel: str, symbol: str) -> dict:
    return {"op": "unsubscribe", "args": [{"channel": channel, "instId": symbol}]}


def parse(message: dict) -> ParsedMessage:
    """Normalise one decoded OKX frame."""
    if "event" in message:
        detail = message.get("msg") or message.get("event", "")
        return ParsedMessage(
            kind="control", msg_type=str(message.get("event")), detail=str(detail)
        )

    arg = message.get("arg") or {}
    data = message.get("data") or []
    if not data:
        return ParsedMessage(kind="ignore", msg_type=str(message.get("action", "")))

    entry = data[0]
    action = message.get("action", "snapshot")
    return ParsedMessage(
        kind="book",
        msg_type="snapshot" if action == "snapshot" else "update",
        symbol=str(arg.get("instId", "")),
        exch_ms=int(entry.get("ts", 0) or 0),
        seq=int(entry.get("seqId", NO_SEQ)),
        prev_seq=int(entry.get("prevSeqId", NO_SEQ)),
        aux_seq=NO_SEQ,
        bids=entry.get("bids", []),
        asks=entry.get("asks", []),
        # A checksum of 0 means "not provided on this channel" (see module
        # docstring), so it is normalised to None rather than being compared
        # and counted as a mismatch. A genuine CRC32 of 0 is possible but
        # occurs for roughly 1 in 4.3e9 book states.
        checksum=_checksum_or_none(entry.get("checksum")),
    )


def sequence_gap(previous_seq: int, message: ParsedMessage) -> str | None:
    """Return a description of the sequence break, or None if continuous.

    OKX chains updates explicitly: prevSeqId must equal the seqId we last saw.
    Two documented exceptions are not gaps:
      * prevSeqId == -1 means the sequence was reset by the exchange.
      * seqId == prevSeqId is a repeat push with no book change.
    """
    if message.msg_type == "snapshot" or previous_seq == NO_SEQ:
        return None
    if message.prev_seq == NO_SEQ:
        return None
    if message.seq == message.prev_seq:
        return None
    if message.prev_seq != previous_seq:
        return f"expected prevSeqId={previous_seq}, got {message.prev_seq}"
    return None


def parse_trades(message: dict) -> list[Trade]:
    """Normalise an OKX `trades` frame.

    One frame can carry several prints. OKX's `side` is already the taker's
    side, so it needs no inversion.
    """
    trades: list[Trade] = []
    for entry in message.get("data") or []:
        price, size = entry.get("px"), entry.get("sz")
        if price is None or size is None:
            continue
        trades.append(Trade(
            trade_id=str(entry.get("tradeId", "")),
            exch_ms=int(entry.get("ts", 0) or 0),
            side=str(entry.get("side", "")).lower(),
            price=str(price),
            size=str(size),
        ))
    return trades

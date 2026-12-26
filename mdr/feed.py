"""Shared types for exchange feed adapters."""

from __future__ import annotations

from dataclasses import dataclass, field

# Sentinel for "this venue does not provide that sequence field".
NO_SEQ = -1


@dataclass(slots=True)
class ParsedMessage:
    """One websocket message, normalised across venues.

    `raw_payload` is kept byte-for-byte: it is what lands in raw_messages and
    what evening 3's deterministic replay reads back.
    """

    kind: str  # "book" | "control" | "ignore"
    msg_type: str = "unknown"  # "snapshot" | "update" | event name
    symbol: str = ""
    exch_ms: int = 0
    seq: int = NO_SEQ
    prev_seq: int = NO_SEQ
    aux_seq: int = NO_SEQ
    bids: list = field(default_factory=list)
    asks: list = field(default_factory=list)
    checksum: int | None = None
    detail: str = ""


@dataclass(slots=True)
class Trade:
    """One public trade print, normalised across venues.

    `side` is the aggressor's side: "buy" means a taker lifted the ask, "sell"
    means a taker hit the bid. That is the direction the conservative fill rule
    in mdr/strategy.py needs, because a resting bid is consumed by sells.

    Price and size stay as the strings the venue sent, for the same reason the
    book does: converting once at the database boundary leaves no room for a
    rounding difference to appear between the recorded and the replayed value.
    """

    trade_id: str
    exch_ms: int
    side: str
    price: str
    size: str

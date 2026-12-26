"""Deterministic replay of recorded order books.

The point of storing every raw message is that the book can be rebuilt from
them later, and rebuilt *identically* every time. Without that, a backtest is
not reproducible: the same input would quietly produce different books on
different runs, and any result computed from them would be unverifiable.

Three things make the replay deterministic:

* **A total order on the input.** Messages are read in (recv_ns, seq,
  msg_hash) order. The timestamp alone is not enough - two messages can share
  a nanosecond - so the sequence number and then the content hash break ties.
  The hash is content-derived rather than Python's salted hash(), so the order
  is the same in every process.
* **No floating point.** Levels are carried as the exchange's own strings and
  compared as strings. Nothing is parsed to float on the way through, so there
  is no rounding to disagree about.
* **No wall-clock or random input.** The engine below touches neither. Its
  output is a function of the rows it is given and nothing else.

Gaps are not bridged. If the recorded stream has a sequence break - because
the connection dropped, or the machine slept - the replay does exactly what
the live recorder did: throws the book away and waits for the next recorded
snapshot. Inventing the missing state would make the replay smooth and wrong.

    python -m mdr.replay --start '2026-12-21 06:00:00' --end '2026-12-21 06:10:00' --every 60
"""

from __future__ import annotations

import argparse
import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable, Iterator

import orjson

from . import bybit, okx
from .book import OrderBook
from .ch import connect
from .config import Config, load_config
from .feed import NO_SEQ

ADAPTERS = {"okx": okx, "bybit": bybit}

# The columns the replay needs, in the order the engine expects them.
REPLAY_COLUMNS = [
    "exchange", "symbol", "channel", "msg_type",
    "recv_ns", "exch_ms", "seq", "prev_seq", "aux_seq", "msg_hash", "payload",
]


@dataclass(frozen=True, slots=True)
class BookState:
    """The reconstructed book after one message, as replay produces it."""

    exchange: str
    symbol: str
    msg_type: str
    recv_ns: int
    seq: int
    prev_seq: int
    bid_px: tuple[str, ...]
    bid_sz: tuple[str, ...]
    ask_px: tuple[str, ...]
    ask_sz: tuple[str, ...]
    bid_levels: int
    ask_levels: int

    def canonical(self) -> bytes:
        """A byte string that fully determines this state.

        Prices and sizes go in as the exchange wrote them. Formatting them
        from parsed numbers would make the digest depend on the formatter
        rather than on the data.
        """
        parts = [
            self.exchange, self.symbol, self.msg_type,
            str(self.recv_ns), str(self.seq), str(self.prev_seq),
            ",".join(f"{p}:{s}" for p, s in zip(self.bid_px, self.bid_sz)),
            ",".join(f"{p}:{s}" for p, s in zip(self.ask_px, self.ask_sz)),
            str(self.bid_levels), str(self.ask_levels),
        ]
        return "|".join(parts).encode()

    def digest(self) -> str:
        return hashlib.blake2b(self.canonical(), digest_size=16).hexdigest()

    @property
    def best_bid(self) -> str | None:
        return self.bid_px[0] if self.bid_px else None

    @property
    def best_ask(self) -> str | None:
        return self.ask_px[0] if self.ask_px else None


@dataclass
class ReplayStats:
    messages: int = 0
    snapshots: int = 0
    updates_applied: int = 0
    updates_skipped: int = 0
    sequence_gaps: int = 0
    states: int = 0
    first_ns: int = 0
    last_ns: int = 0

    @property
    def warmup_messages(self) -> int:
        """Updates discarded because no snapshot had been seen yet."""
        return self.updates_skipped


class Replayer:
    """Rebuilds one instrument's book from recorded messages.

    Pure: no database, no clock, no randomness. Feed it rows, get states.
    """

    def __init__(self, exchange: str, symbol: str, depth: int = 25) -> None:
        self.exchange = exchange
        self.symbol = symbol
        self.depth = depth
        self.adapter = ADAPTERS[exchange]
        self.book = OrderBook()
        self.last_seq = NO_SEQ
        self.awaiting_snapshot = True
        self.stats = ReplayStats()
        self.gap_details: list[str] = []

    def feed(self, row: dict) -> BookState | None:
        """Apply one recorded message. Returns the resulting state, if any."""
        self.stats.messages += 1
        recv_ns = int(row["recv_ns"])
        if not self.stats.first_ns:
            self.stats.first_ns = recv_ns
        self.stats.last_ns = recv_ns

        # The stored payload is parsed with the same adapter code the live
        # recorder used. Rebuilding the message from the indexed columns
        # instead would let replay and recording drift apart silently.
        payload = row["payload"]
        if isinstance(payload, str):
            payload = payload.encode()
        message = self.adapter.parse(orjson.loads(payload))
        if message.kind != "book":
            return None
        bids, asks = message.bids, message.asks

        gap = self.adapter.sequence_gap(self.last_seq, message)
        if gap and not self.awaiting_snapshot:
            # Exactly what the live recorder did: discard the book and wait
            # for the next recorded snapshot. Never interpolate across it.
            self.stats.sequence_gaps += 1
            if len(self.gap_details) < 50:
                self.gap_details.append(f"seq={message.seq}: {gap}")
            self.book.clear()
            self.last_seq = NO_SEQ
            self.awaiting_snapshot = True
            return None

        if message.msg_type == "snapshot":
            self.book.apply_snapshot(bids, asks)
            self.awaiting_snapshot = False
            self.stats.snapshots += 1
        else:
            if self.awaiting_snapshot or not self.book.ready:
                self.stats.updates_skipped += 1
                return None
            self.book.apply_update(bids, asks)
            self.stats.updates_applied += 1

        self.last_seq = message.seq
        top_bids, top_asks = self.book.top(self.depth)
        self.stats.states += 1
        return BookState(
            exchange=self.exchange,
            symbol=self.symbol,
            msg_type=message.msg_type,
            recv_ns=recv_ns,
            seq=message.seq,
            prev_seq=message.prev_seq,
            bid_px=tuple(level[0] for level in top_bids),
            bid_sz=tuple(level[1] for level in top_bids),
            ask_px=tuple(level[0] for level in top_asks),
            ask_sz=tuple(level[1] for level in top_asks),
            bid_levels=len(self.book.bids),
            ask_levels=len(self.book.asks),
        )

    def run(self, rows: Iterable[dict]) -> Iterator[BookState]:
        for row in rows:
            state = self.feed(row)
            if state is not None:
                yield state


def window_digest(states: Iterable[BookState]) -> tuple[str, int]:
    """One digest over every state in order, plus how many there were."""
    running = hashlib.blake2b(digest_size=16)
    count = 0
    for state in states:
        running.update(state.canonical())
        running.update(b"\n")
        count += 1
    return running.hexdigest(), count


def to_ns(text: str) -> int:
    """Parse 'YYYY-MM-DD HH:MM:SS' as UTC into nanoseconds."""
    stamp = datetime.strptime(text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    return int(stamp.timestamp() * 1_000_000_000)


def book_channel(cfg: Config, exchange: str) -> str:
    """The channel the book is reconstructed from, for this exchange.

    raw_messages holds more than one channel per feed, so a reader that does
    not say which one it wants gets the wrong book.
    """
    for feed in cfg.feeds:
        if feed.exchange == exchange:
            return feed.channel
    raise ValueError(f"no feed configured for exchange {exchange!r}")


def fetch_rows(
    cfg: Config,
    exchange: str,
    symbol: str,
    start_ns: int,
    end_ns: int,
    seek_snapshot: bool = True,
    client=None,
    max_seek_s: float = 7200.0,
    channel: str | None = None,
) -> tuple[list[dict], int]:
    """Read the messages for one window, in a deterministic total order.

    FINAL collapses any duplicate rows the ReplacingMergeTree has not merged
    yet, so a replay does not depend on whether a merge happened to have run.

    With seek_snapshot, the read starts at the last snapshot at or before the
    window rather than at the window edge. Without it, a window that begins
    mid-stream has no book to apply its first diffs to and the replay spends
    the start of the window warming up.

    The channel filter is not optional in practice. raw_messages also holds the
    venue's snapshot-channel frames and its trade prints, and feeding either of
    those to the book engine would replay a different book than the one that
    was recorded. The default is the book channel configured for this feed.
    """
    client = client or connect(cfg)
    db = cfg.clickhouse.database
    if channel is None:
        channel = book_channel(cfg, exchange)
    params = {
        "exchange": exchange, "symbol": symbol, "channel": channel,
        "start_ns": start_ns, "end_ns": end_ns,
    }

    read_from = start_ns
    if seek_snapshot:
        # Bounded: without a cap, a window whose last anchor is hours back
        # would silently replay those hours. Past the cap the replay starts
        # cold and spends the beginning of the window warming up instead.
        floor_ns = start_ns - int(max_seek_s * 1e9)
        found = client.query(
            f"SELECT max(recv_ns) FROM {db}.raw_messages FINAL "
            f"WHERE exchange = %(exchange)s AND symbol = %(symbol)s "
            f"AND channel = %(channel)s "
            f"AND msg_type = 'snapshot' AND recv_ns <= %(start_ns)s "
            f"AND recv_ns >= %(floor_ns)s",
            parameters={**params, "floor_ns": floor_ns},
        ).result_rows
        if found and found[0][0]:
            read_from = int(found[0][0])

    columns = ", ".join(REPLAY_COLUMNS)
    result = client.query(
        f"SELECT {columns} FROM {db}.raw_messages FINAL "
        f"WHERE exchange = %(exchange)s AND symbol = %(symbol)s "
        f"AND channel = %(channel)s "
        f"AND recv_ns >= %(read_from)s AND recv_ns <= %(end_ns)s "
        f"ORDER BY recv_ns, seq, msg_hash",
        parameters={**params, "read_from": read_from},
    )
    return [dict(zip(REPLAY_COLUMNS, row)) for row in result.result_rows], read_from


def main() -> None:
    parser = argparse.ArgumentParser(description="Replay a recorded window.")
    parser.add_argument("--exchange", default="okx")
    parser.add_argument("--symbol", default=None)
    parser.add_argument("--start", required=True, help="UTC 'YYYY-MM-DD HH:MM:SS'")
    parser.add_argument("--end", required=True, help="UTC 'YYYY-MM-DD HH:MM:SS'")
    parser.add_argument("--every", type=float, default=10.0,
                        help="print top of book every N seconds of recorded time")
    parser.add_argument("--depth", type=int, default=None)
    parser.add_argument("--no-seek", action="store_true",
                        help="start at the window edge instead of the preceding snapshot")
    args = parser.parse_args()

    cfg = load_config()
    symbol = args.symbol or ("BTC-USDT-SWAP" if args.exchange == "okx" else "BTCUSDT")
    depth = args.depth or cfg.recorder.depth
    start_ns, end_ns = to_ns(args.start), to_ns(args.end)

    rows, read_from = fetch_rows(cfg, args.exchange, symbol, start_ns, end_ns,
                                 seek_snapshot=not args.no_seek)
    print(f"{args.exchange}:{symbol}  {args.start} -> {args.end} UTC")
    anchor_s = (start_ns - read_from) / 1e9
    print(f"{len(rows)} recorded messages "
          f"(anchored {anchor_s:.0f}s before the window)\n")

    replayer = Replayer(args.exchange, symbol, depth=depth)
    running = hashlib.blake2b(digest_size=16)
    next_print = 0
    printed = 0

    print(f"{'time (UTC)':<23} {'seq':>14}  {'bid':>12} {'size':>12}   "
          f"{'ask':>12} {'size':>12}  {'spread':>8}")
    for state in replayer.run(rows):
        running.update(state.canonical())
        running.update(b"\n")
        if state.recv_ns < start_ns:
            continue  # warm-up before the requested window
        if state.recv_ns < next_print:
            continue
        next_print = state.recv_ns + int(args.every * 1e9)
        when = datetime.fromtimestamp(state.recv_ns / 1e9, timezone.utc)
        bid, ask = state.best_bid, state.best_ask
        spread = ""
        if bid and ask:
            from decimal import Decimal
            spread = str(Decimal(ask) - Decimal(bid))
        print(f"{when.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]:<23} {state.seq:>14}  "
              f"{bid or '-':>12} {state.bid_sz[0] if state.bid_sz else '-':>12}   "
              f"{ask or '-':>12} {state.ask_sz[0] if state.ask_sz else '-':>12}  "
              f"{spread:>8}")
        printed += 1

    s = replayer.stats
    print(f"\n{printed} rows printed, {s.states} book states rebuilt")
    print(f"  snapshots applied   {s.snapshots}")
    print(f"  updates applied     {s.updates_applied}")
    print(f"  updates skipped     {s.updates_skipped} (no book to apply them to)")
    print(f"  sequence gaps       {s.sequence_gaps} (book discarded, never bridged)")
    for detail in replayer.gap_details[:5]:
        print(f"      {detail}")
    print(f"  window digest       {running.hexdigest()}")


if __name__ == "__main__":
    main()

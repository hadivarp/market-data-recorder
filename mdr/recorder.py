"""Live recorder: websocket feeds -> book reconstruction -> ClickHouse.

Evening 2 scope: do not lose data, and be able to prove it.

Four mechanisms, each of which writes what it observes to `feed_events` as it
happens rather than leaving it to be inferred from the data afterwards:

1. **Reconnect** with exponential backoff and jitter. Every reconnect starts
   from a fresh snapshot, because a book rebuilt on top of diffs that arrived
   around a disconnect is a book nobody can trust.
2. **Gap detection.** OKX chains updates with prevSeqId -> seqId, Bybit
   increments `u`. A break means a message was missed, so the book is thrown
   away and re-snapshotted rather than carried forward with a hole in it.
3. **Watchdog.** A feed that goes quiet is reported with the start and end of
   the silence. If wall-clock time advanced further than the monotonic clock,
   the Mac was asleep, and that is recorded as such rather than disguised as a
   network problem.
4. **Snapshot checks.** The reconstruction is compared continuously against
   the venue's own snapshot channel. See mdr/snapcheck.py.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import logging
import random
import signal
import time
import uuid
from dataclasses import dataclass, field
from decimal import Decimal

import orjson
import websockets

from . import bybit, okx
from .book import OrderBook
from .ch import BatchWriter
from .config import Config, FeedConfig, ReconnectConfig, load_config
from .feed import NO_SEQ, ParsedMessage
from .snapcheck import SnapshotComparator

log = logging.getLogger("mdr.recorder")

RAW_COLUMNS = [
    "exchange", "symbol", "channel", "msg_type",
    "recv_ns", "exch_ms", "seq", "prev_seq", "aux_seq",
    "msg_hash", "payload",
]
BOOK_COLUMNS = [
    "exchange", "symbol", "update_type",
    "recv_ns", "exch_ms", "seq", "prev_seq", "src_hash",
    "bid_px", "bid_sz", "ask_px", "ask_sz",
    "depth", "book_bid_levels", "book_ask_levels",
    "checksum_state", "checksum_expected",
]
EVENT_COLUMNS = [
    "exchange", "symbol", "event",
    "recv_ns", "seq", "prev_seq", "expected_seq", "session_id", "detail",
    "gap_start_ns", "gap_end_ns", "gap_ms",
]
TRADE_COLUMNS = [
    "exchange", "symbol",
    "recv_ns", "exch_ms", "trade_id", "side", "price", "size", "msg_hash",
]
SNAPSHOT_CHECK_COLUMNS = [
    "exchange", "symbol", "snapshot_channel", "session_id",
    "window_start_ns", "window_end_ns", "depth",
    "exact_checks", "exact_matches",
    "approx_checks", "approx_price_matches", "approx_full_matches",
    "snapshots_unmatched",
]

ADAPTERS = {"okx": okx, "bybit": bybit}

# Keepalive acknowledgements say nothing about feed health and would otherwise
# be the most numerous rows in feed_events.
QUIET_CONTROL = {"ping", "pong"}

# Levels compared against each venue's snapshot channel.
SNAPSHOT_DEPTH = {"books5": 5, "orderbook.1": 1}

# ping_interval=None disables the websockets library's own RFC 6455 ping
# frames. Neither venue documents answering them:
#
#   Bybit  - "send the heartbeat packet every 20 seconds", {"op":"ping"},
#            and the connection is cut after 10 minutes without ping-pong or
#            stream data. Protocol-level frames are not mentioned.
#            https://bybit-exchange.github.io/docs/v5/ws/connect
#   OKX    - send the string "ping" if nothing has arrived for under 30s and
#            expect "pong"; the connection breaks after 30s of silence.
#            Protocol-level frames are not mentioned.
#            https://www.okx.com/docs-v5/en/
#
# Left on, the library sent a protocol ping every 20s, got no pong from Bybit
# and closed a healthy connection itself with 1011 "keepalive ping timeout":
# five times in the first 28 minutes of 2026-12-26. The keepalive that keeps
# these connections open is the venue's own, in _keepalive below. Checked
# 2026-12-26.
WS_CONNECT_KWARGS = {
    "ping_interval": None,
    "max_size": 32 * 1024 * 1024,
}


def message_hash(payload: bytes) -> int:
    """Stable 64-bit content hash.

    Python's built-in hash() is salted per process, which would make the sort
    key non-reproducible across restarts and break deduplication.
    """
    return int.from_bytes(hashlib.blake2b(payload, digest_size=8).digest(), "big")


def backoff_delay(attempt: int, cfg: ReconnectConfig) -> float:
    """Exponential backoff with jitter.

    Jitter is not decoration. Without it, every client dropped by a venue at
    the same instant retries at the same instants afterwards, and the
    reconnect storm is self-inflicted.
    """
    base = min(cfg.initial_backoff_s * (2 ** attempt), cfg.max_backoff_s)
    spread = base * cfg.jitter
    return max(0.1, base + random.uniform(-spread, spread))


@dataclass
class FeedStats:
    exchange: str = ""
    symbol: str = ""
    messages: int = 0
    book_messages: int = 0
    snapshots: int = 0
    updates: int = 0
    control: int = 0
    trade_messages: int = 0
    trades: int = 0
    snapshot_channel_messages: int = 0
    bytes_received: int = 0
    checksum_absent: int = 0
    sequence_gaps: int = 0
    gaps_recovered: int = 0
    resnapshots: int = 0
    crossed_books: int = 0
    connections: int = 0
    reconnects: int = 0
    connect_failures: int = 0
    stale_episodes: int = 0
    suspend_episodes: int = 0
    stale_seconds: float = 0.0
    first_ns: int = 0
    last_ns: int = 0
    gap_details: list[str] = field(default_factory=list)

    @property
    def elapsed_s(self) -> float:
        if not self.first_ns or self.last_ns <= self.first_ns:
            return 0.0
        return (self.last_ns - self.first_ns) / 1e9


class FeedSession:
    """One venue/instrument, kept connected across failures."""

    def __init__(
        self,
        cfg: Config,
        feed: FeedConfig,
        session_id: str,
        raw_writer: BatchWriter | None,
        book_writer: BatchWriter | None,
        event_writer: BatchWriter | None,
        trade_writer: BatchWriter | None = None,
    ) -> None:
        self.cfg = cfg
        self.feed = feed
        self.session_id = session_id
        self.raw_writer = raw_writer
        self.book_writer = book_writer
        self.event_writer = event_writer
        self.trade_writer = trade_writer

        self.adapter = ADAPTERS[feed.exchange]
        self.book = OrderBook()
        self.last_seq = NO_SEQ
        self.awaiting_snapshot = True
        # Why the book is currently being rebuilt, so that recovering from a
        # detected sequence gap is not counted as if it were a routine
        # reconnect. They are different claims about the data.
        self.resnapshot_reason: str | None = None
        self.stats = FeedStats(exchange=feed.exchange, symbol=feed.symbol)
        self._stop = asyncio.Event()
        self._ws = None
        self.connected = False

        # Watchdog state, kept across reconnects.
        self.last_msg_wall_ns = 0
        self.last_msg_mono = 0.0
        self.stale_since_mono: float | None = None
        self.stale_since_wall_ns = 0
        self.forced_reconnect_for_stale = False

        self.snapshot_channel = (
            cfg.checks.channel_for(feed.exchange) if cfg.checks.snapshot_check else None
        )
        self.comparator = (
            SnapshotComparator(depth=SNAPSHOT_DEPTH.get(self.snapshot_channel, 1))
            if self.snapshot_channel
            else None
        )
        self.trades_channel = cfg.trades.channel_for(feed.exchange)
        self.check_window_start_ns = time.time_ns()

    def stop(self) -> None:
        self._stop.set()

    # ---------------------------------------------------------------- supervisor

    async def run(self) -> None:
        """Stay connected. One failed connection is not the end of the feed."""
        attempt = 0
        while not self._stop.is_set():
            try:
                await self._session()
                attempt = 0  # a clean close resets the backoff
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.stats.connect_failures += 1
                await self._record_event("connect_failed", detail=f"{type(exc).__name__}: {exc}")
                log.warning("%s connection failed: %s", self.feed.key, exc)
            finally:
                self.connected = False
                self._ws = None

            if self._stop.is_set():
                break
            delay = backoff_delay(attempt, self.cfg.reconnect)
            attempt += 1
            self.stats.reconnects += 1
            await self._record_event(
                "reconnect_wait", detail=f"attempt={attempt} delay={delay:.2f}s"
            )
            log.info("%s reconnecting in %.1fs (attempt %d)", self.feed.key, delay, attempt)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass

    async def _session(self) -> None:
        """One websocket connection, from connect to close."""
        url = self.adapter.WS_URL
        log.info("%s connecting to %s", self.feed.key, url)
        async with websockets.connect(url, **WS_CONNECT_KWARGS) as ws:
            self._ws = ws
            self.connected = True
            self.stats.connections += 1
            # Every connection starts from scratch: a book carried across a
            # disconnect has an unknown number of missing diffs in it.
            self._reset_book(reason="reconnect")
            await self._record_event("connected", detail=url)

            await ws.send(orjson.dumps(
                self.adapter.subscribe_payload(self.feed.channel, self.feed.symbol)
            ).decode())
            if self.snapshot_channel:
                await ws.send(orjson.dumps(
                    self.adapter.subscribe_payload(self.snapshot_channel, self.feed.symbol)
                ).decode())
            if self.trades_channel:
                await ws.send(orjson.dumps(
                    self.adapter.subscribe_payload(self.trades_channel, self.feed.symbol)
                ).decode())

            keepalive = asyncio.create_task(self._keepalive(ws))
            anchor = (
                asyncio.create_task(self._periodic_resnapshot())
                if self.cfg.recorder.resnapshot_interval_s > 0 else None
            )
            try:
                await self._consume(ws)
            finally:
                keepalive.cancel()
                if anchor is not None:
                    anchor.cancel()
                await self._record_event("disconnected")

    def _reset_book(self, reason: str | None = None) -> None:
        self.book.clear()
        self.last_seq = NO_SEQ
        self.awaiting_snapshot = True
        self.resnapshot_reason = reason

    async def _keepalive(self, ws) -> None:
        text = "ping" if self.feed.exchange == "okx" else '{"op":"ping"}'
        try:
            while True:
                await asyncio.sleep(20)
                await ws.send(text)
        except (asyncio.CancelledError, websockets.ConnectionClosed):
            pass

    async def _periodic_resnapshot(self) -> None:
        """Ask for a fresh snapshot on a timer, as a replay anchor.

        Venues send a snapshot only on subscribe, so without this the recorded
        stream can run for hours between anchors and replaying a short window
        means replaying back to the last reconnect. The cost is a sub-second
        rebuild per interval.
        """
        interval = self.cfg.recorder.resnapshot_interval_s
        try:
            while True:
                await asyncio.sleep(interval)
                if not self.awaiting_snapshot:
                    await self._request_resnapshot("periodic replay anchor")
        except asyncio.CancelledError:
            pass

    async def _consume(self, ws) -> None:
        while not self._stop.is_set():
            try:
                frame = await asyncio.wait_for(ws.recv(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            except websockets.ConnectionClosed as exc:
                await self._record_event("connection_closed", detail=str(exc))
                return
            await self._handle(frame, time.time_ns())

    # ------------------------------------------------------------------- handling

    async def _handle(self, frame, recv_ns: int) -> None:
        payload = frame if isinstance(frame, bytes) else frame.encode()
        stats = self.stats
        stats.messages += 1
        stats.bytes_received += len(payload)
        if not stats.first_ns:
            stats.first_ns = recv_ns
        stats.last_ns = recv_ns

        await self._mark_alive(recv_ns)

        if payload in (b"pong", b"ping"):
            stats.control += 1
            return
        try:
            decoded = orjson.loads(payload)
        except orjson.JSONDecodeError:
            await self._record_event(
                "undecodable", recv_ns=recv_ns, detail=repr(payload[:200])
            )
            return

        if self._is_snapshot_channel_message(decoded):
            await self._handle_snapshot_channel(decoded, payload, recv_ns)
            return

        if self._is_trades_message(decoded):
            await self._handle_trades(decoded, payload, recv_ns)
            return

        message = self.adapter.parse(decoded)
        if message.kind == "control":
            stats.control += 1
            if message.msg_type not in QUIET_CONTROL:
                await self._record_event(
                    f"control_{message.msg_type}", recv_ns=recv_ns, detail=message.detail
                )
            return
        if message.kind != "book":
            return

        stats.book_messages += 1
        msg_hash = message_hash(payload)
        await self._write_raw(message, payload, recv_ns, msg_hash)

        gap = self.adapter.sequence_gap(self.last_seq, message)
        if gap and not self.awaiting_snapshot:
            stats.sequence_gaps += 1
            if len(stats.gap_details) < 50:
                stats.gap_details.append(gap)
            await self._record_event(
                "sequence_gap", recv_ns=recv_ns, seq=message.seq,
                prev_seq=message.prev_seq, expected_seq=self.last_seq, detail=gap,
            )
            await self._request_resnapshot(f"sequence gap: {gap}")
            return

        if message.msg_type == "snapshot":
            self.book.apply_snapshot(message.bids, message.asks)
            stats.snapshots += 1
            reason = self.resnapshot_reason
            rebuilt = self.awaiting_snapshot and stats.snapshots > 1
            self.awaiting_snapshot = False
            self.resnapshot_reason = None
            if rebuilt:
                stats.resnapshots += 1
                # Only a re-snapshot that followed a detected gap counts as a
                # gap recovered. A reconnect re-snapshots as a matter of
                # course and proves nothing about lost messages.
                if reason and reason.startswith("sequence gap"):
                    stats.gaps_recovered += 1
            await self._record_event(
                "resnapshot_applied" if rebuilt else "snapshot_applied",
                recv_ns=recv_ns, seq=message.seq,
                detail=f"levels={len(self.book)} reason={reason or 'initial'}",
            )
        else:
            if self.awaiting_snapshot or not self.book.ready:
                # A diff cannot be applied to a book we have thrown away. The
                # raw message is still stored; only the reconstruction waits.
                return
            self.book.apply_update(message.bids, message.asks)
            stats.updates += 1

        self.last_seq = message.seq
        if self.comparator is not None:
            bids, asks = self.book.top(self.comparator.depth)
            self.comparator.record(message.seq, bids, asks)

        if self.book.is_crossed():
            stats.crossed_books += 1
            await self._record_event(
                "crossed_book", recv_ns=recv_ns, seq=message.seq,
                detail=f"bid={self.book.best_bid} ask={self.book.best_ask}",
            )

        stats.checksum_absent += 1
        await self._write_book(message, recv_ns, msg_hash, "absent")

    def _is_snapshot_channel_message(self, decoded: dict) -> bool:
        if not self.snapshot_channel:
            return False
        if self.feed.exchange == "okx":
            return (decoded.get("arg") or {}).get("channel") == self.snapshot_channel
        topic = decoded.get("topic") or ""
        return topic.startswith(f"{self.snapshot_channel}.")

    def _is_trades_message(self, decoded: dict) -> bool:
        if not self.trades_channel:
            return False
        if self.feed.exchange == "okx":
            return (decoded.get("arg") or {}).get("channel") == self.trades_channel
        topic = decoded.get("topic") or ""
        return topic.startswith(f"{self.trades_channel}.")

    async def _handle_trades(self, decoded: dict, payload: bytes, recv_ns: int) -> None:
        """Store the public trade prints, raw and parsed.

        The raw frame goes to raw_messages under its own channel so the record
        stays complete, and the individual prints go to the trades table
        because one frame can carry several and a backtest needs them apart.
        """
        self.stats.trade_messages += 1
        msg_hash = message_hash(payload)
        trades = self.adapter.parse_trades(decoded)
        await self._write_raw_row(
            channel=self.trades_channel or "",
            msg_type="trade",
            exch_ms=trades[0].exch_ms if trades else 0,
            seq=NO_SEQ, prev_seq=NO_SEQ, aux_seq=NO_SEQ,
            payload=payload, recv_ns=recv_ns, msg_hash=msg_hash,
        )
        if self.trade_writer is None:
            return
        for trade in trades:
            self.stats.trades += 1
            await self.trade_writer.put([
                self.feed.exchange, self.feed.symbol,
                recv_ns, trade.exch_ms, trade.trade_id, trade.side,
                Decimal(trade.price), Decimal(trade.size), msg_hash,
            ])

    async def _handle_snapshot_channel(
        self, decoded: dict, payload: bytes, recv_ns: int
    ) -> None:
        """Store the venue's own snapshot, and compare it to our reconstruction.

        It is stored whether or not it can be compared. An incomparable
        snapshot is still the venue's statement of what the book was, and
        evening 4 reads these rows to price a fill against the venue's view
        rather than only against ours.
        """
        self.stats.snapshot_channel_messages += 1
        if self.feed.exchange == "okx":
            data = decoded.get("data") or []
            entry = data[0] if data else {}
            seq = int(entry.get("seqId", NO_SEQ) or NO_SEQ)
            aux_seq = NO_SEQ
            exch_ms = int(entry.get("ts", 0) or 0)
            msg_type = str(decoded.get("action", "snapshot"))
            bids, asks = entry.get("bids", []), entry.get("asks", [])
        else:
            data = decoded.get("data") or {}
            seq = int(data.get("seq", NO_SEQ) or NO_SEQ)
            aux_seq = int(data.get("u", NO_SEQ) or NO_SEQ)
            exch_ms = int(decoded.get("ts", 0) or 0)
            msg_type = str(decoded.get("type", "snapshot"))
            bids, asks = data.get("b", []), data.get("a", [])

        await self._write_raw_row(
            channel=self.snapshot_channel or "",
            msg_type=msg_type,
            exch_ms=exch_ms, seq=seq, prev_seq=NO_SEQ, aux_seq=aux_seq,
            payload=payload, recv_ns=recv_ns, msg_hash=message_hash(payload),
        )

        if self.comparator is None or self.awaiting_snapshot:
            return
        if not data or seq == NO_SEQ:
            return

        outcome = self.comparator.check(seq, bids, asks)
        if outcome == "exact_mismatch":
            # The only outcome that is unambiguously a defect.
            for detail in self.comparator.drain_mismatches():
                log.error("%s SNAPSHOT MISMATCH %s", self.feed.key, detail)
                await self._record_event(
                    "snapshot_mismatch", recv_ns=recv_ns, seq=seq, detail=detail
                )

    # ------------------------------------------------------------------ recovery

    async def _request_resnapshot(self, reason: str) -> None:
        """Throw the book away and ask the venue to send a fresh snapshot."""
        self._reset_book(reason=reason)
        await self._record_event("resnapshot_requested", detail=reason)
        log.warning("%s re-snapshotting: %s", self.feed.key, reason)
        ws = self._ws
        if ws is None:
            return
        try:
            await ws.send(orjson.dumps(
                self.adapter.unsubscribe_payload(self.feed.channel, self.feed.symbol)
            ).decode())
            await ws.send(orjson.dumps(
                self.adapter.subscribe_payload(self.feed.channel, self.feed.symbol)
            ).decode())
        except Exception as exc:
            # The connection is unusable; the supervisor will reconnect, which
            # takes a fresh snapshot anyway.
            log.warning("%s re-subscribe failed, forcing reconnect: %s", self.feed.key, exc)
            try:
                await ws.close()
            except Exception:
                pass

    # ------------------------------------------------------------------ watchdog

    async def _mark_alive(self, recv_ns: int) -> None:
        """Record liveness and close out any silence that just ended."""
        now_mono = time.monotonic()
        if self.stale_since_mono is not None:
            gap_ms = int((recv_ns - self.stale_since_wall_ns) / 1e6)
            self.stats.stale_seconds += gap_ms / 1000.0
            await self._record_event(
                "feed_resumed",
                recv_ns=recv_ns,
                detail=f"silent for {gap_ms / 1000:.1f}s",
                gap_start_ns=self.stale_since_wall_ns,
                gap_end_ns=recv_ns,
                gap_ms=gap_ms,
            )
            log.warning("%s resumed after %.1fs of silence", self.feed.key, gap_ms / 1000)
            self.stale_since_mono = None
            self.forced_reconnect_for_stale = False
        self.last_msg_wall_ns = recv_ns
        self.last_msg_mono = now_mono

    async def check_stale(self, timeout_s: float, reconnect_after_s: float = 0.0) -> None:
        """Called by the recorder's watchdog once a second.

        Reports a silent feed, and past a longer threshold closes the socket so
        the supervisor reconnects. That escalation is not optional: the
        websockets library's own ping is disabled because neither venue answers
        protocol-level pings, so nothing else distinguishes a connection that is
        open but dead from one that is merely quiet.
        """
        if not self.last_msg_mono:
            return
        silent_for = time.monotonic() - self.last_msg_mono
        if self.stale_since_mono is not None:
            if (
                reconnect_after_s
                and silent_for >= reconnect_after_s
                and not self.forced_reconnect_for_stale
            ):
                await self._force_reconnect(silent_for)
            return
        if silent_for < timeout_s:
            return
        self.stale_since_mono = self.last_msg_mono
        self.stale_since_wall_ns = self.last_msg_wall_ns
        self.stats.stale_episodes += 1
        now_ns = time.time_ns()
        log.warning(
            "%s STALE: no messages for %.1fs (connected=%s)",
            self.feed.key, silent_for, self.connected,
        )
        await self._record_event(
            "stale_feed",
            recv_ns=now_ns,
            detail=f"silent {silent_for:.1f}s, connected={self.connected}",
            gap_start_ns=self.last_msg_wall_ns,
            gap_end_ns=now_ns,
            gap_ms=int(silent_for * 1000),
        )

    async def _force_reconnect(self, silent_for: float) -> None:
        """Close a socket that has gone quiet, so the supervisor reconnects."""
        self.forced_reconnect_for_stale = True
        log.warning(
            "%s silent for %.1fs: closing the connection to force a reconnect",
            self.feed.key, silent_for,
        )
        await self._record_event(
            "stale_reconnect",
            detail=f"silent {silent_for:.1f}s, closing to force a reconnect",
        )
        ws = self._ws
        if ws is None:
            return
        try:
            await ws.close()
        except Exception:
            pass

    async def note_suspend(self, wall_gap_s: float, mono_gap_s: float, now_ns: int) -> None:
        """The host was asleep; the feed did not fail, time did."""
        self.stats.suspend_episodes += 1
        start_ns = now_ns - int(wall_gap_s * 1e9)
        await self._record_event(
            "host_suspended",
            recv_ns=now_ns,
            detail=(f"wall advanced {wall_gap_s:.1f}s while monotonic advanced "
                    f"{mono_gap_s:.1f}s: the machine was asleep"),
            gap_start_ns=start_ns,
            gap_end_ns=now_ns,
            gap_ms=int(wall_gap_s * 1000),
        )
        await self._request_resnapshot("host resumed from sleep")

    # -------------------------------------------------------------------- writes

    async def _write_raw(
        self, message: ParsedMessage, payload: bytes, recv_ns: int, msg_hash: int
    ) -> None:
        await self._write_raw_row(
            channel=self.feed.channel, msg_type=message.msg_type,
            exch_ms=message.exch_ms, seq=message.seq,
            prev_seq=message.prev_seq, aux_seq=message.aux_seq,
            payload=payload, recv_ns=recv_ns, msg_hash=msg_hash,
        )

    async def _write_raw_row(
        self,
        channel: str,
        msg_type: str,
        exch_ms: int,
        seq: int,
        prev_seq: int,
        aux_seq: int,
        payload: bytes,
        recv_ns: int,
        msg_hash: int,
    ) -> None:
        """Store one frame verbatim under the channel it arrived on.

        The channel matters: raw_messages now holds the book channel, the
        venue's snapshot channel and the trade prints, and a reader that wants
        one of them must be able to exclude the others.
        """
        if self.raw_writer is None:
            return
        await self.raw_writer.put([
            self.feed.exchange, self.feed.symbol, channel, msg_type,
            recv_ns, exch_ms, seq, prev_seq, aux_seq,
            msg_hash, payload.decode("utf-8", "replace"),
        ])

    async def _write_book(
        self, message: ParsedMessage, recv_ns: int, msg_hash: int, checksum_state: str
    ) -> None:
        if self.book_writer is None:
            return
        depth = self.cfg.recorder.depth
        bids, asks = self.book.top(depth)
        await self.book_writer.put([
            self.feed.exchange, self.feed.symbol, message.msg_type,
            recv_ns, message.exch_ms, message.seq, message.prev_seq, msg_hash,
            [Decimal(level[0]) for level in bids],
            [Decimal(level[1]) for level in bids],
            [Decimal(level[0]) for level in asks],
            [Decimal(level[1]) for level in asks],
            depth, len(self.book.bids), len(self.book.asks),
            checksum_state,
            message.checksum if message.checksum is not None else -1,
        ])

    async def _record_event(
        self,
        event: str,
        recv_ns: int | None = None,
        seq: int = NO_SEQ,
        prev_seq: int = NO_SEQ,
        expected_seq: int = NO_SEQ,
        detail: str = "",
        gap_start_ns: int = 0,
        gap_end_ns: int = 0,
        gap_ms: int = 0,
    ) -> None:
        log.debug("%s %s %s", self.feed.key, event, detail)
        if self.event_writer is None:
            return
        await self.event_writer.put([
            self.feed.exchange, self.feed.symbol, event,
            recv_ns if recv_ns is not None else time.time_ns(),
            seq, prev_seq, expected_seq, self.session_id, detail,
            gap_start_ns, gap_end_ns, gap_ms,
        ])


class Recorder:
    def __init__(self, cfg: Config, use_database: bool = True) -> None:
        self.cfg = cfg
        self.session_id = uuid.uuid4().hex[:12]
        self.use_database = use_database
        self.writers: list[BatchWriter] = []
        self.sessions: list[FeedSession] = []
        self.check_writer: BatchWriter | None = None
        self.started_ns = 0

    def _make_writer(self, table: str, columns: list[str], hash_column: str) -> BatchWriter:
        writer = BatchWriter(
            self.cfg, table=table, columns=columns, hash_column=hash_column,
            max_rows=self.cfg.recorder.batch_max_rows,
            max_seconds=self.cfg.recorder.batch_max_seconds,
        )
        self.writers.append(writer)
        return writer

    async def _chaos_reconnect(self, every: float) -> None:
        """Deliberately drop every connection on a timer.

        Exercising the reconnect and re-snapshot path on demand is the only
        way to measure what a reconnect actually costs in duplicate rows,
        rather than waiting for the network to misbehave and hoping to be
        watching when it does.
        """
        while True:
            await asyncio.sleep(every)
            for session in self.sessions:
                ws = session._ws
                if ws is None:
                    continue
                log.warning("CHAOS: forcing disconnect of %s", session.feed.key)
                await session._record_event("chaos_disconnect", detail="forced by test harness")
                try:
                    await ws.close()
                except Exception:
                    pass

    async def run(
        self,
        duration: float | None = None,
        stats_every: float = 300.0,
        chaos_reconnect_s: float | None = None,
    ):
        self.started_ns = time.time_ns()
        raw_writer = book_writer = event_writer = trade_writer = None
        if self.use_database:
            raw_writer = self._make_writer("raw_messages", RAW_COLUMNS, "msg_hash")
            book_writer = self._make_writer("book_snapshots", BOOK_COLUMNS, "src_hash")
            event_writer = self._make_writer("feed_events", EVENT_COLUMNS, "recv_ns")
            self.check_writer = self._make_writer(
                "snapshot_checks", SNAPSHOT_CHECK_COLUMNS, "window_start_ns"
            )
            if self.cfg.trades.record:
                trade_writer = self._make_writer("trades", TRADE_COLUMNS, "msg_hash")

        self.sessions = [
            FeedSession(
                self.cfg, feed, self.session_id,
                raw_writer, book_writer, event_writer, trade_writer,
            )
            for feed in self.cfg.feeds
        ]

        writer_tasks = [asyncio.create_task(w.run()) for w in self.writers]
        feed_tasks = [asyncio.create_task(s.run()) for s in self.sessions]
        watchdog = asyncio.create_task(self._watchdog())
        reporter = asyncio.create_task(self._report_loop(stats_every))
        chaos = (
            asyncio.create_task(self._chaos_reconnect(chaos_reconnect_s))
            if chaos_reconnect_s else None
        )

        loop = asyncio.get_running_loop()
        stop_requested = asyncio.Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop_requested.set)
            except NotImplementedError:  # pragma: no cover
                pass

        waiters = [asyncio.create_task(stop_requested.wait())]
        if duration:
            waiters.append(asyncio.create_task(asyncio.sleep(duration)))
        # Feed tasks are deliberately NOT waited on: a feed ending is now a
        # reconnect, not the end of the run.
        await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)

        log.info("stopping (session %s)", self.session_id)
        for session in self.sessions:
            session.stop()
        for task in (watchdog, reporter, chaos):
            if task is not None:
                task.cancel()
        for task in feed_tasks:
            task.cancel()
        extra = [t for t in (watchdog, reporter, chaos) if t is not None]
        await asyncio.gather(*feed_tasks, *extra, return_exceptions=True)
        await self._flush_checks(final=True)
        for writer in self.writers:
            writer.stop()
        await asyncio.gather(*writer_tasks, return_exceptions=True)
        for waiter in waiters:
            waiter.cancel()
        return [s.stats for s in self.sessions]

    async def _watchdog(self) -> None:
        """Once a second: spot silent feeds, and spot the machine sleeping."""
        margin = self.cfg.watchdog.suspend_margin_s
        timeout = self.cfg.watchdog.stale_timeout_s
        last_wall = time.time()
        last_mono = time.monotonic()
        while True:
            await asyncio.sleep(1.0)
            wall, mono = time.time(), time.monotonic()
            wall_gap, mono_gap = wall - last_wall, mono - last_mono
            last_wall, last_mono = wall, mono

            # Wall clock jumped much further than the monotonic clock: the
            # host was suspended. This is a real data gap, not a feed fault,
            # and is recorded as its own kind of event.
            if wall_gap - mono_gap > margin:
                now_ns = time.time_ns()
                log.warning(
                    "host was suspended for about %.0fs (wall %.1fs vs monotonic %.1fs)",
                    wall_gap, wall_gap, mono_gap,
                )
                for session in self.sessions:
                    await session.note_suspend(wall_gap, mono_gap, now_ns)
                continue

            for session in self.sessions:
                await session.check_stale(timeout, self.cfg.watchdog.reconnect_timeout_s)

    async def _flush_checks(self, final: bool = False) -> None:
        """Write one aggregated snapshot-check row per feed per window."""
        if self.check_writer is None:
            return
        now_ns = time.time_ns()
        for session in self.sessions:
            comparator = session.comparator
            if comparator is None:
                continue
            counters = comparator.counters
            total = (counters.exact_checks + counters.approx_checks + counters.unmatched)
            if total == 0 and not final:
                continue
            await self.check_writer.put([
                session.feed.exchange, session.feed.symbol,
                session.snapshot_channel or "", self.session_id,
                session.check_window_start_ns, now_ns, comparator.depth,
                counters.exact_checks, counters.exact_matches,
                counters.approx_checks, counters.approx_price_matches,
                counters.approx_full_matches, counters.unmatched,
            ])
            counters.reset()
            session.check_window_start_ns = now_ns

    async def _report_loop(self, every: float) -> None:
        last_summary = time.monotonic()
        while True:
            await asyncio.sleep(min(every, self.cfg.checks.summary_interval_s))
            await self._flush_checks()
            if time.monotonic() - last_summary < every:
                continue
            last_summary = time.monotonic()
            for session in self.sessions:
                s = session.stats
                rate = s.messages / s.elapsed_s if s.elapsed_s else 0.0
                log.info(
                    "%s:%s msgs=%d (%.1f/s) trades=%d conns=%d gaps=%d recovered=%d "
                    "resnap=%d stale=%d suspend=%d crossed=%d awaiting_snapshot=%s",
                    s.exchange, s.symbol, s.messages, rate, s.trades, s.connections,
                    s.sequence_gaps, s.gaps_recovered, s.resnapshots, s.stale_episodes,
                    s.suspend_episodes, s.crossed_books, session.awaiting_snapshot,
                )


def format_stats(stats: list[FeedStats]) -> str:
    blocks = []
    for s in stats:
        elapsed = s.elapsed_s
        rate = s.messages / elapsed if elapsed else 0.0
        kib_s = s.bytes_received / elapsed / 1024 if elapsed else 0.0
        blocks.append("\n".join([
            f"{s.exchange}:{s.symbol}",
            f"  elapsed           {elapsed:.1f} s",
            f"  messages          {s.messages} ({rate:.2f}/s)",
            f"  book messages     {s.book_messages} "
            f"(snapshots={s.snapshots}, updates={s.updates})",
            f"  trade prints      {s.trades} (in {s.trade_messages} messages)",
            f"  venue snapshots   {s.snapshot_channel_messages} "
            f"(the venue's own snapshot channel)",
            f"  bytes received    {s.bytes_received} ({kib_s:.1f} KiB/s)",
            f"  connections       {s.connections} "
            f"(reconnect waits={s.reconnects}, failures={s.connect_failures})",
            f"  sequence gaps     {s.sequence_gaps} (recovered={s.gaps_recovered})",
            f"  re-snapshots      {s.resnapshots} "
            f"(after reconnects, gaps, or waking from sleep)",
            f"  stale episodes    {s.stale_episodes} ({s.stale_seconds:.1f}s total silent)",
            f"  host suspends     {s.suspend_episodes}",
            f"  crossed books     {s.crossed_books}",
        ]))
    return "\n\n".join(blocks)


def main() -> None:
    parser = argparse.ArgumentParser(description="Record live order books into ClickHouse.")
    parser.add_argument("--duration", type=float, default=None, help="seconds to run")
    parser.add_argument("--no-db", action="store_true", help="probe only, write nothing")
    parser.add_argument("--stats-every", type=float, default=300.0)
    parser.add_argument(
        "--chaos-reconnect", type=float, default=None, metavar="SECONDS",
        help="force a disconnect on every feed this often, to test recovery",
    )
    args = parser.parse_args()

    cfg = load_config()
    logging.basicConfig(
        level=getattr(logging, cfg.recorder.log_level, logging.INFO),
        format="%(asctime)s %(levelname)-7s %(name)s %(message)s",
    )
    recorder = Recorder(cfg, use_database=not args.no_db)
    stats = asyncio.run(recorder.run(
        duration=args.duration,
        stats_every=args.stats_every,
        chaos_reconnect_s=args.chaos_reconnect,
    ))
    print()
    print(format_stats(stats))
    for writer in recorder.writers:
        print(f"\n{writer.summary()}")


if __name__ == "__main__":
    main()

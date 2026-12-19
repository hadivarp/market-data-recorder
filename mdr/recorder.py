"""Live recorder: websocket feeds -> order book reconstruction -> ClickHouse.

Evening 1 scope. A session connects once and stops on disconnect; reconnect
with backoff, gap recovery by re-snapshot and stale-feed alerting are evening
2. The feed_events table already exists, so a disconnect tonight is recorded
rather than lost.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import logging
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
from .config import Config, FeedConfig, load_config
from .feed import NO_SEQ, ParsedMessage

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
]

ADAPTERS = {"okx": okx, "bybit": bybit}

# Keepalive acknowledgements say nothing about feed health and would otherwise
# be the most numerous rows in feed_events.
QUIET_CONTROL = {"ping", "pong"}


def message_hash(payload: bytes) -> int:
    """Stable 64-bit content hash.

    Python's built-in hash() is salted per process, which would make the sort
    key non-reproducible across restarts and break deduplication.
    """
    return int.from_bytes(hashlib.blake2b(payload, digest_size=8).digest(), "big")


@dataclass
class FeedStats:
    exchange: str = ""
    symbol: str = ""
    messages: int = 0
    book_messages: int = 0
    snapshots: int = 0
    updates: int = 0
    control: int = 0
    bytes_received: int = 0
    checksum_ok: int = 0
    checksum_mismatch: int = 0
    checksum_absent: int = 0
    sequence_gaps: int = 0
    crossed_books: int = 0
    first_ns: int = 0
    last_ns: int = 0
    gap_details: list[str] = field(default_factory=list)

    @property
    def elapsed_s(self) -> float:
        if not self.first_ns or self.last_ns <= self.first_ns:
            return 0.0
        return (self.last_ns - self.first_ns) / 1e9

    @property
    def checksum_rate(self) -> float | None:
        checked = self.checksum_ok + self.checksum_mismatch
        return None if checked == 0 else self.checksum_ok / checked


class FeedSession:
    """One websocket connection to one venue for one instrument."""

    def __init__(
        self,
        cfg: Config,
        feed: FeedConfig,
        session_id: str,
        raw_writer: BatchWriter | None,
        book_writer: BatchWriter | None,
        event_writer: BatchWriter | None,
    ) -> None:
        self.cfg = cfg
        self.feed = feed
        self.session_id = session_id
        self.raw_writer = raw_writer
        self.book_writer = book_writer
        self.event_writer = event_writer

        self.adapter = ADAPTERS[feed.exchange]
        self.book = OrderBook()
        self.last_seq = NO_SEQ
        self.stats = FeedStats(exchange=feed.exchange, symbol=feed.symbol)
        self._stop = asyncio.Event()

    def stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        url = self.adapter.WS_URL
        log.info("%s connecting to %s", self.feed.key, url)
        async with websockets.connect(
            url, ping_interval=20, ping_timeout=20, max_size=32 * 1024 * 1024
        ) as ws:
            await self._record_event("connected", detail=url)
            payload = self.adapter.subscribe_payload(self.feed.channel, self.feed.symbol)
            await ws.send(orjson.dumps(payload).decode())
            keepalive = asyncio.create_task(self._keepalive(ws))
            try:
                await self._consume(ws)
            finally:
                keepalive.cancel()
                await self._record_event("disconnected")

    async def _keepalive(self, ws) -> None:
        """Application-level ping. Both venues document one; the websocket
        protocol ping is not always enough to keep the subscription alive."""
        text = "ping" if self.feed.exchange == "okx" else '{"op":"ping"}'
        try:
            while True:
                await asyncio.sleep(20)
                await ws.send(text)
        except (asyncio.CancelledError, websockets.ConnectionClosed):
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
            recv_ns = time.time_ns()
            await self._handle(frame, recv_ns)

    async def _handle(self, frame, recv_ns: int) -> None:
        payload = frame if isinstance(frame, bytes) else frame.encode()
        stats = self.stats
        stats.messages += 1
        stats.bytes_received += len(payload)
        if not stats.first_ns:
            stats.first_ns = recv_ns
        stats.last_ns = recv_ns

        # OKX answers an application ping with the bare string "pong".
        if payload in (b"pong", b"ping"):
            stats.control += 1
            return

        try:
            decoded = orjson.loads(payload)
        except orjson.JSONDecodeError:
            await self._record_event("undecodable", recv_ns=recv_ns, detail=repr(payload[:200]))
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
        if gap:
            stats.sequence_gaps += 1
            if len(stats.gap_details) < 50:
                stats.gap_details.append(gap)
            await self._record_event(
                "sequence_gap",
                recv_ns=recv_ns,
                seq=message.seq,
                prev_seq=message.prev_seq,
                expected_seq=self.last_seq,
                detail=gap,
            )

        if message.msg_type == "snapshot":
            self.book.apply_snapshot(message.bids, message.asks)
            stats.snapshots += 1
            await self._record_event(
                "snapshot_applied", recv_ns=recv_ns, seq=message.seq,
                detail=f"levels={len(self.book)}",
            )
        else:
            if not self.book.ready:
                # A diff before any snapshot cannot be applied to anything.
                return
            self.book.apply_update(message.bids, message.asks)
            stats.updates += 1

        self.last_seq = message.seq

        checksum_state = await self._verify_checksum(message, recv_ns)

        if self.book.is_crossed():
            stats.crossed_books += 1
            await self._record_event(
                "crossed_book", recv_ns=recv_ns, seq=message.seq,
                detail=f"bid={self.book.best_bid} ask={self.book.best_ask}",
            )

        await self._write_book(message, recv_ns, msg_hash, checksum_state)

    async def _verify_checksum(self, message: ParsedMessage, recv_ns: int) -> str:
        if message.checksum is None:
            self.stats.checksum_absent += 1
            return "absent"
        computed = self.adapter.compute_checksum(self.book)
        if computed == message.checksum:
            self.stats.checksum_ok += 1
            return "ok"
        self.stats.checksum_mismatch += 1
        await self._record_event(
            "checksum_mismatch",
            recv_ns=recv_ns,
            seq=message.seq,
            prev_seq=message.prev_seq,
            detail=f"expected={message.checksum} computed={computed}",
        )
        return "mismatch"

    async def _write_raw(
        self, message: ParsedMessage, payload: bytes, recv_ns: int, msg_hash: int
    ) -> None:
        if self.raw_writer is None:
            return
        await self.raw_writer.put([
            self.feed.exchange,
            self.feed.symbol,
            self.feed.channel,
            message.msg_type,
            recv_ns,
            message.exch_ms,
            message.seq,
            message.prev_seq,
            message.aux_seq,
            msg_hash,
            payload.decode("utf-8", "replace"),
        ])

    async def _write_book(
        self, message: ParsedMessage, recv_ns: int, msg_hash: int, checksum_state: str
    ) -> None:
        if self.book_writer is None:
            return
        depth = self.cfg.recorder.depth
        bids, asks = self.book.top(depth)
        await self.book_writer.put([
            self.feed.exchange,
            self.feed.symbol,
            message.msg_type,
            recv_ns,
            message.exch_ms,
            message.seq,
            message.prev_seq,
            msg_hash,
            [Decimal(level[0]) for level in bids],
            [Decimal(level[1]) for level in bids],
            [Decimal(level[0]) for level in asks],
            [Decimal(level[1]) for level in asks],
            depth,
            len(self.book.bids),
            len(self.book.asks),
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
    ) -> None:
        log.debug("%s %s %s", self.feed.key, event, detail)
        if self.event_writer is None:
            return
        await self.event_writer.put([
            self.feed.exchange,
            self.feed.symbol,
            event,
            recv_ns if recv_ns is not None else time.time_ns(),
            seq,
            prev_seq,
            expected_seq,
            self.session_id,
            detail,
        ])


class Recorder:
    def __init__(self, cfg: Config, use_database: bool = True) -> None:
        self.cfg = cfg
        self.session_id = uuid.uuid4().hex[:12]
        self.use_database = use_database
        self.writers: list[BatchWriter] = []
        self.sessions: list[FeedSession] = []

    def _make_writer(self, table: str, columns: list[str], hash_column: str) -> BatchWriter:
        writer = BatchWriter(
            self.cfg,
            table=table,
            columns=columns,
            hash_column=hash_column,
            max_rows=self.cfg.recorder.batch_max_rows,
            max_seconds=self.cfg.recorder.batch_max_seconds,
        )
        self.writers.append(writer)
        return writer

    async def run(self, duration: float | None = None, stats_every: float = 30.0) -> list[FeedStats]:
        raw_writer = book_writer = event_writer = None
        if self.use_database:
            raw_writer = self._make_writer("raw_messages", RAW_COLUMNS, "msg_hash")
            book_writer = self._make_writer("book_snapshots", BOOK_COLUMNS, "src_hash")
            event_writer = self._make_writer("feed_events", EVENT_COLUMNS, "recv_ns")

        self.sessions = [
            FeedSession(self.cfg, feed, self.session_id, raw_writer, book_writer, event_writer)
            for feed in self.cfg.feeds
        ]

        writer_tasks = [asyncio.create_task(w.run()) for w in self.writers]
        feed_tasks = [asyncio.create_task(s.run()) for s in self.sessions]
        reporter = asyncio.create_task(self._report_loop(stats_every))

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
        waiters.extend(feed_tasks)
        await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)

        log.info("stopping (session %s)", self.session_id)
        for session in self.sessions:
            session.stop()
        reporter.cancel()
        for task in feed_tasks:
            task.cancel()
        await asyncio.gather(*feed_tasks, return_exceptions=True)
        for writer in self.writers:
            writer.stop()
        await asyncio.gather(*writer_tasks, return_exceptions=True)
        for waiter in waiters:
            waiter.cancel()

        return [s.stats for s in self.sessions]

    async def _report_loop(self, every: float) -> None:
        while True:
            await asyncio.sleep(every)
            for session in self.sessions:
                s = session.stats
                rate = s.messages / s.elapsed_s if s.elapsed_s else 0.0
                log.info(
                    "%s:%s msgs=%d (%.1f/s) book=%d gaps=%d checksum ok=%d bad=%d absent=%d",
                    s.exchange, s.symbol, s.messages, rate, s.book_messages,
                    s.sequence_gaps, s.checksum_ok, s.checksum_mismatch, s.checksum_absent,
                )


def format_stats(stats: list[FeedStats]) -> str:
    blocks = []
    for s in stats:
        elapsed = s.elapsed_s
        rate = s.messages / elapsed if elapsed else 0.0
        kib_s = s.bytes_received / elapsed / 1024 if elapsed else 0.0
        checksum = s.checksum_rate
        checksum_text = (
            "n/a (venue sends none)" if checksum is None else f"{checksum:.6%}"
        )
        blocks.append(
            "\n".join([
                f"{s.exchange}:{s.symbol}",
                f"  elapsed           {elapsed:.1f} s",
                f"  messages          {s.messages} ({rate:.2f}/s)",
                f"  book messages     {s.book_messages} "
                f"(snapshots={s.snapshots}, updates={s.updates})",
                f"  bytes received    {s.bytes_received} ({kib_s:.1f} KiB/s)",
                f"  sequence gaps     {s.sequence_gaps}",
                f"  crossed books     {s.crossed_books}",
                f"  checksum match    {checksum_text} "
                f"(ok={s.checksum_ok}, mismatch={s.checksum_mismatch}, "
                f"absent={s.checksum_absent})",
            ])
        )
    return "\n\n".join(blocks)


def main() -> None:
    parser = argparse.ArgumentParser(description="Record live order books into ClickHouse.")
    parser.add_argument("--duration", type=float, default=None, help="seconds to run")
    parser.add_argument("--no-db", action="store_true", help="probe only, write nothing")
    parser.add_argument("--stats-every", type=float, default=30.0)
    args = parser.parse_args()

    cfg = load_config()
    logging.basicConfig(
        level=getattr(logging, cfg.recorder.log_level, logging.INFO),
        format="%(asctime)s %(levelname)-7s %(name)s %(message)s",
    )
    recorder = Recorder(cfg, use_database=not args.no_db)
    stats = asyncio.run(recorder.run(duration=args.duration, stats_every=args.stats_every))
    print()
    print(format_stats(stats))
    for writer in recorder.writers:
        status = "OK" if writer.insert_errors == 0 else f"{writer.insert_errors} FAILED BATCHES"
        print(f"\n{writer.table}: {writer.rows_written} rows in "
              f"{writer.batches_written} batches, {status}")


if __name__ == "__main__":
    main()

"""ClickHouse connection, batched inserts, retry and on-disk spooling.

A recorder whose writer gives up when the database blinks is not a recorder.
On 2026-12-19 ClickHouse stopped underneath a running process and 17 batches
were logged and dropped. The writer here retries, and a batch that still
cannot be written is spooled to a file and replayed once the database comes
back, so a database outage costs latency rather than data.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from decimal import Decimal
from pathlib import Path
from typing import Any, Sequence

import clickhouse_connect
from clickhouse_connect.driver.client import Client

from .config import Config

log = logging.getLogger(__name__)

# Columns holding Decimal values, which JSON cannot represent natively. The
# spool writes them as strings and revives them on replay; using float here
# would silently change the recorded prices.
DECIMAL_ARRAY_COLUMNS: dict[str, tuple[str, ...]] = {
    "book_snapshots": ("bid_px", "bid_sz", "ask_px", "ask_sz"),
}

# The same problem for columns holding a single Decimal rather than an array.
DECIMAL_COLUMNS: dict[str, tuple[str, ...]] = {
    "trades": ("price", "size"),
}


def connect(cfg: Config, database: str | None = "") -> Client:
    """Open a client. Pass database=None to connect without selecting one."""
    kwargs: dict[str, Any] = {
        "host": cfg.clickhouse.host,
        "port": cfg.clickhouse.http_port,
        "username": cfg.clickhouse.user,
        "password": cfg.clickhouse.password,
    }
    if database != "":
        if database is not None:
            kwargs["database"] = database
    else:
        kwargs["database"] = cfg.clickhouse.database
    return clickhouse_connect.get_client(**kwargs)


def dedup_token(table: str, rows: Sequence[Sequence[Any]], hash_index: int) -> str:
    """A token identical for an identical batch and different otherwise.

    ClickHouse rejects an insert whose token it has seen recently, which is
    what makes a replayed batch a no-op at insert time rather than a duplicate
    to be merged away later. It is also why a spooled batch can be replayed
    safely even if the original insert actually succeeded and only the
    acknowledgement was lost.
    """
    digest = hashlib.blake2b(digest_size=16)
    digest.update(table.encode())
    for row in rows:
        digest.update(int(row[hash_index]).to_bytes(8, "big"))
    return digest.hexdigest()


def _encode(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (list, tuple)):
        return [_encode(v) for v in value]
    return value


def _revive(table: str, columns: list[str], rows: list[list[Any]]) -> list[list[Any]]:
    array_indexes = [
        columns.index(c) for c in DECIMAL_ARRAY_COLUMNS.get(table, ()) if c in columns
    ]
    scalar_indexes = [
        columns.index(c) for c in DECIMAL_COLUMNS.get(table, ()) if c in columns
    ]
    if not array_indexes and not scalar_indexes:
        return rows
    for row in rows:
        for i in array_indexes:
            row[i] = [Decimal(v) for v in row[i]]
        for i in scalar_indexes:
            row[i] = Decimal(row[i])
    return rows


class BatchWriter:
    """Buffers rows and flushes on row count or elapsed time, whichever first.

    clickhouse-connect is synchronous, so inserts run in a worker thread to
    keep the event loop free for the websocket feeds.
    """

    def __init__(
        self,
        cfg: Config,
        table: str,
        columns: list[str],
        hash_column: str,
        max_rows: int,
        max_seconds: float,
    ) -> None:
        self.cfg = cfg
        self.table = table
        self.columns = columns
        self.hash_index = columns.index(hash_column)
        self.max_rows = max_rows
        self.max_seconds = max_seconds

        self.retries = cfg.writer.insert_retries
        self.retry_backoff = cfg.writer.insert_retry_backoff_s
        self.spool_dir = Path(cfg.writer.spool_dir).expanduser()

        self._queue: asyncio.Queue[Sequence[Any]] = asyncio.Queue()
        self._client: Client | None = None
        self._stopping = asyncio.Event()

        self.rows_written = 0
        self.batches_written = 0
        self.insert_errors = 0
        self.batches_spooled = 0
        self.rows_spooled = 0
        self.batches_replayed = 0
        self.rows_replayed = 0

    async def put(self, row: Sequence[Any]) -> None:
        await self._queue.put(row)

    def stop(self) -> None:
        self._stopping.set()

    @property
    def queue_depth(self) -> int:
        return self._queue.qsize()

    async def run(self) -> None:
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        await self._ensure_client()
        try:
            while not (self._stopping.is_set() and self._queue.empty()):
                batch = await self._collect()
                if batch:
                    await self._flush(batch)
        finally:
            remaining = []
            while not self._queue.empty():
                remaining.append(self._queue.get_nowait())
            if remaining:
                await self._flush(remaining)
            if self._client is not None:
                try:
                    await asyncio.to_thread(self._client.close)
                except Exception:
                    pass

    async def _ensure_client(self) -> bool:
        if self._client is not None:
            return True
        try:
            self._client = await asyncio.to_thread(connect, self.cfg)
            return True
        except Exception:
            self._client = None
            return False

    async def _collect(self) -> list[Sequence[Any]]:
        """Gather up to max_rows, waiting at most max_seconds for the first."""
        batch: list[Sequence[Any]] = []
        deadline = time.monotonic() + self.max_seconds
        while len(batch) < self.max_rows:
            timeout = deadline - time.monotonic()
            if timeout <= 0:
                break
            try:
                row = await asyncio.wait_for(self._queue.get(), timeout=timeout)
            except asyncio.TimeoutError:
                break
            batch.append(row)
            if self._stopping.is_set():
                while not self._queue.empty() and len(batch) < self.max_rows:
                    batch.append(self._queue.get_nowait())
                break
        return batch

    async def _flush(self, batch: list[Sequence[Any]]) -> None:
        token = dedup_token(self.table, batch, self.hash_index)
        if await self._insert_with_retry(batch, token):
            self.rows_written += len(batch)
            self.batches_written += 1
            await self._replay_spool()
            return
        await self._spool(batch, token)

    async def _insert_with_retry(self, batch: list[Sequence[Any]], token: str) -> bool:
        for attempt in range(self.retries + 1):
            if await self._ensure_client():
                try:
                    await asyncio.to_thread(self._insert, batch, token)
                    return True
                except Exception as exc:
                    # Drop the client so the next attempt reconnects: after the
                    # server restarts, the pooled connection is unusable.
                    self._client = None
                    if attempt == self.retries:
                        self.insert_errors += 1
                        log.error(
                            "insert into %s failed after %d attempts (%d rows): %s",
                            self.table, attempt + 1, len(batch), exc,
                        )
                        return False
            if attempt < self.retries:
                await asyncio.sleep(self.retry_backoff * (2 ** attempt))
        return False

    def _insert(self, batch: list[Sequence[Any]], token: str) -> None:
        assert self._client is not None
        self._client.insert(
            table=self.table,
            data=batch,
            column_names=self.columns,
            database=self.cfg.clickhouse.database,
            settings={"insert_deduplication_token": token},
        )

    async def _spool(self, batch: list[Sequence[Any]], token: str) -> None:
        """Write a batch to disk so it survives the database being down.

        Serialising and writing happens in a worker thread. Doing it inline
        stalled the websocket feeds for seconds at a time while a batch of
        several thousand rows was encoded, which lost live data in the act of
        protecting buffered data - measured 2026-12-20, a 5.2s OKX and 6.7s
        Bybit gap during a spool episode.
        """
        try:
            await asyncio.to_thread(self._write_spool_file, batch, token)
            self.batches_spooled += 1
            self.rows_spooled += len(batch)
        except Exception:
            log.exception("could not spool %d rows for %s", len(batch), self.table)

    def _write_spool_file(self, batch: list[Sequence[Any]], token: str) -> None:
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        path = self.spool_dir / f"{self.table}-{time.time_ns()}-{token[:8]}.json"
        payload = {
            "table": self.table,
            "columns": self.columns,
            "token": token,
            "rows": [_encode(list(row)) for row in batch],
        }
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload))
        tmp.rename(path)  # atomic: a reader never sees a half-written file
        log.warning(
            "spooled %d rows for %s to %s (database unreachable)",
            len(batch), self.table, path.name,
        )

    async def _replay_spool(self, limit: int = 5) -> None:
        """Replay spooled batches now the database is answering again.

        Bounded per call so a large backlog does not stall live recording;
        the next successful flush continues it.
        """
        try:
            files = sorted(self.spool_dir.glob(f"{self.table}-*.json"))[:limit]
        except Exception:
            return
        for path in files:
            try:
                # Reading and reviving is as expensive as writing, so it also
                # stays off the event loop.
                payload = await asyncio.to_thread(self._read_spool_file, path)
                rows = payload["rows"]
            except Exception:
                log.exception("unreadable spool file %s, leaving in place", path.name)
                continue
            if not await self._insert_with_retry(rows, payload["token"]):
                return  # still down; try again after the next successful flush
            self.batches_replayed += 1
            self.rows_replayed += len(rows)
            log.info("replayed %d spooled rows for %s", len(rows), self.table)
            try:
                path.unlink()
            except OSError:
                pass

    @staticmethod
    def _read_spool_file(path: Path) -> dict:
        payload = json.loads(path.read_text())
        payload["rows"] = _revive(payload["table"], payload["columns"], payload["rows"])
        return payload

    def summary(self) -> str:
        bits = [
            f"{self.rows_written} rows in {self.batches_written} batches",
        ]
        if self.rows_replayed:
            bits.append(f"{self.rows_replayed} replayed from spool")
        if self.rows_spooled:
            bits.append(f"{self.rows_spooled} spooled ({self.batches_spooled} batches)")
        bits.append("OK" if self.insert_errors == 0 else f"{self.insert_errors} FAILED")
        return f"{self.table}: " + ", ".join(bits)

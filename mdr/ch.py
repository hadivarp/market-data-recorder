"""ClickHouse connection and batched, deduplicated inserts."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import time
from typing import Any, Sequence

import clickhouse_connect
from clickhouse_connect.driver.client import Client

from .config import Config

log = logging.getLogger(__name__)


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
    """A token that is identical for an identical batch and different otherwise.

    ClickHouse rejects an insert whose token it has seen recently (within
    non_replicated_deduplication_window), which is what makes a replayed batch
    after a reconnect a no-op at insert time rather than at some later merge.
    """
    digest = hashlib.blake2b(digest_size=16)
    digest.update(table.encode())
    for row in rows:
        digest.update(int(row[hash_index]).to_bytes(8, "big"))
    return digest.hexdigest()


class BatchWriter:
    """Buffers rows and flushes on row count or elapsed time, whichever first.

    clickhouse-connect is synchronous, so the flush runs in a worker thread to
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

        self._queue: asyncio.Queue[Sequence[Any]] = asyncio.Queue()
        self._client: Client | None = None
        self._stopping = asyncio.Event()

        self.rows_written = 0
        self.batches_written = 0
        self.insert_errors = 0

    async def put(self, row: Sequence[Any]) -> None:
        await self._queue.put(row)

    def stop(self) -> None:
        self._stopping.set()

    async def run(self) -> None:
        self._client = await asyncio.to_thread(connect, self.cfg)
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
                await asyncio.to_thread(self._client.close)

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
                # Drain whatever is already queued, then let run() exit.
                while not self._queue.empty() and len(batch) < self.max_rows:
                    batch.append(self._queue.get_nowait())
                break
        return batch

    async def _flush(self, batch: list[Sequence[Any]]) -> None:
        token = dedup_token(self.table, batch, self.hash_index)
        try:
            await asyncio.to_thread(self._insert, batch, token)
            self.rows_written += len(batch)
            self.batches_written += 1
        except Exception:
            self.insert_errors += 1
            log.exception("insert into %s failed (%d rows)", self.table, len(batch))

    def _insert(self, batch: list[Sequence[Any]], token: str) -> None:
        assert self._client is not None
        self._client.insert(
            table=self.table,
            data=batch,
            column_names=self.columns,
            database=self.cfg.clickhouse.database,
            settings={"insert_deduplication_token": token},
        )

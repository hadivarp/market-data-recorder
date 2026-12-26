"""Configuration loading.

Everything host-specific lives in config.toml and can be overridden by an
environment variable, so moving this recorder to another machine is a config
change rather than a code change.
"""

from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG = REPO_ROOT / "config.toml"


def _load_dotenv(path: Path) -> None:
    """Minimal .env reader. Does not overwrite variables already in the env."""
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip())


def _env(name: str, fallback, cast=str):
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return fallback
    if cast is bool:
        return raw.lower() in ("1", "true", "yes", "on")
    return cast(raw)


@dataclass(frozen=True)
class ClickHouseConfig:
    host: str
    http_port: int
    native_port: int
    database: str
    user: str
    password: str


@dataclass(frozen=True)
class StorageConfig:
    data_dir: str
    retention_days: int


@dataclass(frozen=True)
class RecorderConfig:
    depth: int
    batch_max_rows: int
    batch_max_seconds: float
    log_level: str
    resnapshot_interval_s: float


@dataclass(frozen=True)
class ReconnectConfig:
    initial_backoff_s: float
    max_backoff_s: float
    jitter: float


@dataclass(frozen=True)
class WatchdogConfig:
    stale_timeout_s: float
    suspend_margin_s: float
    reconnect_timeout_s: float


@dataclass(frozen=True)
class WriterConfig:
    insert_retries: int
    insert_retry_backoff_s: float
    spool_dir: str


@dataclass(frozen=True)
class ChecksConfig:
    snapshot_check: bool
    summary_interval_s: float
    okx_snapshot_channel: str
    bybit_snapshot_channel: str

    def channel_for(self, exchange: str) -> str | None:
        return {
            "okx": self.okx_snapshot_channel,
            "bybit": self.bybit_snapshot_channel,
        }.get(exchange)


@dataclass(frozen=True)
class TradesConfig:
    record: bool
    okx_channel: str
    bybit_channel: str

    def channel_for(self, exchange: str) -> str | None:
        if not self.record:
            return None
        return {
            "okx": self.okx_channel,
            "bybit": self.bybit_channel,
        }.get(exchange)


@dataclass(frozen=True)
class FeedConfig:
    exchange: str
    symbol: str
    channel: str

    @property
    def key(self) -> str:
        return f"{self.exchange}:{self.symbol}"


@dataclass(frozen=True)
class Config:
    clickhouse: ClickHouseConfig
    storage: StorageConfig
    recorder: RecorderConfig
    reconnect: ReconnectConfig
    watchdog: WatchdogConfig
    writer: WriterConfig
    checks: ChecksConfig
    trades: TradesConfig
    feeds: list[FeedConfig] = field(default_factory=list)


def load_config(path: Path | None = None) -> Config:
    path = path or DEFAULT_CONFIG
    _load_dotenv(REPO_ROOT / ".env")
    with open(path, "rb") as handle:
        raw = tomllib.load(handle)

    ch = raw.get("clickhouse", {})
    storage = raw.get("storage", {})
    rec = raw.get("recorder", {})

    clickhouse = ClickHouseConfig(
        host=_env("MDR_CLICKHOUSE_HOST", ch.get("host", "localhost")),
        http_port=_env("MDR_CLICKHOUSE_HTTP_PORT", ch.get("http_port", 8123), int),
        native_port=_env("MDR_CLICKHOUSE_NATIVE_PORT", ch.get("native_port", 9000), int),
        database=_env("MDR_CLICKHOUSE_DATABASE", ch.get("database", "market_data")),
        user=_env("MDR_CLICKHOUSE_USER", ch.get("user", "default")),
        password=_env("MDR_CLICKHOUSE_PASSWORD", ch.get("password", "")),
    )
    storage_cfg = StorageConfig(
        data_dir=_env("MDR_DATA_DIR", storage.get("data_dir", "./.data/clickhouse")),
        retention_days=_env("MDR_RETENTION_DAYS", storage.get("retention_days", 30), int),
    )
    recorder_cfg = RecorderConfig(
        depth=_env("MDR_DEPTH", rec.get("depth", 25), int),
        batch_max_rows=_env("MDR_BATCH_MAX_ROWS", rec.get("batch_max_rows", 1000), int),
        batch_max_seconds=_env(
            "MDR_BATCH_MAX_SECONDS", rec.get("batch_max_seconds", 1.0), float
        ),
        log_level=_env("MDR_LOG_LEVEL", rec.get("log_level", "INFO")).upper(),
        resnapshot_interval_s=_env(
            "MDR_RESNAPSHOT_INTERVAL_S", rec.get("resnapshot_interval_s", 900), float
        ),
    )
    rc = raw.get("reconnect", {})
    reconnect_cfg = ReconnectConfig(
        initial_backoff_s=_env("MDR_INITIAL_BACKOFF_S", rc.get("initial_backoff_s", 1.0), float),
        max_backoff_s=_env("MDR_MAX_BACKOFF_S", rc.get("max_backoff_s", 60.0), float),
        jitter=_env("MDR_BACKOFF_JITTER", rc.get("jitter", 0.3), float),
    )
    wd = raw.get("watchdog", {})
    watchdog_cfg = WatchdogConfig(
        stale_timeout_s=_env("MDR_STALE_TIMEOUT_S", wd.get("stale_timeout_s", 30.0), float),
        suspend_margin_s=_env("MDR_SUSPEND_MARGIN_S", wd.get("suspend_margin_s", 5.0), float),
        reconnect_timeout_s=_env(
            "MDR_RECONNECT_TIMEOUT_S", wd.get("reconnect_timeout_s", 60.0), float
        ),
    )
    wr = raw.get("writer", {})
    writer_cfg = WriterConfig(
        insert_retries=_env("MDR_INSERT_RETRIES", wr.get("insert_retries", 4), int),
        insert_retry_backoff_s=_env(
            "MDR_INSERT_RETRY_BACKOFF_S", wr.get("insert_retry_backoff_s", 1.0), float
        ),
        spool_dir=_env("MDR_SPOOL_DIR", wr.get("spool_dir", "./.data/spool")),
    )
    ck = raw.get("checks", {})
    checks_cfg = ChecksConfig(
        snapshot_check=_env("MDR_SNAPSHOT_CHECK", ck.get("snapshot_check", True), bool),
        summary_interval_s=_env(
            "MDR_CHECK_SUMMARY_INTERVAL_S", ck.get("summary_interval_s", 60.0), float
        ),
        okx_snapshot_channel=ck.get("okx_snapshot_channel", "books5"),
        bybit_snapshot_channel=ck.get("bybit_snapshot_channel", "orderbook.1"),
    )
    tr = raw.get("trades", {})
    trades_cfg = TradesConfig(
        record=_env("MDR_RECORD_TRADES", tr.get("record", True), bool),
        okx_channel=tr.get("okx_channel", "trades"),
        bybit_channel=tr.get("bybit_channel", "publicTrade"),
    )
    feeds = [
        FeedConfig(exchange=f["exchange"], symbol=f["symbol"], channel=f["channel"])
        for f in raw.get("feeds", [])
    ]
    return Config(
        clickhouse=clickhouse,
        storage=storage_cfg,
        recorder=recorder_cfg,
        reconnect=reconnect_cfg,
        watchdog=watchdog_cfg,
        writer=writer_cfg,
        checks=checks_cfg,
        trades=trades_cfg,
        feeds=feeds,
    )

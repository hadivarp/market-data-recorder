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
    )
    feeds = [
        FeedConfig(exchange=f["exchange"], symbol=f["symbol"], channel=f["channel"])
        for f in raw.get("feeds", [])
    ]
    return Config(
        clickhouse=clickhouse,
        storage=storage_cfg,
        recorder=recorder_cfg,
        feeds=feeds,
    )

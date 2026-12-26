"""The watchdog must report silence, and must tell sleep apart from failure."""

import asyncio
import time

from mdr.config import FeedConfig, load_config
from mdr.recorder import FeedSession


def make_session():
    cfg = load_config()
    feed = FeedConfig(exchange="okx", symbol="BTC-USDT-SWAP", channel="books")
    return FeedSession(cfg, feed, "testsession", None, None, None)


def test_a_feed_that_has_never_spoken_is_not_called_stale():
    """Before the first message there is nothing to be silent about."""
    session = make_session()
    asyncio.run(session.check_stale(timeout_s=0.0))
    assert session.stats.stale_episodes == 0


def test_silence_beyond_the_timeout_is_reported_once():
    session = make_session()
    session.last_msg_mono = time.monotonic() - 100
    session.last_msg_wall_ns = time.time_ns() - 100_000_000_000

    asyncio.run(session.check_stale(timeout_s=30.0))
    assert session.stats.stale_episodes == 1

    # Still silent, but already reported: no second alert for one episode.
    asyncio.run(session.check_stale(timeout_s=30.0))
    assert session.stats.stale_episodes == 1


def test_silence_within_the_timeout_is_not_reported():
    session = make_session()
    session.last_msg_mono = time.monotonic() - 5
    session.last_msg_wall_ns = time.time_ns() - 5_000_000_000
    asyncio.run(session.check_stale(timeout_s=30.0))
    assert session.stats.stale_episodes == 0


def test_resuming_closes_the_gap_and_records_its_length():
    session = make_session()
    started_ns = time.time_ns() - 90_000_000_000
    session.last_msg_mono = time.monotonic() - 90
    session.last_msg_wall_ns = started_ns
    asyncio.run(session.check_stale(timeout_s=30.0))
    assert session.stale_since_mono is not None

    asyncio.run(session._mark_alive(time.time_ns()))
    assert session.stale_since_mono is None
    assert session.stats.stale_seconds >= 89


def test_host_suspend_is_recorded_and_forces_a_rebuild():
    """Waking from sleep means missed messages, so the book is not trusted."""
    session = make_session()
    session.book.apply_snapshot([["100.0", "1"]], [["100.2", "1"]])
    assert session.book.ready

    asyncio.run(session.note_suspend(wall_gap_s=600.0, mono_gap_s=1.0, now_ns=time.time_ns()))

    assert session.stats.suspend_episodes == 1
    assert session.awaiting_snapshot is True
    assert len(session.book.bids) == 0


def test_protocol_level_ping_is_disabled():
    """Neither venue documents answering RFC 6455 ping frames.

    Left enabled, the websockets library pinged Bybit every 20s, got no pong
    and closed healthy connections itself with 1011 "keepalive ping timeout"
    five times in 28 minutes. The keepalive that works is the venue's own
    JSON/text ping, so the library's must stay off.
    """
    from mdr.recorder import WS_CONNECT_KWARGS

    assert WS_CONNECT_KWARGS["ping_interval"] is None


def test_prolonged_silence_closes_the_connection():
    """With the library's ping off, this is what notices a dead socket.

    A connection that is open but silent is indistinguishable from a quiet
    one until something forces the issue, so past the longer threshold the
    watchdog closes it and lets the supervisor reconnect.
    """
    session = make_session()
    session.last_msg_mono = time.monotonic() - 100
    session.last_msg_wall_ns = time.time_ns() - 100_000_000_000

    # First pass reports the silence but does not yet escalate.
    asyncio.run(session.check_stale(timeout_s=30.0, reconnect_after_s=60.0))
    assert session.stats.stale_episodes == 1
    assert session.forced_reconnect_for_stale is False

    # Second pass, still silent and past the reconnect threshold.
    asyncio.run(session.check_stale(timeout_s=30.0, reconnect_after_s=60.0))
    assert session.forced_reconnect_for_stale is True


def test_silence_short_of_the_reconnect_threshold_does_not_close():
    session = make_session()
    session.last_msg_mono = time.monotonic() - 40
    session.last_msg_wall_ns = time.time_ns() - 40_000_000_000
    asyncio.run(session.check_stale(timeout_s=30.0, reconnect_after_s=60.0))
    asyncio.run(session.check_stale(timeout_s=30.0, reconnect_after_s=60.0))
    assert session.stats.stale_episodes == 1
    assert session.forced_reconnect_for_stale is False


def test_a_resumed_feed_can_be_forced_again_later():
    """The escalation arms once per episode of silence, not once per process."""
    session = make_session()
    session.last_msg_mono = time.monotonic() - 100
    session.last_msg_wall_ns = time.time_ns() - 100_000_000_000
    asyncio.run(session.check_stale(timeout_s=30.0, reconnect_after_s=60.0))
    asyncio.run(session.check_stale(timeout_s=30.0, reconnect_after_s=60.0))
    assert session.forced_reconnect_for_stale is True

    asyncio.run(session._mark_alive(time.time_ns()))
    assert session.forced_reconnect_for_stale is False

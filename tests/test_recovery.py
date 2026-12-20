"""Drive a feed session with crafted messages to prove gap recovery works.

A real sequence gap cannot be summoned on demand, so the session is fed
messages directly. This exercises the path that matters most and is the
hardest to observe in production: noticing that a message was missed, throwing
the book away, and rebuilding it.
"""

import asyncio
import json

import pytest

from mdr.config import FeedConfig, load_config
from mdr.recorder import FeedSession


class FakeWebSocket:
    """Records what the session sends, so re-subscription can be asserted."""

    def __init__(self):
        self.sent = []
        self.closed = False

    async def send(self, text):
        self.sent.append(json.loads(text))

    async def close(self):
        self.closed = True


def okx_frame(action, seq, prev_seq, bids, asks):
    return json.dumps({
        "arg": {"channel": "books", "instId": "BTC-USDT-SWAP"},
        "action": action,
        "data": [{
            "bids": bids, "asks": asks, "ts": "1797680951000",
            "checksum": 0, "seqId": seq, "prevSeqId": prev_seq,
        }],
    })


def make_session():
    cfg = load_config()
    feed = FeedConfig(exchange="okx", symbol="BTC-USDT-SWAP", channel="books")
    session = FeedSession(cfg, feed, "testsession", None, None, None)
    session._ws = FakeWebSocket()
    return session


def run(coro):
    return asyncio.run(coro)


async def _drive(session, frames):
    for i, frame in enumerate(frames):
        await session._handle(frame, 1_700_000_000_000_000_000 + i)


def test_snapshot_then_clean_updates_build_the_book():
    session = make_session()
    run(_drive(session, [
        okx_frame("snapshot", 100, -1, [["100.0", "1"]], [["100.2", "1"]]),
        okx_frame("update", 101, 100, [["99.9", "2"]], []),
        okx_frame("update", 102, 101, [["99.8", "3"]], []),
    ]))
    assert not session.awaiting_snapshot
    assert session.stats.sequence_gaps == 0
    assert session.last_seq == 102
    assert len(session.book.bids) == 3


def test_sequence_gap_throws_the_book_away_and_asks_for_a_snapshot():
    session = make_session()
    run(_drive(session, [
        okx_frame("snapshot", 100, -1, [["100.0", "1"]], [["100.2", "1"]]),
        okx_frame("update", 101, 100, [["99.9", "2"]], []),
        # prevSeqId 105 does not match the 101 we last saw: a message was lost.
        okx_frame("update", 106, 105, [["99.7", "4"]], []),
    ]))
    assert session.stats.sequence_gaps == 1
    assert session.awaiting_snapshot is True
    assert len(session.book.bids) == 0, "a book with a hole in it must not be kept"

    sent = session._ws.sent
    assert [m["op"] for m in sent] == ["unsubscribe", "subscribe"]


def test_updates_are_ignored_until_the_fresh_snapshot_arrives():
    session = make_session()
    run(_drive(session, [
        okx_frame("snapshot", 100, -1, [["100.0", "1"]], [["100.2", "1"]]),
        okx_frame("update", 106, 105, [["99.7", "4"]], []),   # gap
        okx_frame("update", 107, 106, [["99.6", "5"]], []),   # must not apply
    ]))
    assert session.awaiting_snapshot is True
    assert len(session.book.bids) == 0


def test_recovery_counts_a_gap_recovered_not_just_a_resnapshot():
    session = make_session()
    run(_drive(session, [
        okx_frame("snapshot", 100, -1, [["100.0", "1"]], [["100.2", "1"]]),
        okx_frame("update", 106, 105, [["99.7", "4"]], []),   # gap
        okx_frame("snapshot", 200, -1, [["100.5", "1"]], [["100.6", "1"]]),
    ]))
    assert session.awaiting_snapshot is False
    assert session.stats.gaps_recovered == 1
    assert session.stats.resnapshots == 1
    assert session.last_seq == 200
    assert len(session.book.bids) == 1


def test_a_reconnect_resnapshot_is_not_counted_as_a_gap_recovered():
    """Reconnecting re-snapshots routinely; that proves nothing about loss."""
    session = make_session()
    run(_drive(session, [
        okx_frame("snapshot", 100, -1, [["100.0", "1"]], [["100.2", "1"]]),
    ]))
    session._reset_book(reason="reconnect")
    run(_drive(session, [
        okx_frame("snapshot", 300, -1, [["100.9", "1"]], [["101.0", "1"]]),
    ]))
    assert session.stats.resnapshots == 1
    assert session.stats.gaps_recovered == 0


def test_raw_messages_are_still_recorded_while_the_book_is_rebuilding():
    """The reconstruction waits; the ground truth does not."""
    session = make_session()
    written = []

    class Collector:
        async def put(self, row):
            written.append(row)

    session.raw_writer = Collector()
    run(_drive(session, [
        okx_frame("snapshot", 100, -1, [["100.0", "1"]], [["100.2", "1"]]),
        okx_frame("update", 106, 105, [["99.7", "4"]], []),   # gap
        okx_frame("update", 107, 106, [["99.6", "5"]], []),   # not applied
    ]))
    assert session.awaiting_snapshot is True
    assert len(written) == 3, "every raw frame must be stored regardless"

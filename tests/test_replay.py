"""Replay must be deterministic, faithful, and honest about gaps.

These run on synthetic rows rather than the database, so they test the engine
rather than the state of a particular machine's ClickHouse.
"""

import json

import pytest

from mdr.replay import BookState, Replayer, window_digest


def okx_row(recv_ns, action, seq, prev_seq, bids, asks):
    payload = json.dumps({
        "arg": {"channel": "books", "instId": "BTC-USDT-SWAP"},
        "action": action,
        "data": [{"bids": bids, "asks": asks, "ts": "1797680951000",
                  "checksum": 0, "seqId": seq, "prevSeqId": prev_seq}],
    })
    return {
        "exchange": "okx", "symbol": "BTC-USDT-SWAP", "channel": "books",
        "msg_type": "snapshot" if action == "snapshot" else "update",
        "recv_ns": recv_ns, "exch_ms": 1797680951000,
        "seq": seq, "prev_seq": prev_seq, "aux_seq": -1,
        "msg_hash": seq, "payload": payload,
    }


def clean_stream():
    return [
        okx_row(1_000, "snapshot", 100, -1,
                [["100.0", "1"], ["99.9", "2"]], [["100.1", "3"], ["100.2", "4"]]),
        okx_row(2_000, "update", 101, 100, [["99.8", "5"]], []),
        okx_row(3_000, "update", 102, 101, [], [["100.3", "6"]]),
        okx_row(4_000, "update", 103, 102, [["99.9", "0"]], []),
    ]


def replay(rows, depth=5):
    return list(Replayer("okx", "BTC-USDT-SWAP", depth=depth).run(rows))


def test_same_input_gives_byte_identical_output():
    rows = clean_stream()
    first, second = replay(rows), replay(rows)
    assert [s.canonical() for s in first] == [s.canonical() for s in second]
    assert window_digest(first) == window_digest(second)


def test_two_independent_engines_agree():
    """A fresh engine must not depend on anything left over from another."""
    rows = clean_stream()
    a = Replayer("okx", "BTC-USDT-SWAP", depth=5)
    b = Replayer("okx", "BTC-USDT-SWAP", depth=5)
    assert window_digest(a.run(rows)) == window_digest(b.run(rows))


def test_digest_is_sensitive_to_the_data():
    """A digest that never changes would prove nothing."""
    rows = clean_stream()
    changed = clean_stream()
    changed[1] = okx_row(2_000, "update", 101, 100, [["99.8", "6"]], [])  # size 5 -> 6
    assert window_digest(replay(rows)) != window_digest(replay(changed))


def test_digest_is_sensitive_to_order():
    rows = clean_stream()
    swapped = [rows[0], rows[2], rows[1], rows[3]]
    assert window_digest(replay(rows)) != window_digest(replay(swapped))


def test_levels_are_carried_as_exchange_strings():
    """No float anywhere: '0.10' must not become '0.1' in the digest."""
    rows = [okx_row(1_000, "snapshot", 1, -1, [["47196.70", "0.10"]], [["47196.80", "1.000"]])]
    state = replay(rows)[0]
    assert state.bid_px == ("47196.70",)
    assert state.bid_sz == ("0.10",)
    assert b"47196.70:0.10" in state.canonical()


def test_updates_before_any_snapshot_are_skipped_not_guessed():
    rows = [
        okx_row(1_000, "update", 101, 100, [["99.8", "5"]], []),
        okx_row(2_000, "update", 102, 101, [["99.7", "5"]], []),
        okx_row(3_000, "snapshot", 103, -1, [["100.0", "1"]], [["100.1", "1"]]),
    ]
    engine = Replayer("okx", "BTC-USDT-SWAP", depth=5)
    states = list(engine.run(rows))
    assert len(states) == 1               # only the snapshot produced a state
    assert engine.stats.updates_skipped == 2


def test_a_gap_discards_the_book_and_is_never_bridged():
    rows = [
        okx_row(1_000, "snapshot", 100, -1, [["100.0", "1"]], [["100.1", "1"]]),
        okx_row(2_000, "update", 101, 100, [["99.9", "2"]], []),
        # prevSeqId 105 does not follow the 101 we saw: messages were lost.
        okx_row(3_000, "update", 106, 105, [["99.8", "3"]], []),
        okx_row(4_000, "update", 107, 106, [["99.7", "4"]], []),
    ]
    engine = Replayer("okx", "BTC-USDT-SWAP", depth=5)
    states = list(engine.run(rows))
    assert engine.stats.sequence_gaps == 1
    # Two states before the gap, nothing after it: the missing interval is not
    # filled in by carrying the old book forward.
    assert len(states) == 2
    assert engine.awaiting_snapshot is True
    assert len(engine.book.bids) == 0


def test_replay_recovers_at_the_next_snapshot_after_a_gap():
    rows = [
        okx_row(1_000, "snapshot", 100, -1, [["100.0", "1"]], [["100.1", "1"]]),
        okx_row(2_000, "update", 106, 105, [["99.8", "3"]], []),   # gap
        okx_row(3_000, "update", 107, 106, [["99.7", "4"]], []),   # still blind
        okx_row(4_000, "snapshot", 200, -1, [["200.0", "9"]], [["200.1", "9"]]),
        okx_row(5_000, "update", 201, 200, [["199.9", "8"]], []),
    ]
    engine = Replayer("okx", "BTC-USDT-SWAP", depth=5)
    states = list(engine.run(rows))
    assert engine.stats.sequence_gaps == 1
    assert engine.stats.snapshots == 2
    assert [s.seq for s in states] == [100, 200, 201]
    assert states[-1].best_bid == "200.0"


def test_book_state_digest_is_stable_and_discriminating():
    fields = ("okx", "S", "update", 1, 2, 1, ("1",), ("2",), ("3",), ("4",), 1, 1)
    a = BookState(*fields)
    same = BookState(*fields)
    other = BookState("okx", "S", "update", 1, 2, 1, ("1",), ("9",), ("3",), ("4",), 1, 1)
    assert a.digest() == same.digest()   # identical states agree
    assert a.digest() != other.digest()  # one changed size is enough to differ


def test_window_digest_counts_states():
    rows = clean_stream()
    digest, count = window_digest(replay(rows))
    assert count == 4
    assert len(digest) == 32


def test_book_channel_is_the_configured_feed_channel():
    """raw_messages holds three channels per feed now.

    A replay that read them all would apply the venue's snapshot channel and
    its trade prints to the book engine and reproduce a book that was never
    recorded, so the reader has to name the channel it wants.
    """
    from mdr.config import load_config
    from mdr.replay import book_channel

    cfg = load_config()
    for feed in cfg.feeds:
        assert book_channel(cfg, feed.exchange) == feed.channel

    with pytest.raises(ValueError):
        book_channel(cfg, "nosuchvenue")

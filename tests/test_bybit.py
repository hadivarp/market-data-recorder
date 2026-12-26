from mdr import bybit
from mdr.feed import NO_SEQ, ParsedMessage


def test_subscribe_payload_joins_channel_and_symbol():
    assert bybit.subscribe_payload("orderbook.50", "BTCUSDT") == {
        "op": "subscribe", "args": ["orderbook.50.BTCUSDT"]
    }


def test_parse_delta():
    message = {
        "topic": "orderbook.50.BTCUSDT",
        "type": "delta",
        "ts": 1797680951123,
        "data": {
            "s": "BTCUSDT",
            "b": [["47184.30", "0.471"]],
            "a": [["47184.40", "7.723"]],
            "u": 15732089,
            "seq": 98765,
        },
    }
    parsed = bybit.parse(message)
    assert parsed.kind == "book"
    assert parsed.msg_type == "update"
    assert parsed.seq == 15732089
    assert parsed.aux_seq == 98765
    assert parsed.prev_seq == NO_SEQ  # Bybit never names the predecessor
    assert parsed.checksum is None  # and never sends a checksum


def test_parse_subscribe_ack_is_control():
    parsed = bybit.parse({"op": "subscribe", "success": True, "ret_msg": ""})
    assert parsed.kind == "control"


def _update(seq):
    return ParsedMessage(kind="book", msg_type="update", seq=seq)


def test_sequence_gap_requires_increment_of_one():
    assert bybit.sequence_gap(100, _update(101)) is None
    assert bybit.sequence_gap(100, _update(103)) is not None


def test_update_id_of_one_is_a_service_restart_not_a_gap():
    assert bybit.sequence_gap(999, _update(1)) is None


def test_parse_trades_lowercases_the_taker_side():
    """Bybit sends `S` as Buy/Sell; the recorder stores the aggressor's side."""
    frame = {
        "topic": "publicTrade.BTCUSDT",
        "type": "snapshot",
        "ts": 1766725000500,
        "data": [
            {"T": 1766725000465, "s": "BTCUSDT", "S": "Sell",
             "v": "0.004", "p": "48219.50", "i": "abc-1", "BT": False},
            {"T": 1766725000470, "s": "BTCUSDT", "S": "Buy",
             "v": "0.010", "p": "48220.00", "i": "abc-2", "BT": False},
        ],
    }
    trades = bybit.parse_trades(frame)
    assert [t.side for t in trades] == ["sell", "buy"]
    assert [t.size for t in trades] == ["0.004", "0.010"]
    # The per-print T, not the frame's ts, is the time of the trade.
    assert trades[0].exch_ms == 1766725000465
    assert trades[0].trade_id == "abc-1"


def test_parse_trades_handles_an_empty_frame():
    assert bybit.parse_trades({"topic": "publicTrade.BTCUSDT"}) == []

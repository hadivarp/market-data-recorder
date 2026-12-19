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

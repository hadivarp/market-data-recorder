import zlib

from mdr import okx
from mdr.book import OrderBook
from mdr.feed import NO_SEQ, ParsedMessage


def _book(bids, asks):
    book = OrderBook()
    book.apply_snapshot(bids=bids, asks=asks)
    return book


def test_checksum_input_interleaves_bid_then_ask():
    book = _book([["100.2", "2"], ["100.1", "1"]], [["100.3", "3"], ["100.4", "4"]])
    assert okx.checksum_input(book) == "100.2:2:100.3:3:100.1:1:100.4:4"


def test_checksum_input_skips_missing_levels_on_the_short_side():
    book = _book([["100.2", "2"], ["100.1", "1"]], [["100.3", "3"]])
    assert okx.checksum_input(book) == "100.2:2:100.3:3:100.1:1"


def test_checksum_input_respects_depth_limit():
    bids = [[str(100 - i), "1"] for i in range(30)]
    book = _book(bids, [])
    parts = okx.checksum_input(book, depth=25).split(":")
    assert len(parts) == 50  # 25 levels x (price, size)


def test_checksum_input_uses_exchange_formatting():
    book = _book([["47196.70", "0.10"]], [["47196.80", "1.000"]])
    assert okx.checksum_input(book) == "47196.70:0.10:47196.80:1.000"


def test_compute_checksum_is_signed_32_bit():
    book = _book([["100.2", "2"]], [["100.3", "3"]])
    unsigned = zlib.crc32(okx.checksum_input(book).encode())
    expected = unsigned - 0x100000000 if unsigned >= 0x80000000 else unsigned
    value = okx.compute_checksum(book)
    assert value == expected
    assert -(2**31) <= value < 2**31


def test_zero_checksum_is_treated_as_absent():
    """The public `books` channel sends 0, meaning "not provided here"."""
    assert okx._checksum_or_none(0) is None
    assert okx._checksum_or_none(None) is None
    assert okx._checksum_or_none(-424312867) == -424312867


def test_parse_books_update():
    message = {
        "arg": {"channel": "books", "instId": "BTC-USDT-SWAP"},
        "action": "update",
        "data": [{
            "bids": [["47196.7", "1109.69", "0", "48"]],
            "asks": [["47196.8", "432.94", "0", "16"]],
            "ts": "1797680951000",
            "checksum": 0,
            "seqId": 367494035362,
            "prevSeqId": 367494035300,
        }],
    }
    parsed = okx.parse(message)
    assert parsed.kind == "book"
    assert parsed.msg_type == "update"
    assert parsed.symbol == "BTC-USDT-SWAP"
    assert parsed.seq == 367494035362
    assert parsed.prev_seq == 367494035300
    assert parsed.checksum is None
    assert parsed.bids[0][0] == "47196.7"


def test_parse_control_event():
    parsed = okx.parse({"event": "error", "code": "60011", "msg": "Please log in"})
    assert parsed.kind == "control"
    assert parsed.detail == "Please log in"


def _update(seq, prev_seq):
    return ParsedMessage(kind="book", msg_type="update", seq=seq, prev_seq=prev_seq)


def test_sequence_gap_detected_when_chain_breaks():
    assert okx.sequence_gap(100, _update(seq=102, prev_seq=101)) is not None


def test_sequence_gap_none_when_chain_holds():
    assert okx.sequence_gap(100, _update(seq=101, prev_seq=100)) is None


def test_sequence_gap_ignores_documented_exceptions():
    # Exchange reset the sequence.
    assert okx.sequence_gap(100, _update(seq=5, prev_seq=NO_SEQ)) is None
    # Repeat push with no book change.
    assert okx.sequence_gap(100, _update(seq=103, prev_seq=103)) is None
    # Nothing seen yet.
    assert okx.sequence_gap(NO_SEQ, _update(seq=101, prev_seq=100)) is None
    # A snapshot resets the book, so it is never a gap.
    assert okx.sequence_gap(100, ParsedMessage(kind="book", msg_type="snapshot", seq=5)) is None


def test_parse_trades_reads_the_taker_side():
    """OKX's `side` is already the aggressor's, so it is taken as given."""
    frame = {
        "arg": {"channel": "trades", "instId": "BTC-USDT-SWAP"},
        "data": [
            {"instId": "BTC-USDT-SWAP", "tradeId": "130639474",
             "px": "48219.9", "sz": "9", "side": "sell", "ts": "1766725000123"},
            {"instId": "BTC-USDT-SWAP", "tradeId": "130639475",
             "px": "48220.1", "sz": "2", "side": "buy", "ts": "1766725000456"},
        ],
    }
    trades = okx.parse_trades(frame)
    assert [t.side for t in trades] == ["sell", "buy"]
    assert [t.price for t in trades] == ["48219.9", "48220.1"]
    assert trades[0].trade_id == "130639474"
    assert trades[0].exch_ms == 1766725000123


def test_parse_trades_skips_entries_without_a_price():
    assert okx.parse_trades({"data": [{"tradeId": "1", "sz": "1"}]}) == []
    assert okx.parse_trades({}) == []

from decimal import Decimal

from mdr.book import OrderBook


def test_snapshot_then_delete_and_ordering():
    book = OrderBook()
    book.apply_snapshot(
        bids=[["100.0", "1"], ["101.0", "2"], ["99.0", "3"]],
        asks=[["103.0", "1"], ["102.0", "2"]],
    )
    bids, asks = book.top(10)
    assert [b[0] for b in bids] == ["101.0", "100.0", "99.0"]  # high to low
    assert [a[0] for a in asks] == ["102.0", "103.0"]  # low to high

    book.apply_update(bids=[["100.0", "0"]], asks=[])
    bids, _ = book.top(10)
    assert [b[0] for b in bids] == ["101.0", "99.0"]


def test_zero_size_in_any_notation_deletes():
    """Venues write a removed level as "0", "0.0" or "0.000"."""
    book = OrderBook()
    book.apply_snapshot(bids=[["100.0", "1"]], asks=[])
    book.apply_update(bids=[["100.0", "0.000"]], asks=[])
    assert book.top(10)[0] == []


def test_original_strings_are_preserved_verbatim():
    """The checksum input must be the exchange's own formatting.

    Parsing "0.10" to Decimal and re-formatting it yields "0.1", which is the
    same number and a different string, and would break a CRC32 computed over
    a book that is in fact correct.
    """
    book = OrderBook()
    book.apply_snapshot(bids=[["47196.70", "0.10"]], asks=[["47200", "1.500"]])
    bids, asks = book.top(10)
    assert bids[0] == ("47196.70", "0.10")
    assert asks[0] == ("47200", "1.500")


def test_same_price_different_notation_is_one_level():
    """Levels are keyed by numeric price, so "0.10" and "0.1" are one level."""
    book = OrderBook()
    book.apply_snapshot(bids=[["100.10", "1"]], asks=[])
    book.apply_update(bids=[["100.1", "2"]], asks=[])
    bids, _ = book.top(10)
    assert len(bids) == 1
    assert bids[0] == ("100.1", "2")  # latest formatting wins, as the venue sent it


def test_crossed_book_detection():
    book = OrderBook()
    book.apply_snapshot(bids=[["100.0", "1"]], asks=[["101.0", "1"]])
    assert not book.is_crossed()
    book.apply_update(bids=[["101.5", "1"]], asks=[])
    assert book.is_crossed()


def test_best_prices_are_decimals():
    book = OrderBook()
    book.apply_snapshot(bids=[["100.5", "1"]], asks=[["100.6", "1"]])
    assert book.best_bid == Decimal("100.5")
    assert book.best_ask == Decimal("100.6")

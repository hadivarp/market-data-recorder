from decimal import Decimal

from mdr.ch import _encode, _revive


def test_decimals_survive_a_spool_round_trip():
    """Spooling must not turn prices into floats."""
    columns = ["exchange", "bid_px", "bid_sz"]
    row = ["okx", [Decimal("47196.70"), Decimal("47196.60")], [Decimal("0.10")]]
    encoded = _encode(list(row))
    assert encoded == ["okx", ["47196.70", "47196.60"], ["0.10"]]

    revived = _revive("book_snapshots", columns, [encoded])[0]
    assert revived[1] == [Decimal("47196.70"), Decimal("47196.60")]
    assert revived[2] == [Decimal("0.10")]
    assert all(isinstance(v, Decimal) for v in revived[1])


def test_revive_leaves_tables_without_decimals_alone():
    columns = ["exchange", "payload"]
    rows = [["okx", '{"a":1}']]
    assert _revive("raw_messages", columns, rows) == rows

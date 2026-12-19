from mdr.ch import dedup_token
from mdr.recorder import message_hash


def test_message_hash_is_stable_across_processes():
    """Python's built-in hash() is salted per process; this must not be."""
    assert message_hash(b'{"a":1}') == message_hash(b'{"a":1}')
    assert message_hash(b'{"a":1}') == 2273192342946969294
    assert message_hash(b'{"a":1}') != message_hash(b'{"a":2}')
    assert 0 <= message_hash(b"x") < 2**64


def test_dedup_token_identical_for_identical_batch():
    rows = [["okx", 111], ["okx", 222]]
    assert dedup_token("raw_messages", rows, 1) == dedup_token("raw_messages", rows, 1)


def test_dedup_token_differs_on_content_table_and_order():
    rows = [["okx", 111], ["okx", 222]]
    other = [["okx", 111], ["okx", 333]]
    assert dedup_token("raw_messages", rows, 1) != dedup_token("raw_messages", other, 1)
    assert dedup_token("raw_messages", rows, 1) != dedup_token("book_snapshots", rows, 1)
    assert dedup_token("raw_messages", rows, 1) != dedup_token("raw_messages", rows[::-1], 1)

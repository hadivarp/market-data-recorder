from decimal import Decimal

from mdr.snapcheck import SnapshotComparator, compare


def test_compare_prices_and_sizes_separately():
    local = [(Decimal("100.1"), Decimal("2"))]
    same_price_other_size = [(Decimal("100.1"), Decimal("3"))]
    other_price = [(Decimal("100.2"), Decimal("2"))]
    assert compare(local, local) == (True, True)
    assert compare(local, same_price_other_size) == (True, False)
    assert compare(local, other_price) == (False, False)


def test_compare_only_uses_levels_both_sides_have():
    local = [(Decimal("100.1"), Decimal("2")), (Decimal("100.0"), Decimal("1"))]
    remote = [(Decimal("100.1"), Decimal("2"))]
    assert compare(local, remote) == (True, True)


def test_exact_match_when_sequence_is_known():
    c = SnapshotComparator(depth=2)
    c.record(10, [["100.1", "1"]], [["100.2", "2"]])
    assert c.check(10, [["100.1", "1"]], [["100.2", "2"]]) == "exact_match"
    assert c.counters.exact_checks == 1
    assert c.counters.exact_matches == 1


def test_exact_mismatch_is_recorded_as_a_defect():
    c = SnapshotComparator(depth=2)
    c.record(10, [["100.1", "1"]], [["100.2", "2"]])
    assert c.check(10, [["100.1", "9"]], [["100.2", "2"]]) == "exact_mismatch"
    assert c.counters.exact_matches == 0
    assert c.drain_mismatches()          # the difference is kept for reporting
    assert c.drain_mismatches() == []    # and only reported once


def test_unknown_sequence_falls_back_to_nearest_preceding_state():
    c = SnapshotComparator(depth=1)
    c.record(10, [["100.1", "1"]], [["100.2", "2"]])
    # Sequence 11 was never reconstructed, so state 10 is used instead.
    assert c.check(11, [["100.1", "5"]], [["100.2", "2"]]) == "approx_differs"
    assert c.counters.approx_checks == 1
    assert c.counters.approx_price_matches == 1   # price agreed
    assert c.counters.approx_full_matches == 0    # size did not


def test_snapshot_older_than_all_known_states_is_unmatched():
    c = SnapshotComparator(depth=1)
    c.record(10, [["100.1", "1"]], [["100.2", "2"]])
    assert c.check(5, [["100.1", "1"]], [["100.2", "2"]]) == "unmatched"
    assert c.counters.unmatched == 1


def test_history_is_bounded():
    c = SnapshotComparator(depth=1, history=10)
    for seq in range(100):
        c.record(seq, [[str(100 + seq), "1"]], [[str(200 + seq), "1"]])
    assert len(c.states) == 10
    assert len(c.keys) == 10
    assert c.check(0, [["100", "1"]], [["200", "1"]]) == "unmatched"


def test_counters_reset_between_windows():
    c = SnapshotComparator(depth=1)
    c.record(1, [["100", "1"]], [["101", "1"]])
    c.check(1, [["100", "1"]], [["101", "1"]])
    c.counters.reset()
    assert c.counters.exact_checks == 0

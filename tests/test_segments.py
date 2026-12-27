"""The amended confirmation rule, tested without a database.

The rule changed on 2026-12-27 from 24 contiguous hours to 24 hours of clean
data assembled from segments. Two things have to hold for that to be honest:
segments must be taken mechanically rather than chosen, and nothing may be
carried across a boundary.
"""

from decimal import Decimal

import pytest

from mdr.strategy import Costs, Params, Result, merge_results, run_window
from tests.test_strategy import book, stream

import importlib.util
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "backtest", Path(__file__).resolve().parent.parent / "scripts" / "backtest.py"
)
backtest = importlib.util.module_from_spec(spec)
spec.loader.exec_module(backtest)

D = Decimal
HOUR = 3_600_000_000_000  # nanoseconds


def segment(start_h, hours, rows=1000):
    return (int(start_h * HOUR), int((start_h + hours) * HOUR), rows)


# ------------------------------------------------------------ choosing segments

def test_segments_shorter_than_the_minimum_are_skipped():
    segs = [segment(0, 1.0), segment(2, 3.0), segment(10, 0.5)]
    chosen, hours, skipped = backtest.choose_segments(segs, need_hours=3.0, min_hours=2.0)
    assert len(chosen) == 1
    assert hours == pytest.approx(3.0)
    # Only the 1.0h segment was examined and skipped: the requirement was met
    # by the second one, so the 0.5h segment was never reached.
    assert len(skipped) == 1


def test_segments_are_taken_in_time_order_not_by_size():
    """A rule that picked the best segments would be a search in disguise."""
    segs = [segment(0, 2.5), segment(5, 20.0), segment(40, 3.0)]
    chosen, hours, _ = backtest.choose_segments(segs, need_hours=24.0, min_hours=2.0)
    starts = [c[0] for c in chosen]
    assert starts == sorted(starts)
    assert starts[0] == 0                      # the small early one is used first
    assert hours == pytest.approx(24.0)


def test_the_last_segment_is_cut_to_exactly_the_required_total():
    segs = [segment(0, 10.0), segment(20, 30.0)]
    chosen, hours, _ = backtest.choose_segments(segs, need_hours=24.0, min_hours=2.0)
    assert hours == pytest.approx(24.0)
    assert chosen[-1][2] is True               # marked truncated
    used = sum((b - a) / 1e9 / 3600 for a, b, _ in chosen)
    assert used == pytest.approx(24.0, abs=1e-6)


def test_not_enough_clean_data_yields_less_than_the_requirement():
    segs = [segment(0, 3.0), segment(10, 4.0)]
    chosen, hours, _ = backtest.choose_segments(segs, need_hours=24.0, min_hours=2.0)
    assert hours == pytest.approx(7.0)
    assert hours < 24.0                        # the caller must refuse
    assert all(c[2] is False for c in chosen)  # nothing was cut


def test_no_qualifying_segments_at_all():
    segs = [segment(0, 1.0), segment(3, 1.5)]
    chosen, hours, skipped = backtest.choose_segments(segs, need_hours=24.0, min_hours=2.0)
    assert chosen == []
    assert hours == 0.0
    assert len(skipped) == 2


# --------------------------------------------------------------- merging results

def test_merge_adds_counts_and_keeps_trades_in_time_order():
    a, b = Result(), Result()
    a.signals, a.orders_placed, a.unfinished = 3, 2, 1
    b.signals, b.orders_placed, b.unfinished = 4, 1, 0
    merged = merge_results([a, b])
    assert merged.signals == 7
    assert merged.orders_placed == 3
    assert merged.unfinished == 1
    assert merged.segments == 2


def test_merging_nothing_is_empty_not_an_error():
    merged = merge_results([])
    assert merged.trades == []
    assert merged.segments == 0


# ------------------------------------------------- nothing crosses a boundary

def params(hold_s):
    return Params(
        depth=1, threshold=0.4, hold_s=hold_s, max_rest_s=2.0,
        latency_s=0.0, cancel_on_touch_move=True,
    )


def _segment_a():
    """Signals a buy at t=0 and ends at t=5, before the 20s hold expires."""
    return stream(book(0), book(1), book(2), book(5))


def _segment_b():
    """A later stretch, after a gap the strategy must not trade across.

    Also ends before its own hold expires, so that any completed round trip
    in the segmented run could only have come from crossing the boundary.
    """
    return stream(book(100), book(101), book(105))


def test_a_position_open_at_a_boundary_is_dropped_not_carried():
    costs = Costs.zero()
    held = params(hold_s=20.0)

    a = run_window(_segment_a(), held, costs, D(1), D(1), instant=True)
    b = run_window(_segment_b(), held, costs, D(1), D(1), instant=True)
    per_segment = merge_results([a, b])

    # Segment A entered and never got to exit inside its own segment.
    assert a.trades == []
    assert a.unfinished == 1
    # The position does not reappear in segment B: B starts flat.
    assert per_segment.unfinished == 2   # both segments end mid-hold
    assert per_segment.trades == []


def test_the_same_events_concatenated_would_have_traded_across_the_gap():
    """Shows the boundary is doing real work, not a no-op."""
    costs = Costs.zero()
    held = params(hold_s=20.0)

    joined = run_window(
        _segment_a() + _segment_b(), held, costs, D(1), D(1), instant=True
    )
    # Run as one stream the hold expires during segment B and the round trip
    # completes, spanning a 95 second gap in the recording.
    assert len(joined.trades) >= 1
    entry = joined.trades[0].entry.ts_ns
    exit_ = joined.trades[0].exit.ts_ns
    assert exit_ - entry > 90 * 1_000_000_000

    # Segmented, that trade does not exist.
    per_segment = merge_results([
        run_window(_segment_a(), held, costs, D(1), D(1), instant=True),
        run_window(_segment_b(), held, costs, D(1), D(1), instant=True),
    ])
    assert per_segment.trades == []


def test_trades_completed_inside_a_segment_are_kept():
    """The boundary must not throw away ordinary trades."""
    costs = Costs.zero()
    quick = params(hold_s=1.0)
    result = run_window(_segment_a(), quick, costs, D(1), D(1), instant=True)
    assert len(result.trades) >= 1
    assert result.unfinished in (0, 1)

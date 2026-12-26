"""The confirmation run's gate: what counts as 24 continuous hours.

The rule is only worth writing down if it cannot be satisfied by a window
that merely looks continuous, so the awkward cases are tested rather than
assumed.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

from backtest import (  # noqa: E402
    CONFIRM_HOURS, CONTINUOUS_MAX_GAP_S, FROZEN_PARAMS, continuity_verdict,
)


def test_a_clean_window_passes():
    assert continuity_verdict(longest_gap=11.0, gaps=0, lead=0.3, trail=0.4) is None


def test_an_internal_gap_fails():
    why = continuity_verdict(longest_gap=300.0, gaps=1, lead=0.1, trail=0.1)
    assert why and "internal gap" in why


def test_silence_before_the_first_message_fails():
    """The case that slipped through: a window inside the 85 hour outage.

    Twenty-two hours with no rows contains no gap, because a gap needs two
    rows to sit between. Only the leading silence reveals it.
    """
    why = continuity_verdict(longest_gap=17.5, gaps=0, lead=79199.9, trail=0.0)
    assert why and "before the first message" in why


def test_silence_after_the_last_message_fails():
    """The recorder stopping part way through the window."""
    why = continuity_verdict(longest_gap=12.0, gaps=0, lead=0.2, trail=40000.0)
    assert why is not None


def test_an_empty_window_fails():
    span = CONFIRM_HOURS * 3600
    why = continuity_verdict(longest_gap=span, gaps=1, lead=span, trail=span)
    assert why is not None


def test_short_silences_are_tolerated():
    """A few seconds either side is ordinary, not a break in recording."""
    assert continuity_verdict(
        longest_gap=CONTINUOUS_MAX_GAP_S - 1, gaps=0,
        lead=CONTINUOUS_MAX_GAP_S - 1, trail=CONTINUOUS_MAX_GAP_S - 1,
    ) is None


def test_the_frozen_parameters_are_present_for_both_venues():
    """The confirmation must not be able to invent a parameter set."""
    assert set(FROZEN_PARAMS) == {"bybit", "okx"}
    assert FROZEN_PARAMS["bybit"].depth == 5
    assert FROZEN_PARAMS["bybit"].threshold == 0.4
    assert FROZEN_PARAMS["bybit"].hold_s == 3.0
    assert FROZEN_PARAMS["bybit"].max_rest_s == 2.0
    assert FROZEN_PARAMS["okx"].depth == 3
    assert FROZEN_PARAMS["okx"].threshold == 0.4
    assert FROZEN_PARAMS["okx"].hold_s == 10.0
    assert FROZEN_PARAMS["okx"].max_rest_s == 15.0
    assert all(p.cancel_on_touch_move for p in FROZEN_PARAMS.values())

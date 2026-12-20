from mdr.config import ReconnectConfig
from mdr.recorder import backoff_delay

CFG = ReconnectConfig(initial_backoff_s=1.0, max_backoff_s=60.0, jitter=0.3)
NO_JITTER = ReconnectConfig(initial_backoff_s=1.0, max_backoff_s=60.0, jitter=0.0)


def test_backoff_doubles_without_jitter():
    assert [backoff_delay(i, NO_JITTER) for i in range(5)] == [1.0, 2.0, 4.0, 8.0, 16.0]


def test_backoff_is_capped():
    assert backoff_delay(20, NO_JITTER) == 60.0


def test_jitter_stays_within_bounds_and_varies():
    seen = set()
    for _ in range(200):
        value = backoff_delay(3, CFG)          # base 8.0, +/- 30%
        assert 8.0 * 0.7 <= value <= 8.0 * 1.3
        seen.add(value)
    # Jitter exists so that clients dropped together do not retry together.
    assert len(seen) > 100


def test_delay_is_never_zero():
    tiny = ReconnectConfig(initial_backoff_s=0.0001, max_backoff_s=1.0, jitter=1.0)
    assert all(backoff_delay(i, tiny) >= 0.1 for i in range(10))

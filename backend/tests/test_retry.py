from datetime import datetime, timezone

import pytest

from app.models import RetryStrategy
from app.retry import compute_backoff_seconds, compute_next_run_at, should_dead_letter


def test_fixed_strategy_is_constant():
    assert compute_backoff_seconds(RetryStrategy.FIXED, 1, 10, 3600) == 10
    assert compute_backoff_seconds(RetryStrategy.FIXED, 5, 10, 3600) == 10


def test_linear_strategy_grows_linearly():
    assert compute_backoff_seconds(RetryStrategy.LINEAR, 1, 10, 3600) == 10
    assert compute_backoff_seconds(RetryStrategy.LINEAR, 2, 10, 3600) == 20
    assert compute_backoff_seconds(RetryStrategy.LINEAR, 3, 10, 3600) == 30


def test_exponential_strategy_doubles():
    assert compute_backoff_seconds(RetryStrategy.EXPONENTIAL, 1, 10, 3600) == 10
    assert compute_backoff_seconds(RetryStrategy.EXPONENTIAL, 2, 10, 3600) == 20
    assert compute_backoff_seconds(RetryStrategy.EXPONENTIAL, 3, 10, 3600) == 40
    assert compute_backoff_seconds(RetryStrategy.EXPONENTIAL, 4, 10, 3600) == 80


def test_delay_is_capped_at_max_delay():
    assert compute_backoff_seconds(RetryStrategy.EXPONENTIAL, 20, 10, 3600) == 3600


def test_invalid_attempt_number_raises():
    with pytest.raises(ValueError):
        compute_backoff_seconds(RetryStrategy.FIXED, 0, 10, 3600)


def test_compute_next_run_at_adds_delay_to_now():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    result = compute_next_run_at(RetryStrategy.FIXED, 1, 10, 3600, now=now)
    assert (result - now).total_seconds() == 10


@pytest.mark.parametrize(
    "retry_count,max_retries,expected",
    [
        (1, 3, False),
        (3, 3, False),
        (4, 3, True),
        (10, 3, True),
    ],
)
def test_should_dead_letter(retry_count, max_retries, expected):
    assert should_dead_letter(retry_count, max_retries) is expected

from datetime import datetime, timedelta, timezone

from app.models import RetryStrategy


def compute_backoff_seconds(
    strategy: RetryStrategy,
    attempt_number: int,
    base_delay_seconds: int,
    max_delay_seconds: int,
) -> int:
    """
    attempt_number is 1-indexed: the attempt that JUST failed.
    Returns the delay before the NEXT attempt.

    fixed:        base_delay
    linear:       base_delay * attempt_number
    exponential:  base_delay * 2^(attempt_number - 1)
    """
    if attempt_number < 1:
        raise ValueError("attempt_number must be >= 1")

    if strategy == RetryStrategy.FIXED:
        delay = base_delay_seconds
    elif strategy == RetryStrategy.LINEAR:
        delay = base_delay_seconds * attempt_number
    elif strategy == RetryStrategy.EXPONENTIAL:
        delay = base_delay_seconds * (2 ** (attempt_number - 1))
    else:
        raise ValueError(f"Unknown retry strategy: {strategy}")

    return min(delay, max_delay_seconds)


def compute_next_run_at(
    strategy: RetryStrategy,
    attempt_number: int,
    base_delay_seconds: int,
    max_delay_seconds: int,
    now: datetime | None = None,
) -> datetime:
    now = now or datetime.now(timezone.utc)
    delay = compute_backoff_seconds(strategy, attempt_number, base_delay_seconds, max_delay_seconds)
    return now + timedelta(seconds=delay)


def should_dead_letter(retry_count: int, max_retries: int) -> bool:
    """retry_count is the number of attempts already made (post-increment)."""
    return retry_count > max_retries

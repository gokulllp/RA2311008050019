from datetime import datetime, timezone

from app.cron_utils import validate_cron, next_run_after


def test_valid_cron_expression():
    assert validate_cron("*/5 * * * *") is True


def test_invalid_cron_expression():
    assert validate_cron("not a cron") is False


def test_next_run_after_every_minute():
    base = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    nxt = next_run_after("* * * * *", base)
    assert nxt.minute == 1
    assert nxt.hour == 12


def test_next_run_after_daily_midnight_rolls_to_next_day():
    base = datetime(2026, 1, 1, 23, 59, 0, tzinfo=timezone.utc)
    nxt = next_run_after("0 0 * * *", base)
    assert nxt.day == 2
    assert nxt.hour == 0
    assert nxt.minute == 0

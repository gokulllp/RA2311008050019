from datetime import datetime, timezone

from croniter import croniter


def validate_cron(expression: str) -> bool:
    return croniter.is_valid(expression)


def next_run_after(expression: str, base: datetime | None = None) -> datetime:
    base = base or datetime.now(timezone.utc)
    itr = croniter(expression, base)
    return itr.get_next(datetime)

"""Market clocks (timezone-aware). Trading days are Mon–Fri; exchange holidays are detected
from data (no fresh prints for today's date after the open → treat as holiday)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone, tzinfo

IST = timezone(timedelta(hours=5, minutes=30))


def now_ist() -> datetime:
    return datetime.now(IST)


def now_tz(tz: tzinfo) -> datetime:
    return datetime.now(tz)


def clock_seconds(dt: datetime | None = None) -> int:
    dt = dt or now_ist()
    return dt.hour * 3600 + dt.minute * 60 + dt.second


def is_weekday(dt: datetime | None = None) -> bool:
    return (dt or now_ist()).weekday() < 5


def same_day(epoch: float, dt: datetime) -> bool:
    if not epoch:
        return False
    return datetime.fromtimestamp(epoch, dt.tzinfo).date() == dt.date()


def same_ist_day(epoch: float, dt: datetime | None = None) -> bool:
    return same_day(epoch, dt or now_ist())


def hms(sec: int) -> str:
    sec = int(sec)
    return f"{sec // 3600:02d}:{sec % 3600 // 60:02d}:{sec % 60:02d}"

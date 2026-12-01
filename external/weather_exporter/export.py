from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Protocol

from weather_exporter.enrich import (
    NORM_LOOKBACK,
    WeatherHour,
    WeatherPoint,
    date_key,
    to_points,
)

SCOPE_START = datetime(2016, 3, 1, tzinfo=UTC)
ENRICHED_WEATHER_SQL = (Path(__file__).parent / "enriched_weather.sql").read_text(encoding="utf-8")
WATERMARK_FIELD = "temperature_celsius"
LATE_FIELD = "trips"
ONE_HOUR = timedelta(hours=1)


class GoldQuery(Protocol):
    def query(self, sql: str, params: Sequence = ()) -> list[dict]: ...


class PointStore(Protocol):
    def latest_time(self, field: str) -> datetime | None: ...

    def write(self, points: list[WeatherPoint]) -> None: ...


@dataclass(frozen=True)
class ExportSummary:
    hours_written: int
    exported_from: str
    watermark_before: str | None
    watermark_after: str | None


def export_start(watermark: datetime | None, latest_with_trips: datetime | None, overlap: timedelta) -> datetime:
    if watermark is None:
        return SCOPE_START
    resend_from = watermark - overlap
    if latest_with_trips is None:
        return resend_from
    return min(resend_from, latest_with_trips + ONE_HOUR)


def month_pages(start: datetime, end: datetime) -> Iterator[tuple]:
    page_start = start
    while page_start < end:
        next_month = (page_start.replace(day=1, hour=0, minute=0, second=0, microsecond=0) + timedelta(days=32)).replace(day=1)
        page_end = min(next_month, end)
        yield page_start, page_end
        page_start = page_end


def fetch_hours(gold: GoldQuery, page_start: datetime, page_end: datetime) -> list[WeatherHour]:
    rows = gold.query(ENRICHED_WEATHER_SQL, (date_key(page_start - NORM_LOOKBACK), date_key(page_end)))
    return [WeatherHour(**row) for row in rows]


def _isoformat(moment: datetime | None) -> str | None:
    return moment.isoformat() if moment else None


def run_once(gold: GoldQuery, store: PointStore, overlap: timedelta, now: datetime) -> ExportSummary:
    watermark = store.latest_time(WATERMARK_FIELD)
    start = export_start(watermark, store.latest_time(LATE_FIELD), overlap)
    hours_written, latest_written = 0, watermark
    for page_start, page_end in month_pages(start, now):
        points = to_points(fetch_hours(gold, page_start, page_end), page_start, page_end)
        if points:
            store.write(points)
            hours_written += len(points)
            latest_written = max(filter(None, (latest_written, *(point.time for point in points))))
    return ExportSummary(hours_written, start.isoformat(), _isoformat(watermark), _isoformat(latest_written))

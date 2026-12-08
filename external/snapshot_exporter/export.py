from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Protocol

from snapshot_exporter.snapshot import (
    Period,
    build_snapshot,
    date_key,
    default_period,
    encode,
    file_name,
    from_date_key,
)

DAILY_INSIGHTS_SQL = (Path(__file__).parent / "daily_insights.sql").read_text(encoding="utf-8")
LATEST_TAXI_DAY_SQL = "SELECT MAX(DateKey) AS date_key FROM dbo.FactTaxiDaily"


class GoldQuery(Protocol):
    def query(self, sql: str, params: Sequence = ()) -> list[dict]: ...


class FileStore(Protocol):
    def exists(self, name: str) -> bool: ...

    def upload(self, name: str, content: bytes) -> str: ...


@dataclass(frozen=True)
class ExportSummary:
    file_name: str
    start: str
    end: str
    is_uploaded: bool
    row_count: int = 0
    path: str | None = None


def latest_taxi_day(gold: GoldQuery) -> date:
    key = gold.query(LATEST_TAXI_DAY_SQL)[0]["date_key"]
    if key is None:
        raise LookupError("FactTaxiDaily has no rows")
    return from_date_key(key)


def resolve_period(gold: GoldQuery, start: date | None, end: date | None) -> Period:
    if start and end:
        return Period(start, end)
    if start or end:
        raise ValueError("Pass both --start and --end, or neither for the latest week with taxi data")
    return default_period(latest_taxi_day(gold))


def run_once(gold: GoldQuery, store: FileStore, period: Period, now: datetime) -> ExportSummary:
    name = file_name(period)
    start, end = period.start.isoformat(), period.end.isoformat()
    if store.exists(name):
        return ExportSummary(name, start, end, is_uploaded=False)
    rows = gold.query(DAILY_INSIGHTS_SQL, (date_key(period.start), date_key(period.end)))
    snapshot = build_snapshot(rows, period, now)
    path = store.upload(name, encode(snapshot))
    return ExportSummary(name, start, end, is_uploaded=True, row_count=snapshot["row_count"], path=path)

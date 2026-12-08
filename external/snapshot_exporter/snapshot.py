import json
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

DATASET = "nyc_daily_insights"
DEFAULT_DAYS = 7
COLUMNS = (
    "date",
    "trips",
    "revenue_usd",
    "revenue_eur",
    "usd_per_eur",
    "avg_fare_usd",
    "avg_pm25",
    "avg_no2",
    "avg_temperature_celsius",
    "precipitation_millimetres",
    "busiest_zone",
)


@dataclass(frozen=True)
class Period:
    start: date
    end: date

    def __post_init__(self):
        if self.start > self.end:
            raise ValueError(f"Period start {self.start} is after its end {self.end}")


def default_period(latest_day: date) -> Period:
    return Period(latest_day - timedelta(days=DEFAULT_DAYS - 1), latest_day)


def date_key(day: date) -> int:
    return int(day.strftime("%Y%m%d"))


def from_date_key(key: int) -> date:
    return datetime.strptime(str(key), "%Y%m%d").date()


def file_name(period: Period) -> str:
    return f"{DATASET}_{period.start.isoformat()}_{period.end.isoformat()}.json"


def json_value(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, date):
        return value.isoformat()
    return value


def snapshot_row(row: dict) -> dict:
    return {column: json_value(row[column]) for column in COLUMNS}


def build_snapshot(rows: list[dict], period: Period, now: datetime) -> dict:
    if not rows:
        raise LookupError(f"wh_gold has no taxi days between {period.start} and {period.end}")
    return {
        "dataset": DATASET,
        "period": {"start": period.start.isoformat(), "end": period.end.isoformat()},
        "generated_at": now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "row_count": len(rows),
        "rows": [snapshot_row(row) for row in rows],
    }


def encode(snapshot: dict) -> bytes:
    return json.dumps(snapshot, indent=2, ensure_ascii=False).encode("utf-8")

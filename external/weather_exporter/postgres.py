from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

import psycopg

from weather_exporter.enrich import FIELD_NAMES, TABLE, TAG_NAMES, WeatherPoint

INTEGER_FIELDS = ("weather_code", "trips", "hour_of_day")
COLUMNS = (*TAG_NAMES, *FIELD_NAMES)


def column_type(name: str) -> str:
    if name in TAG_NAMES:
        return "text"
    return "integer" if name in INTEGER_FIELDS else "double precision"


def create_table_sql() -> str:
    columns = ", ".join(f"{name} {column_type(name)}" for name in COLUMNS)
    return f"CREATE TABLE IF NOT EXISTS {TABLE} (time timestamptz PRIMARY KEY, {columns})"


def upsert_sql() -> str:
    names = ", ".join(("time", *COLUMNS))
    placeholders = ", ".join(["%s"] * (len(COLUMNS) + 1))
    updates = ", ".join(f"{name} = EXCLUDED.{name}" for name in COLUMNS)
    return f"INSERT INTO {TABLE} ({names}) VALUES ({placeholders}) ON CONFLICT (time) DO UPDATE SET {updates}"


def latest_time_query(field: str) -> str:
    return f"SELECT MAX(time) FROM {TABLE} WHERE {field} IS NOT NULL"


def row_values(point: WeatherPoint) -> tuple:
    values = {**point.tags, **point.fields}
    return (point.time, *(values.get(name) for name in COLUMNS))


def connect(settings: Mapping[str, str]) -> psycopg.Connection:
    return psycopg.connect(
        host=settings["host"],
        dbname=settings["database"],
        user=settings["user"],
        password=settings["password"],
        sslmode="require",
        autocommit=True,
    )


@dataclass(frozen=True)
class PostgresStore:
    connection: psycopg.Connection

    def create_table(self) -> None:
        self.connection.execute(create_table_sql())

    def latest_time(self, field: str) -> datetime | None:
        [latest] = self.connection.execute(latest_time_query(field)).fetchone()
        return latest

    def write(self, points: list[WeatherPoint]) -> None:
        with self.connection.transaction(), self.connection.cursor() as cursor:
            cursor.executemany(upsert_sql(), [row_values(point) for point in points])

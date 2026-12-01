from datetime import UTC, date, datetime, timedelta

import pytest
from weather_exporter.__main__ import Settings
from weather_exporter.enrich import (
    WeatherHour,
    WeatherPoint,
    date_key,
    heat_index_celsius,
    hour_start_utc,
    temperature_band,
    to_point,
    to_points,
    trips_vs_hour_norm,
    wind_band,
    wind_chill_celsius,
)
from weather_exporter.export import SCOPE_START, export_start, month_pages, run_once
from weather_exporter.postgres import (
    COLUMNS,
    create_table_sql,
    latest_time_query,
    row_values,
    upsert_sql,
)

MONDAY = date(2026, 9, 14)
OVERLAP = timedelta(hours=72)


def gold_row(day=MONDAY, hour=8, trips=1000, **overrides):
    row = {
        "date_key": int(day.strftime("%Y%m%d")),
        "hour_key": hour,
        "day_part": "Morning rush",
        "weather_code": 61,
        "condition_group": "Rain",
        "is_precipitation": True,
        "temperature_celsius": 18.0,
        "apparent_temperature_celsius": 17.1,
        "relative_humidity_percent": 90.0,
        "precipitation_millimetres": 1.2,
        "snowfall_centimetres": 0.0,
        "cloud_cover_percent": 100.0,
        "wind_speed_kmh": 14.0,
        "wind_gusts_kmh": 30.0,
        "surface_pressure_hpa": 1008.0,
        "trips": trips,
        "pm25": 7.5,
        "no2": 0.02,
        "o3": None,
    }
    return {**row, **overrides}


def weather_hour(**overrides):
    return WeatherHour(**gold_row(**overrides))


def utc(*parts):
    return datetime(*parts, tzinfo=UTC)


@pytest.mark.parametrize(
    ("day", "hour", "expected"),
    [
        pytest.param(date(2026, 9, 14), 8, utc(2026, 9, 14, 12), id="daylight_saving_time"),
        pytest.param(date(2026, 1, 14), 8, utc(2026, 1, 14, 13), id="standard_time"),
        pytest.param(date(2026, 11, 1), 1, utc(2026, 11, 1, 5), id="repeated_hour_takes_its_first_occurrence"),
        pytest.param(date(2026, 11, 1), 2, utc(2026, 11, 1, 7), id="hour_after_the_repeated_hour"),
    ],
)
def test_hour_start_utc_reads_gold_keys_as_nyc_wall_clock(day, hour, expected):
    assert hour_start_utc(day, hour) == expected


def test_date_key_is_the_nyc_day():
    assert date_key(utc(2026, 7, 1, 2)) == 20260630


@pytest.mark.parametrize(
    ("temperature", "band"),
    [(-0.1, "freezing"), (0.0, "cold"), (9.9, "cold"), (10.0, "mild"), (26.9, "warm"), (27.0, "hot")],
)
def test_temperature_band(temperature, band):
    assert temperature_band(temperature) == band


@pytest.mark.parametrize(
    ("wind", "band"),
    [(0.0, "calm"), (2.0, "light"), (19.9, "light"), (20.0, "moderate"), (39.0, "strong"), (62.0, "gale"), (None, None)],
)
def test_wind_band_groups_beaufort_scale(wind, band):
    assert wind_band(wind) == band


def test_heat_index_only_above_27_degrees():
    assert 40.0 < heat_index_celsius(32.0, 70.0) < 42.0
    assert heat_index_celsius(27.0, 90.0) is None
    assert heat_index_celsius(35.0, None) is None


def test_wind_chill_only_when_cold_and_windy():
    assert wind_chill_celsius(-10.0, 20.0) == -17.9
    assert wind_chill_celsius(10.0, 20.0) is None
    assert wind_chill_celsius(-10.0, 4.8) is None


def test_trips_vs_hour_norm_divides_by_median_of_same_weekday_and_hour_over_previous_weeks():
    history = [weather_hour(day=MONDAY - timedelta(weeks=week), trips=trips) for week, trips in ((1, 900), (2, 1000), (3, 1100), (4, 1000))]
    other_hour = weather_hour(day=MONDAY - timedelta(weeks=1), hour=9, trips=5)
    today = weather_hour(trips=1500)

    norms = trips_vs_hour_norm([*history, other_hour, today])

    assert norms[(MONDAY, 8)] == 1.5
    assert (MONDAY - timedelta(weeks=1), 8) not in norms, "fewer than 4 earlier weeks"


def test_point_tags_band_the_hour_and_fields_skip_missing_values():
    point = to_point(weather_hour(temperature_celsius=-2.0, wind_speed_kmh=25.0), norm=None)

    assert point.time == utc(2026, 9, 14, 12)
    assert point.tags == {
        "condition_group": "Rain",
        "temperature_band": "freezing",
        "wind_band": "moderate",
        "is_precipitating": "true",
        "day_part": "Morning rush",
    }
    assert point.fields["hour_of_day"] == 8 and point.fields["trips"] == 1000
    assert point.fields["wind_chill_celsius"] == wind_chill_celsius(-2.0, 25.0)
    assert {"o3", "heat_index_celsius", "trips_vs_hour_norm"}.isdisjoint(point.fields)


def test_to_points_keeps_only_hours_inside_the_page_but_uses_lookback_for_norms():
    page_start = utc(2026, 9, 14, 12)
    lookback = [weather_hour(day=MONDAY - timedelta(weeks=week)) for week in range(1, 5)]

    points = to_points([*lookback, weather_hour(trips=2000)], page_start, page_start + timedelta(hours=1))

    assert [(point.time, point.fields["trips_vs_hour_norm"]) for point in points] == [(page_start, 2.0)]


def test_table_has_one_column_per_tag_and_field_keyed_by_time():
    statement = create_table_sql()

    assert statement.startswith("CREATE TABLE IF NOT EXISTS nyc_weather_hourly (time timestamptz PRIMARY KEY, ")
    assert "condition_group text" in statement and "is_precipitating text" in statement
    assert "weather_code integer" in statement and "trips integer" in statement and "hour_of_day integer" in statement
    assert "pm25 double precision" in statement and "trips_vs_hour_norm double precision" in statement
    assert statement.count(",") == len(COLUMNS)


def test_upsert_overwrites_every_column_of_a_resent_hour():
    statement = upsert_sql()

    assert statement.count("%s") == len(COLUMNS) + 1
    assert "ON CONFLICT (time) DO UPDATE SET condition_group = EXCLUDED.condition_group," in statement
    assert statement.endswith("trips_vs_hour_norm = EXCLUDED.trips_vs_hour_norm")


def test_row_values_follow_column_order_and_null_missing_fields():
    point = WeatherPoint(utc(2026, 9, 14, 12), {"condition_group": "Rain"}, {"weather_code": 61, "pm25": 7.5})

    values = dict(zip(("time", *COLUMNS), row_values(point)))

    assert values["time"] == utc(2026, 9, 14, 12)
    assert (values["condition_group"], values["weather_code"], values["pm25"]) == ("Rain", 61, 7.5)
    assert values["trips"] is None and values["wind_band"] is None


def test_latest_time_query_ignores_hours_without_the_field():
    assert latest_time_query("trips") == "SELECT MAX(time) FROM nyc_weather_hourly WHERE trips IS NOT NULL"


def test_empty_store_exports_from_locked_scope():
    assert export_start(None, None, OVERLAP) == SCOPE_START


def test_export_resends_overlap_hours_and_hours_after_the_last_hour_with_trips():
    watermark = utc(2026, 11, 25, 23)

    assert export_start(watermark, None, OVERLAP) == utc(2026, 11, 22, 23)
    assert export_start(watermark, utc(2026, 11, 24), OVERLAP) == utc(2026, 11, 22, 23)
    assert export_start(watermark, utc(2026, 9, 30, 23), OVERLAP) == utc(2026, 10, 1)


def test_month_pages_split_at_month_starts():
    pages = list(month_pages(utc(2026, 10, 20, 5), utc(2026, 12, 1, 13)))

    assert pages == [
        (utc(2026, 10, 20, 5), utc(2026, 11, 1)),
        (utc(2026, 11, 1), utc(2026, 12, 1)),
        (utc(2026, 12, 1), utc(2026, 12, 1, 13)),
    ]


class FakeGold:
    def __init__(self, rows):
        self.rows, self.params = rows, []

    def query(self, sql, params=()):
        self.params.append(params)
        first, last = params
        return [row for row in self.rows if first <= row["date_key"] <= last]


class FakeStore:
    def __init__(self, latest=None, latest_with_trips=None):
        self.latest = {"temperature_celsius": latest, "trips": latest_with_trips}
        self.written = []

    def latest_time(self, field):
        return self.latest[field]

    def write(self, points):
        self.written.append(points)


def test_run_once_writes_each_month_page_after_the_watermark_and_reports_it():
    rows = [gold_row(day=date(2026, 9, 30), hour=19), gold_row(day=date(2026, 10, 1), hour=8), gold_row(day=date(2026, 10, 2), hour=8)]
    gold, store = FakeGold(rows), FakeStore(latest=utc(2026, 10, 4, 23), latest_with_trips=utc(2026, 9, 30, 23))

    summary = run_once(gold, store, OVERLAP, utc(2026, 10, 6))

    assert [[point.time for point in page] for page in store.written] == [[utc(2026, 10, 1, 12), utc(2026, 10, 2, 12)]]
    assert gold.params == [(20260805, 20261005)]
    assert summary.hours_written == 2
    assert (summary.exported_from, summary.watermark_before) == ("2026-10-01T00:00:00+00:00", "2026-10-04T23:00:00+00:00")
    assert summary.watermark_after == "2026-10-04T23:00:00+00:00"


def test_run_once_on_empty_store_backfills_from_scope_start():
    gold, store = FakeGold([gold_row(day=date(2016, 3, 1), hour=0)]), FakeStore()

    summary = run_once(gold, store, OVERLAP, utc(2016, 3, 3))

    assert gold.params == [(20160104, 20160302)]
    assert summary.hours_written == 1 and summary.watermark_before is None
    assert summary.watermark_after == "2016-03-01T05:00:00+00:00"


def test_settings_default_to_hourly_runs_with_three_days_overlap():
    environment = {"WH_GOLD_SQL_ENDPOINT": "x", "PG_HOST": "h", "PG_DATABASE": "nyc_analytics", "PG_USER": "u", "PG_PASSWORD": "p"}

    settings = Settings.from_environment(environment)

    assert (settings.interval, settings.overlap) == (timedelta(minutes=60), OVERLAP)

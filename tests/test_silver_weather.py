import os
import sys
from datetime import UTC, date, datetime

import pytest
from notebook_loader import load

ALL_CELLS = slice(None)
DEFINITION_CELLS = slice(1, -1)
BRONZE_SCHEMA = (
    "latitude double, longitude double, time timestamp, temperature_2m double, apparent_temperature double, "
    "relative_humidity_2m double, dew_point_2m double, precipitation double, rain double, snowfall double, "
    "cloud_cover double, wind_speed_10m double, wind_direction_10m double, wind_gusts_10m double, "
    "surface_pressure double, weather_code bigint, ingested_at timestamp"
)
FIRST_INGESTION = datetime(2026, 11, 30, 6, 0)
LATER_INGESTION = datetime(2026, 12, 1, 6, 0)
CELL_LATITUDE, CELL_LONGITUDE = 40.738136, -74.04254
TIMESTAMP_COLUMNS = ("observed_at_utc", "observed_at")


@pytest.fixture(scope="module")
def silver():
    return load(("nb_silver_delta_tables", ALL_CELLS), ("nb_silver_weather", DEFINITION_CELLS))


@pytest.fixture(scope="module")
def spark():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def utc(year, month, day, hour):
    return datetime(year, month, day, hour, tzinfo=UTC)


def as_utc(collected: datetime) -> datetime:
    return collected.astimezone(UTC).replace(tzinfo=None)


def utc_row(row) -> dict:
    values = row.asDict()
    return {**values, **{column: as_utc(values[column]) for column in TIMESTAMP_COLUMNS}}


def bronze_hour(**overrides):
    hour = {
        "latitude": CELL_LATITUDE,
        "longitude": CELL_LONGITUDE,
        "time": utc(2026, 11, 16, 13),
        "temperature_2m": 8.5,
        "apparent_temperature": 5.1,
        "relative_humidity_2m": 62.0,
        "dew_point_2m": 1.6,
        "precipitation": 0.4,
        "rain": 0.4,
        "snowfall": 0.0,
        "cloud_cover": 100.0,
        "wind_speed_10m": 14.8,
        "wind_direction_10m": 230.0,
        "wind_gusts_10m": 31.3,
        "surface_pressure": 1012.4,
        "weather_code": 61,
        "ingested_at": FIRST_INGESTION,
    }
    return {**hour, **overrides}


def normalize(silver, spark, *hours):
    return silver["normalize_weather"](spark.createDataFrame(list(hours), BRONZE_SCHEMA))


def clean(silver, spark, *hours):
    rows = silver["clean_weather"](normalize(silver, spark, *hours), silver["invalid_weather_rules"]()).collect()
    return [utc_row(row) for row in rows]


def test_hour_gets_unit_names_and_nyc_wall_clock_attributes(silver, spark):
    [hour] = clean(silver, spark, bronze_hour())

    assert hour == {
        "latitude": CELL_LATITUDE,
        "longitude": CELL_LONGITUDE,
        "observed_at_utc": datetime(2026, 11, 16, 13),
        "observed_at": datetime(2026, 11, 16, 8),
        "observed_date": date(2026, 11, 16),
        "observed_year": 2026,
        "observed_month": 11,
        "observed_hour": 8,
        "observed_day_of_week": 1,
        "temperature_celsius": 8.5,
        "apparent_temperature_celsius": 5.1,
        "relative_humidity_percent": 62.0,
        "dew_point_celsius": 1.6,
        "precipitation_millimetres": 0.4,
        "rain_millimetres": 0.4,
        "snowfall_centimetres": 0.0,
        "cloud_cover_percent": 100.0,
        "wind_speed_kmh": 14.8,
        "wind_direction_degrees": 230.0,
        "wind_gusts_kmh": 31.3,
        "surface_pressure_hpa": 1012.4,
        "weather_code": 61,
    }


def test_utc_hour_before_midnight_in_new_york_belongs_to_the_previous_day(silver, spark):
    [hour] = clean(silver, spark, bronze_hour(time=utc(2026, 7, 1, 2)))

    assert (hour["observed_date"], hour["observed_hour"], hour["observed_day_of_week"]) == (date(2026, 6, 30), 22, 2)


def test_both_utc_hours_of_the_repeated_dst_hour_share_wall_clock_hour_one(silver, spark):
    hours = clean(silver, spark, bronze_hour(time=utc(2026, 11, 1, 5)), bronze_hour(time=utc(2026, 11, 1, 6)))

    assert sorted((row["observed_at_utc"].hour, row["observed_hour"]) for row in hours) == [(5, 1), (6, 1)]


def test_table_schema_uses_small_integers_and_partitions_by_year(silver, spark):
    weather = silver["clean_weather"](normalize(silver, spark, bronze_hour()), silver["invalid_weather_rules"]())
    dataset = silver["WEATHER_HOURLY"]

    definition = silver["TableDefinition"].from_frame(dataset.silver_table, weather, dataset.partition_columns, dataset.text_types)

    assert definition.columns.startswith(
        "latitude double, longitude double, observed_at_utc timestamp, observed_at timestamp, observed_date date, "
        "observed_year smallint, observed_month tinyint, observed_hour tinyint, observed_day_of_week tinyint, "
    )
    assert definition.columns.endswith("surface_pressure_hpa double, weather_code tinyint")
    assert definition.partition_columns == ("observed_year",)


@pytest.mark.parametrize(
    ("overrides", "rule"),
    [
        pytest.param({"time": None}, "missing_key", id="missing_time"),
        pytest.param({"latitude": None}, "missing_key", id="missing_latitude"),
        pytest.param({"relative_humidity_2m": 101.0}, "humidity_out_of_range", id="humidity_above_100"),
        pytest.param({"relative_humidity_2m": -1.0}, "humidity_out_of_range", id="negative_humidity"),
        pytest.param({"precipitation": -0.1}, "negative_precipitation", id="negative_precipitation"),
        pytest.param({"rain": -0.1}, "negative_precipitation", id="negative_rain"),
        pytest.param({"snowfall": -0.1}, "negative_precipitation", id="negative_snowfall"),
        pytest.param({"wind_speed_10m": -1.0}, "negative_wind", id="negative_wind_speed"),
        pytest.param({"wind_gusts_10m": -1.0}, "negative_wind", id="negative_gusts"),
        pytest.param({"weather_code": 4}, "unknown_weather_code", id="non_wmo_code"),
        pytest.param({"weather_code": None}, "unknown_weather_code", id="missing_code"),
        pytest.param({"temperature_2m": 50.1}, "temperature_out_of_range", id="too_hot"),
        pytest.param({"temperature_2m": -40.1}, "temperature_out_of_range", id="too_cold"),
    ],
)
def test_invalid_hours_are_dropped_by_their_rule(silver, spark, overrides, rule):
    weather = normalize(silver, spark, bronze_hour(**overrides))
    rules = silver["invalid_weather_rules"]()

    assert silver["count_rule_hits"](weather, rules)[rule] == 1
    assert silver["clean_weather"](weather, rules).count() == 0


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({"relative_humidity_2m": 100.0, "precipitation": 0.0, "wind_speed_10m": 0.0}, id="bounds"),
        pytest.param({"temperature_2m": -40.0, "weather_code": 75, "snowfall": 2.1}, id="heavy_snow"),
        pytest.param({"wind_gusts_10m": None, "cloud_cover": None}, id="missing_optional_variables"),
    ],
)
def test_valid_edge_hours_are_kept(silver, spark, overrides):
    assert len(clean(silver, spark, bronze_hour(**overrides))) == 1


def test_duplicate_hour_keeps_latest_ingestion(silver, spark):
    first = bronze_hour(temperature_2m=8.0)
    revised = bronze_hour(temperature_2m=8.5, ingested_at=LATER_INGESTION)
    next_hour = bronze_hour(time=utc(2026, 11, 16, 14), temperature_2m=9.0)

    weather = clean(silver, spark, revised, first, next_hour)

    assert sorted((row["observed_hour"], row["temperature_celsius"]) for row in weather) == [(8, 8.5), (9, 9.0)]


def test_table_report_counts_rules_and_duplicates(silver, spark):
    weather = normalize(silver, spark, bronze_hour(), bronze_hour(), bronze_hour(weather_code=4))
    rules = silver["invalid_weather_rules"]()

    rule_hits = silver["count_rule_hits"](weather, rules)
    report = silver["build_table_report"]("silver_weather_hourly", rule_hits, silver["clean_weather"](weather, rules).count())

    assert (report.rows_read, report.duplicates_removed, report.rows_written) == (3, 1, 1)
    assert report.rows_dropped_by_rule["unknown_weather_code"] == 1


def test_dataset_spec_appends_hours_per_point(silver):
    dataset = silver["WEATHER_HOURLY"]

    assert (dataset.bronze_table, dataset.silver_table) == ("bronze_open_meteo_hourly", "silver_weather_hourly")
    assert (dataset.series_key, dataset.period_column) == (("latitude", "longitude"), "observed_at_utc")


def test_append_keeps_only_hours_after_the_latest_loaded_hour(silver, spark):
    rules = silver["invalid_weather_rules"]()
    loaded = silver["clean_weather"](normalize(silver, spark, bronze_hour(time=utc(2026, 11, 16, 13))), rules)
    weather = normalize(
        silver,
        spark,
        bronze_hour(time=utc(2026, 11, 16, 12)),
        bronze_hour(time=utc(2026, 11, 16, 13), temperature_2m=1.0),
        bronze_hour(time=utc(2026, 11, 16, 14)),
    )

    batch = silver["rows_after_latest_loaded"](weather, loaded, silver["WEATHER_SERIES"], "observed_at_utc")

    assert [as_utc(row.observed_at_utc) for row in silver["clean_weather"](batch, rules).collect()] == [datetime(2026, 11, 16, 14)]

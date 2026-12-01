# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "80bcc451-4b85-4233-acd9-cd92e59035bf",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_silver_weather
#
# Builds `silver_weather_hourly` in `lh_silver` from `bronze_open_meteo_hourly` in `lh_bronze`: one row per hour of
# Open-Meteo ERA5 reanalysis at one point, New York City Hall. Weather is city-wide: the reanalysis cells are 9 to 25 km,
# so per-borough points would repeat the same cell.
#
# 1. Normalize: readable names with units (`temperature_celsius`, `precipitation_millimetres`, `wind_speed_kmh`, ...),
#    `weather_code` as tinyint (WMO code). `latitude` and `longitude` are the reanalysis cell Open-Meteo answered with,
#    not the requested point.
#    - `time` (GMT) becomes `observed_at_utc`; `observed_at` is the NYC wall-clock time, the convention of the taxi and
#      air quality tables, so `observed_hour` lines up with gold `HourKey`. When daylight saving time ends, two UTC hours
#      share the wall-clock hour 01:00; when it starts, 02:00 has no row.
#    - Date attributes from `observed_at`: `observed_date`, smallint `observed_year`, tinyint `observed_month`,
#      `observed_hour` and `observed_day_of_week` (1 = Monday).
# 2. Drop invalid rows, see `invalid_weather_rules`: missing key, humidity outside 0-100 %, negative precipitation, rain,
#    snowfall or wind, a `weather_code` outside `WMO_WEATHER_CODES`, temperature outside -40..50 °C.
# 3. Keep one row per `WEATHER_KEY`, latest `ingested_at` wins.
# 4. Write per `load_mode` (see `nb_silver_delta_tables`). `rebuild` (default, `pl_silver_startup`) overwrites the
#    table from all of bronze. `append_missing` (`pl_silver_weather`) appends only the hours after the latest
#    `observed_at_utc` of the point in silver. Partitioned by `observed_year`.
#    Bronze never rewrites a row, so later ERA5 revisions of the latest days are not picked up (`docs/governance.md`).
# 5. `VACUUM` after a `rebuild` (see `vacuum_after_load`).
#
# Exits with a report: rows read, rows dropped per rule, duplicates removed, rows written.

# PARAMETERS CELL ********************

bronze_lakehouse = "lh_bronze"
load_mode = "rebuild"
vacuum_retention_hours = 168

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run nb_silver_delta_tables

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
import operator
from dataclasses import asdict
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

NYC_TIME_ZONE = "America/New_York"
WEATHER_SERIES = ("latitude", "longitude")
WEATHER_KEY = (*WEATHER_SERIES, "observed_at_utc")
WEATHER_PARTITION_COLUMNS = ("observed_year",)
WEATHER_VARIABLES = {
    "temperature_2m": "temperature_celsius",
    "apparent_temperature": "apparent_temperature_celsius",
    "relative_humidity_2m": "relative_humidity_percent",
    "dew_point_2m": "dew_point_celsius",
    "precipitation": "precipitation_millimetres",
    "rain": "rain_millimetres",
    "snowfall": "snowfall_centimetres",
    "cloud_cover": "cloud_cover_percent",
    "wind_speed_10m": "wind_speed_kmh",
    "wind_direction_10m": "wind_direction_degrees",
    "wind_gusts_10m": "wind_gusts_kmh",
    "surface_pressure": "surface_pressure_hpa",
}
WMO_WEATHER_CODES = (0, 1, 2, 3, 45, 48, 51, 53, 55, 56, 57, 61, 63, 65, 66, 67, 71, 73, 75, 77, 80, 81, 82, 85, 86, 95, 96, 99)
MIN_TEMPERATURE_CELSIUS = -40
MAX_TEMPERATURE_CELSIUS = 50
MAX_PERCENT = 100
NON_NEGATIVE_PRECIPITATION = ("precipitation_millimetres", "rain_millimetres", "snowfall_centimetres")
NON_NEGATIVE_WIND = ("wind_speed_kmh", "wind_gusts_kmh")


def _time_attributes() -> list:
    observed_at = F.from_utc_timestamp(F.to_timestamp("time"), NYC_TIME_ZONE)
    observed_date = F.to_date(observed_at)
    return [
        F.to_timestamp("time").alias("observed_at_utc"),
        observed_at.alias("observed_at"),
        observed_date.alias("observed_date"),
        F.year(observed_date).cast("smallint").alias("observed_year"),
        F.month(observed_date).cast("tinyint").alias("observed_month"),
        F.hour(observed_at).cast("tinyint").alias("observed_hour"),
        (F.weekday(observed_date) + 1).cast("tinyint").alias("observed_day_of_week"),
    ]


def normalize_weather(bronze: DataFrame) -> DataFrame:
    return bronze.select(
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        *_time_attributes(),
        *[F.col(source).cast("double").alias(name) for source, name in WEATHER_VARIABLES.items()],
        F.col("weather_code").cast("tinyint").alias("weather_code"),
        F.col("ingested_at").cast("timestamp").alias("ingested_at"),
    )


def _any_negative(columns: tuple) -> Column:
    return reduce(operator.or_, [F.col(name) < 0 for name in columns])


def invalid_weather_rules() -> dict:
    humidity = F.col("relative_humidity_percent")
    temperature = F.col("temperature_celsius")
    weather_code = F.col("weather_code")
    conditions = {
        "missing_key": F.col("latitude").isNull() | F.col("longitude").isNull() | F.col("observed_at_utc").isNull(),
        "humidity_out_of_range": (humidity < 0) | (humidity > MAX_PERCENT),
        "negative_precipitation": _any_negative(NON_NEGATIVE_PRECIPITATION),
        "negative_wind": _any_negative(NON_NEGATIVE_WIND),
        "unknown_weather_code": weather_code.isNull() | ~weather_code.isin(*WMO_WEATHER_CODES),
        "temperature_out_of_range": ~temperature.between(MIN_TEMPERATURE_CELSIUS, MAX_TEMPERATURE_CELSIUS),
    }
    return {name: F.coalesce(condition, F.lit(False)) for name, condition in conditions.items()}


def clean_weather(weather: DataFrame, rules: dict) -> DataFrame:
    valid = weather.filter(~is_invalid(rules))
    return keep_latest_ingestion(valid, WEATHER_KEY).drop("ingested_at")


WEATHER_HOURLY = SilverDataset(
    bronze_table="bronze_open_meteo_hourly",
    silver_table="silver_weather_hourly",
    normalize=normalize_weather,
    rules=invalid_weather_rules,
    clean=clean_weather,
    series_key=WEATHER_SERIES,
    period_column="observed_at_utc",
    text_types={},
    partition_columns=WEATHER_PARTITION_COLUMNS,
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.conf.set("spark.sql.session.timeZone", "UTC")

bronze_path = bronze_table_path(bronze_lakehouse, WEATHER_HOURLY.bronze_table)
report = asdict(load_dataset(spark, WEATHER_HOURLY, bronze_path, load_mode))
vacuum_after_load(spark, WEATHER_HOURLY.silver_table, vacuum_retention_hours, load_mode)
print(json.dumps(report, indent=2))

runtime_context = notebookutils.runtime.context
if runtime_context["isForInteractive"] and not runtime_context["isReferenceRun"]:
    notebookutils.session.stop()
notebookutils.notebook.exit(json.dumps(report))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

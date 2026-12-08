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
# META     },
# META     "environment": {
# META       "environmentId": "9438daf5-983b-42db-a36d-baac3e5d5f63",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_data_quality
#
# Validates silver and gold tables with Great Expectations 1.x (ephemeral context, Spark data source) and writes the
# outcome to `lh_silver`. Runs on `env_data_quality`, which carries the pinned `great_expectations` library.
#
# | Suite | Batch | Checks |
# |---|---|---|
# | `taxi` | `silver_taxi_trips`, the `taxi_months` | keys and timestamps not null; `fare_amount` and `total_amount` never null for yellow, under `TAXI_FHV_AMOUNT_MAX_NULL_SHARE` null for FHV; `taxi_id` Y or H; location ids 1-265; trip duration 1-240 min for 99 %; fare quantiles and mean in range; FHV `passenger_count` always null; per month: row count in range, KL divergence of `pickup_hour` against `TAXI_REFERENCE_MONTH` |
# | `air_quality` | `silver_air_quality_hourly` for the last `hourly_days`, `silver_air_quality_daily` in full | per pollutant (`parameter_name`), no missing hour (hourly) or day (daily) between its first and last one: some sensor of that pollutant reported; keys not null; known pollutant; value range per pollutant; newest reading within `AIR_QUALITY_FRESHNESS`; unique (`sensor_id`, `measured_at_utc`) and (`sensor_id`, `measured_date`) |
# | `weather` | `silver_weather_hourly`, last `hourly_days` | one row per hour between the first and last hour; unique `observed_at_utc`; humidity 0-100; WMO `weather_code`; mean temperature per month in its seasonal range; under 1 % nulls per variable |
# | `fx` | `silver_ecb_exchange_rates` | unique (pair, `rate_date`); rate 0.8-1.6; one row per day between the first and last day of each pair |
# | `worldbank` | `silver_worldbank_indicators` | value above 0; `year` 2016 to the current year; unique (indicator, country, year) |
# | `gold` | `wh_gold` facts: taxi for the `taxi_months`, air quality and weather for the last `hourly_days` | `ZoneKey = -1` under 2 % of taxi rows; unique hourly keys; every `DateKey` in `DimDate`; pickups per day in range |
#
# * Every batch also expects at least one row, so an empty window fails instead of passing every check.
# * Ranges are named constants next to their suite. Tune them on the first full run, then freeze them.
# * `WMO_WEATHER_CODES` and `AIR_QUALITY_POLLUTANTS` repeat the silver rules; `tests/test_data_quality.py` keeps them
#   equal to `nb_silver_weather` and `nb_silver_air_quality`.
# * A suite that raises (missing table, Warehouse error) is reported as failed with its error; the other suites still
#   run.
#
# Parameters: `suites` = comma separated suite names, empty for all. `run_id` names the output folder, empty for the run
# time (`yyyyMMddTHHmmssZ`). `taxi_months` = comma separated `yyyy-MM`, empty for the latest month every taxi type has
# in silver.
#
# Writes `Files/data_quality/<run_id>/summary.json` (per suite: success, expectations evaluated and failed, the failed
# expectations with their observed value, the missing periods), `report.html` (the same, failed suites first) and
# `message.txt` (the Telegram summary: ✅/❌ per suite, top 5 failures, top 5 missing periods) and exits with the summary.
#
# Missing periods: for the batches with a gap check (air quality hours and days per pollutant, weather hours, fx days
# per currency pair) every run of missing hours or days between the first and last one, with its first and last missing
# hour or day and how many are missing.
#
# Telegram: with `telegram_chat_id` set (the quality bot passes the chat that asked), the notebook sends `message.txt`
# and `report.html` to that chat itself, so the bot never waits for the run. A run that raises sends its error instead,
# then fails. The bot token is the Key Vault secret `telegram_token_secret` in `key_vault_url`, read as the identity that
# runs the notebook. Telegram errors never carry the request URL, which holds the token.

# PARAMETERS CELL ********************

suites = ""
run_id = ""
taxi_months = ""
hourly_days = 30
warehouse = "wh_gold"
output_folder = "Files/data_quality"
telegram_chat_id = ""
key_vault_url = "https://fabric-project-secrets.vault.azure.net/"
telegram_token_secret = "telegram-bot-token"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import html
import json
import re
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta

MAX_OBSERVED_LENGTH = 160
UNEXPECTED_EXAMPLES_SHOWN = 3
TOP_FAILURES_SHOWN = 5
TOP_GAPS_SHOWN = 5
HOURLY = timedelta(hours=1)
DAILY = timedelta(days=1)
GAP_UNITS = {HOURLY: "hour", DAILY: "day"}
GUID = r"[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}"
REDACTIONS = (
    (re.compile(rf"(workspaces/){GUID}", re.IGNORECASE), r"\1(workspace_id)"),
    (re.compile(rf"(items/){GUID}", re.IGNORECASE), r"\1(item_id)"),
    (re.compile(GUID), "(id)"),
)
PASSED_MARK = "✅"
FAILED_MARK = "❌"
TELEGRAM_API = "https://api.telegram.org"
TELEGRAM_TIMEOUT_SECONDS = 60
TELEGRAM_MAX_MESSAGE_LENGTH = 4096
REPORT_STYLE = (
    "body{font-family:Segoe UI,Arial,sans-serif;margin:24px;color:#1f2328}"
    "table{border-collapse:collapse;margin:12px 0 24px}"
    "th,td{border:1px solid #d0d7de;padding:6px 10px;text-align:left;vertical-align:top}"
    "th{background:#f6f8fa}td.number{text-align:right}"
    ".passed{color:#1a7f37;font-weight:600}.failed{color:#cf222e;font-weight:600}"
    "code{font-family:Consolas,monospace;font-size:90%}"
)


@dataclass(frozen=True)
class Gap:
    batch: str
    series: str | None
    first_missing: str
    last_missing: str
    missing: int
    unit: str


@dataclass(frozen=True)
class SuiteRun:
    suite: str
    batch_results: dict
    error: str | None = None
    gaps: tuple = ()


@dataclass(frozen=True)
class FailedExpectation:
    batch: str
    expectation: str
    column: str | None
    condition: str | None
    observed: str


@dataclass(frozen=True)
class SuiteSummary:
    name: str
    success: bool
    evaluated: int
    failed: int
    failures: tuple
    error: str | None = None
    gaps: tuple = ()


@dataclass(frozen=True)
class QualitySummary:
    run_id: str
    run_time: str
    success: bool
    suites: tuple


def redact(text: str) -> str:
    for pattern, replacement in REDACTIONS:
        text = pattern.sub(replacement, text)
    return text


def _shorten(text: str) -> str:
    text = redact(text)
    return text if len(text) <= MAX_OBSERVED_LENGTH else text[: MAX_OBSERVED_LENGTH - 1] + "…"


def _compact(value) -> str:
    return json.dumps(value, default=str, ensure_ascii=False, separators=(",", ":"))


def _exception_message(exception_info: dict) -> str | None:
    candidates = [exception_info, *[info for info in exception_info.values() if isinstance(info, dict)]]
    raised = [info for info in candidates if info.get("raised_exception")]
    return (raised[0].get("exception_message") or "exception raised") if raised else None


def _unexpected_share(result: dict) -> str:
    percent = f"{result['unexpected_percent']:.2f}%"
    if "unexpected_count" not in result or "element_count" not in result:
        return f"{percent} unexpected"
    return f"{result['unexpected_count']:,} of {result['element_count']:,} unexpected ({percent})"


def _unexpected_text(result: dict) -> str:
    examples = [value for value in result.get("partial_unexpected_list", []) if value is not None]
    share = _unexpected_share(result)
    return f"{share}, e.g. {_compact(examples[:UNEXPECTED_EXAMPLES_SHOWN])}" if examples else share


def observed_value(expectation_result: dict) -> str:
    exception = _exception_message(expectation_result.get("exception_info") or {})
    if exception:
        return _shorten(f"error: {exception}")
    result = expectation_result.get("result") or {}
    if "observed_value" in result:
        return _shorten(_compact(result["observed_value"]))
    if "unexpected_percent" in result:
        return _shorten(_unexpected_text(result))
    return "no observed value"


def _column(kwargs: dict) -> str | None:
    if "column" in kwargs:
        return kwargs["column"]
    if "column_list" in kwargs:
        return ", ".join(kwargs["column_list"])
    return None


def condition_text(condition) -> str | None:
    if not condition:
        return None
    if isinstance(condition, str):
        return condition
    if condition.get("type") == "comparison":
        return f"{condition['column']['name']} {condition['operator']} {_compact(condition['parameter'])}"
    if condition.get("type") in ("and", "or"):
        return f" {condition['type'].upper()} ".join(condition_text(part) for part in condition["conditions"])
    return _compact(condition)


def failed_expectations(batch: str, validation: dict) -> list:
    failures = []
    for expectation_result in validation["results"]:
        if expectation_result["success"]:
            continue
        configuration = expectation_result["expectation_config"]
        kwargs = configuration.get("kwargs", {})
        condition = condition_text(kwargs.get("row_condition"))
        failures.append(FailedExpectation(batch, configuration["type"], _column(kwargs), condition, observed_value(expectation_result)))
    return failures


def suite_summary(run: SuiteRun) -> SuiteSummary:
    if run.error:
        return SuiteSummary(run.suite, False, 0, 0, (), run.error)
    failures = tuple(
        failure for batch, validation in run.batch_results.items() for failure in failed_expectations(batch, validation)
    )
    evaluated = sum(validation["statistics"]["evaluated_expectations"] for validation in run.batch_results.values())
    success = all(validation["success"] for validation in run.batch_results.values())
    return SuiteSummary(run.suite, success, evaluated, len(failures), failures, gaps=run.gaps)


def missing_periods(present: list, step: timedelta) -> list:
    ordered = sorted(set(present))
    return [
        (earlier + step, later - step, (later - earlier) // step - 1)
        for earlier, later in zip(ordered, ordered[1:])
        if later - earlier > step
    ]


def period_text(value) -> str:
    return value.strftime("%Y-%m-%d %H:%M") if isinstance(value, datetime) else value.isoformat()


def series_gaps(batch: str, series: str | None, present: list, step: timedelta) -> list:
    return [
        Gap(batch, series, period_text(first), period_text(last), missing, GAP_UNITS[step])
        for first, last, missing in missing_periods(present, step)
    ]


def summarize(runs: list, run_id: str, run_time: str) -> QualitySummary:
    suite_summaries = tuple(suite_summary(run) for run in runs)
    return QualitySummary(run_id, run_time, all(suite.success for suite in suite_summaries), suite_summaries)


def summary_json(summary: QualitySummary) -> str:
    return json.dumps(asdict(summary), indent=2, ensure_ascii=False)


def _cell(value, css_class: str = "") -> str:
    class_attribute = f' class="{css_class}"' if css_class else ""
    return f"<td{class_attribute}>{html.escape('' if value is None else str(value))}</td>"


def _status(success: bool) -> str:
    return '<span class="passed">passed</span>' if success else '<span class="failed">failed</span>'


def _overview_rows(suites: list) -> str:
    return "".join(
        f"<tr><td>{html.escape(suite.name)}</td><td>{_status(suite.success)}</td>"
        f"{_cell(suite.evaluated, 'number')}{_cell(suite.failed, 'number')}</tr>"
        for suite in suites
    )


def _failure_rows(failures: tuple) -> str:
    return "".join(
        f"<tr>{_cell(failure.batch)}<td><code>{html.escape(failure.expectation)}</code></td>"
        f"{_cell(failure.column)}{_cell(failure.condition)}{_cell(failure.observed)}</tr>"
        for failure in failures
    )


def gap_amount(gap: Gap) -> str:
    return f"{gap.missing} {gap.unit}{'' if gap.missing == 1 else 's'}"


def gap_period(gap: Gap) -> str:
    return gap.first_missing if gap.first_missing == gap.last_missing else f"{gap.first_missing} – {gap.last_missing}"


def _gap_rows(gaps: tuple) -> str:
    return "".join(
        f"<tr>{_cell(gap.batch)}{_cell(gap.series)}{_cell(gap.first_missing)}{_cell(gap.last_missing)}"
        f"{_cell(gap_amount(gap), 'number')}</tr>"
        for gap in gaps
    )


def _gap_table(gaps: tuple) -> str:
    if not gaps:
        return ""
    return (
        "<h3>Missing periods</h3><table><tr><th>Batch</th><th>Series</th><th>First missing</th><th>Last missing</th>"
        f"<th>Missing</th></tr>{_gap_rows(gaps)}</table>"
    )


def _suite_section(suite: SuiteSummary) -> str:
    heading = f"<h2>{html.escape(suite.name)} {_status(suite.success)}</h2>"
    if suite.error:
        return f"{heading}<p>Suite did not run: <code>{html.escape(suite.error)}</code></p>"
    if not suite.failures:
        return f"{heading}<p>All {suite.evaluated} expectations met.</p>"
    return (
        f"{heading}<table><tr><th>Batch</th><th>Expectation</th><th>Column</th><th>Condition</th><th>Observed</th></tr>"
        f"{_failure_rows(suite.failures)}</table>{_gap_table(suite.gaps)}"
    )


def render_html(summary: QualitySummary) -> str:
    suites = sorted(summary.suites, key=lambda suite: suite.success)
    title = f"Data quality {summary.run_id}"
    return (
        f'<!doctype html><html lang="en"><head><meta charset="utf-8"><title>{html.escape(title)}</title>'
        f"<style>{REPORT_STYLE}</style></head><body>"
        f"<h1>{html.escape(title)} {_status(summary.success)}</h1><p>Run time {html.escape(summary.run_time)}</p>"
        f"<table><tr><th>Suite</th><th>Status</th><th>Evaluated</th><th>Failed</th></tr>{_overview_rows(suites)}</table>"
        f"{''.join(_suite_section(suite) for suite in suites)}</body></html>"
    )


def error_text(error: Exception) -> str:
    message = str(error).strip()
    if not message:
        return type(error).__name__
    return redact(f"{type(error).__name__}: {message.splitlines()[0]}")


def _mark(success: bool) -> str:
    return PASSED_MARK if success else FAILED_MARK


def _telegram_suite_line(suite: SuiteSummary) -> str:
    if suite.error:
        return f"{FAILED_MARK} {suite.name}: did not run ({suite.error})"
    return f"{_mark(suite.success)} {suite.name}: {suite.evaluated - suite.failed}/{suite.evaluated} expectations met"


def _telegram_failure_line(suite_name: str, failure: FailedExpectation) -> str:
    target = " ".join(part for part in (failure.column, f"where {failure.condition}" if failure.condition else None) if part)
    subject = f"{failure.expectation} ({target})" if target else failure.expectation
    return f"• {suite_name} / {failure.batch}: {subject}, observed {failure.observed}"


def _telegram_gap_line(suite_name: str, gap: Gap) -> str:
    batch = f"{gap.batch} {gap.series}" if gap.series else gap.batch
    return f"• {suite_name} / {batch}: {gap_period(gap)} ({gap_amount(gap)})"


def telegram_message(summary: QualitySummary) -> str:
    lines = [f"{_mark(summary.success)} Data quality run {summary.run_id}", *map(_telegram_suite_line, summary.suites)]
    failures = [(suite.name, failure) for suite in summary.suites for failure in suite.failures]
    if failures:
        lines += ["", f"Top failures ({min(len(failures), TOP_FAILURES_SHOWN)} of {len(failures)}):"]
        lines += [_telegram_failure_line(suite_name, failure) for suite_name, failure in failures[:TOP_FAILURES_SHOWN]]
    gaps = [(suite.name, gap) for suite in summary.suites for gap in suite.gaps]
    if gaps:
        lines += ["", f"Missing periods ({min(len(gaps), TOP_GAPS_SHOWN)} of {len(gaps)}):"]
        lines += [_telegram_gap_line(suite_name, gap) for suite_name, gap in gaps[:TOP_GAPS_SHOWN]]
    return redact("\n".join(lines))[:TELEGRAM_MAX_MESSAGE_LENGTH]


def telegram_failure_message(run_id: str, error: Exception) -> str:
    return redact(f"{FAILED_MARK} Data quality run {run_id} failed: {error_text(error)}")[:TELEGRAM_MAX_MESSAGE_LENGTH]


class TelegramError(RuntimeError):
    pass


def telegram_call(post: Callable, token: str, method: str, **request) -> None:
    try:
        response = post(f"{TELEGRAM_API}/bot{token}/{method}", timeout=TELEGRAM_TIMEOUT_SECONDS, **request)
    except OSError as error:
        raise TelegramError(f"Telegram {method} failed: {type(error).__name__}") from None
    if not response.ok:
        raise TelegramError(f"Telegram {method} failed: HTTP {response.status_code}")


def send_telegram_report(post: Callable, token: str, chat_id: str, message: str, report_html: str, run_id: str) -> None:
    telegram_call(post, token, "sendMessage", json={"chat_id": chat_id, "text": message})
    document = (f"data_quality_{run_id}.html", report_html.encode("utf-8"), "text/html")
    telegram_call(post, token, "sendDocument", data={"chat_id": chat_id}, files={"document": document})

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import operator
import re
from collections import defaultdict
from collections.abc import Callable
from datetime import date, datetime, timedelta
from functools import reduce

import great_expectations as gx
import great_expectations.expectations as gxe
import great_expectations.expectations.row_conditions as gx_rows
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

SILVER_TRIPS_TABLE = "silver_taxi_trips"
SILVER_AIR_QUALITY_HOURLY_TABLE = "silver_air_quality_hourly"
SILVER_AIR_QUALITY_DAILY_TABLE = "silver_air_quality_daily"
SILVER_WEATHER_TABLE = "silver_weather_hourly"
SILVER_EXCHANGE_RATES_TABLE = "silver_ecb_exchange_rates"
SILVER_INDICATORS_TABLE = "silver_worldbank_indicators"
RUN_ID_FORMAT = "%Y%m%dT%H%M%SZ"
TAXI_MONTH_PATTERN = re.compile(r"^(\d{4})-(\d{2})$")

TAXI_IDS = ("Y", "H")
YELLOW_TAXI_ID = "Y"
FHV_TAXI_ID = "H"
TAXI_AMOUNT_COLUMNS = ("fare_amount", "total_amount")
TAXI_FHV_AMOUNT_MAX_NULL_SHARE = 0.01
TAXI_REQUIRED_COLUMNS = (
    "taxi_id",
    "pickup_datetime",
    "dropoff_datetime",
    "pickup_location_id",
    "dropoff_location_id",
    "pickup_year",
    "pickup_month",
    "pickup_hour",
)
TAXI_LOCATION_COLUMNS = ("pickup_location_id", "dropoff_location_id")
TAXI_LOCATION_IDS = (1, 265)
TAXI_TRIP_DURATION_MINUTES = (1, 240)
TAXI_TRIP_DURATION_MOSTLY = 0.99
TAXI_FARE_QUANTILE_RANGES = {0.05: (2.0, 12.0), 0.5: (8.0, 30.0), 0.95: (30.0, 100.0)}
TAXI_MEAN_FARE = (10.0, 45.0)
TAXI_MONTH_TRIPS = (15_000_000, 30_000_000)
TAXI_REFERENCE_MONTH = "2024-10"
TAXI_PICKUP_HOUR_MAX_KL_DIVERGENCE = 0.1

AIR_QUALITY_POLLUTANTS = ("pm1", "pm25", "pm10", "um003", "no", "no2", "nox", "o3", "co", "so2")
AIR_QUALITY_VALUE_RANGES = {pollutant: (0.0, 1000.0) for pollutant in AIR_QUALITY_POLLUTANTS}
AIR_QUALITY_SERIES = "parameter_name"
AIR_QUALITY_KEY = ("sensor_id", "measured_at_utc")
AIR_QUALITY_HOUR_COLUMN = "measured_hour_utc"
AIR_QUALITY_REQUIRED_COLUMNS = (*AIR_QUALITY_KEY, "measured_at", AIR_QUALITY_SERIES)
AIR_QUALITY_DAILY_KEY = ("sensor_id", "measured_date")
AIR_QUALITY_FRESHNESS = timedelta(hours=6)

WEATHER_SERIES = ("latitude", "longitude")
WMO_WEATHER_CODES = (0, 1, 2, 3, 45, 48, 51, 53, 55, 56, 57, 61, 63, 65, 66, 67, 71, 73, 75, 77, 80, 81, 82, 85, 86, 95, 96, 99)
WEATHER_HUMIDITY_PERCENT = (0, 100)
WEATHER_MAX_NULL_SHARE = 0.01
WEATHER_MONTHLY_MEAN_TEMPERATURE_CELSIUS = {
    1: (-5.0, 6.0),
    2: (-4.0, 7.0),
    3: (0.0, 11.0),
    4: (6.0, 17.0),
    5: (12.0, 22.0),
    6: (17.0, 27.0),
    7: (21.0, 30.0),
    8: (20.0, 30.0),
    9: (16.0, 26.0),
    10: (9.0, 20.0),
    11: (3.0, 14.0),
    12: (-2.0, 9.0),
}

FX_PAIR = ("base_currency", "quote_currency")
FX_RATE_RANGE = (0.8, 1.6)

WORLDBANK_KEY = ("indicator_id", "country_iso3", "year")
WORLDBANK_FIRST_YEAR = 2016

GOLD_SCHEMA = "dbo"
UNKNOWN_ZONE_KEY = -1
MAX_UNKNOWN_ZONE_SHARE = 0.02
PICKUP_TRIP_END_KEY = 1
GOLD_DAILY_PICKUPS = (400_000, 1_200_000)


@dataclass(frozen=True)
class TaxiMonth:
    year: int
    month: int

    @classmethod
    def parse(cls, label: str) -> "TaxiMonth":
        match = TAXI_MONTH_PATTERN.match(label.strip())
        if not match or not 1 <= int(match.group(2)) <= 12:
            raise ValueError(f"Taxi month must be yyyy-MM: {label!r}")
        return cls(int(match.group(1)), int(match.group(2)))

    @property
    def label(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"

    @property
    def spark_filter(self) -> Column:
        return (F.col("pickup_year") == self.year) & (F.col("pickup_month") == self.month)

    @property
    def row_condition(self):
        return (gx_rows.Column("pickup_year") == self.year) & (gx_rows.Column("pickup_month") == self.month)

    @property
    def first_day(self) -> date:
        return date(self.year, self.month, 1)

    @property
    def last_day(self) -> date:
        return (self.first_day + timedelta(days=32)).replace(day=1) - timedelta(days=1)


@dataclass(frozen=True)
class QualitySources:
    silver: Callable[[str], DataFrame]
    gold: Callable[[str], DataFrame]
    run_time: datetime
    taxi_months: tuple
    hourly_days: int

    @property
    def hourly_since(self) -> datetime:
        return self.run_time - timedelta(days=self.hourly_days)


@dataclass(frozen=True)
class GapCheck:
    column: str
    step: timedelta
    series: tuple = ()


@dataclass(frozen=True)
class QualityBatch:
    name: str
    frame: DataFrame
    expectations: tuple
    gap_check: GapCheck | None = None


def parse_taxi_months(text: str) -> tuple:
    return tuple(sorted({TaxiMonth.parse(label) for label in text.split(",") if label.strip()}, key=lambda month: month.label))


def latest_complete_taxi_month(trips: DataFrame) -> TaxiMonth:
    month_number = F.col("pickup_year") * 100 + F.col("pickup_month")
    latest = trips.groupBy("taxi_id").agg(F.max(month_number).alias("latest_month")).agg(F.min("latest_month")).first()[0]
    if latest is None:
        raise ValueError(f"{SILVER_TRIPS_TABLE} has no trips")
    return TaxiMonth(latest // 100, latest % 100)


def date_key(day: date) -> int:
    return day.year * 10_000 + day.month * 100 + day.day


def hour_partition(trips_per_hour: dict) -> dict:
    total = sum(trips_per_hour.values())
    if not total:
        raise ValueError(f"Reference month {TAXI_REFERENCE_MONTH} has no trips")
    hours = sorted(trips_per_hour)
    return {"values": hours, "weights": [trips_per_hour[hour] / total for hour in hours]}


def _between(column: str, bounds: tuple, **options):
    return gxe.ExpectColumnValuesToBeBetween(column=column, min_value=bounds[0], max_value=bounds[1], **options)


def _not_null(columns: tuple, **options) -> list:
    return [gxe.ExpectColumnValuesToNotBeNull(column=column, **options) for column in columns]


def _hour_span(column: str) -> Column:
    return (F.unix_timestamp(F.max(column)) - F.unix_timestamp(F.min(column))) / 3600 + 1


def _day_span(column: str) -> Column:
    return F.datediff(F.max(column), F.min(column)) + 1


def _span_hours(frame: DataFrame, column: str) -> int:
    return int(frame.agg(_hour_span(column).alias("span")).first()["span"] or 0)


def _spans_per_pollutant(frame: DataFrame, span: Column) -> dict:
    rows = frame.groupBy(AIR_QUALITY_SERIES).agg(span.alias("span")).collect()
    return {row[AIR_QUALITY_SERIES]: int(row["span"]) for row in rows if row[AIR_QUALITY_SERIES] is not None}


def _distinct_count(column: str, expected: int, **options):
    return gxe.ExpectColumnUniqueValueCountToBeBetween(column=column, min_value=expected, max_value=expected, **options)


def _distinct_count_per_pollutant(column: str, spans: dict) -> list:
    return [
        _distinct_count(column, spans[pollutant], row_condition=gx_rows.Column(AIR_QUALITY_SERIES) == pollutant)
        for pollutant in sorted(spans)
    ]


def taxi_month_expectations(month: TaxiMonth, reference: dict) -> list:
    return [
        gxe.ExpectTableRowCountToBeBetween(min_value=TAXI_MONTH_TRIPS[0], max_value=TAXI_MONTH_TRIPS[1], row_condition=month.row_condition),
        gxe.ExpectColumnKLDivergenceToBeLessThan(
            column="pickup_hour",
            partition_object=reference,
            threshold=TAXI_PICKUP_HOUR_MAX_KL_DIVERGENCE,
            row_condition=month.row_condition,
        ),
    ]


def _is_taxi(taxi_id: str):
    return gx_rows.Column("taxi_id") == taxi_id


def taxi_expectations(months: tuple, reference: dict) -> tuple:
    quantiles = sorted(TAXI_FARE_QUANTILE_RANGES)
    return (
        *_not_null(TAXI_REQUIRED_COLUMNS),
        *_not_null(TAXI_AMOUNT_COLUMNS, row_condition=_is_taxi(YELLOW_TAXI_ID)),
        *_not_null(TAXI_AMOUNT_COLUMNS, row_condition=_is_taxi(FHV_TAXI_ID), mostly=1 - TAXI_FHV_AMOUNT_MAX_NULL_SHARE),
        gxe.ExpectColumnValuesToBeInSet(column="taxi_id", value_set=list(TAXI_IDS)),
        *[_between(column, TAXI_LOCATION_IDS) for column in TAXI_LOCATION_COLUMNS],
        _between("trip_duration_minutes", TAXI_TRIP_DURATION_MINUTES, mostly=TAXI_TRIP_DURATION_MOSTLY),
        gxe.ExpectColumnQuantileValuesToBeBetween(
            column="fare_amount",
            quantile_ranges={"quantiles": quantiles, "value_ranges": [list(TAXI_FARE_QUANTILE_RANGES[q]) for q in quantiles]},
        ),
        gxe.ExpectColumnMeanToBeBetween(column="fare_amount", min_value=TAXI_MEAN_FARE[0], max_value=TAXI_MEAN_FARE[1]),
        gxe.ExpectColumnValuesToBeNull(column="passenger_count", row_condition=_is_taxi(FHV_TAXI_ID)),
        *[expectation for month in months for expectation in taxi_month_expectations(month, reference)],
    )


def taxi_batches(sources: QualitySources) -> list:
    trips = sources.silver(SILVER_TRIPS_TABLE)
    reference_month = TaxiMonth.parse(TAXI_REFERENCE_MONTH)
    trips_per_hour = dict(trips.filter(reference_month.spark_filter).groupBy("pickup_hour").count().collect())
    months = sources.taxi_months
    batch = trips.filter(reduce(operator.or_, [month.spark_filter for month in months]))
    name = f"{SILVER_TRIPS_TABLE} {', '.join(month.label for month in months)}"
    return [QualityBatch(name, batch, taxi_expectations(months, hour_partition(trips_per_hour)))]


def air_quality_expectations(run_time: datetime, hours_per_pollutant: dict) -> tuple:
    return (
        *_distinct_count_per_pollutant(AIR_QUALITY_HOUR_COLUMN, hours_per_pollutant),
        *_not_null(AIR_QUALITY_REQUIRED_COLUMNS),
        gxe.ExpectColumnValuesToBeInSet(column=AIR_QUALITY_SERIES, value_set=list(AIR_QUALITY_POLLUTANTS)),
        *[
            _between("value", bounds, row_condition=gx_rows.Column(AIR_QUALITY_SERIES) == pollutant)
            for pollutant, bounds in AIR_QUALITY_VALUE_RANGES.items()
        ],
        gxe.ExpectColumnMaxToBeBetween(column="measured_at_utc", min_value=run_time - AIR_QUALITY_FRESHNESS),
        gxe.ExpectCompoundColumnsToBeUnique(column_list=list(AIR_QUALITY_KEY)),
    )


def daily_air_quality_expectations(days_per_pollutant: dict) -> tuple:
    return (
        *_distinct_count_per_pollutant("measured_date", days_per_pollutant),
        *_not_null(AIR_QUALITY_DAILY_KEY),
        gxe.ExpectCompoundColumnsToBeUnique(column_list=list(AIR_QUALITY_DAILY_KEY)),
    )


def air_quality_batches(sources: QualitySources) -> list:
    readings = (
        sources.silver(SILVER_AIR_QUALITY_HOURLY_TABLE)
        .filter(F.col("measured_at_utc") >= sources.hourly_since)
        .withColumn(AIR_QUALITY_HOUR_COLUMN, F.date_trunc("hour", "measured_at_utc"))
    )
    days = sources.silver(SILVER_AIR_QUALITY_DAILY_TABLE)
    hours_per_pollutant = _spans_per_pollutant(readings, _hour_span(AIR_QUALITY_HOUR_COLUMN))
    days_per_pollutant = _spans_per_pollutant(days, _day_span("measured_date"))
    return [
        QualityBatch(
            SILVER_AIR_QUALITY_HOURLY_TABLE,
            readings,
            air_quality_expectations(sources.run_time, hours_per_pollutant),
            GapCheck("measured_at_utc", HOURLY, (AIR_QUALITY_SERIES,)),
        ),
        QualityBatch(
            SILVER_AIR_QUALITY_DAILY_TABLE,
            days,
            daily_air_quality_expectations(days_per_pollutant),
            GapCheck("measured_date", DAILY, (AIR_QUALITY_SERIES,)),
        ),
    ]


def weather_variables(hours: DataFrame) -> list:
    return [field.name for field in hours.schema.fields if isinstance(field.dataType, DoubleType) and field.name not in WEATHER_SERIES]


def weather_expectations(expected_hours: int, months: list, variables: list) -> tuple:
    return (
        gxe.ExpectTableRowCountToEqual(value=expected_hours),
        gxe.ExpectColumnValuesToBeUnique(column="observed_at_utc"),
        _between("relative_humidity_percent", WEATHER_HUMIDITY_PERCENT),
        gxe.ExpectColumnValuesToBeInSet(column="weather_code", value_set=list(WMO_WEATHER_CODES)),
        *[
            gxe.ExpectColumnMeanToBeBetween(
                column="temperature_celsius",
                min_value=WEATHER_MONTHLY_MEAN_TEMPERATURE_CELSIUS[month][0],
                max_value=WEATHER_MONTHLY_MEAN_TEMPERATURE_CELSIUS[month][1],
                row_condition=gx_rows.Column("observed_month") == month,
            )
            for month in sorted(months)
        ],
        *_not_null(tuple(variables), mostly=1 - WEATHER_MAX_NULL_SHARE),
    )


def weather_batches(sources: QualitySources) -> list:
    hours = sources.silver(SILVER_WEATHER_TABLE).filter(F.col("observed_at_utc") >= sources.hourly_since)
    months = [row["observed_month"] for row in hours.select("observed_month").distinct().collect()]
    expectations = weather_expectations(_span_hours(hours, "observed_at_utc"), months, weather_variables(hours))
    return [QualityBatch(SILVER_WEATHER_TABLE, hours, expectations, GapCheck("observed_at_utc", HOURLY))]


def fx_batches(sources: QualitySources) -> list:
    rates = sources.silver(SILVER_EXCHANGE_RATES_TABLE)
    days_per_pair = rates.groupBy(*FX_PAIR).agg((F.datediff(F.max("rate_date"), F.min("rate_date")) + 1).alias("days"))
    expected_days = days_per_pair.agg(F.sum("days")).first()[0] or 0
    expectations = (
        gxe.ExpectCompoundColumnsToBeUnique(column_list=[*FX_PAIR, "rate_date"]),
        _between("exchange_rate", FX_RATE_RANGE),
        gxe.ExpectTableRowCountToEqual(value=int(expected_days)),
    )
    return [QualityBatch(SILVER_EXCHANGE_RATES_TABLE, rates, expectations, GapCheck("rate_date", DAILY, FX_PAIR))]


def worldbank_batches(sources: QualitySources) -> list:
    expectations = (
        gxe.ExpectColumnValuesToBeBetween(column="value", min_value=0, strict_min=True),
        _between("year", (WORLDBANK_FIRST_YEAR, sources.run_time.year)),
        gxe.ExpectCompoundColumnsToBeUnique(column_list=list(WORLDBANK_KEY)),
    )
    return [QualityBatch(SILVER_INDICATORS_TABLE, sources.silver(SILVER_INDICATORS_TABLE), expectations)]


def _date_key_between(first_day: date, last_day: date) -> str:
    return f"DateKey BETWEEN {date_key(first_day)} AND {date_key(last_day)}"


def gold_period_query(table: str, columns: str, first_day: date, last_day: date) -> str:
    return f"SELECT {columns} FROM [{GOLD_SCHEMA}].[{table}] WHERE {_date_key_between(first_day, last_day)}"


def daily_pickups_query(first_day: date, last_day: date) -> str:
    return (
        f"SELECT DateKey, SUM(TripCount) AS Trips FROM [{GOLD_SCHEMA}].[FactTaxiDaily] "
        f"WHERE {_date_key_between(first_day, last_day)} AND TripEndKey = {PICKUP_TRIP_END_KEY} GROUP BY DateKey"
    )


def _in_calendar(calendar_keys: list):
    return gxe.ExpectColumnValuesToBeInSet(column="DateKey", value_set=calendar_keys)


def _unique_keys(*columns: str):
    return gxe.ExpectCompoundColumnsToBeUnique(column_list=list(columns))


def gold_batches(sources: QualitySources) -> list:
    taxi_days = (sources.taxi_months[0].first_day, sources.taxi_months[-1].last_day)
    hourly_days = (sources.hourly_since.date(), sources.run_time.date())
    calendar_keys = [row["DateKey"] for row in sources.gold(f"SELECT DateKey FROM [{GOLD_SCHEMA}].[DimDate]").collect()]
    taxi_hourly = sources.gold(gold_period_query("FactTaxiHourly", "DateKey, HourKey, ZoneKey, TripEndKey", *taxi_days))
    air_quality_hourly = sources.gold(gold_period_query("FactAirQualityHourly", "DateKey, HourKey, ZoneKey, PollutantKey", *hourly_days))
    weather_hourly = sources.gold(gold_period_query("FactWeatherHourly", "DateKey, HourKey", *hourly_days))
    return [
        QualityBatch(
            "FactTaxiHourly",
            taxi_hourly,
            (
                gxe.ExpectColumnValuesToNotBeInSet(column="ZoneKey", value_set=[UNKNOWN_ZONE_KEY], mostly=1 - MAX_UNKNOWN_ZONE_SHARE),
                _unique_keys("DateKey", "HourKey", "ZoneKey", "TripEndKey"),
                _in_calendar(calendar_keys),
            ),
        ),
        QualityBatch(
            "FactTaxiDaily pickups per day",
            sources.gold(daily_pickups_query(*taxi_days)),
            (_between("Trips", GOLD_DAILY_PICKUPS), _in_calendar(calendar_keys)),
        ),
        QualityBatch(
            "FactAirQualityHourly",
            air_quality_hourly,
            (_unique_keys("DateKey", "HourKey", "ZoneKey", "PollutantKey"), _in_calendar(calendar_keys)),
        ),
        QualityBatch("FactWeatherHourly", weather_hourly, (_unique_keys("DateKey", "HourKey"), _in_calendar(calendar_keys))),
    ]


QUALITY_SUITES = {
    "taxi": taxi_batches,
    "air_quality": air_quality_batches,
    "weather": weather_batches,
    "fx": fx_batches,
    "worldbank": worldbank_batches,
    "gold": gold_batches,
}


def select_suites(requested: str) -> dict:
    names = [name.strip() for name in requested.split(",") if name.strip()]
    unknown = sorted(set(names) - set(QUALITY_SUITES))
    if unknown:
        raise ValueError(f"Unknown suites {unknown}, choose from {list(QUALITY_SUITES)}")
    return {name: build for name, build in QUALITY_SUITES.items() if not names or name in names}


def validate_batch(data_source, suite: str, batch: QualityBatch) -> dict:
    asset = data_source.add_dataframe_asset(f"{suite}: {batch.name}")
    gx_batch = asset.add_batch_definition_whole_dataframe("whole").get_batch(batch_parameters={"dataframe": batch.frame})
    expectations = [gxe.ExpectTableRowCountToBeBetween(min_value=1), *batch.expectations]
    return gx_batch.validate(gx.ExpectationSuite(name=asset.name, expectations=expectations)).to_json_dict()


def _period(check: GapCheck) -> Column:
    return F.date_trunc("hour", check.column) if check.step == HOURLY else F.to_date(check.column)


def batch_gaps(batch: QualityBatch) -> list:
    check = batch.gap_check
    if check is None:
        return []
    rows = batch.frame.select(*check.series, _period(check).alias("period")).dropna(subset=["period"]).distinct().collect()
    present = defaultdict(list)
    for row in rows:
        present["/".join(str(row[column]) for column in check.series) or None].append(row["period"])
    return [
        gap
        for series in sorted(present, key=lambda name: name or "")
        for gap in series_gaps(batch.name, series, present[series], check.step)
    ]


def run_suite(data_source, suite: str, build: Callable[[QualitySources], list], sources: QualitySources) -> SuiteRun:
    try:
        batches = build(sources)
        results = {batch.name: validate_batch(data_source, suite, batch) for batch in batches}
        return SuiteRun(suite, results, gaps=tuple(gap for batch in batches for gap in batch_gaps(batch)))
    except Exception as error:
        print(f"Suite {suite} failed: {error!r}")
        return SuiteRun(suite, {}, error_text(error))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import timezone

import com.microsoft.spark.fabric
import requests
from com.microsoft.spark.fabric.Constants import Constants

spark.conf.set("spark.sql.session.timeZone", "UTC")


def read_gold(query: str) -> DataFrame:
    return spark.read.option(Constants.DatabaseName, warehouse).synapsesql(query)


def run_quality_checks(quality_run_id: str, run_time: datetime) -> QualitySummary:
    selected_suites = select_suites(suites)
    months = parse_taxi_months(taxi_months) or (latest_complete_taxi_month(spark.table(SILVER_TRIPS_TABLE)),)
    sources = QualitySources(spark.table, read_gold, run_time, months, hourly_days)
    data_source = gx.get_context(mode="ephemeral").data_sources.add_spark("spark")
    runs = [run_suite(data_source, name, build, sources) for name, build in selected_suites.items()]
    return summarize(runs, quality_run_id, f"{run_time.isoformat()}Z")


run_time = datetime.now(timezone.utc).replace(microsecond=0, tzinfo=None)
quality_run_id = run_id or run_time.strftime(RUN_ID_FORMAT)
chat_id = telegram_chat_id.strip()
telegram_token = notebookutils.credentials.getSecret(key_vault_url, telegram_token_secret) if chat_id else ""

try:
    summary = run_quality_checks(quality_run_id, run_time)
except Exception as error:
    if chat_id:
        failure = {"chat_id": chat_id, "text": telegram_failure_message(quality_run_id, error)}
        telegram_call(requests.post, telegram_token, "sendMessage", json=failure)
    raise

run_folder = f"{output_folder}/{quality_run_id}"
report_html = render_html(summary)
message = telegram_message(summary)
notebookutils.fs.put(f"{run_folder}/summary.json", summary_json(summary), True)
notebookutils.fs.put(f"{run_folder}/report.html", report_html, True)
notebookutils.fs.put(f"{run_folder}/message.txt", message, True)
print(summary_json(summary))
if chat_id:
    send_telegram_report(requests.post, telegram_token, chat_id, message, report_html, quality_run_id)

runtime_context = notebookutils.runtime.context
if runtime_context["isForInteractive"] and not runtime_context["isReferenceRun"]:
    notebookutils.session.stop()
notebookutils.notebook.exit(summary_json(summary))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

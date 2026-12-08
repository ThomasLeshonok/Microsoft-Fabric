import json
import os
import sys
import traceback
from datetime import date, datetime, timedelta
from types import SimpleNamespace

import pytest
from notebook_loader import load

ALL_CELLS = slice(None)
SILVER_DEFINITION_CELLS = slice(1, -1)
SUMMARY_CELLS = slice(1, 2)
SUITE_CELLS = slice(1, 3)
RUN_TIME = datetime(2026, 12, 1, 8, 0)


@pytest.fixture(scope="module")
def summary_cell():
    return load(("nb_data_quality", SUMMARY_CELLS))


@pytest.fixture(scope="module")
def quality():
    pytest.importorskip("great_expectations")
    return load(("nb_data_quality", SUITE_CELLS))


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


def expectation_result(success, expectation_type, kwargs, result=None, exception=None):
    return {
        "success": success,
        "expectation_config": {"type": expectation_type, "kwargs": {"batch_id": "spark-t", **kwargs}},
        "result": result or {},
        "exception_info": exception or {"raised_exception": False, "exception_message": None, "exception_traceback": None},
    }


def validation(*results):
    failed = sum(not result["success"] for result in results)
    return {
        "success": not failed,
        "results": list(results),
        "statistics": {
            "evaluated_expectations": len(results),
            "successful_expectations": len(results) - failed,
            "unsuccessful_expectations": failed,
        },
    }


PASSED_ROW_COUNT = expectation_result(True, "expect_table_row_count_to_be_between", {"min_value": 1}, {"observed_value": 720})
FAILED_HUMIDITY = expectation_result(
    False,
    "expect_column_values_to_be_between",
    {"column": "relative_humidity_percent", "min_value": 0, "max_value": 100},
    {"unexpected_percent": 0.5, "partial_unexpected_list": [101.0, 102.5, 140.0, 150.0]},
)
FAILED_ROW_COUNT = expectation_result(
    False,
    "expect_table_row_count_to_be_between",
    {
        "min_value": 15,
        "row_condition": {
            "type": "and",
            "conditions": [
                {"type": "comparison", "column": {"name": "pickup_year"}, "operator": "==", "parameter": 2026},
                {"type": "comparison", "column": {"name": "pickup_month"}, "operator": "==", "parameter": 9},
            ],
        },
    },
    {"observed_value": 12},
)
FAILED_UNIQUE = expectation_result(
    False,
    "expect_compound_columns_to_be_unique",
    {"column_list": ["sensor_id", "measured_at_utc"]},
    exception={"raised_exception": True, "exception_message": "Column not found: sensor_id", "exception_traceback": "..."},
)


def summarize_runs(summary_cell, *runs):
    return summary_cell["summarize"](list(runs), "20261201T080000Z", "2026-12-01T08:00:00Z")


def test_summary_lists_failed_expectations_with_observed_values(summary_cell):
    SuiteRun = summary_cell["SuiteRun"]
    weather = SuiteRun("weather", {"silver_weather_hourly": validation(PASSED_ROW_COUNT, FAILED_HUMIDITY)})
    taxi = SuiteRun("taxi", {"silver_taxi_trips 2026-09": validation(FAILED_ROW_COUNT)})
    fx = SuiteRun("fx", {"silver_ecb_exchange_rates": validation(PASSED_ROW_COUNT)})

    summary = summarize_runs(summary_cell, weather, taxi, fx)

    assert summary.success is False
    assert [(suite.name, suite.success, suite.evaluated, suite.failed) for suite in summary.suites] == [
        ("weather", False, 2, 1),
        ("taxi", False, 1, 1),
        ("fx", True, 1, 0),
    ]
    [humidity] = summary.suites[0].failures
    assert (humidity.batch, humidity.expectation, humidity.column, humidity.condition) == (
        "silver_weather_hourly",
        "expect_column_values_to_be_between",
        "relative_humidity_percent",
        None,
    )
    assert humidity.observed == "0.50% unexpected, e.g. [101.0,102.5,140.0]"
    [row_count] = summary.suites[1].failures
    assert (row_count.condition, row_count.observed) == ("pickup_year == 2026 AND pickup_month == 9", "12")


def test_summary_reports_expectation_exceptions_and_suite_errors(summary_cell):
    SuiteRun = summary_cell["SuiteRun"]
    air_quality = SuiteRun("air_quality", {"silver_air_quality_hourly": validation(FAILED_UNIQUE)})
    gold = SuiteRun("gold", {}, "Py4JJavaError: wh_gold is not reachable")

    summary = summarize_runs(summary_cell, air_quality, gold)

    [unique] = summary.suites[0].failures
    assert (unique.column, unique.observed) == ("sensor_id, measured_at_utc", "error: Column not found: sensor_id")
    assert (summary.suites[1].success, summary.suites[1].evaluated, summary.suites[1].error) == (
        False,
        0,
        "Py4JJavaError: wh_gold is not reachable",
    )


def test_observed_value_is_shortened_for_chat_and_report(summary_cell):
    long_value = expectation_result(False, "expect_column_kl_divergence_to_be_less_than", {"column": "pickup_hour"}, {"observed_value": "x" * 500})

    observed = summary_cell["observed_value"](long_value)

    assert len(observed) == summary_cell["MAX_OBSERVED_LENGTH"]
    assert observed.endswith("…")


def test_summary_json_round_trips_as_plain_data(summary_cell):
    SuiteRun = summary_cell["SuiteRun"]
    summary = summarize_runs(summary_cell, SuiteRun("weather", {"silver_weather_hourly": validation(FAILED_HUMIDITY)}))

    data = json.loads(summary_cell["summary_json"](summary))

    assert data["run_id"] == "20261201T080000Z"
    assert data["suites"][0]["failures"][0]["column"] == "relative_humidity_percent"


def test_html_report_puts_failed_suites_first_and_escapes_values(summary_cell):
    SuiteRun = summary_cell["SuiteRun"]
    escaped = expectation_result(
        False, "expect_column_values_to_be_in_set", {"column": "taxi_id"}, {"unexpected_percent": 1.0, "partial_unexpected_list": ["<X>"]}
    )
    passed = SuiteRun("fx", {"silver_ecb_exchange_rates": validation(PASSED_ROW_COUNT)})
    failed = SuiteRun("taxi", {"silver_taxi_trips 2026-09": validation(escaped)})

    report = summary_cell["render_html"](summarize_runs(summary_cell, passed, failed))

    assert report.startswith("<!doctype html>")
    assert report.index("<h2>taxi") < report.index("<h2>fx")
    assert "&lt;X&gt;" in report and "<X>" not in report


@pytest.mark.parametrize(
    "text, labels",
    [("", ()), ("2026-09", ("2026-09",)), (" 2026-10 , 2026-09,2026-10 ", ("2026-09", "2026-10"))],
)
def test_taxi_months_parse_sorted_and_unique(quality, text, labels):
    assert tuple(month.label for month in quality["parse_taxi_months"](text)) == labels


@pytest.mark.parametrize("text", ["2026-9", "2026-13", "September"])
def test_taxi_months_reject_other_formats(quality, text):
    with pytest.raises(ValueError, match="yyyy-MM"):
        quality["parse_taxi_months"](text)


def test_taxi_month_spans_its_calendar_days(quality):
    february = quality["TaxiMonth"](2024, 2)

    assert (february.first_day, february.last_day) == (date(2024, 2, 1), date(2024, 2, 29))


def test_select_suites_keeps_registry_order_and_rejects_unknown_names(quality):
    assert list(quality["select_suites"]("")) == ["taxi", "air_quality", "weather", "fx", "worldbank", "gold"]
    assert list(quality["select_suites"]("gold, weather")) == ["weather", "gold"]
    with pytest.raises(ValueError, match="rain"):
        quality["select_suites"]("weather,rain")


def test_hour_partition_weights_sum_to_one(quality):
    partition = quality["hour_partition"]({1: 25, 0: 75})

    assert partition == {"values": [0, 1], "weights": [0.75, 0.25]}
    with pytest.raises(ValueError, match="no trips"):
        quality["hour_partition"]({})


def test_gold_queries_filter_on_date_keys(quality):
    first_day, last_day = date(2026, 9, 1), date(2026, 9, 30)

    assert quality["gold_period_query"]("FactWeatherHourly", "DateKey, HourKey", first_day, last_day) == (
        "SELECT DateKey, HourKey FROM [dbo].[FactWeatherHourly] WHERE DateKey BETWEEN 20260901 AND 20260930"
    )
    assert quality["daily_pickups_query"](first_day, last_day) == (
        "SELECT DateKey, SUM(TripCount) AS Trips FROM [dbo].[FactTaxiDaily] "
        "WHERE DateKey BETWEEN 20260901 AND 20260930 AND TripEndKey = 1 GROUP BY DateKey"
    )


def test_quality_sets_match_the_silver_rules(quality):
    weather = load(("nb_silver_delta_tables", ALL_CELLS), ("nb_silver_weather", SILVER_DEFINITION_CELLS))
    air_quality = load(("nb_silver_delta_tables", ALL_CELLS), ("nb_silver_air_quality", SILVER_DEFINITION_CELLS))

    assert quality["WMO_WEATHER_CODES"] == weather["WMO_WEATHER_CODES"]
    assert set(quality["AIR_QUALITY_POLLUTANTS"]) == set(air_quality["SUPPORTED_UNITS"])
    assert set(quality["WEATHER_MONTHLY_MEAN_TEMPERATURE_CELSIUS"]) == set(range(1, 13))


WEATHER_SCHEMA = (
    "latitude double, longitude double, observed_at_utc timestamp, observed_month tinyint, temperature_celsius double, "
    "relative_humidity_percent double, precipitation_millimetres double, weather_code tinyint"
)


def weather_hours(start: datetime, count: int, **overrides):
    return [
        {
            "latitude": 40.74,
            "longitude": -74.04,
            "observed_at_utc": start + timedelta(hours=offset),
            "observed_month": (start + timedelta(hours=offset)).month,
            "temperature_celsius": 8.0,
            "relative_humidity_percent": 60.0,
            "precipitation_millimetres": 0.0,
            "weather_code": 3,
            **overrides,
        }
        for offset in range(count)
    ]


def run_weather_suite(quality, summary_cell, spark, hours):
    import great_expectations as gx

    frame = spark.createDataFrame(hours, WEATHER_SCHEMA)
    sources = quality["QualitySources"](lambda table: frame, None, RUN_TIME, (), 30)
    data_source = gx.get_context(mode="ephemeral").data_sources.add_spark("spark")
    run = quality["run_suite"](data_source, "weather", quality["weather_batches"], sources)
    return summary_cell["suite_summary"](run)


def test_weather_suite_passes_complete_hours_in_seasonal_range(quality, summary_cell, spark):
    suite = run_weather_suite(quality, summary_cell, spark, weather_hours(datetime(2026, 11, 20), 48))

    assert (suite.success, suite.error, suite.failures) == (True, None, ())
    assert suite.evaluated == 9


def test_weather_suite_flags_gaps_and_out_of_range_values(quality, summary_cell, spark):
    hours = weather_hours(datetime(2026, 11, 20), 48)
    del hours[10]
    hours[0]["relative_humidity_percent"] = 140.0
    hours[1]["weather_code"] = 42
    hours[2]["precipitation_millimetres"] = None

    suite = run_weather_suite(quality, summary_cell, spark, hours)

    assert suite.gaps == (quality["Gap"]("silver_weather_hourly", None, "2026-11-20 10:00", "2026-11-20 10:00", 1, "hour"),)
    failed = {(failure.expectation, failure.column) for failure in suite.failures}
    assert failed == {
        ("expect_table_row_count_to_equal", None),
        ("expect_column_values_to_be_between", "relative_humidity_percent"),
        ("expect_column_values_to_be_in_set", "weather_code"),
        ("expect_column_values_to_not_be_null", "precipitation_millimetres"),
    }


def test_weather_suite_fails_an_empty_window(quality, summary_cell, spark):
    suite = run_weather_suite(quality, summary_cell, spark, weather_hours(datetime(2026, 10, 1), 2))

    assert suite.success is False
    assert ("expect_table_row_count_to_be_between", None) in {(failure.expectation, failure.column) for failure in suite.failures}


TRIP_SCHEMA = (
    "taxi_id string, pickup_datetime timestamp, dropoff_datetime timestamp, pickup_location_id smallint, "
    "dropoff_location_id smallint, pickup_year smallint, pickup_month tinyint, pickup_hour tinyint, "
    "passenger_count tinyint, trip_duration_minutes double, fare_amount double, total_amount double"
)


def trip(taxi_id, year, month, hour, passenger_count, fare_amount=15.0, total_amount=20.0):
    pickup = datetime(year, month, 3, hour, 0)
    return (taxi_id, pickup, pickup + timedelta(minutes=12), 132, 236, year, month, hour, passenger_count, 12.0, fare_amount, total_amount)


def run_taxi_suite(quality, summary_cell, spark, september):
    import great_expectations as gx

    reference = [trip("Y", 2024, 10, hour, 1) for hour in (8, 8, 18, 18)]
    frame = spark.createDataFrame(reference + september, TRIP_SCHEMA)
    months = quality["parse_taxi_months"]("2026-09")
    sources = quality["QualitySources"](lambda table: frame, None, RUN_TIME, months, 30)
    data_source = gx.get_context(mode="ephemeral").data_sources.add_spark("spark")
    return summary_cell["suite_summary"](quality["run_suite"](data_source, "taxi", quality["taxi_batches"], sources))


def test_taxi_suite_evaluates_month_conditions_in_spark(quality, summary_cell, spark):
    september = [trip("Y", 2026, 9, 8, 1, 5.0), trip("H", 2026, 9, 18, None, 15.0), trip("H", 2026, 9, 18, 2, 60.0)]

    suite = run_taxi_suite(quality, summary_cell, spark, september)

    failures = {failure.expectation: failure for failure in suite.failures}
    assert suite.error is None
    assert not [failure for failure in suite.failures if failure.observed.startswith("error:")]
    assert set(failures) == {"expect_table_row_count_to_be_between", "expect_column_values_to_be_null"}
    assert failures["expect_table_row_count_to_be_between"].condition == "pickup_year == 2026 AND pickup_month == 9"
    assert failures["expect_table_row_count_to_be_between"].observed == "3"
    assert failures["expect_column_values_to_be_null"].condition == 'taxi_id == "H"'


def test_taxi_suite_flags_null_amounts_with_their_count(quality, summary_cell, spark):
    september = [
        trip("Y", 2026, 9, 8, 1, None),
        trip("Y", 2026, 9, 8, 1),
        trip("Y", 2026, 9, 18, 1, total_amount=None),
        trip("Y", 2026, 9, 18, 1),
        trip("H", 2026, 9, 18, None, total_amount=None),
    ]

    suite = run_taxi_suite(quality, summary_cell, spark, september)

    null_failures = {
        (failure.column, failure.condition, failure.observed)
        for failure in suite.failures
        if failure.expectation == "expect_column_values_to_not_be_null"
    }
    assert null_failures == {
        ("fare_amount", 'taxi_id == "Y"', "1 of 4 unexpected (25.00%)"),
        ("total_amount", 'taxi_id == "Y"', "1 of 4 unexpected (25.00%)"),
        ("total_amount", 'taxi_id == "H"', "1 of 1 unexpected (100.00%)"),
    }


READING_SCHEMA = "sensor_id int, parameter_name string, value double, measured_at_utc timestamp, measured_at timestamp"
SENSOR_DAY_SCHEMA = "sensor_id int, parameter_name string, measured_date date"
GAP_CHECK = "expect_column_unique_value_count_to_be_between"


def readings(start: datetime, hours: list, pollutant="pm25"):
    return [
        (sensor_id, pollutant, 9.5, start + timedelta(hours=hour), start + timedelta(hours=hour))
        for hour in hours
        for sensor_id in (1, 2)
    ]


def sensor_days(start: date, days: list, pollutant="pm25"):
    return [(1, pollutant, start + timedelta(days=day)) for day in days]


def run_air_quality_suite(quality, summary_cell, spark, hours, days, other_hours=(), other_days=()):
    import great_expectations as gx

    tables = {
        "silver_air_quality_hourly": spark.createDataFrame(
            readings(datetime(2026, 11, 20), hours) + readings(datetime(2026, 11, 20), list(other_hours), "o3"),
            READING_SCHEMA,
        ),
        "silver_air_quality_daily": spark.createDataFrame(
            sensor_days(date(2026, 11, 20), days) + list(other_days),
            SENSOR_DAY_SCHEMA,
        ),
    }
    sources = quality["QualitySources"](tables.__getitem__, None, RUN_TIME, (), 30)
    data_source = gx.get_context(mode="ephemeral").data_sources.add_spark("spark")
    suite = summary_cell["suite_summary"](quality["run_suite"](data_source, "air_quality", quality["air_quality_batches"], sources))
    assert suite.error is None
    return suite


def air_quality_gap_failures(quality, summary_cell, spark, hours, days):
    suite = run_air_quality_suite(quality, summary_cell, spark, hours, days)
    return {(failure.batch, failure.observed) for failure in suite.failures if failure.expectation == GAP_CHECK}


def test_air_quality_suite_passes_hours_and_days_without_gaps(quality, summary_cell, spark):
    assert air_quality_gap_failures(quality, summary_cell, spark, list(range(48)), list(range(5))) == set()


def test_air_quality_gap_check_counts_hours_not_timestamps(quality, summary_cell, spark):
    off_the_hour = [hour - 2 / 3600 for hour in range(1, 48)]

    assert air_quality_gap_failures(quality, summary_cell, spark, [*range(48), *off_the_hour], list(range(5))) == set()


def test_air_quality_suite_flags_missing_hours_and_days(quality, summary_cell, spark):
    hours = [hour for hour in range(48) if hour not in (10, 11)]
    days = [0, 1, 4]

    assert air_quality_gap_failures(quality, summary_cell, spark, hours, days) == {
        ("silver_air_quality_hourly", "46"),
        ("silver_air_quality_daily", "3"),
    }


def test_air_quality_suite_reports_where_hours_and_days_are_missing(quality, summary_cell, spark):
    Gap = quality["Gap"]
    hours = [hour for hour in range(48) if hour not in (10, 11, 30)]

    suite = run_air_quality_suite(quality, summary_cell, spark, hours, [0, 1, 4])

    assert suite.gaps == (
        Gap("silver_air_quality_hourly", "pm25", "2026-11-20 10:00", "2026-11-20 11:00", 2, "hour"),
        Gap("silver_air_quality_hourly", "pm25", "2026-11-21 06:00", "2026-11-21 06:00", 1, "hour"),
        Gap("silver_air_quality_daily", "pm25", "2026-11-22", "2026-11-23", 2, "day"),
    )


def test_air_quality_suite_without_gaps_reports_none(quality, summary_cell, spark):
    assert run_air_quality_suite(quality, summary_cell, spark, list(range(48)), list(range(5))).gaps == ()


def test_air_quality_gap_of_one_pollutant_is_not_hidden_by_another(quality, summary_cell, spark):
    Gap = quality["Gap"]
    pm25_hours = [hour for hour in range(48) if hour not in (10, 11)]

    suite = run_air_quality_suite(quality, summary_cell, spark, pm25_hours, list(range(5)), other_hours=range(48))

    assert suite.gaps == (Gap("silver_air_quality_hourly", "pm25", "2026-11-20 10:00", "2026-11-20 11:00", 2, "hour"),)
    failed = {(failure.batch, failure.condition, failure.observed) for failure in suite.failures if failure.expectation == GAP_CHECK}
    assert failed == {("silver_air_quality_hourly", 'parameter_name == "pm25"', "46")}


def test_air_quality_daily_gaps_cover_the_whole_history(quality, summary_cell, spark):
    Gap = quality["Gap"]
    pm25_days = [day for day in range(140) if not 41 <= day <= 129]
    history = sensor_days(date(2019, 1, 1), pm25_days) + sensor_days(date(2019, 1, 1), list(range(140)), "o3")

    suite = run_air_quality_suite(quality, summary_cell, spark, list(range(48)), [], other_days=history)

    daily_gaps = tuple(gap for gap in suite.gaps if gap.batch == "silver_air_quality_daily")
    assert daily_gaps == (Gap("silver_air_quality_daily", "pm25", "2019-02-11", "2019-05-10", 89, "day"),)


def test_fx_gaps_are_reported_per_currency_pair(quality, spark):
    Gap = quality["Gap"]
    start = date(2026, 1, 1)
    rates = [("EUR", "USD", start + timedelta(days=day), 1.1) for day in (0, 1, 2, 5)]
    rates += [("EUR", "GBP", start + timedelta(days=day), 0.85) for day in (0, 1, 2)]
    frame = spark.createDataFrame(rates, "base_currency string, quote_currency string, rate_date date, exchange_rate double")
    [batch] = quality["fx_batches"](quality["QualitySources"](lambda table: frame, None, RUN_TIME, (), 30))

    assert quality["batch_gaps"](batch) == [Gap("silver_ecb_exchange_rates", "EUR/USD", "2026-01-04", "2026-01-05", 2, "day")]


def test_missing_periods_spans_runs_of_missing_steps(summary_cell):
    hour = timedelta(hours=1)
    present = [datetime(2026, 11, 30, 22), datetime(2026, 12, 1, 2), datetime(2026, 11, 30, 21), datetime(2026, 12, 1, 3)]

    assert summary_cell["missing_periods"](present, hour) == [(datetime(2026, 11, 30, 23), datetime(2026, 12, 1, 1), 3)]
    assert summary_cell["missing_periods"]([date(2026, 1, 1), date(2026, 1, 2)], timedelta(days=1)) == []


TOKEN = "123456:SECRET-TOKEN"


class FakePost:
    def __init__(self, status_code=200, error=None):
        self.status_code, self.error = status_code, error
        self.calls = []

    def __call__(self, url, **request):
        self.calls.append((url, request))
        if self.error:
            raise self.error
        return SimpleNamespace(ok=self.status_code < 400, status_code=self.status_code)


def test_telegram_message_marks_suites_and_lists_top_five_failures(summary_cell):
    SuiteRun = summary_cell["SuiteRun"]
    humidity_failures = validation(*[FAILED_HUMIDITY] * 6)
    summary = summarize_runs(
        summary_cell,
        SuiteRun("weather", {"silver_weather_hourly": humidity_failures}),
        SuiteRun("taxi", {"silver_taxi_trips 2026-09": validation(FAILED_ROW_COUNT)}),
        SuiteRun("fx", {"silver_ecb_exchange_rates": validation(PASSED_ROW_COUNT)}),
        SuiteRun("gold", {}, "Py4JJavaError: timeout"),
    )

    lines = summary_cell["telegram_message"](summary).splitlines()

    assert lines[:5] == [
        "❌ Data quality run 20261201T080000Z",
        "❌ weather: 0/6 expectations met",
        "❌ taxi: 0/1 expectations met",
        "✅ fx: 1/1 expectations met",
        "❌ gold: did not run (Py4JJavaError: timeout)",
    ]
    assert lines[6] == "Top failures (5 of 7):"
    assert lines[7] == (
        "• weather / silver_weather_hourly: expect_column_values_to_be_between (relative_humidity_percent), "
        "observed 0.50% unexpected, e.g. [101.0,102.5,140.0]"
    )
    assert len(lines) == 12


def gap_run(summary_cell, count):
    Gap = summary_cell["Gap"]
    gaps = tuple(Gap("silver_air_quality_hourly", None, f"2026-11-{day:02d} 10:00", f"2026-11-{day:02d} 11:00", 2, "hour") for day in range(1, count + 1))
    gaps += (Gap("silver_ecb_exchange_rates", "EUR/USD", "2026-11-04", "2026-11-04", 1, "day"),)
    return summary_cell["SuiteRun"]("air_quality", {"silver_air_quality_hourly": validation(FAILED_UNIQUE)}, gaps=gaps)


def test_telegram_message_lists_top_five_missing_periods(summary_cell):
    lines = summary_cell["telegram_message"](summarize_runs(summary_cell, gap_run(summary_cell, 5))).splitlines()

    start = lines.index("Missing periods (5 of 6):")
    assert lines[start + 1] == "• air_quality / silver_air_quality_hourly: 2026-11-01 10:00 – 2026-11-01 11:00 (2 hours)"
    assert len(lines) == start + 6


def test_html_report_tables_missing_periods(summary_cell):
    report = summary_cell["render_html"](summarize_runs(summary_cell, gap_run(summary_cell, 1)))

    assert "<h3>Missing periods</h3>" in report
    assert "<td>EUR/USD</td><td>2026-11-04</td><td>2026-11-04</td><td class=\"number\">1 day</td>" in report


def test_send_telegram_report_sends_message_then_html_document(summary_cell):
    post = FakePost()

    summary_cell["send_telegram_report"](post, TOKEN, "42", "✅ Data quality run x", "<html></html>", "20261201T080000Z")

    (message_url, message_request), (document_url, document_request) = post.calls
    assert message_url == f"https://api.telegram.org/bot{TOKEN}/sendMessage"
    assert message_request["json"] == {"chat_id": "42", "text": "✅ Data quality run x"}
    assert document_url.endswith("/sendDocument")
    assert document_request["files"] == {"document": ("data_quality_20261201T080000Z.html", b"<html></html>", "text/html")}


@pytest.mark.parametrize(
    "post, expected",
    [
        (FakePost(403), "Telegram sendMessage failed: HTTP 403"),
        (FakePost(error=ConnectionError(f"https://api.telegram.org/bot{TOKEN}/sendMessage")), "Telegram sendMessage failed: ConnectionError"),
    ],
)
def test_telegram_errors_never_contain_the_token(summary_cell, post, expected):
    with pytest.raises(summary_cell["TelegramError"]) as raised:
        summary_cell["telegram_call"](post, TOKEN, "sendMessage", json={})

    assert str(raised.value) == expected
    assert TOKEN not in "".join(traceback.format_exception(raised.value))


def test_failure_message_names_the_run_and_the_first_error_line(summary_cell):
    message = summary_cell["telegram_failure_message"]("20261201T080000Z", ValueError("Unknown suites ['rain']\nmore"))

    assert message == "❌ Data quality run 20261201T080000Z failed: ValueError: Unknown suites ['rain']"
    assert summary_cell["error_text"](RuntimeError()) == "RuntimeError"


def test_errors_never_show_workspace_or_item_ids(summary_cell):
    url = "abfss://0f6c4a1e-8b2d-4c3a-9e7f-1a2b3c4d5e6f@onelake.dfs.fabric.microsoft.com/workspaces/0f6c4a1e-8b2d-4c3a-9e7f-1a2b3c4d5e6f/items/343cc2d6-1e1d-45b9-ad09-e931448518e9"
    error = OSError(f"403 Forbidden for url: {url}")

    message = summary_cell["telegram_failure_message"]("20261201T080000Z", error)

    assert message == (
        "❌ Data quality run 20261201T080000Z failed: OSError: 403 Forbidden for url: "
        "abfss://(id)@onelake.dfs.fabric.microsoft.com/workspaces/(workspace_id)/items/(item_id)"
    )
    gold = summary_cell["SuiteRun"]("gold", {}, summary_cell["error_text"](error))
    summary = summarize_runs(summary_cell, gold)
    assert "0f6c4a1e" not in summary_cell["telegram_message"](summary) + summary_cell["render_html"](summary)

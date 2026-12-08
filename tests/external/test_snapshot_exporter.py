import json
import re
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from snapshot_exporter.dropbox_authorize import authorize_url, refresh_token
from snapshot_exporter.dropbox_folder import (
    TOKEN_URL,
    UPLOAD_URL,
    DropboxApp,
    DropboxFolder,
    access_token,
)
from snapshot_exporter.export import (
    DAILY_INSIGHTS_SQL,
    LATEST_TAXI_DAY_SQL,
    resolve_period,
    run_once,
)
from snapshot_exporter.snapshot import (
    COLUMNS,
    Period,
    build_snapshot,
    default_period,
    encode,
    file_name,
)

POWER_AUTOMATE = Path(__file__).resolve().parents[2] / "power_automate"
NOW = datetime(2026, 12, 1, 8, 0, 0, 123456, tzinfo=UTC)
WEEK = Period(date(2026, 9, 24), date(2026, 9, 30))
APP = DropboxApp("app-key", "app-secret")


def gold_row(day=date(2026, 9, 30), **overrides):
    row = {
        "date": day,
        "trips": 412345,
        "revenue_usd": Decimal("9876543.21"),
        "revenue_eur": Decimal("8765432.10"),
        "usd_per_eur": Decimal("1.1268"),
        "avg_fare_usd": Decimal("18.42"),
        "avg_pm25": Decimal("7.31"),
        "avg_no2": Decimal("0.0184"),
        "avg_temperature_celsius": Decimal("21.4"),
        "precipitation_millimetres": Decimal("0.0"),
        "busiest_zone": "Upper East Side South",
    }
    return {**row, **overrides}


class FakeGold:
    def __init__(self, rows=(), latest_date_key=20260930):
        self.rows, self.latest_date_key, self.calls = list(rows), latest_date_key, []

    def query(self, sql, params=()):
        self.calls.append((sql, params))
        if sql == LATEST_TAXI_DAY_SQL:
            return [{"date_key": self.latest_date_key}]
        return self.rows


class FakeStore:
    def __init__(self, existing=()):
        self.files = dict.fromkeys(existing, b"")

    def exists(self, name):
        return name in self.files

    def upload(self, name, content):
        self.files[name] = content
        return f"/nyc-exports/{name}"


def test_default_period_is_the_seven_days_ending_on_the_latest_taxi_day():
    assert default_period(date(2026, 9, 30)) == WEEK


def test_period_rejects_a_start_after_its_end():
    with pytest.raises(ValueError, match="after its end"):
        Period(date(2026, 9, 30), date(2026, 9, 1))


def test_file_name_carries_the_period():
    assert file_name(WEEK) == "nyc_daily_insights_2026-09-24_2026-09-30.json"


def test_build_snapshot_converts_gold_types_to_json_values():
    snapshot = build_snapshot([gold_row()], WEEK, NOW)

    assert snapshot["dataset"] == "nyc_daily_insights"
    assert snapshot["period"] == {"start": "2026-09-24", "end": "2026-09-30"}
    assert snapshot["generated_at"] == "2026-12-01T08:00:00Z"
    assert snapshot["row_count"] == 1
    assert snapshot["rows"][0]["date"] == "2026-09-30"
    assert snapshot["rows"][0]["revenue_usd"] == 9876543.21
    assert list(snapshot["rows"][0]) == list(COLUMNS)


def test_build_snapshot_keeps_missing_measures_as_null():
    snapshot = build_snapshot([gold_row(avg_pm25=None, busiest_zone=None)], WEEK, NOW)

    assert snapshot["rows"][0]["avg_pm25"] is None
    assert json.loads(encode(snapshot))["rows"][0]["busiest_zone"] is None


def test_build_snapshot_refuses_an_empty_period():
    with pytest.raises(LookupError, match="no taxi days"):
        build_snapshot([], WEEK, NOW)


def test_the_final_select_returns_exactly_the_snapshot_columns():
    final_select = DAILY_INSIGHTS_SQL.rsplit("\nSELECT\n", 1)[1].split("\nFROM ", 1)[0]
    names = [re.search(r"(\w+),?$", line.strip()).group(1) for line in final_select.splitlines()]
    assert names == list(COLUMNS)


def test_flow_schema_and_sample_match_the_snapshot_columns():
    schema = json.loads((POWER_AUTOMATE / "parse_json_schema.json").read_text(encoding="utf-8"))
    sample = json.loads((POWER_AUTOMATE / "sample_export.json").read_text(encoding="utf-8"))

    assert list(schema["properties"]["rows"]["items"]["properties"]) == list(COLUMNS)
    assert all(list(row) == list(COLUMNS) for row in sample["rows"])
    assert set(schema["required"]) == set(sample)


def test_resolve_period_defaults_to_the_latest_week_with_taxi_data():
    assert resolve_period(FakeGold(), None, None) == WEEK


def test_resolve_period_takes_both_requested_days():
    gold = FakeGold()

    assert resolve_period(gold, date(2026, 11, 1), date(2026, 11, 7)) == Period(date(2026, 11, 1), date(2026, 11, 7))
    assert gold.calls == []


def test_resolve_period_rejects_a_single_day_argument():
    with pytest.raises(ValueError, match="both --start and --end"):
        resolve_period(FakeGold(), date(2026, 11, 1), None)


def test_resolve_period_fails_without_taxi_rows():
    with pytest.raises(LookupError, match="FactTaxiDaily has no rows"):
        resolve_period(FakeGold(latest_date_key=None), None, None)


def test_run_once_uploads_the_snapshot_for_the_period():
    gold, store = FakeGold([gold_row(date(2026, 9, 29)), gold_row()]), FakeStore()

    summary = run_once(gold, store, WEEK, NOW)

    assert gold.calls == [(DAILY_INSIGHTS_SQL, (20260924, 20260930))]
    assert summary.is_uploaded and summary.row_count == 2
    assert summary.path == "/nyc-exports/nyc_daily_insights_2026-09-24_2026-09-30.json"
    assert json.loads(store.files[summary.file_name])["row_count"] == 2


def test_run_once_skips_a_period_already_in_dropbox():
    gold = FakeGold([gold_row()])
    store = FakeStore(existing=[file_name(WEEK)])

    summary = run_once(gold, store, WEEK, NOW)

    assert not summary.is_uploaded
    assert gold.calls == []


class FakeResponse:
    def __init__(self, status_code=200, body=None):
        self.status_code, self.body = status_code, body or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self.body


class FakeDropboxSession:
    def __init__(self, response):
        self.response, self.requests = response, []

    def post(self, url, **kwargs):
        self.requests.append((url, kwargs))
        return self.response


def dropbox(response):
    session = FakeDropboxSession(response)
    return DropboxFolder("access-token", session), session


def test_access_token_refreshes_with_the_app_credentials():
    session = FakeDropboxSession(FakeResponse(body={"access_token": "short-lived"}))

    assert access_token(session, APP, "refresh") == "short-lived"
    url, kwargs = session.requests[0]
    assert url == TOKEN_URL
    assert kwargs["data"] == {"grant_type": "refresh_token", "refresh_token": "refresh"}
    assert kwargs["auth"] == ("app-key", "app-secret")


def test_authorize_url_asks_for_an_offline_refresh_token():
    assert authorize_url("app-key") == (
        "https://www.dropbox.com/oauth2/authorize?client_id=app-key&response_type=code&token_access_type=offline"
    )


def test_refresh_token_exchanges_the_authorization_code():
    session = FakeDropboxSession(FakeResponse(body={"refresh_token": "long-lived"}))

    assert refresh_token(session, APP, "code") == "long-lived"
    assert session.requests[0][1]["data"] == {"grant_type": "authorization_code", "code": "code"}


def test_exists_reads_path_not_found_as_missing():
    folder, session = dropbox(FakeResponse(409, {"error_summary": "path/not_found/..."}))

    assert not folder.exists("x.json")
    assert session.requests[0][1]["json"] == {"path": "/nyc-exports/x.json"}


def test_exists_finds_a_file():
    folder, _ = dropbox(FakeResponse(200, {"name": "x.json"}))
    assert folder.exists("x.json")


def test_exists_raises_other_dropbox_errors():
    folder, _ = dropbox(FakeResponse(409, {"error_summary": "path/malformed_path/..."}))
    with pytest.raises(RuntimeError, match="HTTP 409"):
        folder.exists("x.json")


def test_upload_adds_the_file_without_overwriting_and_returns_its_path():
    folder, session = dropbox(FakeResponse(200, {"path_display": "/nyc-exports/x.json"}))

    assert folder.upload("x.json", b"{}") == "/nyc-exports/x.json"
    url, kwargs = session.requests[0]
    assert (url, kwargs["data"]) == (UPLOAD_URL, b"{}")
    assert kwargs["headers"]["Authorization"] == "Bearer access-token"
    assert json.loads(kwargs["headers"]["Dropbox-API-Arg"]) == {
        "path": "/nyc-exports/x.json",
        "mode": "add",
        "autorename": False,
    }

import json
import re

import pytest
from grafana.publish import (
    DASHBOARD_PATH,
    DATASOURCE_UID,
    Grafana,
    GrafanaSettings,
    dashboard_body,
    datasource_body,
)
from weather_exporter.enrich import (
    FIELD_NAMES,
    HOTTEST_BAND,
    TABLE,
    TAG_NAMES,
    TEMPERATURE_BANDS,
)

SQL_WORDS = {
    "select", "from", "where", "and", "or", "not", "in", "is", "null", "as", "group", "by", "order", "desc", "asc",
    "limit", "case", "when", "then", "else", "end", "avg", "sum", "max", "min", "count", "interval", "time",
}
VARIABLE = re.compile(r"\$\{[^}]+\}|\$__\w+")
STRING_LITERAL = re.compile(r"'[^']*'")
ALIAS = re.compile(r"\bAS\s+(\w+)", re.IGNORECASE)
IDENTIFIER = re.compile(r"\b[a-z_][a-z0-9_]*\b", re.IGNORECASE)
CONDITION_GROUPS = ("Clear", "Cloudy", "Fog", "Drizzle", "Rain", "Snow", "Thunderstorm")


@pytest.fixture(scope="module")
def dashboard():
    return json.loads(DASHBOARD_PATH.read_text(encoding="utf-8"))


def queries(dashboard) -> list:
    return [target["rawSql"] for panel in dashboard["panels"] for target in panel.get("targets", [])]


def referenced_names(sql: str) -> set:
    bare = STRING_LITERAL.sub(" ", VARIABLE.sub(" ", sql))
    aliases = {alias.lower() for alias in ALIAS.findall(bare)}
    return {name.lower() for name in IDENTIFIER.findall(ALIAS.sub(" ", bare))} - SQL_WORDS - aliases


def test_every_query_names_only_what_the_exporter_writes(dashboard):
    written = {TABLE, *TAG_NAMES, *FIELD_NAMES}
    assert len(queries(dashboard)) == 10
    for sql in queries(dashboard):
        assert referenced_names(sql) <= written, sql


def test_every_query_reads_the_weather_measurement_inside_the_dashboard_time_range(dashboard):
    for sql in queries(dashboard):
        assert f"FROM {TABLE} WHERE $__timeFilter(time)" in sql, sql


def test_variables_offer_the_exported_tag_values(dashboard):
    variables = {variable["name"]: variable["query"].split(",") for variable in dashboard["templating"]["list"]}

    assert variables == {
        "condition_group": list(CONDITION_GROUPS),
        "temperature_band": [*(name for _, name in TEMPERATURE_BANDS), HOTTEST_BAND],
    }


def test_condition_groups_match_gold(dashboard):
    from notebook_loader import load

    gold = load(("nb_gold_star_schema", slice(1, -1)))
    assert {group for _, group in gold["WEATHER_CONDITIONS"].values()} == set(CONDITION_GROUPS)


def test_panels_use_the_published_datasource_and_credit_open_meteo(dashboard):
    datasources = {panel["datasource"]["uid"] for panel in dashboard["panels"] if "datasource" in panel}

    assert datasources == {DATASOURCE_UID}
    assert "Open-Meteo.com" in dashboard["panels"][0]["options"]["content"]


SETTINGS = GrafanaSettings(
    "https://nyc.grafana.net", "grafana-token", "ep-calm-sun-123.us-east-2.aws.neon.tech", "nyc_analytics", "grafana_reader", "reader-password"
)


class FakeResponse:
    def __init__(self, status_code=200, body=None):
        self.status_code, self.body = status_code, body or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self.body


class FakeSession:
    def __init__(self, *responses):
        self.responses, self.calls = list(responses), []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs["json"], kwargs["headers"]))
        return self.responses.pop(0)


def test_missing_datasource_is_created_as_postgres_with_the_reader_login():
    session = FakeSession(FakeResponse(404), FakeResponse(200))

    Grafana(SETTINGS, session).upsert_datasource()

    (get_method, get_url, _, headers), (method, url, body, _) = session.calls
    assert (get_method, get_url) == ("GET", "https://nyc.grafana.net/api/datasources/uid/nyc-postgres")
    assert headers == {"Authorization": "Bearer grafana-token"}
    assert (method, url) == ("POST", "https://nyc.grafana.net/api/datasources")
    assert (body["type"], body["url"], body["user"]) == ("grafana-postgresql-datasource", "ep-calm-sun-123.us-east-2.aws.neon.tech:5432", "grafana_reader")
    assert body["jsonData"]["database"] == "nyc_analytics" and body["jsonData"]["sslmode"] == "require"
    assert body["secureJsonData"] == {"password": "reader-password"}


def test_existing_datasource_is_updated_in_place():
    session = FakeSession(FakeResponse(200), FakeResponse(200))

    Grafana(SETTINGS, session).upsert_datasource()

    assert [(method, url) for method, url, _, _ in session.calls][1] == ("PUT", "https://nyc.grafana.net/api/datasources/uid/nyc-postgres")


def test_datasource_lookup_errors_are_raised():
    with pytest.raises(RuntimeError, match="HTTP 401"):
        Grafana(SETTINGS, FakeSession(FakeResponse(401))).upsert_datasource()


def test_dashboard_is_overwritten_by_uid_and_its_url_returned(dashboard):
    session = FakeSession(FakeResponse(200, {"url": "/d/nyc-weather/nyc-weather"}))

    url = Grafana(SETTINGS, session).publish_dashboard(dashboard)

    [(_, _, body, _)] = session.calls
    assert url == "https://nyc.grafana.net/d/nyc-weather/nyc-weather"
    assert body == dashboard_body(dashboard) and body["overwrite"] and body["dashboard"]["uid"] == "nyc-weather"
    assert datasource_body(SETTINGS)["uid"] == DATASOURCE_UID

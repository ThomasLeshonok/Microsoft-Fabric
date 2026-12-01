import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

import requests
from dotenv import find_dotenv, load_dotenv

DASHBOARD_PATH = Path(__file__).parent / "dashboards" / "nyc_weather.json"
DATASOURCE_UID = "nyc-postgres"
DATASOURCE_NAME = "Neon Postgres nyc_analytics"
POSTGRES_PORT = 5432
POSTGRES_VERSION = 1500
REQUEST_TIMEOUT_SECONDS = 60
NOT_FOUND = 404


class HttpSession(Protocol):
    def request(self, method: str, url: str, **kwargs) -> requests.Response: ...


@dataclass(frozen=True)
class GrafanaSettings:
    url: str
    token: str
    postgres_host: str
    postgres_database: str
    reader_user: str
    reader_password: str

    @classmethod
    def from_environment(cls, environment: Mapping[str, str]) -> "GrafanaSettings":
        return cls(
            url=environment["GRAFANA_URL"].rstrip("/"),
            token=environment["GRAFANA_TOKEN"],
            postgres_host=environment["PG_HOST"],
            postgres_database=environment["PG_DATABASE"],
            reader_user=environment["PG_GRAFANA_USER"],
            reader_password=environment["PG_GRAFANA_PASSWORD"],
        )


def datasource_body(settings: GrafanaSettings) -> dict:
    return {
        "uid": DATASOURCE_UID,
        "name": DATASOURCE_NAME,
        "type": "grafana-postgresql-datasource",
        "access": "proxy",
        "url": f"{settings.postgres_host}:{POSTGRES_PORT}",
        "user": settings.reader_user,
        "jsonData": {"database": settings.postgres_database, "sslmode": "require", "postgresVersion": POSTGRES_VERSION},
        "secureJsonData": {"password": settings.reader_password},
    }


def dashboard_body(dashboard: dict) -> dict:
    return {"dashboard": {**dashboard, "id": None}, "overwrite": True, "message": "Published by external/grafana/publish.py"}


@dataclass(frozen=True)
class Grafana:
    settings: GrafanaSettings
    session: HttpSession

    def _call(self, method: str, path: str, body: dict | None = None) -> requests.Response:
        headers = {"Authorization": f"Bearer {self.settings.token}"}
        url = f"{self.settings.url}{path}"
        return self.session.request(method, url, headers=headers, json=body, timeout=REQUEST_TIMEOUT_SECONDS)

    def upsert_datasource(self) -> None:
        existing = self._call("GET", f"/api/datasources/uid/{DATASOURCE_UID}")
        if existing.status_code == NOT_FOUND:
            response = self._call("POST", "/api/datasources", datasource_body(self.settings))
        else:
            existing.raise_for_status()
            response = self._call("PUT", f"/api/datasources/uid/{DATASOURCE_UID}", datasource_body(self.settings))
        response.raise_for_status()

    def publish_dashboard(self, dashboard: dict) -> str:
        response = self._call("POST", "/api/dashboards/db", dashboard_body(dashboard))
        response.raise_for_status()
        return f"{self.settings.url}{response.json()['url']}"


def main() -> None:
    load_dotenv(find_dotenv(usecwd=True))
    grafana = Grafana(GrafanaSettings.from_environment(os.environ), requests.Session())
    grafana.upsert_datasource()
    print(grafana.publish_dashboard(json.loads(DASHBOARD_PATH.read_text(encoding="utf-8"))))


if __name__ == "__main__":
    main()

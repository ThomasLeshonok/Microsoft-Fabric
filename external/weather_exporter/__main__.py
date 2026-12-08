import argparse
import json
import logging
import os
import time
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta

from dotenv import find_dotenv, load_dotenv
from fabric_client.auth import credential
from fabric_client.warehouse import Warehouse

from weather_exporter.export import run_once
from weather_exporter.postgres import PostgresStore, connect

LOGGER = logging.getLogger("weather_exporter")


@dataclass(frozen=True)
class Settings:
    warehouse_endpoint: str
    postgres: dict
    interval: timedelta
    overlap: timedelta

    @classmethod
    def from_environment(cls, environment: Mapping[str, str]) -> "Settings":
        return cls(
            warehouse_endpoint=environment["WH_GOLD_SQL_ENDPOINT"],
            postgres={
                "host": environment["PG_HOST"],
                "database": environment["PG_DATABASE"],
                "user": environment["PG_USER"],
                "password": environment["PG_PASSWORD"],
            },
            interval=timedelta(minutes=int(environment.get("EXPORT_INTERVAL_MINUTES", "60"))),
            overlap=timedelta(hours=int(environment.get("EXPORT_OVERLAP_HOURS", "72"))),
        )


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Export enriched gold weather hours to Postgres.")
    parser.add_argument("--once", action="store_true", help="run one export and exit instead of looping")
    return parser.parse_args()


def export(warehouse: Warehouse, settings: Settings) -> None:
    with connect(settings.postgres) as connection:
        store = PostgresStore(connection)
        store.create_table()
        summary = run_once(warehouse, store, settings.overlap, datetime.now(UTC))
    print(json.dumps(asdict(summary)), flush=True)


def main() -> None:
    logging.basicConfig(level=logging.WARNING)
    load_dotenv(find_dotenv(usecwd=True))
    arguments = parse_arguments()
    settings = Settings.from_environment(os.environ)
    warehouse = Warehouse(settings.warehouse_endpoint, credential(os.environ))
    if arguments.once:
        export(warehouse, settings)
        return
    while True:
        try:
            export(warehouse, settings)
        except Exception:
            LOGGER.exception("Weather export failed, retrying in %s", settings.interval)
        time.sleep(settings.interval.total_seconds())


if __name__ == "__main__":
    main()

import argparse
import json
import os
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime

import requests
from dotenv import find_dotenv, load_dotenv
from fabric_client.auth import credential
from fabric_client.warehouse import Warehouse

from snapshot_exporter.dropbox_folder import DropboxApp, DropboxFolder, access_token
from snapshot_exporter.export import resolve_period, run_once


@dataclass(frozen=True)
class Settings:
    warehouse_endpoint: str
    dropbox_app: DropboxApp
    dropbox_refresh_token: str

    @classmethod
    def from_environment(cls, environment: Mapping[str, str]) -> "Settings":
        return cls(
            warehouse_endpoint=environment["WH_GOLD_SQL_ENDPOINT"],
            dropbox_app=DropboxApp(environment["DROPBOX_APP_KEY"], environment["DROPBOX_APP_SECRET"]),
            dropbox_refresh_token=environment["DROPBOX_REFRESH_TOKEN"],
        )


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Upload a daily insights JSON snapshot of wh_gold to Dropbox.")
    parser.add_argument("--start", type=date.fromisoformat, help="first day, YYYY-MM-DD")
    parser.add_argument("--end", type=date.fromisoformat, help="last day, YYYY-MM-DD")
    return parser.parse_args()


def main() -> None:
    load_dotenv(find_dotenv(usecwd=True))
    arguments = parse_arguments()
    settings = Settings.from_environment(os.environ)
    warehouse = Warehouse(settings.warehouse_endpoint, credential(os.environ))
    session = requests.Session()
    store = DropboxFolder(access_token(session, settings.dropbox_app, settings.dropbox_refresh_token), session)
    period = resolve_period(warehouse, arguments.start, arguments.end)
    summary = run_once(warehouse, store, period, datetime.now(UTC))
    print(json.dumps(asdict(summary)), flush=True)


if __name__ == "__main__":
    main()

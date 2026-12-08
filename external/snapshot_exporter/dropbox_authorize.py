import os
from urllib.parse import urlencode

import requests
from dotenv import find_dotenv, load_dotenv

from snapshot_exporter.dropbox_folder import (
    REQUEST_TIMEOUT_SECONDS,
    TOKEN_URL,
    DropboxApp,
)

AUTHORIZE_URL = "https://www.dropbox.com/oauth2/authorize"


def authorize_url(app_key: str) -> str:
    query = {"client_id": app_key, "response_type": "code", "token_access_type": "offline"}
    return f"{AUTHORIZE_URL}?{urlencode(query)}"


def refresh_token(session: requests.Session, app: DropboxApp, code: str) -> str:
    response = session.post(
        TOKEN_URL,
        data={"grant_type": "authorization_code", "code": code},
        auth=(app.app_key, app.app_secret),
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    return response.json()["refresh_token"]


def main() -> None:
    load_dotenv(find_dotenv(usecwd=True))
    app = DropboxApp(os.environ["DROPBOX_APP_KEY"], os.environ["DROPBOX_APP_SECRET"])
    print(f"Open this URL, allow the app and copy the code:\n{authorize_url(app.app_key)}")
    code = input("Code: ").strip()
    print(f"DROPBOX_REFRESH_TOKEN={refresh_token(requests.Session(), app, code)}")


if __name__ == "__main__":
    main()

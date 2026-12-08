import json
from dataclasses import dataclass

import requests

TOKEN_URL = "https://api.dropboxapi.com/oauth2/token"
METADATA_URL = "https://api.dropboxapi.com/2/files/get_metadata"
UPLOAD_URL = "https://content.dropboxapi.com/2/files/upload"
EXPORT_FOLDER = "/nyc-exports"
REQUEST_TIMEOUT_SECONDS = 60
CONFLICT = 409
NOT_FOUND_ERROR = "path/not_found/"


@dataclass(frozen=True)
class DropboxApp:
    app_key: str
    app_secret: str


def access_token(session: requests.Session, app: DropboxApp, refresh_token: str) -> str:
    response = session.post(
        TOKEN_URL,
        data={"grant_type": "refresh_token", "refresh_token": refresh_token},
        auth=(app.app_key, app.app_secret),
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    response.raise_for_status()
    return response.json()["access_token"]


def is_not_found(response: requests.Response) -> bool:
    return response.status_code == CONFLICT and response.json().get("error_summary", "").startswith(NOT_FOUND_ERROR)


@dataclass(frozen=True)
class DropboxFolder:
    token: str
    session: requests.Session
    folder: str = EXPORT_FOLDER

    def _path(self, name: str) -> str:
        return f"{self.folder}/{name}"

    def _authorization(self) -> dict:
        return {"Authorization": f"Bearer {self.token}"}

    def exists(self, name: str) -> bool:
        response = self.session.post(
            METADATA_URL,
            json={"path": self._path(name)},
            headers=self._authorization(),
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        if is_not_found(response):
            return False
        response.raise_for_status()
        return True

    def upload(self, name: str, content: bytes) -> str:
        upload_argument = {"path": self._path(name), "mode": "add", "autorename": False}
        headers = {
            **self._authorization(),
            "Content-Type": "application/octet-stream",
            "Dropbox-API-Arg": json.dumps(upload_argument),
        }
        response = self.session.post(UPLOAD_URL, data=content, headers=headers, timeout=REQUEST_TIMEOUT_SECONDS)
        response.raise_for_status()
        return response.json()["path_display"]

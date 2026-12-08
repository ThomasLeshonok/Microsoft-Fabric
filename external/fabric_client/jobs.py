import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Protocol

from azure.core.credentials import TokenCredential

FABRIC_API = "https://api.fabric.microsoft.com/v1"
FABRIC_SCOPE = "https://api.fabric.microsoft.com/.default"
JOB_DONE_STATUSES = {"Completed", "Failed", "Cancelled", "Deduped"}
REQUEST_TIMEOUT_SECONDS = 60
PARAMETER_TYPES = {bool: "bool", int: "int", float: "float", str: "string"}


class HttpResponse(Protocol):
    headers: dict

    def raise_for_status(self) -> None: ...

    def json(self) -> dict: ...


class HttpSession(Protocol):
    def post(self, url: str, **kwargs) -> HttpResponse: ...

    def get(self, url: str, **kwargs) -> HttpResponse: ...


@dataclass(frozen=True)
class JobResult:
    status: str
    failure_reason: str | None = None

    @property
    def is_completed(self) -> bool:
        return self.status == "Completed"


def notebook_parameters(parameters: dict) -> dict:
    unsupported = {name: type(value).__name__ for name, value in parameters.items() if type(value) not in PARAMETER_TYPES}
    if unsupported:
        raise TypeError(f"Notebook parameters must be bool, int, float or str: {unsupported}")
    return {name: {"value": value, "type": PARAMETER_TYPES[type(value)]} for name, value in parameters.items()}


def job_result(status: dict) -> JobResult:
    failure = status.get("failureReason") or {}
    return JobResult(status["status"], failure.get("message"))


@dataclass(frozen=True)
class FabricJobs:
    workspace_id: str
    credential: TokenCredential
    session: HttpSession
    poll_seconds: float = 10
    sleep: Callable[[float], None] = field(default=time.sleep, repr=False)

    def _headers(self) -> dict:
        return {"Authorization": f"Bearer {self.credential.get_token(FABRIC_SCOPE).token}"}

    def _job_status(self, location: str) -> dict:
        response = self.session.get(location, headers=self._headers(), timeout=REQUEST_TIMEOUT_SECONDS)
        response.raise_for_status()
        return response.json()

    def _job_instances_url(self, item_id: str) -> str:
        return f"{FABRIC_API}/workspaces/{self.workspace_id}/items/{item_id}/jobs/instances"

    def start_notebook(self, item_id: str, parameters: dict) -> str:
        body = {"executionData": {"parameters": notebook_parameters(parameters)}}
        url = f"{self._job_instances_url(item_id)}?jobType=RunNotebook"
        started = self.session.post(url, headers=self._headers(), json=body, timeout=REQUEST_TIMEOUT_SECONDS)
        started.raise_for_status()
        return started.headers["Location"]

    def run_notebook(self, item_id: str, parameters: dict) -> JobResult:
        location = self.start_notebook(item_id, parameters)
        status = {}
        while status.get("status") not in JOB_DONE_STATUSES:
            self.sleep(self.poll_seconds)
            status = self._job_status(location)
        return job_result(status)

    def job_instances(self, item_id: str) -> list:
        response = self.session.get(self._job_instances_url(item_id), headers=self._headers(), timeout=REQUEST_TIMEOUT_SECONDS)
        response.raise_for_status()
        return response.json().get("value", [])

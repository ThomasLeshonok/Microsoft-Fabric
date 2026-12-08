import struct
from types import SimpleNamespace

import pytest
from azure.identity import (
    AzureCliCredential,
    ClientSecretCredential,
    ManagedIdentityCredential,
)
from fabric_client.auth import credential
from fabric_client.jobs import FabricJobs, notebook_parameters
from fabric_client.onelake import lakehouse_file_path
from fabric_client.warehouse import access_token_struct, connection_string

WORKSPACE_ID = "ws-1"
NOTEBOOK_ID = "nb-1"
JOB_LOCATION = "https://api.fabric.microsoft.com/v1/workspaces/ws-1/items/nb-1/jobs/instances/job-1"


class FakeCredential:
    def get_token(self, *scopes):
        return SimpleNamespace(token="token")


class FakeResponse:
    def __init__(self, body=None, headers=None, status_code=200):
        self.body, self.headers, self.status_code = body or {}, headers or {}, status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self.body


class FakeSession:
    def __init__(self, *statuses, start_status=202):
        self.statuses = list(statuses)
        self.start_status = start_status
        self.posts, self.gets = [], []

    def post(self, url, **kwargs):
        self.posts.append((url, kwargs["json"]))
        return FakeResponse(headers={"Location": JOB_LOCATION}, status_code=self.start_status)

    def get(self, url, **kwargs):
        self.gets.append(url)
        return FakeResponse(self.statuses.pop(0))


def jobs(session, sleeps=None):
    return FabricJobs(WORKSPACE_ID, FakeCredential(), session, poll_seconds=5, sleep=(sleeps if sleeps is not None else []).append)


def test_run_notebook_polls_job_location_until_done():
    session = FakeSession({"status": "NotStarted"}, {"status": "InProgress"}, {"status": "Completed"})
    sleeps = []

    result = jobs(session, sleeps).run_notebook(NOTEBOOK_ID, {"suites": "weather", "taxi_months": 1})

    [(url, body)] = session.posts
    assert url == "https://api.fabric.microsoft.com/v1/workspaces/ws-1/items/nb-1/jobs/instances?jobType=RunNotebook"
    assert body == {
        "executionData": {
            "parameters": {"suites": {"value": "weather", "type": "string"}, "taxi_months": {"value": 1, "type": "int"}}
        }
    }
    assert session.gets == [JOB_LOCATION] * 3
    assert sleeps == [5, 5, 5]
    assert result.is_completed and result.failure_reason is None


def test_failed_job_returns_its_failure_reason():
    session = FakeSession({"status": "Failed", "failureReason": {"errorCode": "JobFailed", "message": "Notebook raised"}})

    result = jobs(session).run_notebook(NOTEBOOK_ID, {})

    assert (result.status, result.failure_reason, result.is_completed) == ("Failed", "Notebook raised", False)


def test_rejected_job_start_raises():
    with pytest.raises(RuntimeError, match="HTTP 403"):
        jobs(FakeSession(start_status=403)).run_notebook(NOTEBOOK_ID, {})


def test_notebook_parameters_type_booleans_before_integers_and_reject_others():
    assert notebook_parameters({"is_full": True, "ratio": 0.5}) == {
        "is_full": {"value": True, "type": "bool"},
        "ratio": {"value": 0.5, "type": "float"},
    }
    with pytest.raises(TypeError, match="months"):
        notebook_parameters({"months": ["2026-10"]})


def test_access_token_struct_prefixes_utf16_token_with_its_byte_length():
    packed = access_token_struct("abc")

    assert struct.unpack("<I", packed[:4]) == (6,)
    assert packed[4:].decode("utf-16-le") == "abc"


def test_connection_string_targets_the_gold_endpoint_with_encryption():
    assert connection_string("x.datawarehouse.fabric.microsoft.com", "wh_gold") == (
        "Driver={ODBC Driver 18 for SQL Server};Server=x.datawarehouse.fabric.microsoft.com,1433;Database=wh_gold;"
        "Encrypt=yes;TrustServerCertificate=no;ConnectRetryCount=3;ConnectRetryInterval=10"
    )


def test_credential_uses_service_principal_only_when_fully_configured():
    service_principal = {"AZURE_TENANT_ID": "t", "AZURE_CLIENT_ID": "c", "AZURE_CLIENT_SECRET": "s"}

    assert isinstance(credential(service_principal), ClientSecretCredential)
    assert isinstance(credential({**service_principal, "AZURE_CLIENT_SECRET": ""}), AzureCliCredential)


def test_lakehouse_file_path_is_relative_to_the_lakehouse_item_id():
    assert lakehouse_file_path("lakehouse-id", "/Files/data_quality/run/summary.json") == "lakehouse-id/Files/data_quality/run/summary.json"


def test_start_notebook_returns_the_job_location_without_waiting():
    session = FakeSession()
    sleeps = []

    location = jobs(session, sleeps).start_notebook(NOTEBOOK_ID, {"suites": "fx"})

    assert location == JOB_LOCATION
    assert (session.gets, sleeps) == ([], [])


def test_job_instances_lists_the_item_jobs():
    session = FakeSession({"value": [{"status": "InProgress"}]})

    assert jobs(session).job_instances(NOTEBOOK_ID) == [{"status": "InProgress"}]
    assert session.gets == ["https://api.fabric.microsoft.com/v1/workspaces/ws-1/items/nb-1/jobs/instances"]


def test_credential_uses_managed_identity_inside_azure():
    assert isinstance(credential({"IDENTITY_ENDPOINT": "http://localhost:8081/msi/token"}), ManagedIdentityCredential)

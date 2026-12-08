from dataclasses import dataclass

from azure.core.credentials import TokenCredential
from fabric_client.onelake import list_folders, read_file

RESULTS_FOLDER = "Files/data_quality"
MESSAGE_FILE = "message.txt"
REPORT_FILE = "report.html"


@dataclass(frozen=True)
class OneLakeResults:
    credential: TokenCredential
    workspace_id: str
    lakehouse_id: str

    def latest_run_id(self) -> str | None:
        return max(list_folders(self.credential, self.workspace_id, self.lakehouse_id, RESULTS_FOLDER), default=None)

    def read(self, run_id: str, name: str) -> bytes:
        return read_file(self.credential, self.workspace_id, self.lakehouse_id, f"{RESULTS_FOLDER}/{run_id}/{name}")

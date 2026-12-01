from azure.core.credentials import TokenCredential
from azure.storage.filedatalake import DataLakeServiceClient

ONELAKE_URL = "https://onelake.dfs.fabric.microsoft.com"


def lakehouse_file_path(lakehouse: str, path: str) -> str:
    return f"{lakehouse}.Lakehouse/{path.lstrip('/')}"


def read_file(credential: TokenCredential, workspace_id: str, lakehouse: str, path: str) -> bytes:
    workspace = DataLakeServiceClient(ONELAKE_URL, credential=credential).get_file_system_client(workspace_id)
    return workspace.get_file_client(lakehouse_file_path(lakehouse, path)).download_file().readall()

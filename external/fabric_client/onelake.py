from azure.core.credentials import TokenCredential
from azure.core.exceptions import ResourceNotFoundError
from azure.storage.filedatalake import DataLakeServiceClient, FileSystemClient

ONELAKE_URL = "https://onelake.dfs.fabric.microsoft.com"


def lakehouse_file_path(lakehouse_id: str, path: str) -> str:
    return f"{lakehouse_id}/{path.strip('/')}"


def _workspace(credential: TokenCredential, workspace_id: str) -> FileSystemClient:
    return DataLakeServiceClient(ONELAKE_URL, credential=credential).get_file_system_client(workspace_id)


def read_file(credential: TokenCredential, workspace_id: str, lakehouse_id: str, path: str) -> bytes:
    workspace = _workspace(credential, workspace_id)
    return workspace.get_file_client(lakehouse_file_path(lakehouse_id, path)).download_file().readall()


def list_folders(credential: TokenCredential, workspace_id: str, lakehouse_id: str, path: str) -> list:
    folder = lakehouse_file_path(lakehouse_id, path)
    try:
        paths = _workspace(credential, workspace_id).get_paths(path=folder, recursive=False)
        return [entry.name.rsplit("/", 1)[-1] for entry in paths if entry.is_directory]
    except ResourceNotFoundError:
        return []

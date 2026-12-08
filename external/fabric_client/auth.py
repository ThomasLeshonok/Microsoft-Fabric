from collections.abc import Mapping

from azure.core.credentials import TokenCredential
from azure.identity import (
    AzureCliCredential,
    ClientSecretCredential,
    ManagedIdentityCredential,
)

SERVICE_PRINCIPAL_VARIABLES = ("AZURE_TENANT_ID", "AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET")
MANAGED_IDENTITY_VARIABLE = "IDENTITY_ENDPOINT"


def has_service_principal(environment: Mapping[str, str]) -> bool:
    return all(environment.get(name) for name in SERVICE_PRINCIPAL_VARIABLES)


def credential(environment: Mapping[str, str]) -> TokenCredential:
    if has_service_principal(environment):
        tenant_id, client_id, client_secret = (environment[name] for name in SERVICE_PRINCIPAL_VARIABLES)
        return ClientSecretCredential(tenant_id, client_id, client_secret)
    if environment.get(MANAGED_IDENTITY_VARIABLE):
        return ManagedIdentityCredential()
    return AzureCliCredential(tenant_id=environment.get("AZURE_TENANT_ID") or None)

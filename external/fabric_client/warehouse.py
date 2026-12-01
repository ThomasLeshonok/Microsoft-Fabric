import struct
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass

import pyodbc
from azure.core.credentials import TokenCredential

DATABASE_SCOPE = "https://database.windows.net/.default"
ODBC_DRIVER = "ODBC Driver 18 for SQL Server"
SQL_COPT_SS_ACCESS_TOKEN = 1256
GOLD_WAREHOUSE = "wh_gold"
LOGIN_TIMEOUT_SECONDS = 60
CONNECT_RETRY_COUNT = 3
CONNECT_RETRY_INTERVAL_SECONDS = 10


def access_token_struct(token: str) -> bytes:
    encoded = token.encode("utf-16-le")
    return struct.pack(f"<I{len(encoded)}s", len(encoded), encoded)


def connection_string(endpoint: str, database: str) -> str:
    return (
        f"Driver={{{ODBC_DRIVER}}};Server={endpoint},1433;Database={database};Encrypt=yes;TrustServerCertificate=no;"
        f"ConnectRetryCount={CONNECT_RETRY_COUNT};ConnectRetryInterval={CONNECT_RETRY_INTERVAL_SECONDS}"
    )


@dataclass(frozen=True)
class Warehouse:
    endpoint: str
    credential: TokenCredential
    database: str = GOLD_WAREHOUSE

    def query(self, sql: str, params: Sequence = ()) -> list[dict]:
        token = access_token_struct(self.credential.get_token(DATABASE_SCOPE).token)
        connection = pyodbc.connect(
            connection_string(self.endpoint, self.database),
            attrs_before={SQL_COPT_SS_ACCESS_TOKEN: token},
            timeout=LOGIN_TIMEOUT_SECONDS,
        )
        with closing(connection), closing(connection.execute(sql, *params)) as cursor:
            columns = [description[0] for description in cursor.description]
            return [dict(zip(columns, row)) for row in cursor.fetchall()]

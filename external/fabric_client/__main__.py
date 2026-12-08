import json
import os

from dotenv import find_dotenv, load_dotenv

from fabric_client.auth import credential
from fabric_client.warehouse import Warehouse

ROW_COUNT_QUERY = "SELECT COUNT(*) AS row_count FROM dbo.DimDate"


def main() -> None:
    load_dotenv(find_dotenv(usecwd=True))
    warehouse = Warehouse(os.environ["WH_GOLD_SQL_ENDPOINT"], credential(os.environ))
    [row] = warehouse.query(ROW_COUNT_QUERY)
    print(json.dumps({"table": "dbo.DimDate", **row}))


if __name__ == "__main__":
    main()

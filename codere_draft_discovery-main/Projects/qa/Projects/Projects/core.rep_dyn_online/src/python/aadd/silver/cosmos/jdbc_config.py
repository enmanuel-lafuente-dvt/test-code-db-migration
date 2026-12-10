from typing import Dict

def get_synapse_jdbc_options(
    dbutils,
    scope: str = "dbx-core-sc",
    conn_key: str = "sql-serverless-connectionString-wallet",
) -> Dict[str, str]:
    return {
        "url": dbutils.secrets.get(scope=scope, key=conn_key),
        "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    }

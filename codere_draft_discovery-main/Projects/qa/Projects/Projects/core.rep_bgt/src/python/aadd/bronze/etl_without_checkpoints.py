# Databricks notebook source
from pyspark.sql import DataFrame
import pyspark.sql.functions as F

from dbx_library import init_framework
from dbx_library.context import ctx_context, Context
from dbx_library.readers import read_jdbc
from dbx_library.writers import upsert_to_table, overwrite_table, overwrite_where_table
from dbx_library.catalog import ensure_table
from dbx_library.logging import get_logger
from dbx_library.utils import get_spark

# COMMAND ----------

init_framework()
logger = get_logger()
spark = get_spark()

# COMMAND ----------

from dbx_library.readers import read_jdbc
from pyspark.dbutils import DBUtils

dbutils = DBUtils(spark)

def get_param_connection_string_secret_scope() -> str:
    try:
        return dbutils.widgets.get("connection_string_secret_scope")
    except Exception as e:
        raise RuntimeError("Required `connection_string_secret_scope` parameter not provided")

def get_param_connection_string_secret_key() -> str:
    try:
        return dbutils.widgets.get("connection_string_secret_key")
    except Exception as e:
        raise RuntimeError("Required `connection_string_secret_key` parameter not provided")

def get_param_pushdown_query() -> str | None:
    try:
        return dbutils.widgets.get("pushdown_query")
    except Exception as e:
        return None

def get_param_qualified_table() -> str | None:
    try:
        return dbutils.widgets.get("qualified_table")
    except Exception as e:
        return None

pushdown_query = get_param_pushdown_query()
qualified_table = get_param_qualified_table()

CONNECTION_STRING = dbutils.secrets.get(
    scope=get_param_connection_string_secret_scope(),
    key= get_param_connection_string_secret_key()
)


# COMMAND ----------

def transform_and_ensure_table(df: DataFrame) -> DataFrame:
    df = df.withColumn("process_date", F.current_timestamp())
    ensure_table(
        spark=spark,
        catalog_name=context.target_catalog_name,
        schema_name=context.task.target_schema_name,
        table_name=context.task.target_table_name,
        schema=df.schema,
    )
    return df

# COMMAND ----------

context: Context = ctx_context.get()
match context.task.write_mode:
    case "incremental":
        df = read_jdbc(
            spark=spark,
            url=CONNECTION_STRING,
            qualified_table=qualified_table,
            pushdown_query=pushdown_query,
        )
        df = transform_and_ensure_table(df)
        upsert_to_table(
            spark=spark,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            df=df,
            primary_keys=context.task.primary_keys,
        )
    case "full":
        df = read_jdbc(
            spark=spark,
            url=CONNECTION_STRING,
            qualified_table=qualified_table,
            pushdown_query=pushdown_query,
        )
        df = transform_and_ensure_table(df)
        overwrite_table(
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            df=df,
        )
    case "reprocess":
        if (context.task.reprocess_condition is None):
            raise RuntimeError("Reprocess condition cannot be none for this incremental write mode implementation")
        df = read_jdbc(
            spark=spark,
            url=CONNECTION_STRING,
            qualified_table=qualified_table,
            pushdown_query=pushdown_query,
        )
        df = transform_and_ensure_table(df)
        overwrite_where_table(
            spark=spark,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            delete_condition=context.task.reprocess_condition,
        )
    case _:
        raise ValueError("Unsupported `write_mode`")

# Databricks notebook source
from pyspark.sql import DataFrame
import pyspark.sql.functions as F

from dbx_library import init_framework
from dbx_library.context import ctx_context, Context
from dbx_library.checkpoints import Checkpoint, read_checkpoint, upsert_checkpoint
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
    key=get_param_connection_string_secret_key()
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

def build_checkpoint_pushdown(qualified_table: str, checkpoint: Checkpoint) -> str:
    """Builds a pushdown_query filtering records beyond the checkpoint value."""
    return f"(SELECT * FROM {qualified_table} WHERE {checkpoint.checkpoint_key} > '{checkpoint.checkpoint_value}') AS _chk"

# COMMAND ----------

context: Context = ctx_context.get()
match context.task.write_mode:
    case "incremental":
        if (context.task.checkpoint_key is None) or (context.task.checkpoint_type is None):
            raise RuntimeError("`checkpoint_key` and `checkpoint_type` are required for this incremental write mode implementation")
        checkpoint: Checkpoint | None = read_checkpoint(
            spark=spark,
            checkpoint_catalog_name=context.checkpoint_catalog_name,
            checkpoint_schema_name=context.checkpoint_schema_name,
            checkpoint_table_name=context.checkpoint_table_name,
            target_catalog_name=context.target_catalog_name,
            target_schema_name=context.task.target_schema_name,
            target_table_name=context.task.target_table_name,
        )
        if checkpoint is not None and qualified_table is not None:
            incremental_pushdown = build_checkpoint_pushdown(qualified_table, checkpoint)
            df = read_jdbc(
                spark=spark,
                url=CONNECTION_STRING,
                pushdown_query=incremental_pushdown,
            )
        else:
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
            raise RuntimeError("Reprocess condition cannot be none for this write mode implementation")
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

# COMMAND ----------

# Upsert checkpoint after write
if context.task.write_mode in ("incremental", "reprocess"):
    max_checkpoint_value = df.select(F.max(context.task.checkpoint_key)).first()[0]
    if max_checkpoint_value is not None:
        new_checkpoint = Checkpoint(
            target_catalog_name=context.target_catalog_name,
            target_schema_name=context.task.target_schema_name,
            target_table_name=context.task.target_table_name,
            checkpoint_key=context.task.checkpoint_key,
            checkpoint_value=str(max_checkpoint_value),
            checkpoint_type=context.task.checkpoint_type,
        )
        upsert_checkpoint(
            spark=spark,
            checkpoint_catalog_name=context.checkpoint_catalog_name,
            checkpoint_schema_name=context.checkpoint_schema_name,
            checkpoint_table_name=context.checkpoint_table_name,
            checkpoint=new_checkpoint,
        )
        logger.info(f"Checkpoint updated: {context.task.checkpoint_key} = {max_checkpoint_value}")
    else:
        logger.info("No new data found, checkpoint not updated")

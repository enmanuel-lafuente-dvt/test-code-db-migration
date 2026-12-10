# Databricks notebook source
import pyspark.sql.functions as F  # type:ignore
from pyspark.sql import DataFrame, Window  # type:ignore

from dbx_library import init_framework  # type:ignore
from dbx_library.context import ctx_context, Context  # type:ignore
from dbx_library.checkpoints import Checkpoint, read_checkpoint, upsert_checkpoint  # type:ignore
from dbx_library.writers import upsert_to_table, overwrite_table, overwrite_where_table, overwrite_table_schema  # type:ignore
from dbx_library.catalog import ensure_table  # type:ignore
from dbx_library.logging import get_logger  # type:ignore
from dbx_library.utils import get_spark  # type:ignore

# COMMAND ----------

spark = get_spark()
init_framework()
logger = get_logger()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write strategy
# MAGIC - `incremental`: leverages the checkpoint
# MAGIC - `full`: a complete overwrite
# MAGIC - `reprocess`: a partial overwrite

# COMMAND ----------

from datetime import date, datetime
from typing import Any

def is_newer_checkpoint(new_val: Any, current_val_str: str | None, ctype: str) -> bool:
    if current_val_str is None:
        return True
    if new_val is None:
        return False

    if ctype == "id":
        return int(new_val) > int(current_val_str)
    elif ctype == "date":
        return date.fromisoformat(str(new_val)) > date.fromisoformat(current_val_str)
    elif ctype == "timestamp":
        new_ts = str(new_val).replace("Z", "+00:00")
        curr_ts = current_val_str.replace("Z", "+00:00")
        return datetime.fromisoformat(new_ts) > datetime.fromisoformat(curr_ts)
    else:
        return str(new_val) > current_val_str

# COMMAND ----------

def process_and_ensure_table(df: DataFrame, primary_keys: list[str]) -> DataFrame:
    """Dedup dataframe, adds an ingestion timestamp column, and ensure table exists."""
    if context.task.checkpoint_key is not None:
        df = df.repartition(*primary_keys)
        window = Window.partitionBy(*primary_keys).orderBy(F.col(context.task.checkpoint_key).desc())
        df = (
            df.withColumn("rn", F.row_number().over(window))
            .filter(F.col("rn") == 1)
            .drop("rn")
        )
    else:
        df = df.dropDuplicates(primary_keys)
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

def insert_or_update_checkpoint(df, current_checkpoint: Checkpoint | None):
    if context.task.checkpoint_key is None:
        return
    max_checkpoint_value = df.select(F.max(context.task.checkpoint_key)).first()[0]
    if max_checkpoint_value is not None and is_newer_checkpoint(
            max_checkpoint_value,
            current_checkpoint.checkpoint_value if current_checkpoint else None,
            context.task.checkpoint_type,
        ):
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


# COMMAND ----------

context: Context = ctx_context.get()

match context.task.write_mode:
    case "incremental":
        if (context.task.checkpoint_key is None) or (context.task.checkpoint_type is None):
            raise RuntimeError("`checkpoint_key` and `checkpoint_type` are required")
        checkpoint: Checkpoint | None = read_checkpoint(
            spark=spark,
            checkpoint_catalog_name=context.checkpoint_catalog_name,
            checkpoint_schema_name=context.checkpoint_schema_name,
            checkpoint_table_name=context.checkpoint_table_name,
            target_catalog_name=context.target_catalog_name,
            target_schema_name=context.task.target_schema_name,
            target_table_name=context.task.target_table_name,
        )
        df = context.task.source.read(spark=spark, checkpoint=checkpoint)
        df = process_and_ensure_table(df=df, primary_keys=context.task.primary_keys)
        upsert_to_table(
            spark=spark,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            df=df,
            primary_keys=context.task.primary_keys,
        )
        insert_or_update_checkpoint(df, current_checkpoint=checkpoint)
    case "full":
        df = context.task.source.read(spark=spark)
        df = process_and_ensure_table(df=df, primary_keys=context.task.primary_keys)
        overwrite_table(
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            df=df,
            writer_options={"mergeSchema": "true"},
        )
        insert_or_update_checkpoint(df, current_checkpoint=None)
    case "reprocess":
        df = context.task.source.read(spark=spark)
        df = df.filter(context.task.reprocess_condition)
        df = process_and_ensure_table(df=df, primary_keys=context.task.primary_keys)
        overwrite_where_table(
            spark=spark,
            df=df,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            delete_condition=context.task.reprocess_condition,
        )
        checkpoint: Checkpoint | None = read_checkpoint(
            spark=spark,
            checkpoint_catalog_name=context.checkpoint_catalog_name,
            checkpoint_schema_name=context.checkpoint_schema_name,
            checkpoint_table_name=context.checkpoint_table_name,
            target_catalog_name=context.target_catalog_name,
            target_schema_name=context.task.target_schema_name,
            target_table_name=context.task.target_table_name,
        )
        insert_or_update_checkpoint(df, current_checkpoint=checkpoint)
    case "full_overwriteSchema":
        df = context.task.source.read(spark=spark)
        df = process_and_ensure_table(df=df, primary_keys=context.task.primary_keys)
        overwrite_table_schema(
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            df=df,
        )
        insert_or_update_checkpoint(df, current_checkpoint=None)
    case _:
        raise ValueError("Unsupported `write_mode`")


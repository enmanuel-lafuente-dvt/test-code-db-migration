# Databricks notebook source
# MAGIC %md
# MAGIC # Introduction
# MAGIC DO NOT ABUSE THIS NOTEBOOK -> Clone and edit to match your needs.

# COMMAND ----------

"""
Use this create the workflow for:
    - dimeventsleaguesportslocations.py
    - dimgameresults.py
    - facttradereportdata.py
Code is literally the same except for table names, primary keys, and the id column which is not used
"""

# COMMAND ----------
from datetime import datetime

from pyspark.dbutils import DBUtils  # type:ignore
from pyspark.sql import DataFrame, SparkSession  # type:ignore
import pyspark.sql.functions as F  # type:ignore

from dbx_library import init_framework  # type:ignore
from dbx_library.context import ctx_context, Context  # type:ignore
from dbx_library.checkpoints import Checkpoint, read_checkpoint, upsert_checkpoint  # type:ignore
from dbx_library.writers import upsert_to_table  # type:ignore
from dbx_library.catalog import ensure_table  # type:ignore
from dbx_library.logging import get_logger  # type:ignore
from dbx_library.utils import get_spark  # type:ignore

# COMMAND ----------

init_framework()
logger = get_logger()
spark = get_spark()
dbutils = DBUtils(spark)

CONNECTION_STRING_KEY = "sql-connectionString-bgt-viena-codere"
CONNECTION_STRING = dbutils.secrets.get(scope="dbx-core-sc", key=CONNECTION_STRING_KEY)
QUERY = "SELECT * FROM #ResultSet"
SP = "CODERE.sp_GetCubeData_V7"
DATABASE = "OLAP_P_CONSOLIDATED_CODERE"

# COMMAND ----------

def validate_date(date_string) -> str:
    try:
        d = datetime.strptime(date_string, "%Y-%m-%d")
        return d.strftime("%Y-%m-%d")
    except Exception as e:
        raise ValueError("Provided date parameter does not match required format '%Y-%m-%d'") from e

# COMMAND ----------

context: Context = ctx_context.get()

# COMMAND ----------

def read(spark: SparkSession, url: str, query: str, prepare_query: str) -> DataFrame:
    return (
        spark.read
        .format("jdbc")
        .option("url", url)
        .option("prepareQuery", prepare_query)
        .option("query", query)
        .option("numPartitions", 1)
        .load()  
    )

# COMMAND ----------

def transform_and_ensure_table(df: DataFrame) -> DataFrame:
    for col_name in df.columns:
        df = df.withColumnRenamed(col_name, col_name.lower())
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
    raw_max_checkpoint_value = str(df.select(F.max(context.task.checkpoint_key)).first()[0])
    try:
        max_checkpoint_value = datetime.fromisoformat(raw_max_checkpoint_value).strftime("%Y-%m-%d %H:%M:%S")
    except Exception as e:
        raise ValueError("Expected iso format timestamp string type in checkpoint.") from e
    if max_checkpoint_value is not None and (current_checkpoint is None or current_checkpoint.checkpoint_value < max_checkpoint_value):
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

        if checkpoint and checkpoint.checkpoint_value is not None:
            ETL_LASTCHANGE = checkpoint.checkpoint_value
            logger.info(f"Resuming incremental from checkpoint: {ETL_LASTCHANGE}")
        else:
            ETL_LASTCHANGE = "2026-01-01 00:00:00"
            logger.info(f"No checkpoint found → starting with baseline: {ETL_LASTCHANGE}")

        PREPARE_QUERY = (
            f"\nEXEC {SP} \n"
            f"@DATABASENAME=N'{DATABASE}', \n"
            f"@TABLENAME=N'{context.task.target_table_name.upper()}', \n"
            f"@ETL_LASTCHANGE=N'{ETL_LASTCHANGE}'"
        )
        df = read(spark, url=CONNECTION_STRING, query=QUERY, prepare_query=PREPARE_QUERY)
        df = transform_and_ensure_table(df)
        df.persist()
        upsert_to_table(
            spark=spark,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            df=df,
            primary_keys=context.task.primary_keys,
        )
        insert_or_update_checkpoint(df, current_checkpoint=checkpoint)
        df.unpersist()
    case "reprocess":  # technically not a true reprocess, because it is still using the same upsert function but that's how it was...
        DATEFROM = validate_date(dbutils.widgets.get("DATEFROM"))
        DATETO = validate_date(dbutils.widgets.get("DATETO"))

        PREPARE_QUERY = (
            f"\nEXEC {SP} \n"
            f"@DATABASENAME=N'{DATABASE}', \n"
            f"@TABLENAME=N'{context.task.target_table_name.upper()}', \n"
            f"@DATEFROM=N'{DATEFROM}', "
            f"@DATETO=N'{DATETO}'"
        )
        df = read(spark, url=CONNECTION_STRING, query=QUERY, prepare_query=PREPARE_QUERY)
        df = transform_and_ensure_table(df)
        df.persist()
        upsert_to_table(
            spark=spark,
            catalog_name=context.target_catalog_name,
            schema_name=context.task.target_schema_name,
            table_name=context.task.target_table_name,
            df=df,
            primary_keys=context.task.primary_keys,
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
        df.unpersist()
    case _:
        raise ValueError("Unsupported `write_mode`")


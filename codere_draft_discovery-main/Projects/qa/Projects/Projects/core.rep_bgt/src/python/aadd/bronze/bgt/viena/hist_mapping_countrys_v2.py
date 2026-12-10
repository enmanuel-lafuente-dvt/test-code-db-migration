# Databricks notebook source

from pyspark.sql import DataFrame
import pyspark.sql.functions as F

from dbx_library import init_framework
from dbx_library.context import ctx_context, Context
from dbx_library.writers import overwrite_table
from dbx_library.catalog import ensure_table
from dbx_library.logging import get_logger
from dbx_library.utils import get_spark

# COMMAND ----------

init_framework()
logger = get_logger()
spark = get_spark()

# COMMAND ----------

"""
Original source and destination 

SRC_CATALOG= f"{CATALOG_PREFIX}lhf_esazstgaadd_coderepbs_stg"  # Catálogo de destino
SRC_SCHEMA= "hist" # Esquema de destino
SRC_TABLE = "mapeo_paises"  # Nombre de tabla destino

DST_CATALOG= f"{CATALOG_PREFIX}bronze_bgt_viena"  # Catálogo de destino
DST_SCHEMA= "codere" # Esquema de destino
DST_TABLE = "hist_mapping_countrys"  # Nombre de tabla destino
"""

# COMMAND ----------

def hist_mapping_countries_transform_and_ensure_table(df: DataFrame) -> DataFrame:
    df = (
        df.withColumnRenamed("PasiId_BGT", "country_id_bgt")
        .withColumnRenamed("PasiId_GENBET", "country_id_genbet")
        .withColumn("insert_date", F.current_timestamp())      
    )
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
df = context.task.source.read(spark=spark)
df = hist_mapping_countries_transform_and_ensure_table(df)
overwrite_table(
    catalog_name=context.target_catalog_name,
    schema_name=context.task.target_schema_name,
    table_name=context.task.target_table_name,
    df=df,
)

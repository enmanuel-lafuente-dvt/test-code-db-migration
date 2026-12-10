# Databricks notebook source

# MAGIC %md
# MAGIC # dim_bank_hall_ury
# MAGIC
# MAGIC ETL para la carga de informacion de bancos/islas por sala Uruguay.
# MAGIC Lee del CSV ury_dataset_2 desde Storage y lo carga en Gold.
# MAGIC
# MAGIC - **Fuente:** `/Volumes/dv_landing_area/uru/retail_data/master_data/ury_dataset_2.csv`
# MAGIC - **PK:** `src_hall_id, id_slot`

# COMMAND ----------

from dbx_library import init_framework
from dbx_library.catalog import ensure_table, ensure_schema
from dbx_library.context import ctx_context
from dbx_library.writers import overwrite_table, upsert_to_table
from dbx_library.utils import get_spark

from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

spark = get_spark()
init_framework()
context = ctx_context.get()

SOURCE_PATH = f"/Volumes/{context.env_short}_landing_area/uru/retail_data/master_data/ury_dataset_2.csv"
COD_COUNTRY = "URY"

target_catalog = context.target_catalog_name
target_schema  = context.task.target_schema_name
target_table   = context.task.target_table_name
target = f"{target_catalog}.{target_schema}.{target_table}"

print("=" * 65)
print("  dim_bank_hall_ury")
print("=" * 65)
print(f"  ENV          : {context.job.env}")
print(f"  Source       : {SOURCE_PATH}")
print(f"  Target       : {target}")
print(f"  Write mode   : {context.task.write_mode}")
print("=" * 65)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lectura

# COMMAND ----------

import os
if not os.path.exists(SOURCE_PATH):
    print(f"[WARN] No existe el fichero fuente: {SOURCE_PATH}")
    print("[WARN] Se omite la carga de dim_bank_hall_ury (la tabla no se actualiza).")
    dbutils.notebook.exit("SKIPPED: source CSV not found")

df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("sep", ";")
    .option("inferSchema", "true")
    .option("encoding", "ISO-8859-1")
    .load(SOURCE_PATH)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformacion

# COMMAND ----------

rename_map = {
    "cod_country":           "cod_country",
    "Slot_ID":               "id_slot",
    "Isla (Bank ID)":        "bank_id",
    "Hall ID":               "src_hall_id",
    "Area":                  "cod_area",
    "Distance to Bar":       "bar_distance",
    "Distance to Restrooms": "restrooms_distance",
    "Hall Size(M2)":         "size",
    "Smokers/Non-Smokers":   "is_smokers",
}

for old, new in rename_map.items():
    if old in df.columns:
        df = df.withColumnRenamed(old, new)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lookup maestro de máquinas (operation_id → id_slot) — DESACTIVADO
# MAGIC
# MAGIC id_slot se lee directamente del CSV (Slot_ID → id_slot en rename_map).

# COMMAND ----------

# def get_master_lookup(spark) -> DataFrame:
#     """
#     Lookup en el maestro de máquinas para resolver id_slot a partir de operation_id.
#     Desempate: start_date más reciente; en empate, LENGTH(id_slot) mayor.
#     """
#     master_table = f"{target_catalog}.{target_schema}.dim_slot_machine_ury"
#     window = Window.partitionBy("operation_id").orderBy(
#         F.col("start_date").desc_nulls_last(),
#         F.length("id_slot").desc(),
#     )
#     return (
#         spark.table(master_table)
#         .filter(F.col("operation_id").isNotNull())
#         .select("operation_id", "id_slot", "start_date")
#         .withColumn("_rn", F.row_number().over(window))
#         .filter(F.col("_rn") == 1)
#         .select("operation_id", "id_slot")
#     )
#
#
# def enrich_with_master_id_slot(df: DataFrame, spark) -> DataFrame:
#     """LEFT JOIN con el maestro para añadir id_slot. Si no matchea → id_slot=NULL."""
#     return df.join(get_master_lookup(spark), on="operation_id", how="left")
#
#
# df = enrich_with_master_id_slot(df, spark)
#
# no_match_count = df.filter(F.col("id_slot").isNull()).count()
# if no_match_count > 0:
#     print(f"[WARN] {no_match_count} registros sin match en el maestro "
#           f"(id_slot=NULL). Revisar operation_id en CSV.")

df = df.dropDuplicates(context.task.primary_keys)

# Columnas tecnicas
hash_cols = ["cod_country", "id_slot", "src_hall_id", "bank_id", "cod_area", "bar_distance", "restrooms_distance"]

df = (
    df
    .withColumn("cod_country", F.lit(COD_COUNTRY))
    .withColumn("id_bank_hall",
        F.row_number().over(Window.orderBy(F.monotonically_increasing_id())))
    .withColumn("hash_code", F.sha2(
        F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) for c in hash_cols]), 256
    ))
    .withColumn("insert_date", F.current_timestamp())
    .withColumn("update_date", F.current_timestamp())
    .withColumn("_ingestion_timestamp", F.current_timestamp())
    .withColumn("_ingestion_date", F.current_date())
)

# Orden de columnas
ordered_cols = [
    "id_bank_hall", "cod_country", "operation_id", "id_slot", "src_hall_id", "bank_id",
    "cod_area", "bar_distance", "restrooms_distance", "size", "is_smokers",
    "hash_code", "insert_date", "update_date", "_ingestion_timestamp", "_ingestion_date",
]
df = df.select([c for c in ordered_cols if c in df.columns])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Escritura

# COMMAND ----------

ensure_schema(spark, target_catalog, target_schema)

if context.task.write_mode == "full":
    spark.sql(f"DROP TABLE IF EXISTS {target}")

ensure_table(
    spark=spark,
    catalog_name=target_catalog,
    schema_name=target_schema,
    table_name=target_table,
    schema=df.schema,
    schema_evolution=True,
)

match context.task.write_mode:
    case "incremental":
        upsert_to_table(
            spark=spark,
            df=df,
            catalog_name=target_catalog,
            schema_name=target_schema,
            table_name=target_table,
            primary_keys=context.task.primary_keys,
            exclude_update_columns=["insert_date"],
        )
    case "full":
        overwrite_table(
            df=df,
            catalog_name=target_catalog,
            schema_name=target_schema,
            table_name=target_table,
        )
    case _:
        raise ValueError(f"write_mode no soportado: {context.task.write_mode}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen

# COMMAND ----------

count = spark.table(target).count()
print(f"{target_table}: {count:,} registros")
print(f"OK - {target_table} completado ({context.task.write_mode})")

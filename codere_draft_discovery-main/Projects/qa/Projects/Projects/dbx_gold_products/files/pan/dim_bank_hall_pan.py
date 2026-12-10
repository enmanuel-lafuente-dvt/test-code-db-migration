# Databricks notebook source

# MAGIC %md
# MAGIC # dim_bank_hall_pan
# MAGIC
# MAGIC ETL para la carga de informacion de bancos/islas por sala Panama.
# MAGIC Lee del CSV pan_dataset_2 desde Storage y lo carga en Gold.
# MAGIC
# MAGIC - **Fuente:** `/Volumes/dv_landing_area/pan/retail_data/master_data/pan_dataset_2.csv`
# MAGIC - **Destino:** `dv_gold_products.slots.dim_bank_hall_pan`
# MAGIC - **PK:** `src_hall_id, bank_id`
# MAGIC - **Modo:** MERGE (upsert por PK)

# COMMAND ----------

from dbx_library import init_framework
from dbx_library.catalog import ensure_table, ensure_schema
from dbx_library.writers import overwrite_table, upsert_to_table
from dbx_library.utils import get_spark

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

SOURCE_PATH = "/Volumes/dv_landing_area/pan/retail_data/master_data/pan_dataset_2.csv"

TARGET_CATALOG = "dv_gold_products"
TARGET_SCHEMA = "slots"
TARGET_TABLE = "dim_bank_hall_pan"

PK = ["src_hall_id", "bank_id"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lectura

# COMMAND ----------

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
    "cod_country":                                "cod_country",
    "Hall_ID":                                    "src_hall_id",
    "Hall_Name":                                  "hall_name",
    "Bank_ID":                                    "bank_id",
    "Area":                                       "cod_area",
    "Atmosphere":                                 "atmosphere",
    "Distance_to_Bar(metros_lineales)":           "bar_distance",
    "Distance_to_restrooms(metros_lineales)":     "restrooms_distance",
    "size":                                       "size",
    "smokers_non_smokers":                        "is_smokers",
}

for old, new in rename_map.items():
    if old in df.columns:
        df = df.withColumnRenamed(old, new)

# Columnas tecnicas
hash_cols = ["cod_country", "src_hall_id", "bank_id", "cod_area", "atmosphere", "bar_distance", "restrooms_distance"]

df = (
    df
    .withColumn("cod_country", F.lit("PAN"))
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
    "id_bank_hall", "cod_country", "src_hall_id", "bank_id", "hall_name",
    "cod_area", "atmosphere", "bar_distance", "restrooms_distance", "size", "is_smokers",
    "hash_code", "insert_date", "update_date", "_ingestion_timestamp", "_ingestion_date",
]
df = df.select([c for c in ordered_cols if c in df.columns])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Escritura

# COMMAND ----------

ensure_schema(spark, TARGET_CATALOG, TARGET_SCHEMA)

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=df.schema,
    schema_evolution=True,
)

upsert_to_table(
    spark=spark,
    df=df,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    primary_keys=PK,
    exclude_update_columns=["insert_date"],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumen

# COMMAND ----------

count = spark.table(f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}").count()
print(f"{TARGET_TABLE}: {count:,} registros")

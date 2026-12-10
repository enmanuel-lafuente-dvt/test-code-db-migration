# Databricks notebook source

# MAGIC %md
# MAGIC # dim_hall_pan
# MAGIC
# MAGIC ETL para la carga de informacion de salas Panama.
# MAGIC Lee del CSV pan_dataset_1 desde Storage y lo carga en Gold.
# MAGIC
# MAGIC - **Fuente:** `/Volumes/dv_landing_area/pan/retail_data/master_data/pan_dataset_1.csv`
# MAGIC - **Destino:** `dv_gold_products.slots.dim_hall_pan`
# MAGIC - **PK:** `src_hall_id`
# MAGIC - **Modo:** MERGE (upsert por PK)

# COMMAND ----------

import re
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

SOURCE_PATH = "/Volumes/dv_landing_area/pan/retail_data/master_data/pan_dataset_1.csv"

TARGET_CATALOG = "dv_gold_products"
TARGET_SCHEMA = "slots"
TARGET_TABLE = "dim_hall_pan"

PK = ["src_hall_id"]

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

def clean_column_name(name):
    name = name.strip().lower()
    name = re.sub(r"[\s\-/()°]+", "_", name)
    name = re.sub(r"[^a-z0-9_]", "", name)
    name = re.sub(r"_+", "_", name)
    return name.strip("_")

for c in df.columns:
    df = df.withColumnRenamed(c, clean_column_name(c))

rename_map = {
    "hall_id":                              "src_hall_id",
    "hall_name":                            "hall_name",
    "country":                              "country",
    "location":                             "location",
    "coordinates_lat":                      "latitud",
    "coordinates_lon":                      "longitud",
    "size_m2":                              "size",
    "opening_date":                         "opening_date",
    "category_cluster_segment":             "category_cluster_segment",
    "layout_map_p2":                        "layout_map",
    "number_of_machines":                   "qty_machines",
    "poker_room":                           "qty_poker",
    "baccarat":                             "qty_baccarat",
    "roulette":                             "qty_roulette",
    "blackjack":                            "qty_blackjack",
    "betting_terminals":                    "qty_betting_terminals",
    "bingo_positions":                      "qty_bingo_positions",
    "number_of_tables":                     "qty_tables",
    "poker_variante":                       "poker_variante",
    "vip_area":                             "is_vip_area",
    "vip_machines":                         "is_vip_machines",
    "vip_tables":                           "qty_vip_tables",
    "date_of_last_layout_change":           "layout_update_date",
    "date_of_last_renovation":              "renovation_date",
    "notable_renovation_aspects":           "renovation_notes",
}

for old, new in rename_map.items():
    if old in df.columns:
        df = df.withColumnRenamed(old, new)

# COMMAND ----------

# Columnas tecnicas
hash_cols = [
    "cod_country", "src_hall_id", "location", "latitud", "longitud",
    "country", "size", "opening_date", "category_cluster_segment",
    "layout_map", "qty_machines", "qty_poker", "qty_baccarat",
    "qty_roulette", "qty_blackjack", "qty_betting_terminals",
    "is_vip_area", "is_vip_machines", "qty_vip_tables",
    "layout_update_date", "renovation_date", "renovation_notes",
]

df = (
    df
    .withColumn("cod_country", F.lit("PAN"))
    .withColumn("id_hall",
        F.row_number().over(Window.orderBy(F.monotonically_increasing_id())))
    .withColumn("hash_code", F.sha2(
        F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) for c in hash_cols if c in df.columns]), 256
    ))
    .withColumn("insert_date", F.current_timestamp())
    .withColumn("update_date", F.current_timestamp())
    .withColumn("_ingestion_timestamp", F.current_timestamp())
    .withColumn("_ingestion_date", F.current_date())
)

ordered_cols = [
    "id_hall", "cod_country", "src_hall_id", "hall_name",
    "location", "latitud", "longitud", "country",
    "size", "opening_date", "category_cluster_segment", "layout_map",
    "qty_machines", "qty_bingo_positions", "qty_tables",
    "qty_poker", "qty_baccarat", "qty_roulette", "qty_blackjack",
    "poker_variante", "qty_betting_terminals",
    "is_vip_area", "is_vip_machines", "qty_vip_tables",
    "layout_update_date", "renovation_date", "renovation_notes",
    "hash_code", "insert_date", "update_date",
    "_ingestion_timestamp", "_ingestion_date",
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

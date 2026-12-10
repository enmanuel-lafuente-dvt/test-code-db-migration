# Databricks notebook source

# MAGIC %md
# MAGIC # dim_hall_arg
# MAGIC
# MAGIC ETL para la carga de informacion de salas Argentina.
# MAGIC Lee del CSV arg_dataset_1 desde Storage y lo carga en Gold.
# MAGIC
# MAGIC - **Fuente:** `/Volumes/dv_landing_area/arg/retail_data/master_data/arg_dataset_1.csv`
# MAGIC - **Destino:** `dv_gold_products.slots.dim_hall_arg`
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

SOURCE_PATH = "/Volumes/dv_landing_area/arg/retail_data/master_data/arg_dataset_1.csv"

TARGET_CATALOG = "dv_gold_products"
TARGET_SCHEMA = "slots"
TARGET_TABLE = "dim_hall_arg"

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
    .option("encoding", "UTF-8")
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
    "data":                          "hall_name",
    "hall_id":                       "src_hall_id",
    "location":                      "location",
    "coordinates_lat":               "latitud",
    "coordinates_lon":               "longitud",
    "country":                       "country",
    "size_m2":                       "size",
    "opening_hours":                 "opening_hours",
    "category_cluster_segment":      "category_cluster_segment",
    "layout_map_p2":                 "layout_map",
    "number_of_machines":            "qty_machines",
    "bingo_positions_operativo":     "qty_bingo_positions",
    "number_of_tables":              "qty_tables",
    "poker_room":                    "qty_poker",
    "baccarat":                      "qty_baccarat",
    "roulette":                      "qty_roulette",
    "blackjack":                     "qty_blackjack",
    "pker_variante":                 "poker_variante",
    "betting_terminals":             "qty_betting_terminals",
    "vip_area":                      "is_vip_area",
    "vip_machines":                  "is_vip_machines",
    "vip_tables":                    "qty_vip_tables",
    "data_opening":                  "opening_date",
    "date_of_last_layout_change":    "layout_update_date",
    "date_of_last_renovation":       "renovation_date",
    "notable_renovation_aspects":    "renovation_notes",
    "observaciones":                 "comments",
}

for old, new in rename_map.items():
    if old in df.columns:
        df = df.withColumnRenamed(old, new)

# Limpiar 's/d' en campos numericos
cols_sd_a_cero = ["qty_tables", "qty_poker", "qty_baccarat", "qty_roulette", "qty_blackjack"]
for c in cols_sd_a_cero:
    if c in df.columns:
        df = df.withColumn(c,
            F.when(F.col(c) == "s/d", F.lit(0)).otherwise(F.col(c)).cast("int")
        )

# Eliminar columna comments si existe
if "comments" in df.columns:
    df = df.drop("comments")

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
    .withColumn("cod_country", F.lit("ARG"))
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

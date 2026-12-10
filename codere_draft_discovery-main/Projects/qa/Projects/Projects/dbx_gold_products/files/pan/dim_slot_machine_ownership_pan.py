# Databricks notebook source

# MAGIC %md
# MAGIC # dim_slot_machine_ownership_pan
# MAGIC
# MAGIC ETL para la carga de informacion de propiedad/contratacion de maquinas Panama.
# MAGIC Lee del CSV pan_dataset_4 desde Storage y lo carga en Gold.
# MAGIC
# MAGIC - **Fuente:** `/Volumes/dv_landing_area/pan/retail_data/master_data/pan_dataset_4.csv`
# MAGIC - **Destino:** `dv_gold_products.slots.dim_slot_machine_ownership_pan`
# MAGIC - **PK:** `src_slot_id, src_hall_id`
# MAGIC - **Modo:** MERGE (upsert por PK)

# COMMAND ----------

import re
from dbx_library import init_framework
from dbx_library.catalog import ensure_table, ensure_schema
from dbx_library.context import ctx_context
from dbx_library.writers import overwrite_table, upsert_to_table
from dbx_library.utils import get_spark

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

SOURCE_PATH = "/Volumes/dv_landing_area/pan/retail_data/master_data/pan_dataset_4.csv"

TARGET_CATALOG = "dv_gold_products"
TARGET_SCHEMA = "slots"
TARGET_TABLE = "dim_slot_machine_ownership_pan"

PK = ["src_slot_id", "src_hall_id"]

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

def clean_column_name(name: str) -> str:
    """Limpia nombres de columnas: minusculas, sin acentos ni caracteres especiales."""
    name = name.lower().strip()
    name = re.sub(r"[\s,;:{}()\[\]\n\t=/%-]+", "_", name)
    name = (
        name.replace("ó", "o").replace("á", "a").replace("é", "e")
        .replace("í", "i").replace("ú", "u").replace("ñ", "n")
    )
    name = re.sub(r"[^a-z0-9_]", "", name)
    name = re.sub(r"_+", "_", name).strip("_")
    return name

for c in df.columns:
    df = df.withColumnRenamed(c, clean_column_name(c))

rename_map = {
    "hall_name":                                           "hall_name",
    "slot_id":                                             "src_slot_id",
    "hall_id":                                             "src_hall_id",
    "contratacion":                                        "contracting_model",
    "de_participacion_despues_de_impuesto_jcj_18":         "prcntg_participation_after_taxes",
    "de_participacion_antes_de_impuesto_jcj_18":           "prcntg_participation_before_taxes",
    "de_pago_de_impuesto_jcj":                             "prcntg_tax_payment",
    "minimo_asegurado":                                    "min_insured",
    "maximo_asegurado":                                    "max_insured",
    "descuento_win_negativo":                              "negative_win_discount",
    "free_play":                                           "prcntg_free_play",
    "fecha_de_ingreso":                                    "cod_agreement_date",
}

for old, new in rename_map.items():
    if old in df.columns:
        df = df.withColumnRenamed(old, new)

# Columnas tecnicas
df = (
    df
    .withColumn("cod_country", F.lit("PAN"))
    .withColumn("agreement_start_date", F.lit(None).cast("date"))
    .withColumn("agreement_end_date", F.lit(None).cast("date"))
    .withColumn("id_slot_machine_ownership",
        F.row_number().over(Window.orderBy(F.monotonically_increasing_id())))
    .withColumn("hash_code", F.sha2(
        F.concat_ws("||",
            F.coalesce(F.col("cod_country").cast("string"), F.lit("NULL")),
            F.coalesce(F.col("src_slot_id").cast("string"), F.lit("NULL")),
            F.coalesce(F.col("src_hall_id").cast("string"), F.lit("NULL")),
        ), 256
    ))
    .withColumn("insert_date", F.current_timestamp())
    .withColumn("update_date", F.current_timestamp())
    .withColumn("_ingestion_timestamp", F.current_timestamp())
    .withColumn("_ingestion_date", F.current_date())
)

# Orden de columnas
ordered_cols = [
    "id_slot_machine_ownership", "cod_country",
    "src_slot_id", "src_hall_id", "hall_name",
    "contracting_model",
    "prcntg_participation_after_taxes", "prcntg_participation_before_taxes",
    "prcntg_tax_payment", "min_insured", "max_insured",
    "negative_win_discount", "prcntg_free_play",
    "cod_agreement_date", "agreement_start_date", "agreement_end_date",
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

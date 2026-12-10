# Databricks notebook source

# MAGIC %md
# MAGIC # dim_slot_machine_commercial_pan
# MAGIC
# MAGIC ETL para la carga de informacion comercial de maquinas Panama.
# MAGIC Lee del CSV pan_dataset_13 desde Storage y lo carga en Gold.
# MAGIC
# MAGIC - **Fuente:** `/Volumes/dv_landing_area/pan/retail_data/master_data/pan_dataset_13.csv`
# MAGIC - **Destino:** `dv_gold_products.slots.dim_slot_machine_commercial_pan`
# MAGIC - **PK:** `src_slot_id`
# MAGIC - **Modo:** MERGE (upsert por PK)

# COMMAND ----------

from dbx_library import init_framework
from dbx_library.catalog import ensure_table, ensure_schema
from dbx_library.context import ctx_context
from dbx_library.writers import overwrite_table, upsert_to_table
from dbx_library.utils import get_spark

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuracion

# COMMAND ----------

SOURCE_PATH = "/Volumes/dv_landing_area/pan/retail_data/master_data/pan_dataset_13.csv"

TARGET_CATALOG = "dv_gold_products"
TARGET_SCHEMA = "slots"
TARGET_TABLE = "dim_slot_machine_commercial_pan"

PK = ["src_slot_id"]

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
    .load(SOURCE_PATH)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformacion

# COMMAND ----------

column_mapping = {
    "Sala":                       "hall_name",
    "# Operativo":                "operation_id",
    "Nro. Serie Fabricante":      "src_slot_id",
    "Juegos":                     "game_name",
    "Fabricante":                 "manufacturer",
    "Modalidad":                  "game_mode",
    "Linea Comercial":            "commercial_line",
    "Gabinete":                   "cabinet_type",
    "Contratacion":               "contract_type",
    "Estado":                     "status",
    "Terraza y Sacrificio":       "terrace_sacrifice_flag",
    "Zona":                       "zone",
    "Isla":                       "bank_id",
    "Año de Ingreso":             "entry_year",
    "Precio de máquina":          "machine_price",
    "Opción a Compra":            "purchase_option_flag",
    "Financiamiento (meses)":     "financing_months",
    "% interes por compra":       "purchase_interest_rate",
    "Nota de Compra":             "purchase_note",
}

for old, new in column_mapping.items():
    df = df.withColumnRenamed(old, new)

# Columnas de negocio
df = df.withColumn("cod_country", F.lit("PAN"))

# hash_slot: identidad de la maquina
df = df.withColumn("hash_slot", F.sha2(
    F.concat_ws("||",
        F.coalesce(F.col("cod_country").cast("string"), F.lit("NULL")),
        F.coalesce(F.col("operation_id").cast("string"), F.lit("NULL")),
        F.coalesce(F.col("src_slot_id").cast("string"), F.lit("NULL")),
    ), 256
))

# hash_code: deteccion de cambios
hash_code_cols = [c for c in df.columns if c not in {"hash_slot", "hash_code", "insert_date", "update_date", "_ingestion_timestamp", "_ingestion_date"}]
df = df.withColumn("hash_code", F.sha2(
    F.concat_ws("||",
        *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) for c in hash_code_cols]
    ), 256
))

# Metadatos
df = (
    df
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

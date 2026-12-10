# Databricks notebook source
# MAGIC %md
# MAGIC # recaudaciones - Silver
# MAGIC
# MAGIC ## Descripción
# MAGIC ETL de tabla Bronze `bronze_betslots_systems.betslots.crespo_recaudaciones_esp` a la capa Silver `silver_betslots_systems.betslots.crespo_recaudaciones_esp`.
# MAGIC
# MAGIC Este proceso realiza la carga incremental basada en la columna `fecha_recaudacion_real` con soporte para carga full.
# MAGIC
# MAGIC ## Configuración
# MAGIC - **Primary Key**: `id_recaudacion`
# MAGIC - **Columna incremental**: `fecha_recaudacion_real`
# MAGIC - **Modos de escritura**: Incremental (merge) o Full (overwrite)
# MAGIC - **Origen**: `bronze_betslots_systems.betslots.crespo_recaudaciones_esp`
# MAGIC - **Destino**: `silver_betslots_systems.betslots.crespo_recaudaciones_esp`
# MAGIC - **Modo escritura**: Incremental por defecto. Filtra registros con `fecha_recaudacion_real >= último_checkpoint` y hace merge/upsert por Primary Key, evitando duplicados.

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

import pyspark.sql.functions as F

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.logging import get_logger
from dbx_library.readers import read_catalog
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.writers import overwrite_table, upsert_to_table, WriteResult

# COMMAND ----------

# MAGIC %md
# MAGIC # Setup

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

# Parametros
dbutils.widgets.dropdown("ENV", "dev", ["dev", "qa", "prod"])
dbutils.widgets.text("PAIS", "ESP")
dbutils.widgets.dropdown("WRITE_MODE", "full", ["incremental", "full"])

ENV = dbutils.widgets.get("ENV")
PAIS = dbutils.widgets.get("PAIS").upper()
WRITE_MODE = dbutils.widgets.get("WRITE_MODE")

metrics = []

# Configuracion por pais
PAIS_CONFIG = {
    "ESP": "betslots",
}

SOURCE_BASE_CATALOG = "bronze_betslots_systems"
SOURCE_CATALOG = get_catalog_name(base_catalog=SOURCE_BASE_CATALOG, env=ENV)
SOURCE_SCHEMA = PAIS_CONFIG[PAIS]
SOURCE_TABLE = "crespo_recaudaciones_esp"

BASE_TARGET_CATALOG = "silver_betslots_systems"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = SOURCE_SCHEMA
TARGET_TABLE = SOURCE_TABLE

# Configuracion incremental
INCREMENTAL_COLUMN = "fecha_recaudacion_real"
PRIMARY_KEYS = ["id_recaudacion"]

print(f"Pais: {PAIS}")
print(f"Modo: {WRITE_MODE}")
print(f"Origen: {SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}")
print(f"Destino: {TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Get checkpoint

# COMMAND ----------

source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

last_ts = None

if WRITE_MODE == "incremental" and spark.catalog.tableExists(target_full):
    checkpoint_df = spark.sql(f"SELECT MAX({INCREMENTAL_COLUMN}) AS last_ts FROM {target_full}")
    last_ts = checkpoint_df.collect()[0][0]
    print(f"Ultimo checkpoint: {last_ts}")
else:
    print("Carga FULL (sin checkpoint)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read data

# COMMAND ----------

if last_ts and WRITE_MODE == "incremental":
    # Buffer de 3 días para capturar registros "late-arriving" con fechas pasadas
    buffer_date = F.date_sub(F.lit(last_ts), 3)
    df = read_catalog(
        spark=spark,
        catalog_name=SOURCE_CATALOG,
        schema_name=SOURCE_SCHEMA,
        table_name=SOURCE_TABLE,
    ).filter(F.col(INCREMENTAL_COLUMN) >= buffer_date)
else:
    df = read_catalog(
        spark=spark,
        catalog_name=SOURCE_CATALOG,
        schema_name=SOURCE_SCHEMA,
        table_name=SOURCE_TABLE,
    )

# Trim string columns
for field in df.schema.fields:
    if field.dataType.simpleString() == "string":
        df = df.withColumn(field.name, F.trim(F.col(field.name)))

# Rename Bronze timestamp to Silver timestamp instead of dropping
df = df.withColumnRenamed("ingestion_timestamp", "silver_ingestion_timestamp")

# Update Silver timestamp with current time
df = df.withColumn("ingestion_timestamp", F.current_timestamp())

row_count = df.count()
print(f"Registros leidos: {row_count:,}")

if row_count == 0:
    print("Sin datos nuevos. Fin del proceso.")
    dbutils.notebook.exit("NO_NEW_DATA")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ensure target table exists

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=df.schema,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to target

# COMMAND ----------

if WRITE_MODE == "full" or not spark.catalog.tableExists(target_full):
    result: WriteResult = overwrite_table(
        df=df,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        writer_options={
            "mergeSchema": "true",
            "overwriteSchema": "true",
        }
    )
else:
    result: WriteResult = upsert_to_table(
        spark=spark,
        df=df,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        primary_keys=PRIMARY_KEYS
    )

metrics.append(result)
print(result)

# COMMAND ----------

# MAGIC %md
# MAGIC # Send metrics

# COMMAND ----------

print(f"OK - Tabla {TARGET_TABLE} cargada correctamente en Silver ({WRITE_MODE})")

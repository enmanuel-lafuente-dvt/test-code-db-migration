# Databricks notebook source
# MAGIC %md
# MAGIC # dim_slot_machine - Gold
# MAGIC
# MAGIC Aprovisiona la tabla dim_slot_machine para Panama.
# MAGIC
# MAGIC ## Flujo de Datos
# MAGIC ```
# MAGIC dv_enrch_products.slots.dim_slot_machine_pan
# MAGIC   -> Genera id_slot_machine secuencial
# MAGIC   -> dv_enrch_codata.slots.dim_slot_machine
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql import Window
from pyspark.sql.utils import AnalysisException

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.logging import get_logger
from dbx_library.utils import get_spark, get_dbutils

# COMMAND ----------

# MAGIC %md
# MAGIC # Setup

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

# Parametros
dbutils.widgets.dropdown("ENV", "dev", ["dev", "qa", "prod"])
dbutils.widgets.text("PAIS", "PAN")
dbutils.widgets.dropdown("WRITE_MODE", "full", ["incremental", "full"])

ENV = dbutils.widgets.get("ENV")
PAIS = dbutils.widgets.get("PAIS").upper()
WRITE_MODE = dbutils.widgets.get("WRITE_MODE")

logger = get_logger(env=ENV)


# Source: Enriched Products
BASE_SOURCE_CATALOG = "enrch_products"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "slots"
SOURCE_TABLE = f"dim_slot_machine_pan"

# Target: Enriched Codata
BASE_TARGET_CATALOG = "enrch_codata"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "slots"
TARGET_TABLE = "dim_slot_machine"

print(f"Modo: {WRITE_MODE}")
print(f"Origen: {SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}")
print(f"Destino: {TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Get next ID

# COMMAND ----------

source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Determinar el ultimo ID existente
if not spark.catalog.tableExists(target_full):
    next_id = 1
    logger.info("Tabla destino no existe. Primera carga.")
else:
    max_id_df = spark.sql(f"SELECT COALESCE(MAX(id_slot_machine), 0) AS max_id FROM {target_full}")
    next_id = max_id_df.collect()[0]["max_id"] or 0
    next_id += 1

# Para carga FULL, reiniciamos el ID
if WRITE_MODE == "full":
    next_id = 1

print(f"Proximo id_slot_machine inicial: {next_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read source data

# COMMAND ----------

df_source = spark.read.table(source_full)

row_count = df_source.count()
print(f"Registros leidos: {row_count:,}")

if row_count == 0:
    print("Sin datos nuevos. Fin del proceso.")
    dbutils.notebook.exit("NO_NEW_DATA")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transform - Add sequential ID

# COMMAND ----------

w = Window.orderBy(F.monotonically_increasing_id())

df_transformed = (
    df_source
    .withColumn("id_slot_machine", F.row_number().over(w) + (next_id - 1))
    .select(
        "id_slot_machine",
        "cod_country",
        "src_slot_id",
        "src_hall_id",
        "name",
        "manufacturer",
        "theme",
        "typ_game",
        "bank_id",
        "denomination",
        "theoretical_hold",
        "progressive",
        "start_date",
        "end_date",
        "status",
        "status_date",
        "position_island",
        "zone",
        "operational_number",
        "commercial_line",
        "cabinet",
        "hash_slot",
        "insert_date",
        "update_date",
        "hash_code"
    )
)

print(f"Registros a cargar: {df_transformed.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to target

# COMMAND ----------

write_mode = "overwrite" if WRITE_MODE == "full" else "append"

try:
    df_transformed.write \
        .format("delta") \
        .mode(write_mode) \
        .option("mergeSchema", "true") \
        .saveAsTable(target_full)
    print(f"Carga completada en {target_full} ({row_count} filas)")
    #logger.info(f"Carga completada en {target_full} ({row_count} filas)")

except AnalysisException as e:
    logger.error(f"Error de analisis: {str(e)}")
    raise e

except Exception as e:
    logger.error(f"Error inesperado: {str(e)}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC # Send metrics

# COMMAND ----------

print(f"OK - Tabla {TARGET_TABLE} cargada correctamente ({WRITE_MODE})")
logger.info("Proceso finalizado exitosamente")

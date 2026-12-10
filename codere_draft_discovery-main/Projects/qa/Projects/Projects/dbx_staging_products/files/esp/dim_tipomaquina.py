# Databricks notebook source
# MAGIC %md
# MAGIC # dim_tipomaquina - Staging (España)
# MAGIC
# MAGIC Maestro de tipos de máquina desde SICCOD.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Origen:** `siccod.xttipomaquina` (Silver).
# MAGIC 2. **Transformación:** Mapeo directo 1:1.
# MAGIC 3. **Destino:** `ibm.dim_tipomaquina` (Full Load / Overwrite).

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.readers import read_catalog
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.writers import overwrite_table

# COMMAND ----------

# MAGIC %md
# MAGIC # Setup

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Source: Silver IBM (SICCOD)
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"
SOURCE_TABLE = "xttipomaquina"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "dim_tipomaquina"

# Setup logger and config

# Referencias completas
source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Origen: {source_full}")
print(f"Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lectura y Transformación

# COMMAND ----------

print("Leyendo tabla origen...")
df_source = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, SOURCE_TABLE)

# Mapeo de columnas
print("Aplicando transformaciones...")
df_final = df_source.select(
    F.col("tmaid").cast("int").alias("id_tipomaquina"),
    F.col("tmadescri").alias("tipomaquina"),
    F.col("tmatipmaq").alias("tipo"),
    F.current_timestamp().alias("fcreacion")
)

record_count = df_final.count()
print(f"Registros a procesar: {record_count:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ensure target table exists

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=df_final.schema,
)

print(f"Tabla destino verificada: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write - Full Load (Overwrite)

# COMMAND ----------

print(f"Escribiendo en destino (overwrite): {target_full}")

result = overwrite_table(
    df=df_final,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
)

print(f"âœ… {result}")
print(f"Proceso finalizado: {record_count:,} registros cargados")

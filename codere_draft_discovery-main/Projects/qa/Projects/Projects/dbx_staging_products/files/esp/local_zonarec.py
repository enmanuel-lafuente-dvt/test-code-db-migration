# Databricks notebook source
# MAGIC %md
# MAGIC # local_zonarec - Staging (España)
# MAGIC
# MAGIC Tabla de relación Local-Zona de Recaudación desde SICCOD.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Origen:** `siccod.gtzona_local` (Silver).
# MAGIC 2. **Transformación:** Mapeo directo de columnas + cambia=1.
# MAGIC 3. **Destino:** `ibm.local_zonarec` (Full Load / Overwrite).
# MAGIC
# MAGIC **Mapping:**
# MAGIC - loczonid = rzlid
# MAGIC - id_zona = zonid
# MAGIC - id_local = locid
# MAGIC - inicio = rzlfecent
# MAGIC - fin = rzlfecsal

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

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
SOURCE_TABLE = "gtzona_local"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "local_zonarec"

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

print("Aplicando mapeo de columnas...")
df_final = df_source.select(
    F.col("rzlid").cast("int").alias("loczonid"),
    F.col("locid").cast("int").alias("id_local"),
    F.col("zonid").cast("int").alias("id_zona"),
    F.col("rzlfecent").cast("date").alias("inicio"),
    F.col("rzlfecsal").cast("date").alias("fin")
).withColumn(
    "cambia", F.lit(1).cast(IntegerType())
).withColumn(
    "fcreacion", F.current_timestamp()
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

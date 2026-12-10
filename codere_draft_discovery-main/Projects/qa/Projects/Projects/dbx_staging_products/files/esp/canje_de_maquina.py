# Databricks notebook source
# MAGIC %md
# MAGIC # canje_de_maquina - Staging (España)
# MAGIC
# MAGIC Tabla de canjes de máquinas desde SICCOD.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Origen:** `siccod.htcanje` (Silver).
# MAGIC 2. **Transformación:** Mapeo directo de columnas según especificación.
# MAGIC 3. **Destino:** `ibm.canje_de_maquina` (Full Load / Overwrite).

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime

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
SOURCE_TABLE = "htcanje"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "canje_de_maquina"  # TODO: Cambiar a "canje_de_maquina" después de validar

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
df_mapped = df_source.select(
    F.col("hcaid").alias("id_canje_h"),
    F.col("freid").alias("id_fre"),
    F.col("maqidcan").alias("id_maquina_canje"),
    F.col("maqidsus").alias("id_maquina_sus"),
    F.col("hcafecmov").alias("fecha_mov_canje_h"),
    F.col("locidsus").alias("id_local_sus"),
    F.col("hueidsus").alias("id_hueco_sus"),
    F.col("almidsus").alias("id_almacen_sus"),
    F.col("locidcan").alias("id_local_can"),
    F.col("hueidcan").alias("id_hueco_can"),
    F.col("almidcan").alias("id_almacen_can"),
    F.col("hcafecsol").alias("fecha_sol_canj_h"),
    F.col("codusucid").alias("id_cod_usuario")
)

print("Generando registro dummy ID 0...")
schema = df_mapped.schema
data_dummy = [(0, 0, 0, 0, None, 0, 0, 0, 0, 0, 0, None, "")]
df_dummy = spark.createDataFrame(data_dummy, schema)
df_final = df_dummy.union(df_mapped)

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

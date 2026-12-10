# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de dim_zonacomercial (Staging)
# MAGIC
# MAGIC Este notebook replica el proceso SSIS "dim_zonacomercial" del paquete "DatosMaestros.dtsx".
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Origen:** `siccod.atzona` (Silver).
# MAGIC 2.  **Transformación:**
# MAGIC     *   Filtro: zontipo == "C" (Solo zonas comerciales).
# MAGIC     *   Mapeo directo de columnas.
# MAGIC     *   `fcreacion` = current_timestamp().
# MAGIC 3.  **Destino:** `staging.dim_zonacomercial` (Full Load / Overwrite).
# MAGIC
# MAGIC **Mapping:**
# MAGIC *   `id_zona` = `zonid`
# MAGIC *   `id_delegacion` = `ugeid`
# MAGIC *   `zona` = `zondescri`
# MAGIC *   `comentarios` = `zoncoment`

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, TimestampType
from delta.tables import DeltaTable
from datetime import datetime

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)
from dbx_library.params import get_env
ENV = get_env()

source_catalog = get_catalog_name(base_catalog="silver_ibm", env=ENV)
target_catalog = get_catalog_name(base_catalog="silver_staging", env=ENV)


# COMMAND ----------

# --- CONFIGURACIÓN ---
source_schema = "siccod"
target_schema = "ibm"

table_source = f"{source_catalog}.{source_schema}.atzona"
table_target = f"{target_catalog}.{target_schema}.dim_zonacomercial"

print(f"Origen: {table_source}")
print(f"Destino: {table_target}")

# COMMAND ----------

# --- 1. Lectura del Origen ---
print(f"Leyendo origen: {table_source}")
df_source = read_catalog(spark, source_catalog, "siccod", "atzona")

# --- 2. Transformación ---
print("Aplicando transformaciones...")
df_transformed = df_source.filter(
    F.col("zontipo") == "C"
).select(
    F.col("zonid").alias("id_zona"),
    F.col("ugeid").alias("id_delegacion"),
    F.col("zondescri").alias("zona"),
    F.col("zoncoment").alias("comentarios")
).withColumn(
    "fcreacion", F.current_timestamp()
)

# --- 3. Escritura en Destino ---
print(f"Escribiendo en destino: {table_target}")

# Carga FULL (Overwrite)
ensure_table(spark, target_catalog, "ibm", "dim_zonacomercial", schema=df_transformed.schema)
result = overwrite_table(
    df_transformed,
    target_catalog,
    "ibm",
    "dim_zonacomercial",
    writer_options={"overwriteSchema": "true"}
)

print("Carga finalizada exitosamente.")

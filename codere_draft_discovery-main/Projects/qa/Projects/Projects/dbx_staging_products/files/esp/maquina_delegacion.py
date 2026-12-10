# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de maquina_delegacion (Staging)
# MAGIC
# MAGIC **Framework:** dbx_library
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Fuente:** `siccod.htcambugemaq` (Silver).
# MAGIC 2. **Transformación:** Validación fecha: fcambio < 1900-01-01 â†’ 1900-01-01.
# MAGIC 3. **Destino:** `ibm.maquina_delegacion` (Full Load / Overwrite).

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType, TimestampType
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table
from dbx_library.utils import get_spark, get_dbutils

# COMMAND ----------

# MAGIC %md
# MAGIC # Configuración

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

# ===================================
# Widgets de Configuración
# ===================================

from dbx_library.params import get_env
ENV = get_env()

# ===================================
# Source (Silver)
# ===================================
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"
SOURCE_QUALIFIED = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}"

# ===================================
# Target (Staging)
# ===================================
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "maquina_delegacion"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Setup logger and config

# ===================================
# Tablas
# ===================================
SOURCE_TABLE = f"{SOURCE_QUALIFIED}.htcambugemaq"

print(f"Origen: {SOURCE_TABLE}")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

target_schema = StructType([
    StructField("id_maquina_delegacion", IntegerType(), True, {"comment": "ID del cambio de máquina a delegación"}),
    StructField("id_maquina", IntegerType(), True, {"comment": "ID de la máquina"}),
    StructField("id_delegacion", IntegerType(), True, {"comment": "ID de la delegación"}),
    StructField("fecha_cambio", DateType(), True, {"comment": "Fecha del cambio de delegación"}),
    StructField("origen", StringType(), True, {"comment": "Sistema origen del registro (no poblado por DTSX)"}),
    StructField("fcreacion", TimestampType(), True, {"comment": "Fecha de creación del registro"})
])

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=target_schema
)
print("Tabla asegurada.")

# COMMAND ----------

# MAGIC %md
# MAGIC # Read Source

# COMMAND ----------

print(f"Leyendo origen: {SOURCE_TABLE}")
df_source = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "htcambugemaq")

# COMMAND ----------

# MAGIC %md
# MAGIC # Transformations

# COMMAND ----------

print("Aplicando transformaciones...")
df_transformed = df_source.select(
    F.col("cugmid").cast("int").alias("id_maquina_delegacion"),
    F.col("maqid").cast("int").alias("id_maquina"),
    F.col("ugeid").cast("int").alias("id_delegacion"),
    F.when(F.col("fcambio") < F.lit("1900-01-01").cast("date"), F.lit("1900-01-01").cast("date")).otherwise(F.col("fcambio")).cast("date").alias("fecha_cambio"),
    F.lit(None).cast("string").alias("origen"),
    F.current_timestamp().alias("fcreacion")
)
record_count = df_transformed.count()
print(f"Registros a procesar: {record_count:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Write Target

# COMMAND ----------

print(f"Escribiendo en destino: {TARGET_QUALIFIED}")
overwrite_table(
        df=df_transformed,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE
    )

print("Carga finalizada exitosamente.")

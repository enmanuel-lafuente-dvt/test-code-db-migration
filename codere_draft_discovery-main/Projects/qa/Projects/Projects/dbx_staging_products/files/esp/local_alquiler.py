# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de local_alquiler (Staging)
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Fuente:** `siccod.gtalquiler` (Silver).
# MAGIC 2. **Transformación:** Mapeo directo de columnas.
# MAGIC 3. **Destino:** `ibm.local_alquiler` (Full Load / Overwrite).
# MAGIC 4. **Framework:** dbx_library

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, 
    DateType, DecimalType, TimestampType
)

from dbx_library.catalog import get_catalog_name, ensure_table
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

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
TARGET_TABLE = "local_alquiler"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Setup logger and config

# ===================================
# Tablas
# ===================================
SOURCE_TABLE = f"{SOURCE_QUALIFIED}.gtalquiler"

print(f"Origen: {SOURCE_TABLE}")
print(f"Destino: {TARGET_QUALIFIED}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType, DecimalType, TimestampType

target_schema = StructType([
    StructField("id_alquiler", IntegerType(), True, {"comment": "ID del alquiler"}),
    StructField("id_local", IntegerType(), True, {"comment": "ID del local"}),
    StructField("id_arrendatario", IntegerType(), True, {"comment": "ID del arrendatario (interlocutor)"}),
    StructField("id_arrendador", IntegerType(), True, {"comment": "ID del arrendador (interlocutor)"}),
    StructField("fec_inicio_contrato", DateType(), True, {"comment": "Fecha inicio del contrato"}),
    StructField("fec_fin_contrato", DateType(), True, {"comment": "Fecha fin del contrato"}),
    StructField("importe_traspaso", DecimalType(16, 4), True, {"comment": "Importe de traspaso"}),
    StructField("id_moneda", IntegerType(), True, {"comment": "ID de la moneda"}),
    StructField("observaciones", StringType(), True, {"comment": "Observaciones del alquiler"}),
    StructField("blqid", IntegerType(), True, {"comment": "ID de bloqueo"}),
    StructField("borid", IntegerType(), True, {"comment": "ID de borrado"}),
    StructField("id_usuario", StringType(), True, {"comment": "Código de usuario"}),
    StructField("fec_creacion_siccod", TimestampType(), True, {"comment": "Fecha de creación en SICCOD"}),
    StructField("fcreacion", TimestampType(), True, {"comment": "Fecha de creación del registro"})
])

# Asegurar que la tabla existe con el esquema definido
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
df_source = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "gtalquiler")

# COMMAND ----------

# MAGIC %md
# MAGIC # Transformations

# COMMAND ----------

print("Aplicando transformaciones...")
df_transformed = df_source.select(
    F.col("alqid").cast("int").alias("id_alquiler"),
    F.col("locid").cast("int").alias("id_local"),
    F.col("intidario").cast("int").alias("id_arrendatario"),
    F.col("intidador").cast("int").alias("id_arrendador"),
    F.col("alqfeccto").cast("date").alias("fec_inicio_contrato"),
    F.col("alqfincto").cast("date").alias("fec_fin_contrato"),
    F.col("alqtraspa").cast("decimal(16,4)").alias("importe_traspaso"),
    F.col("monid").cast("int").alias("id_moneda"),
    F.col("alqobserv").alias("observaciones"),
    F.col("blqid").cast("int").alias("blqid"),
    F.col("borid").cast("int").alias("borid"),
    F.col("codusucid").alias("id_usuario"),
    F.col("feccrereg").cast("timestamp").alias("fec_creacion_siccod"),
    F.current_timestamp().alias("fcreacion")
)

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

# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de maquina_componente (Staging/Gold)
# MAGIC
# MAGIC **Framework:** dbx_library
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Origen:** `siccod.gtcompomaq` (Silver).
# MAGIC 2. **Transformación:** Mapeo directo de columnas según especificación.
# MAGIC 3. **Destino:** `ibm.maquina_componente` (Full Load / Overwrite).

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, DateType
from datetime import datetime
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
TARGET_TABLE = "maquina_componente"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Setup logger and config

# ===================================
# Tablas
# ===================================
SOURCE_TABLE = f"{SOURCE_QUALIFIED}.gtcompomaq"

print(f"Origen: {SOURCE_TABLE}")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

target_schema = StructType([
    StructField("maqcomid", IntegerType(), False),
    StructField("id_maquina", IntegerType(), False),
    StructField("id_componente", IntegerType(), False),
    StructField("inicio", DateType(), False),
    StructField("fin", DateType(), True),
    StructField("id_kit_interconexion", IntegerType(), True)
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

print("Leyendo tabla origen...")
df_gtcompomaq = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "gtcompomaq")

# COMMAND ----------

# MAGIC %md
# MAGIC # Transformations

# COMMAND ----------

print("Aplicando mapeo de columnas...")
df_mapped = df_gtcompomaq.select(
    F.col("cmaid").alias("maqcomid"),
    F.col("maqid").alias("id_maquina"),
    F.col("comid").alias("id_componente"),
    F.col("cmafecins").alias("inicio"),
    F.col("cmafecret").alias("fin"),
    F.col("kitid").alias("id_kit_interconexion")
)

print("Generando registro dummy ID 0...")
schema = df_mapped.schema
data_dummy = [(0, 0, 0, None, None, None)]
df_dummy = spark.createDataFrame(data_dummy, schema)
df_final = df_dummy.union(df_mapped)
record_count = df_final.count()
print(f"Registros a procesar: {record_count:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Write Target

# COMMAND ----------

print(f"Escribiendo en destino: {TARGET_QUALIFIED}")
overwrite_table(
        df=df_final,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE
    )

print("Carga finalizada exitosamente.")

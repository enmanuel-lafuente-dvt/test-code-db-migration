# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de local_vacaciones (Staging)
# MAGIC
# MAGIC **Framework:** dbx_library
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Fuente:** `siccod.gtlocal_vacaciones` (Silver).
# MAGIC 2. **Transformación:** Mapeo directo con fcreacion = fecha actual.
# MAGIC 3. **Destino:** `ibm.local_vacaciones` (Full Load / Overwrite).

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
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
TARGET_TABLE = "local_vacaciones"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Setup logger and config

# ===================================
# Tablas
# ===================================
SOURCE_TABLE = f"{SOURCE_QUALIFIED}.gtlocal_vacaciones"

print(f"Origen: {SOURCE_TABLE}")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, IntegerType, DateType

target_schema = StructType([
    StructField("id_vacaciones", IntegerType(), True, {"comment": "ID del periodo de vacaciones del local"}),
    StructField("id_local", IntegerType(), True, {"comment": "ID del local"}),
    StructField("fecha_inicio", DateType(), True, {"comment": "Fecha de inicio del periodo de vacaciones"}),
    StructField("fecha_fin", DateType(), True, {"comment": "Fecha de fin del periodo de vacaciones"}),
    StructField("fcreacion", DateType(), True, {"comment": "Fecha de creación del registro"})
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
df_source = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "gtlocal_vacaciones")

# COMMAND ----------

# MAGIC %md
# MAGIC # Transformations

# COMMAND ----------

print("Aplicando transformaciones...")
df_transformed = df_source.select(
    F.col("lvacid").alias("id_vacaciones"),
    F.col("locid").alias("id_local"),
    F.col("lvacfecini").alias("fecha_inicio"),
    F.col("lvacfecfin").alias("fecha_fin"),
    F.current_date().alias("fcreacion")
)
count_final = df_transformed.count()

print(f"Registros finales : {count_final:,}")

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

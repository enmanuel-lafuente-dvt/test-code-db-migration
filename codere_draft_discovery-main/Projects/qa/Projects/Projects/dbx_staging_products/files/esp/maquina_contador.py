# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de maquina_contador (Staging)
# MAGIC
# MAGIC **Framework:** dbx_library
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Fuente:** `siccod.gttconmaq` (Silver).
# MAGIC 2. **Filtro:** Solo contadores activos (tcmfecret IS NULL).
# MAGIC 3. **Destino:** `ibm.maquina_contador` (Full Load / Overwrite).

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType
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
TARGET_TABLE = "maquina_contador"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Setup logger and config

# ===================================
# Tablas
# ===================================
SOURCE_TABLE = f"{SOURCE_QUALIFIED}.gttconmaq"

print(f"Origen: {SOURCE_TABLE}")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

target_schema = StructType([
    StructField("id_conmaq", IntegerType(), True, {"comment": "ID del contador de máquina"}),
    StructField("id_maquina", IntegerType(), True, {"comment": "ID de la máquina"}),
    StructField("id_tipo_contador", IntegerType(), True, {"comment": "ID del tipo de contador"}),
    StructField("clase", StringType(), True, {"comment": "Clase del contador (S/N)"}),
    StructField("entra_en_calculo", StringType(), True, {"comment": "Indica si entra en cálculo (S/N)"}),
    StructField("fecha_instalacion", DateType(), True, {"comment": "Fecha de instalación del contador"}),
    StructField("fecha_retirada", DateType(), True, {"comment": "Fecha de retirada del contador"})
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
df_source = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "gttconmaq")

# COMMAND ----------

# MAGIC %md
# MAGIC # Transformations

# COMMAND ----------

print("Aplicando filtro: tcmfecret IS NULL")
df_filtered = df_source.filter(F.col("tcmfecret").isNull())

print("Aplicando transformaciones...")
df_transformed = df_filtered.select(
    F.col("tconmaqid").alias("id_conmaq"),
    F.col("maqid").alias("id_maquina"),
    F.col("tcoid").alias("id_tipo_contador"),
    F.col("tconclase").alias("clase"),
    F.col("tcoentcal").alias("entra_en_calculo"),
    F.col("tcmfecins").alias("fecha_instalacion"),
    F.col("tcmfecret").alias("fecha_retirada")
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

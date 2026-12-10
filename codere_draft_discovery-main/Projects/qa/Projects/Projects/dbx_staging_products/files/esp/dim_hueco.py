# Databricks notebook source
# MAGIC %md
# MAGIC # dim_hueco - Staging (España)
# MAGIC
# MAGIC Maestro de huecos desde SICCOD.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Origen:** `siccod.athueco` (Silver).
# MAGIC 2. **Transformación:**
# MAGIC     - Mapeo de columnas
# MAGIC     - Lógica derivada para tipo_hueco_descri
# MAGIC     - Deduplicación por id_hueco
# MAGIC 3. **Destino:** `ibm.dim_hueco` (Full Load / Overwrite).

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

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
SOURCE_TABLE = "athueco"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "dim_hueco"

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

print(f"Leyendo tabla origen (Silver): {source_full}")
df_src = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, SOURCE_TABLE)

# Filtro inicial según DTSX: WHERE locid IS NOT NULL
df_filtered = df_src.filter(F.col("locid").isNotNull())

# Selección y Normalización
# Mapeo basado en SSIS (DatosMaestros.dtsx -> ATHUECO_STG)
df_transformed = df_filtered.select(
    F.col("hueid").cast("int").alias("id_hueco"),
    F.col("locid").cast("int").alias("id_local"),
    F.col("hueemp").cast("int").alias("emplazamiento"),
    F.col("tipohueco").alias("tipo_hueco"),
    # Lógica derivada de SSIS para descripción (Derived Column: descripcion tipo hueco)
    F.when(F.col("tipohueco").isNull(), "MÁQUINA RECREATIVA")
     .when(F.col("tipohueco") == "REC", "MÁQUINA RECREATIVA")
     .when(F.col("tipohueco") == "SST", "APUESTAS DEPORTIVAS")
     .otherwise("N/A").alias("tipo_hueco_descri")
)

# Control de Duplicados (Idempotencia)
# Usamos id_hueco (PK) para deduplicar.
w_dedup = Window.partitionBy("id_hueco").orderBy(F.lit(1))

df_dedup = (
    df_transformed
    .withColumn("rn", F.row_number().over(w_dedup))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .filter(F.col("id_hueco").isNotNull())
)

# Columna de Auditoría (fcreacion) según DDL original
df_final = df_dedup.withColumn("fcreacion", F.current_timestamp())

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

print(f"âœ… Carga completada")
print(f"Registros escritos: {record_count:,}")
print(f"Resultado: {result}")

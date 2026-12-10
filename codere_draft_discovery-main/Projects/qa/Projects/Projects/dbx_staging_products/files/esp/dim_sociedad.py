# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de dim_sociedad (Staging/Gold)
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Origen:** `siccod.atsociedad` (Silver).
# MAGIC 2. **Transformación:** grupo_dc = CASE WHEN gruid == 1 THEN 'GRUPO CODERE' ELSE 'COMPETENCIA'.
# MAGIC 3. **Destino:** `ibm.dim_sociedad` (Full Load / Overwrite).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType

# COMMAND ----------


from dbx_library.utils import get_spark, get_dbutils
from dbx_library.catalog import get_catalog_name, ensure_table
from dbx_library.catalog import ensure_table
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Configuración
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"

BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "dim_sociedad"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Setup logger and config

print(f"Origen: {SOURCE_CATALOG}.{SOURCE_SCHEMA}.atsociedad")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

target_schema = StructType([
    StructField("id_sociedad", IntegerType(), False),
    StructField("sociedad", StringType(), True),
    StructField("grupo", StringType(), True),
    StructField("fcreacion", TimestampType(), True)
])

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=target_schema
)
print("Tabla destino lista.")

# COMMAND ----------

# MAGIC %md
# MAGIC # Read Source & Transformations

# COMMAND ----------

print("Leyendo tabla origen...")
df_sociedad = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "atsociedad")

print("Aplicando transformaciones...")
df_transformed = df_sociedad.select(
    F.col("socid").alias("id_sociedad"),
    F.col("socrazons").alias("sociedad"),
    F.when(F.col("gruid") == 1, "GRUPO CODERE").otherwise("COMPETENCIA").alias("grupo"),
    F.current_timestamp().alias("fcreacion")
)

count_transformed = df_transformed.count()
print(f"Registros transformados: {count_transformed}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Write Target

# COMMAND ----------

print(f"Escribiendo en {TARGET_QUALIFIED} (modo overwrite)...")
overwrite_table(
        df=df_transformed,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE
    )

count_final = spark.table(TARGET_QUALIFIED).count()
print(f"âœ“ Carga completada: {count_final} registros")

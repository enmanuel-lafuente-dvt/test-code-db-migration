# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de relaciones_local (Staging)
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1. **Fuente:** `siccod.gtlocal_interloc` (Silver).
# MAGIC 2. **Transformación:** Mapeo directo, sin filtros (todas las relaciones).
# MAGIC 3. **Destino:** `ibm.relaciones_local` (Full Load / Overwrite).

# COMMAND ----------

from pyspark.sql import functions as F

# Framework imports
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Source: Silver IBM (SICCOD)
BASE_SOURCE_CATALOG = "silver_ibm"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "siccod"
SOURCE_TABLE = "gtlocal_interloc"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "relaciones_local"

# Setup logger and config

source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Origen: {source_full}")
print(f"Destino: {target_full}")

# COMMAND ----------

print(f"Leyendo origen: {source_full}")
df_source = read_catalog(
    spark=spark,
    catalog_name=SOURCE_CATALOG,
    schema_name=SOURCE_SCHEMA,
    table_name=SOURCE_TABLE
)

print("Aplicando transformaciones...")
df_transformed = df_source.select(
    F.col("rleid").cast("int").alias("id_rellocal"),
    F.col("locid").cast("int").alias("id_local"),
    F.col("intid").cast("int").alias("id_interlocutor"),
    F.col("rlelikunnr").alias("deudorsap"),
    F.col("rlelifnr").alias("accredorsap"),
    F.col("rlefecini").cast("date").alias("inicio"),
    F.col("motidini").cast("int").alias("id_motivo_inicio"),
    F.col("rlefecfin").cast("date").alias("fin"),
    F.col("motidfin").cast("int").alias("id_motivo_fin"),
    F.col("observbaja").alias("observaciones_baja"),
    F.col("tcaid").cast("int").alias("situacion_local"),
    F.col("rleeoalta").alias("eo_procedencia"),
    F.col("rleeobaja").alias("eo_mejoroferta"),
    F.col("crmrleid").alias("id_interlocutor_siebel"),
    F.col("tpcid").cast("int").alias("id_funcion"),
    F.current_timestamp().alias("fcreacion")
)

# COMMAND ----------

ensure_table(
    spark=spark,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    schema=df_transformed.schema,
)

print(f"Escribiendo en destino: {target_full}")
result = overwrite_table(
    df=df_transformed,
    catalog_name=TARGET_CATALOG,
    schema_name=TARGET_SCHEMA,
    table_name=TARGET_TABLE,
    writer_options={"overwriteSchema": "true"}
)

print(f"âœ… {result}")
print("Carga finalizada exitosamente.")

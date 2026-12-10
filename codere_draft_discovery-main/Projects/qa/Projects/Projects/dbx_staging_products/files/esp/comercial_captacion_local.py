# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de comercial_captacion_local (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla de negocio `comercial_captacion_local`.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:** `siccod.gtlocal_interloc` (Silver Layer).
# MAGIC 2.  **Transformación:**
# MAGIC     *   Mapeo directo de columnas según especificación SSIS.
# MAGIC 3.  **Carga (Snapshot):**
# MAGIC     *   **Overwrite:** Carga completa en cada ejecución.
# MAGIC 4.  **Destino:** `ibm.comercial_captacion_local`.

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType, DateType

# Framework imports
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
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
SOURCE_TABLE = "gtlocal_interloc"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "comercial_captacion_local"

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
# MAGIC ## Lectura

# COMMAND ----------

print("Leyendo tabla origen...")
try:
    df_source = read_catalog(
        spark=spark,
        catalog_name=SOURCE_CATALOG,
        schema_name=SOURCE_SCHEMA,
        table_name=SOURCE_TABLE
    )
except Exception as e:
    print(f"Error leyendo la tabla origen {source_full}: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformación

# COMMAND ----------

print("Aplicando transformaciones...")
try:
    # Mapeo directo de columnas según especificación
    df_final = df_source.select(
        F.col("rleid").cast(IntegerType()).alias("id_rellocal"),
        F.col("locid").cast(IntegerType()).alias("id_local"),
        F.col("intid").cast(IntegerType()).alias("id_interlocutor"),
        F.col("rlefecini").cast(DateType()).alias("inicio"),
        F.col("motidini").cast(IntegerType()).alias("id_motivo_inicio"),
        F.col("rlefecfin").cast(DateType()).alias("fin"),
        F.col("motidfin").cast(IntegerType()).alias("id_motivo_fin"),
        F.current_timestamp().alias("fcreacion")
    )
    
    record_count = df_final.count()
    print(f"Registros a procesar: {record_count:,}")

except Exception as e:
    print(f"ERROR CRÍTICO durante la transformación de {target_full}")
    print(f"Detalle del error: {str(e)}")
    raise e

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
    writer_options={"overwriteSchema": "true"}
)

print(f"âœ… {result}")
print(f"Proceso finalizado: {record_count:,} registros cargados")

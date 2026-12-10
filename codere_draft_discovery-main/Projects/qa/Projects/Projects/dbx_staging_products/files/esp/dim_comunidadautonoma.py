# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de dim_comunidadautonoma (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la dimensión `dim_comunidadautonoma` replicando fielmente la lógica del paquete SSIS `DatosMaestros.dtsx`.
# MAGIC
# MAGIC **IMPORTANTE (MIGRACIÓN LITERAL SSIS):**
# MAGIC *   Este proceso es una migración 1:1 del Data Flow de SSIS.
# MAGIC *   **Target:** `BIDMESP.dim_comunidadautonoma` (Replicando esquema heredado, en staging usamos `ibm`).
# MAGIC *   **Tipo Carga:** Snapshot (Overwrite).
# MAGIC
# MAGIC **Lógica de Negocio (DTSX):**
# MAGIC 1.  **Fuente:** `siccod.xtcomunidad` (Silver Layer).
# MAGIC 2.  **Transformación:** Ninguna / Paso directo.
# MAGIC 3.  **Mapeo Estricto:**
# MAGIC     *   `coaid` -> `id_comunidad`
# MAGIC     *   `coadescri` -> `comunidad`
# MAGIC     *   `coacodsap` -> `codigo_sap`
# MAGIC     *   `coacomosc` -> `compartir_maquinas`
# MAGIC 4.  **Campo Técnico:** `fcreacion` (Timestamp actual).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime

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
SOURCE_TABLE = "xtcomunidad"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "dim_comunidadautonoma"

# Setup logger and config

source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Origen Principal: {source_full}")
print(f"Destino: {target_full}")

# COMMAND ----------

# 1. Leer datos origen
try:
    print("Leyendo tablas origen...")
    df_xtcomunidad = read_catalog(
        spark=spark,
        catalog_name=SOURCE_CATALOG,
        schema_name=SOURCE_SCHEMA,
        table_name=SOURCE_TABLE
    )
except Exception as e:
    print(f"Error leyendo tablas origen: {e}")
    raise e

# COMMAND ----------

# 2. Lógica de Transformación
try:
    print("Iniciando transformaciones...")

    # 2.1 Mapeo estricto SSIS (Sin lógica de negocio adicional)
    df_final = df_xtcomunidad.select(
        F.col("coaid").cast("int").alias("id_comunidad"),
        F.col("coadescri").alias("comunidad"),
        F.col("coacodsap").alias("codigo_sap"),
        F.col("coacomsoc").alias("compartir_maquinas"),
        F.current_timestamp().alias("fcreacion")
    )
    
except Exception as e:
    print(f"Error en transformaciones: {e}")
    raise e

# COMMAND ----------

# 3. Escritura en Destino
try:
    ensure_table(
        spark=spark,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        schema=df_final.schema,
    )
    
    print(f"Escribiendo en {target_full} (Mode: Overwrite)...")
    
    result = overwrite_table(
        df=df_final,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        writer_options={"overwriteSchema": "true"}
    )
    
    print(f"âœ… {result}")
    print("âœ… Carga completada exitosamente.")
except Exception as e:
    print(f"Error escribiendo en destino: {e}")
    raise e

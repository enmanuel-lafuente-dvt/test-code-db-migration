# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de componente_maquina (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `componente_maquina` en la capa de staging.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuentes:**
# MAGIC     *   `siccod.xtcomponente` (componentes de máquina)
# MAGIC     *   `siccod.xttipocompo` (tipos de componente - para descripción)
# MAGIC 2.  **Transformación:**
# MAGIC     *   **JOIN:** xtcomponente INNER JOIN xttipocompo ON tcmid (para obtener descripción tipo)
# MAGIC     *   **Derived Column:** `esgenerico_new` = Si `esgenerico` es NULL â†’ "N", sino mantiene el valor original.
# MAGIC     *   Mapeo directo de columnas origen â†’ destino.
# MAGIC 3.  **Carga (Overwrite):**
# MAGIC     *   **Mode: Overwrite** (TRUNCATE + INSERT - reemplaza todos los datos).
# MAGIC 4.  **Destino:** `ibm.componente_maquina`.

# COMMAND ----------

import pyspark.sql.functions as F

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
SOURCE_TABLE_COMPONENTE = "xtcomponente"
SOURCE_TABLE_TIPOCOMPO = "xttipocompo"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "componente_maquina"

# Setup logger and config

# Referencias completas
source_componente_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE_COMPONENTE}"
source_tipocompo_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE_TIPOCOMPO}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Origen 1: {source_componente_full}")
print(f"Origen 2: {source_tipocompo_full}")
print(f"Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Lectura

# COMMAND ----------

print("Leyendo tablas origen...")
try:
    df_componente = read_catalog(
        spark=spark,
        catalog_name=SOURCE_CATALOG,
        schema_name=SOURCE_SCHEMA,
        table_name=SOURCE_TABLE_COMPONENTE
    )
    
    df_tipocompo = read_catalog(
        spark=spark,
        catalog_name=SOURCE_CATALOG,
        schema_name=SOURCE_SCHEMA,
        table_name=SOURCE_TABLE_TIPOCOMPO
    )
except Exception as e:
    print(f"Error leyendo las tablas origen: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformación

# COMMAND ----------

print("Aplicando transformaciones...")
try:
    # JOIN: xtcomponente INNER JOIN xttipocompo
    df_joined = df_componente.join(
        df_tipocompo.select("tcmid", F.col("tcmdescri").alias("tipo_componente_descri")),
        on="tcmid",
        how="inner"
    )
    
    # Derived Column: esgenerico â†’ generico (NULL â†’ "N")
    df_transformed = df_joined.withColumn(
        "generico_clean",
        F.when(F.col("esgenerico").isNull(), "N").otherwise(F.col("esgenerico"))
    )
    
    # Mapeo final de columnas
    df_final = df_transformed.select(
        F.col("comid").alias("id_commaq"),
        F.col("comdescri").alias("componente"),
        F.col("tipo_componente_descri").alias("tipo_componente"),
        F.col("generico_clean").alias("generico"),
        F.col("comafecreca").alias("afecta_a_recaudacion")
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

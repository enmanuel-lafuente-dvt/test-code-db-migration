# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de dim_tipolocal (Staging)
# MAGIC
# MAGIC Este notebook implementa la carga de la dimensión `dim_tipolocal` replicando la lógica del paquete SSIS `DatosMaestros.dtsx`.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:**
# MAGIC     *   Principal: `siccod.xttipolocal` (Silver Layer).
# MAGIC 2.  **Transformación:**
# MAGIC     *   **Mapeo:** Directo 1:1 según especificación SSIS.
# MAGIC     *   **Campos Calculados:** `fcreacion` (Timestamp actual).
# MAGIC 3.  **Carga (Snapshot):**
# MAGIC     *   **Overwrite:** Carga completa en cada ejecución (Tipo 1).
# MAGIC 4.  **Destino:** `ibm.dim_tipolocal`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType
from datetime import datetime

# COMMAND ----------

from dbx_library.utils import get_spark, get_dbutils
from dbx_library.catalog import get_catalog_name, ensure_table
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
TARGET_TABLE = "dim_tipolocal"
TARGET_QUALIFIED = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

# Setup logger and config

print(f"Origen Principal: {SOURCE_CATALOG}.{SOURCE_SCHEMA}.xttipolocal")
print(f"Destino: {TARGET_QUALIFIED}")
print(f"Entorno: {ENV}")

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

target_schema = StructType([
    StructField("id_tipolocal", IntegerType(), False),
    StructField("abreviatura", StringType(), True),
    StructField("tipo_local", StringType(), True),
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

try:
    print("Leyendo tabla origen...")
    df_xttipolocal = read_catalog(spark, SOURCE_CATALOG, SOURCE_SCHEMA, "xttipolocal")
    
    print("Aplicando transformaciones...")
    df_final = df_xttipolocal.select(
        F.col("tloid").cast("int").alias("id_tipolocal"),
        F.col("tloabrtip").alias("abreviatura"),
        F.col("tlodescri").alias("tipo_local"),
        F.current_timestamp().alias("fcreacion")
    )
    
    count_transformed = df_final.count()
    print(f"Registros transformados: {count_transformed}")
    
except Exception as e:
    print(f"Error en lectura/transformación: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC # Write Target

# COMMAND ----------

try:
    print(f"Escribiendo en {TARGET_QUALIFIED} (modo overwrite)...")
    
    overwrite_table(
        df=df_final,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE
    )
    
    count_final = spark.table(TARGET_QUALIFIED).count()
    print(f"âœ… Carga completada: {count_final} registros")
    
except Exception as e:
    print(f"Error escribiendo en destino: {e}")
    raise e

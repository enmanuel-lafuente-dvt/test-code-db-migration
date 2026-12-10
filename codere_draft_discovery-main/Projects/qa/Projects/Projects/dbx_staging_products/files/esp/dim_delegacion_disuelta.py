# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de dim_delegacion_disuelta (Staging)
# MAGIC
# MAGIC Este notebook carga la dimensión `dim_delegacion_disuelta` con datos fijos de delegaciones disueltas.
# MAGIC
# MAGIC **Lógica de Negocio:**
# MAGIC 1.  **Fuente:** Datos estáticos hardcodeados (21 delegaciones disueltas).
# MAGIC 2.  **Transformación:** Ninguna, datos ya preparados.
# MAGIC 3.  **Carga (Snapshot):**
# MAGIC     *   **Overwrite:** Carga completa en cada ejecución.
# MAGIC 4.  **Destino:** `ibm.dim_delegacion_disuelta`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from datetime import datetime

# Framework imports
from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)

from dbx_library.params import get_env
ENV = get_env()

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "dim_delegacion_disuelta"

# Setup logger and config

target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"Destino: {target_full}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Definir datos fijos de delegaciones disueltas

# COMMAND ----------

# Datos fijos de delegaciones disueltas
data = [
    (1, "DIRECCION GRAL.  ESPAÑA"),
    (10, "DELEGACION TARANCON"),
    (11, "DELEGACION SIN DELEGACION"),
    (13, "DELEGACION TOLEDO"),
    (14, "DELEGACION TOMELLOSO"),
    (19, "DELEGACION RECREATIVOS RUAN"),
    (20, "DELEGACION CORDOBA"),
    (21, "DELEGACION GRANADA"),
    (22, "DELEGACION MALAGA"),
    (24, "DELEGACION ZONA AVILA"),
    (30, "DELEGACION GANDIA"),
    (32, "DELEGACION CIUDAD REAL"),
    (36, "DELEGACION NAVARRA JERICO"),
    (39, "DELEGACION BURGOS"),
    (44, "DELEGACION JULER"),
    (52, "DELEGACION HUELVA"),
    (53, "DELEGACION BURGOS"),
    (58, "DELEGACION SUPER PIK"),
    (59, "DELEGACION BILBAO-BURGOS"),
    (60, "DELEGACION SEVILLA"),
    (85, "DELEGACION NACIONAL")
]

print("=" * 60)
print(f"Total de delegaciones disueltas: {len(data)}")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Crear DataFrame con esquema

# COMMAND ----------

# Definir esquema
schema = StructType([
    StructField("id_delegacion", IntegerType(), nullable=False),
    StructField("delegacion", StringType(), nullable=False)
])

# Crear DataFrame
df_final = spark.createDataFrame(data, schema=schema)

print(f"âœ“ DataFrame creado correctamente")
print(f"Total de registros: {df_final.count()}")
print("\nðŸ“‹ Muestra de datos:")
df_final.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Escritura en Destino

# COMMAND ----------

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
    print(f"âŒ Error escribiendo en destino: {e}")
    raise e

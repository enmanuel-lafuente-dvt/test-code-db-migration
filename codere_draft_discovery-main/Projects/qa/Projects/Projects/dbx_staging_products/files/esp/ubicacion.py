# Databricks notebook source
# MAGIC %md
# MAGIC # Carga: Ubicacion (Staging)
# MAGIC
# MAGIC Este notebook replica la lógica de carga de la tabla maestra `ubicacion` desde el paquete SSIS **DatosMaestros.dtsx**.
# MAGIC
# MAGIC **Fuente:** `siccod.htsitmaq` (Silver Layer - histórico ubicaciones máquinas)
# MAGIC
# MAGIC **Acción SSIS:**
# MAGIC ```sql
# MAGIC TRUNCATE TABLE dbo.ubicacion
# MAGIC ```
# MAGIC
# MAGIC **Lógica:**
# MAGIC - Histórico de ubicaciones de máquinas en locales/huecos
# MAGIC - Incluye fecha_instalacion y fecha_retirada (NULL = ubicación activa)
# MAGIC - Se usa para determinar local_actual y hueco_actual en dim_equipamiento
# MAGIC
# MAGIC **Destino:** `bistgesp_staging.ibm.ubicacion`

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp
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
SOURCE_TABLE = "htsitmaq"

# Target: Staging
BASE_TARGET_CATALOG = "silver_staging"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "ibm"
TARGET_TABLE = "ubicacion"

# Setup logger and config

source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"ðŸ“… Ejecutando carga de ubicacion: {datetime.now()}")
print(f"Origen: {source_full}")
print(f"Destino: {target_full}")

# COMMAND ----------

# Leer desde Silver
try:
    print("ðŸ”„ Cargando desde htsitmaq...")
    df_ubicacion_stg = read_catalog(
        spark=spark,
        catalog_name=SOURCE_CATALOG,
        schema_name=SOURCE_SCHEMA,
        table_name=SOURCE_TABLE
    )
    
    # Filtro: Solo ubicaciones en locales (locid NOT NULL)
    # Similar a dim_ubicacion pero sin excluir almacenes
    df_ubicacion = df_ubicacion_stg.filter(col("locid").isNotNull()).select(
        col("idsitmaq").alias("id_ubicacion"),
        col("maqid").alias("id_maquina"),
        col("locid").alias("id_local"),
        col("hueid").alias("id_hueco"),
        col("fechaentrada").alias("fecha_instalacion"),
        col("fechasalida").alias("fecha_retirada")
    ).withColumn("fcreacion", current_timestamp())
    
    # Ensure table
    ensure_table(
        spark=spark,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        schema=df_ubicacion.schema,
    )
    
    # Escribir en Staging
    result = overwrite_table(
        df=df_ubicacion,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        writer_options={"overwriteSchema": "true"}
    )
    
    print(f"âœ… {result}")
    count = spark.table(target_full).count()
    print(f"âœ… ubicacion cargada: {count:,} registros")
    display(df_ubicacion.limit(10))
    
except Exception as e:
    print(f"âŒ Error cargando ubicacion: {e}")
    raise e

# COMMAND ----------

# Validaciones
print("ðŸ” Validaciones:")

# Ubicaciones activas (fecha_retirada IS NULL)
activas = spark.sql(f"""
    SELECT COUNT(*) as count
    FROM {target_full}
    WHERE fecha_retirada IS NULL
""")
activas_count = activas.first()['count']
print(f"ðŸ“Š Ubicaciones activas (sin fecha_retirada): {activas_count:,}")

# Ubicaciones históricas (fecha_retirada NOT NULL)
historicas = spark.sql(f"""
    SELECT COUNT(*) as count
    FROM {target_full}
    WHERE fecha_retirada IS NOT NULL
""")
historicas_count = historicas.first()['count']
print(f"ðŸ“Š Ubicaciones históricas (con fecha_retirada): {historicas_count:,}")

# Rangos de fechas inválidos
rangos_invalidos = spark.sql(f"""
    SELECT COUNT(*) as count
    FROM {target_full}
    WHERE fecha_instalacion > fecha_retirada AND fecha_retirada IS NOT NULL
""")
invalid_count = rangos_invalidos.first()['count']
print(f"{'âœ…' if invalid_count == 0 else 'âŒ'} Rangos de fecha inválidos: {invalid_count}")

# Máquinas con múltiples ubicaciones activas (problema para dim_equipamiento)
multi_ubicaciones = spark.sql(f"""
    SELECT id_maquina, COUNT(*) as num_ubicaciones
    FROM {target_full}
    WHERE fecha_retirada IS NULL
    GROUP BY id_maquina
    HAVING COUNT(*) > 1
    ORDER BY num_ubicaciones DESC
""")
multi_count = multi_ubicaciones.count()
print(f"{'âš ï¸ ' if multi_count > 0 else 'âœ…'} Máquinas con múltiples ubicaciones activas: {multi_count}")
if multi_count > 0:
    print("(Estas máquinas NO tendrán local_actual/hueco_actual en dim_equipamiento)")
    display(multi_ubicaciones.limit(10))

print("âœ… Carga de ubicacion completada")

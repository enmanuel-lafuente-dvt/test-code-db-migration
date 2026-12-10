# Databricks notebook source
# MAGIC %md
# MAGIC # Carga: Ubicacion Almacen (Staging)
# MAGIC
# MAGIC Este notebook replica la lógica de carga de la tabla maestra `ubicacion_almacen` desde el paquete SSIS **DatosMaestros.dtsx**.
# MAGIC
# MAGIC **Fuente:** `siccod.htsitmaq` (Silver Layer - histórico ubicaciones máquinas)
# MAGIC
# MAGIC **Acción SSIS:**
# MAGIC ```sql
# MAGIC TRUNCATE TABLE dbo.ubicacion_almacen
# MAGIC ```
# MAGIC
# MAGIC **Lógica:**
# MAGIC - Histórico de ubicaciones de máquinas en almacenes (no locales)
# MAGIC - Filtro: `almid IS NOT NULL` (solo almacenes)
# MAGIC - Incluye fecha_entrada y fecha_salida (NULL = ubicación activa en almacén)
# MAGIC - Se usa para análisis de parque y gestión de inventario
# MAGIC
# MAGIC **Destino:** `bistgesp_staging.ibm.ubicacion_almacen`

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
TARGET_TABLE = "ubicacion_almacen"

# Setup logger and config

source_full = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{SOURCE_TABLE}"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"ðŸ“… Ejecutando carga de ubicacion_almacen: {datetime.now()}")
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
    
    # Filtro: Solo ubicaciones en almacenes (almid NOT NULL)
    # Excluye ubicaciones en locales (que van a la tabla ubicacion)
    df_ubicacion_almacen = df_ubicacion_stg.filter(col("almid").isNotNull()).select(
        col("idsitmaq").alias("id_ubicacion"),
        col("maqid").alias("id_maquina"),
        col("almid").alias("id_almacen"),
        col("fechaentrada").alias("fecha_entrada"),
        col("fechasalida").alias("fecha_salida")
    ).withColumn("fcreacion", current_timestamp())
    
    # Ensure table
    ensure_table(
        spark=spark,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        schema=df_ubicacion_almacen.schema,
    )
    
    # Escribir en Staging
    result = overwrite_table(
        df=df_ubicacion_almacen,
        catalog_name=TARGET_CATALOG,
        schema_name=TARGET_SCHEMA,
        table_name=TARGET_TABLE,
        writer_options={"overwriteSchema": "true"}
    )
    
    print(f"âœ… {result}")
    count = spark.table(target_full).count()
    print(f"âœ… ubicacion_almacen cargada: {count:,} registros")
    display(df_ubicacion_almacen.limit(10))
    
except Exception as e:
    print(f"âŒ Error cargando ubicacion_almacen: {e}")
    raise e

# COMMAND ----------

# Validaciones
print("ðŸ” Validaciones:")

# Ubicaciones activas en almacén (fecha_salida IS NULL)
activas = spark.sql(f"""
    SELECT COUNT(*) as count
    FROM {target_full}
    WHERE fecha_salida IS NULL
""")
activas_count = activas.first()['count']
print(f"ðŸ“Š Ubicaciones activas en almacén (sin fecha_salida): {activas_count:,}")

# Ubicaciones históricas en almacén (fecha_salida NOT NULL)
historicas = spark.sql(f"""
    SELECT COUNT(*) as count
    FROM {target_full}
    WHERE fecha_salida IS NOT NULL
""")
historicas_count = historicas.first()['count']
print(f"ðŸ“Š Ubicaciones históricas en almacén (con fecha_salida): {historicas_count:,}")

# Rangos de fechas inválidos
rangos_invalidos = spark.sql(f"""
    SELECT COUNT(*) as count
    FROM {target_full}
    WHERE fecha_entrada > fecha_salida AND fecha_salida IS NOT NULL
""")
invalid_count = rangos_invalidos.first()['count']
print(f"{'âœ…' if invalid_count == 0 else 'âŒ'} Rangos de fecha inválidos: {invalid_count}")

# Distribución por almacén
print("ðŸ“Š Top 10 almacenes con más movimientos:")
top_almacenes = spark.sql(f"""
    SELECT id_almacen, COUNT(*) as num_movimientos
    FROM {target_full}
    GROUP BY id_almacen
    ORDER BY num_movimientos DESC
    LIMIT 10
""")
display(top_almacenes)

print("âœ… Carga de ubicacion_almacen completada")

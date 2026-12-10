# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de fct_sesion_media
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `fct_sesion_media`.
# MAGIC
# MAGIC **LÃ³gica de Negocio:**
# MAGIC 1.  **Fuente:** `dv_silver_staging.ibm.fct_sesiones_contadores` (Delta Lake).
# MAGIC 2.  **Joins:**
# MAGIC     * LEFT JOIN con Dim_Ubicacion (filtrado por fecha_instalacion/fecha_retirada)
# MAGIC     * LEFT JOIN con dim_punto_de_venta
# MAGIC 3.  **TransformaciÃ³n:**
# MAGIC     * Calcula diferencias de partidas (fin - inicio)
# MAGIC     * Suma total de segundos entre hora_correcta y hora_correcta_fin
# MAGIC     * Calcula medias de partidas por mÃ¡quina y local
# MAGIC     * Calcula tiempo medio por partida
# MAGIC     * Filtra sesion_original = 0
# MAGIC 4.  **Carga (Incremental):**
# MAGIC     * **OVERWRITE completo** (tabla agregada pequeÃ±a).
# MAGIC 5.  **Destino:** `dv_silver_staging.ibm.fct_sesion_media`.
# MAGIC
# MAGIC **Flujo:**
# MAGIC - fct_sesiones_contadores â†’ fct_sesion_media
# MAGIC - Esta es la quinta tabla del flujo de sesiones

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import IntegerType, StringType, DecimalType, DoubleType
from delta.tables import DeltaTable

from dbx_library.catalog import ensure_table, get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.readers import read_catalog
from dbx_library.writers import overwrite_table

# COMMAND ----------

spark = get_spark()
dbutils = get_dbutils(spark=spark)
dbutils.widgets.dropdown("RECREATE_TABLE", "false", ["false", "true"])
from dbx_library.params import get_env
ENV = get_env()
RECREATE_TABLE = dbutils.widgets.get("RECREATE_TABLE") == "true"

source_catalog = get_catalog_name(base_catalog="silver_staging", env=ENV)
target_catalog = get_catalog_name(base_catalog="silver_staging", env=ENV)
gold_catalog = get_catalog_name(base_catalog="gold_products", env=ENV)


# COMMAND ----------

target_schema = "ibm"

source_table = f"{source_catalog}.{target_schema}.fct_sesiones_contadores"
target_table = f"{target_catalog}.{target_schema}.fct_sesion_media"
dim_ubicacion_table = f"{source_catalog}.{target_schema}.dim_ubicacion"
dim_punto_venta_table = f"{source_catalog}.{target_schema}.dim_punto_de_venta"

print(f"Origen sesiones: {source_table}")
print(f"Dim UbicaciÃ³n: {dim_ubicacion_table}")
print(f"Dim Punto Venta: {dim_punto_venta_table}")
print(f"Destino: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## DDL - Crear tabla destino si no existe

# COMMAND ----------

# Dropar tabla si se solicita recreaciÃ³n (Ãºtil para resolver conflictos de esquema)
if RECREATE_TABLE:
    print(f"âš ï¸ RECREATE_TABLE=true, eliminando tabla {target_table}...")
    spark.sql(f"DROP TABLE IF EXISTS {target_table}")
    print("âœ… Tabla eliminada")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {target_table} (
    suma BIGINT COMMENT 'Suma total de segundos de todas las sesiones',
    id_maquina STRING,
    id_local STRING,
    media_partidas1a DOUBLE COMMENT 'Media de partidas tipo 1A',
    media_partidas2a DOUBLE COMMENT 'Media de partidas tipo 2A',
    media_partidas3a DOUBLE COMMENT 'Media de partidas tipo 3A',
    total_partidas BIGINT COMMENT 'Total de partidas (suma de 1A + 2A + 3A)',
    tiempo_medio_partidas DOUBLE COMMENT 'Tiempo medio en segundos por partida'
)
USING DELTA
COMMENT 'Tabla agregada de medias por mÃ¡quina y local - CÃ¡lculos de tiempos y partidas promedio'
""")

print(f"âœ… Tabla {target_table} verificada/creada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Leer datos origen

# COMMAND ----------

print("ðŸ“– Leyendo datos desde fct_sesiones_contadores...")
df_sesiones = read_catalog(spark, source_catalog, target_schema, "fct_sesiones_contadores")

print(f"Total registros en fct_sesiones_contadores: {df_sesiones.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificar existencia de tablas dimensiÃ³n

# COMMAND ----------

# Verificar si existen las tablas de dimensiÃ³n
dim_ubicacion_exists = spark.catalog.tableExists(dim_ubicacion_table)
dim_punto_venta_exists = spark.catalog.tableExists(dim_punto_venta_table)

if dim_ubicacion_exists:
    print(f"âœ… Dim_Ubicacion encontrada: {dim_ubicacion_table}")
    df_ubicacion = spark.table(dim_ubicacion_table)
else:
    print(f"âš ï¸ Dim_Ubicacion NO encontrada: {dim_ubicacion_table}")
    print(f"   Intentando buscar en silver_staging...")
    dim_ubicacion_table_alt = f"{source_catalog}.{target_schema}.dim_ubicacion"
    if spark.catalog.tableExists(dim_ubicacion_table_alt):
        print(f"âœ… Encontrada en: {dim_ubicacion_table_alt}")
        df_ubicacion = spark.table(dim_ubicacion_table_alt)
        dim_ubicacion_exists = True
    else:
        print(f"âŒ No se encuentra Dim_Ubicacion. Se continuarÃ¡ sin join.")
        dim_ubicacion_exists = False

if dim_punto_venta_exists:
    print(f"âœ… dim_punto_de_venta encontrada: {dim_punto_venta_table}")
    df_punto_venta = spark.table(dim_punto_venta_table)
else:
    print(f"âš ï¸ dim_punto_de_venta NO encontrada: {dim_punto_venta_table}")
    print(f"   Intentando buscar en silver_staging...")
    dim_punto_venta_table_alt = f"{source_catalog}.{target_schema}.dim_punto_de_venta"
    if spark.catalog.tableExists(dim_punto_venta_table_alt):
        print(f"âœ… Encontrada en: {dim_punto_venta_table_alt}")
        df_punto_venta = spark.table(dim_punto_venta_table_alt)
        dim_punto_venta_exists = True
    else:
        print(f"âŒ No se encuentra dim_punto_de_venta. Se continuarÃ¡ sin join.")
        dim_punto_venta_exists = False

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular diferencias de partidas

# COMMAND ----------

print("ðŸ”„ Calculando diferencias de partidas...")

# IMPORTANTE: NO usar COALESCE aquÃ­ para respetar la lÃ³gica SQL original
# En SQL Server: -Partidas1A + Partidas1A_fin
# Si alguno es NULL, el resultado es NULL y SUM() lo ignora
df_with_diff = df_sesiones \
    .withColumn("diferencias_Partidas1A", 
        F.col("Partidas1A_fin").cast("bigint") - F.col("Partidas1A").cast("bigint")
    ) \
    .withColumn("diferencias_Partidas2A",
        F.col("Partidas2A_fin").cast("bigint") - F.col("Partidas2A").cast("bigint")
    ) \
    .withColumn("diferencias_Partidas3A",
        F.col("Partidas3A_fin").cast("bigint") - F.col("Partidas3A").cast("bigint")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## JOIN con dimensiones

# COMMAND ----------

print("ðŸ”— Realizando JOINs con dimensiones...")

# LEFT JOIN con Dim_Ubicacion
if dim_ubicacion_exists:
    # JOIN condiciÃ³n: 
    # se.id_maquina = U.id_maquina
    # AND CONVERT(DATE, se.fecha) BETWEEN U.fecha_instalacion AND ISNULL(U.fecha_retirada, GETDATE())
    
    df_with_ubicacion = df_with_diff.alias("se").join(
        df_ubicacion.alias("U"),
        (F.col("se.id_maquina") == F.col("U.id_maquina")) &
        (F.to_date(F.col("se.fecha"), "yyyy-MM-dd") >= F.col("U.fecha_instalacion")) &
        (F.to_date(F.col("se.fecha"), "yyyy-MM-dd") <= F.coalesce(F.col("U.fecha_retirada"), F.current_date())),
        "left"
    ).select(
        F.col("se.*"),
        F.col("U.id_local")
    )
else:
    # Si no existe Dim_Ubicacion, crear columna id_local como null
    df_with_ubicacion = df_with_diff.withColumn("id_local", F.lit(None).cast(StringType()))

print(f"Registros despuÃ©s de JOIN con Ubicacion: {df_with_ubicacion.count():,}")

# COMMAND ----------

# LEFT JOIN con dim_punto_de_venta (si existe)
if dim_punto_venta_exists:
    df_with_punto_venta = df_with_ubicacion.alias("se").join(
        df_punto_venta.alias("PdV"),
        F.col("se.id_local") == F.col("PdV.id_local"),
        "left"
    ).select("se.*")
else:
    df_with_punto_venta = df_with_ubicacion

print(f"Registros despuÃ©s de JOIN con Punto de Venta: {df_with_punto_venta.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filtrar por sesion_original = 0

# COMMAND ----------

print("ðŸ” Filtrando por sesion_original = 0...")

df_filtered = df_with_punto_venta.filter(F.col("sesion_original") == 0)

print(f"Registros despuÃ©s de filtro sesion_original = 0: {df_filtered.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular diferencia en segundos entre hora_correcta y hora_correcta_fin

# COMMAND ----------

print("â±ï¸ Calculando diferencias de tiempo en segundos...")

# DATEDIFF(SECOND, hora_correcta, hora_correcta_fin)
# En Spark: unix_timestamp(hora_fin) - unix_timestamp(hora_inicio)
# Pero primero necesitamos convertir fecha + hora a timestamp

df_with_seconds = df_filtered \
    .withColumn("timestamp_inicio", F.col("fecha_h_1")) \
    .withColumn("timestamp_fin", F.col("fecha_h_2")) \
    .withColumn("segundos_sesion",
        F.when(
            (F.col("timestamp_fin").isNotNull()) & (F.col("timestamp_inicio").isNotNull()),
            F.unix_timestamp(F.col("timestamp_fin")) - F.unix_timestamp(F.col("timestamp_inicio"))
        ).otherwise(0)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## AgregaciÃ³n por id_maquina e id_local

# COMMAND ----------

print("ðŸ“Š Agregando por id_maquina e id_local...")

df_aggregated = df_with_seconds.groupBy("id_maquina", "id_local").agg(
    F.sum(F.col("segundos_sesion")).alias("suma"),
    (F.sum(F.col("diferencias_Partidas1A")) / F.count("*")).alias("media_partidas1a"),
    (F.sum(F.col("diferencias_Partidas2A")) / F.count("*")).alias("media_partidas2a"),
    (F.sum(F.col("diferencias_Partidas3A")) / F.count("*")).alias("media_partidas3a"),
    F.coalesce(
        F.sum(F.col("diferencias_Partidas1A")) + F.sum(F.col("diferencias_Partidas2A")) + F.sum(F.col("diferencias_Partidas3A")),
        F.lit(0)
    ).alias("total_partidas")
)

print(f"Registros despuÃ©s de agregaciÃ³n: {df_aggregated.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular tiempo_medio_partidas

# COMMAND ----------

print("ðŸ”„ Calculando tiempo medio por partida...")

df_final = df_aggregated \
    .withColumn("tiempo_medio_partidas",
        F.when(F.col("total_partidas") != 0,
            F.col("suma") / F.col("total_partidas")
        ).otherwise(0)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## SelecciÃ³n de columnas finales

# COMMAND ----------

df_output = df_final.select(
    "suma",
    "id_maquina",
    "id_local",
    "media_partidas1a",
    "media_partidas2a",
    "media_partidas3a",
    "total_partidas",
    "tiempo_medio_partidas"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga a tabla destino (OVERWRITE)

# COMMAND ----------

print(f"ðŸ’¾ Sobrescribiendo tabla {target_table} con {df_output.count():,} registros...")

# Como es una tabla agregada pequeÃ±a, usamos OVERWRITE completo
df_output.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(target_table)

print("âœ… Carga completada exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## VerificaciÃ³n final

# COMMAND ----------

total_registros = spark.sql(f"SELECT COUNT(*) as total FROM {target_table}").collect()[0]["total"]
print(f"ðŸ“Š Total registros en {target_table}: {total_registros:,}")

# Mostrar estadÃ­sticas
print("\nðŸ“‹ EstadÃ­sticas de la tabla:")
spark.sql(f"""
    SELECT 
        COUNT(DISTINCT id_maquina) as total_maquinas,
        COUNT(DISTINCT id_local) as total_locales,
        SUM(total_partidas) as suma_total_partidas,
        AVG(tiempo_medio_partidas) as promedio_tiempo_por_partida,
        MAX(tiempo_medio_partidas) as max_tiempo_medio,
        MIN(tiempo_medio_partidas) as min_tiempo_medio
    FROM {target_table}
""").display()

# Mostrar muestra de registros
print("\nðŸ“‹ Muestra de registros:")
spark.sql(f"""
    SELECT id_maquina, id_local, suma, total_partidas, 
           ROUND(tiempo_medio_partidas, 2) as tiempo_medio_seg,
           ROUND(media_partidas1a, 2) as media_1a
    FROM {target_table}
    ORDER BY total_partidas DESC
    LIMIT 10
""").display()

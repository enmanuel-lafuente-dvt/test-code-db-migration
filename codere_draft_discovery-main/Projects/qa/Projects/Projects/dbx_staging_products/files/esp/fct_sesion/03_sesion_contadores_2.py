# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de sesion_contadores_2
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `sesion_contadores_2`.
# MAGIC
# MAGIC **LÃ³gica de Negocio:**
# MAGIC 1.  **Fuente:** `dv_silver_staging.ibm.sesion_contadores_aux` (Delta Lake).
# MAGIC 2.  **TransformaciÃ³n:**
# MAGIC     * Selecciona columnas condicionales basadas en el campo `sesion`
# MAGIC     * Si sesion='Inicio' usa las columnas originales, sino usa las columnas con sufijo "_2"
# MAGIC     * Calcula hora_correcta, renombra columnas a nombres finales
# MAGIC     * Aplica DISTINCT
# MAGIC 3.  **Carga (Incremental):**
# MAGIC     * **DELETE + INSERT:** Borra registros >= fecha jornada mÃ¡xima - 2 dÃ­as, luego inserta.
# MAGIC 4.  **Destino:** `dv_silver_staging.ibm.sesion_contadores_2`.
# MAGIC
# MAGIC **Flujo:**
# MAGIC - sesion_contadores_aux â†’ sesion_contadores_2
# MAGIC - Esta es la tercera tabla del flujo de sesiones

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, DateType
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


# COMMAND ----------

target_schema = "ibm"

source_table = f"{source_catalog}.{target_schema}.sesion_contadores_aux"
target_table = f"{target_catalog}.{target_schema}.sesion_contadores_2"

print(f"Origen: {source_table}")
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
    sesion STRING,
    DeviceId STRING,
    hora_correcta STRING,
    fecha DATE,
    id STRING,
    id_maquina STRING,
    EntradaBilletes10 INT,
    EntradaBilletes20 INT,
    EntradaBilletes5 INT,
    EntradaBilletes50 INT,
    EntradaMonedas010 INT,
    EntradaMonedas1 INT,
    EntradaMonedas020 INT,
    EntradaMonedas2 INT,
    EntradaMonedas050 INT,
    protocolo STRING,
    ContadorParcialEntradas INT,
    ContadorParcialSalidas INT,
    ContadorTotalEntradas INT,
    ContadorTotalSalidas INT,
    SalidaBilletes10 INT,
    SalidaBilletes20 INT,
    SalidaBilletes5 INT,
    SalidaBilletes50 INT,
    SalidaMonedas010 INT,
    SalidaMonedas1 INT,
    SalidaMonedas020 INT,
    SalidaMonedas2 INT,
    SalidaMonedas050 INT,
    Partidas1A BIGINT,
    Partidas2A BIGINT,
    Partidas3A BIGINT,
    Credits BIGINT,
    CreditsPlayed BIGINT,
    CreditsWon BIGINT,
    GamesPlayed BIGINT,
    GamesWon BIGINT,
    hora_orden INT,
    FechaJornada DATE,
    sesion_original INT
)
USING DELTA
COMMENT 'Tabla staging de sesiones normalizadas - SelecciÃ³n condicional de valores inicio/fin'
""")

print(f"âœ… Tabla {target_table} verificada/creada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Obtener Ãºltima FechaJornada para carga incremental (- 2 dÃ­as)

# COMMAND ----------

if RECREATE_TABLE:
    print("ðŸ”„ RECREATE_TABLE=true â†’ Carga completa (OVERWRITE)")
    ultima_fecha_jornada = "1900-01-01"
else:
    try:
        max_fecha_result = spark.sql(f"""
            SELECT DATE_SUB(COALESCE(MAX(CAST(FechaJornada AS DATE)), CAST('1900-01-03' AS DATE)), 2) AS UltimaFechaJornada
            FROM {target_table}
        """).collect()
        
        ultima_fecha_jornada = max_fecha_result[0]["UltimaFechaJornada"]
        print(f"ðŸ“… Ãšltima FechaJornada en destino (- 2 dÃ­as): {ultima_fecha_jornada}")
        print(f"   â†’ Se borrarÃ¡n y recargarÃ¡n los Ãºltimos 2 dÃ­as de datos")
    except Exception as e:
        print(f"âš ï¸ No se pudo obtener Ãºltima fecha, iniciando carga completa: {e}")
        ultima_fecha_jornada = "1900-01-01"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Borrar registros a reprocesar (solo si modo incremental)

# COMMAND ----------

if not RECREATE_TABLE:
    try:
        print(f"ðŸ—‘ï¸ Borrando registros con FechaJornada >= {ultima_fecha_jornada}...")
        spark.sql(f"""
            DELETE FROM {target_table}
            WHERE FechaJornada >= '{ultima_fecha_jornada}'
        """)
        print(f"âœ… Registros borrados correctamente")
    except Exception as e:
        print(f"âš ï¸ Error al borrar registros (puede ser normal si la tabla estÃ¡ vacÃ­a): {e}")
else:
    print("â© Saltando DELETE (modo OVERWRITE)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Leer datos origen

# COMMAND ----------

print("ðŸ“– Leyendo datos desde tabla sesion_contadores_aux...")
df_aux = read_catalog(spark, source_catalog, target_schema, "sesion_contadores_aux")

print(f"Total registros en sesion_contadores_aux: {df_aux.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformaciones condicionales

# COMMAND ----------

print("ðŸ”„ Aplicando transformaciones condicionales basadas en campo 'sesion'...")

# LÃ³gica: IIF(sesion='Inicio', columna_original, columna_2)
# Para cada columna, se selecciona el valor apropiado segÃºn si es inicio o fin de sesiÃ³n

df_transformed = df_aux \
    .withColumn("hora_correcta",
        F.when((F.col("sesion") == "Inicio") | (F.col("sesion_original") == 1),
            F.col("hora_1")
        ).otherwise(F.col("hora_2"))
    ) \
    .withColumn("fecha", F.col("fecha_1")) \
    .withColumn("id", F.col("RowKey_2")) \
    .withColumn("id_maquina", F.col("DeviceCode")) \
    .withColumn("EntradaBilletes10",
        F.when(F.col("sesion") == "Inicio", F.col("E_Bill_1000")).otherwise(F.col("E_Bill_1000_2"))
    ) \
    .withColumn("EntradaBilletes20",
        F.when(F.col("sesion") == "Inicio", F.col("E_Bill_2000")).otherwise(F.col("E_Bill_2000_2"))
    ) \
    .withColumn("EntradaBilletes5",
        F.when(F.col("sesion") == "Inicio", F.col("E_Bill_500")).otherwise(F.col("E_Bill_500_2"))
    ) \
    .withColumn("EntradaBilletes50",
        F.when(F.col("sesion") == "Inicio", F.col("E_Bill_5000")).otherwise(F.col("E_Bill_5000_2"))
    ) \
    .withColumn("EntradaMonedas010",
        F.when(F.col("sesion") == "Inicio", F.col("E_Mon_10")).otherwise(F.col("E_Mon_10_2"))
    ) \
    .withColumn("EntradaMonedas1",
        F.when(F.col("sesion") == "Inicio", F.col("E_Mon_100")).otherwise(F.col("E_Mon_100_2"))
    ) \
    .withColumn("EntradaMonedas020",
        F.when(F.col("sesion") == "Inicio", F.col("E_Mon_20")).otherwise(F.col("E_Mon_20_2"))
    ) \
    .withColumn("EntradaMonedas2",
        F.when(F.col("sesion") == "Inicio", F.col("E_Mon_200")).otherwise(F.col("E_Mon_200_2"))
    ) \
    .withColumn("EntradaMonedas050",
        F.when(F.col("sesion") == "Inicio", F.col("E_Mon_50")).otherwise(F.col("E_Mon_50_2"))
    ) \
    .withColumn("protocolo",
        F.when(F.col("sesion") == "Inicio", F.col("Protocol")).otherwise(F.col("Protocol_2"))
    ) \
    .withColumn("ContadorParcialEntradas",
        F.when(F.col("sesion") == "Inicio", F.col("R_Parcial_Ent")).otherwise(F.col("R_Parcial_Ent_2"))
    ) \
    .withColumn("ContadorParcialSalidas",
        F.when(F.col("sesion") == "Inicio", F.col("R_Parcial_Sal")).otherwise(F.col("R_Parcial_Sal_2"))
    ) \
    .withColumn("ContadorTotalEntradas",
        F.when(F.col("sesion") == "Inicio", F.col("R_total___ent")).otherwise(F.col("R_total___ent_2"))
    ) \
    .withColumn("ContadorTotalSalidas",
        F.when(F.col("sesion") == "Inicio", F.col("R_total___sal")).otherwise(F.col("R_total___sal_2"))
    ) \
    .withColumn("SalidaBilletes10",
        F.when(F.col("sesion") == "Inicio", F.col("S_Bill_1000")).otherwise(F.col("S_Bill_1000_2"))
    ) \
    .withColumn("SalidaBilletes20",
        F.when(F.col("sesion") == "Inicio", F.col("S_Bill_2000")).otherwise(F.col("S_Bill_2000_2"))
    ) \
    .withColumn("SalidaBilletes5",
        F.when(F.col("sesion") == "Inicio", F.col("S_Bill_500")).otherwise(F.col("S_Bill_500_2"))
    ) \
    .withColumn("SalidaBilletes50",
        F.when(F.col("sesion") == "Inicio", F.col("S_Bill_5000")).otherwise(F.col("S_Bill_5000_2"))
    ) \
    .withColumn("SalidaMonedas010",
        F.when(F.col("sesion") == "Inicio", F.col("S_Mon_10")).otherwise(F.col("S_Mon_10_2"))
    ) \
    .withColumn("SalidaMonedas1",
        F.when(F.col("sesion") == "Inicio", F.col("S_Mon_100")).otherwise(F.col("S_Mon_100_2"))
    ) \
    .withColumn("SalidaMonedas020",
        F.when(F.col("sesion") == "Inicio", F.col("S_Mon_20")).otherwise(F.col("S_Mon_20_2"))
    ) \
    .withColumn("SalidaMonedas2",
        F.when(F.col("sesion") == "Inicio", F.col("S_Mon_200")).otherwise(F.col("S_Mon_200_2"))
    ) \
    .withColumn("SalidaMonedas050",
        F.when(F.col("sesion") == "Inicio", F.col("S_Mon_50")).otherwise(F.col("S_Mon_50_2"))
    ) \
    .withColumn("Partidas1A",
        F.when(F.col("sesion") == "Inicio", F.col("Tot_Partidas1A")).otherwise(F.col("Tot_Partidas1A_2"))
    ) \
    .withColumn("Partidas2A",
        F.when(F.col("sesion") == "Inicio", F.col("Tot_Partidas2A")).otherwise(F.col("Tot_Partidas2A_2"))
    ) \
    .withColumn("Partidas3A",
        F.when(F.col("sesion") == "Inicio", F.col("Tot_Partidas3A")).otherwise(F.col("Tot_Partidas3A_2"))
    ) \
    .withColumn("Credits",
        F.when(F.col("sesion") == "Inicio", F.col("Credits")).otherwise(F.col("Credits_2"))
    ) \
    .withColumn("CreditsPlayed",
        F.when(F.col("sesion") == "Inicio", F.col("CreditsPlayed")).otherwise(F.col("CreditsPlayed_2"))
    ) \
    .withColumn("CreditsWon",
        F.when(F.col("sesion") == "Inicio", F.col("CreditsWon")).otherwise(F.col("CreditsWon_2"))
    ) \
    .withColumn("GamesPlayed",
        F.when(F.col("sesion") == "Inicio", F.col("GamesPlayed")).otherwise(F.col("GamesPlayed_2"))
    ) \
    .withColumn("GamesWon",
        F.when(F.col("sesion") == "Inicio", F.col("GamesWon")).otherwise(F.col("GamesWon_2"))
    ) \
    .withColumn("hora_orden",
        F.when(F.col("sesion") == "Inicio", F.col("hora_orden")).otherwise(F.col("hora_orden_2"))
    ) \
    .withColumn("FechaJornada",
        F.when(F.col("sesion") == "Inicio", F.col("FechaJornada")).otherwise(F.col("FechaJornada_2"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filtrado incremental

# COMMAND ----------

print("ðŸ” Aplicando filtro incremental...")

if RECREATE_TABLE:
    print("   Modo OVERWRITE: procesando TODOS los registros")
    df_filtered = df_transformed
else:
    print(f"   Modo INCREMENTAL: filtrando FechaJornada >= {ultima_fecha_jornada}")
    df_filtered = df_transformed.filter(
        F.col("FechaJornada") >= F.lit(ultima_fecha_jornada)
    )

print(f"Registros despuÃ©s de filtro incremental: {df_filtered.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## SelecciÃ³n de columnas finales y DISTINCT

# COMMAND ----------

# Seleccionar solo las columnas finales en el orden correcto
df_final = df_filtered.select(
    "sesion",
    "DeviceId",
    "hora_correcta",
    "fecha",
    "id",
    "id_maquina",
    "EntradaBilletes10",
    "EntradaBilletes20",
    "EntradaBilletes5",
    "EntradaBilletes50",
    "EntradaMonedas010",
    "EntradaMonedas1",
    "EntradaMonedas020",
    "EntradaMonedas2",
    "EntradaMonedas050",
    "protocolo",
    "ContadorParcialEntradas",
    "ContadorParcialSalidas",
    "ContadorTotalEntradas",
    "ContadorTotalSalidas",
    "SalidaBilletes10",
    "SalidaBilletes20",
    "SalidaBilletes5",
    "SalidaBilletes50",
    "SalidaMonedas010",
    "SalidaMonedas1",
    "SalidaMonedas020",
    "SalidaMonedas2",
    "SalidaMonedas050",
    F.col("Partidas1A").cast("bigint").alias("Partidas1A"),
    F.col("Partidas2A").cast("bigint").alias("Partidas2A"),
    F.col("Partidas3A").cast("bigint").alias("Partidas3A"),
    "Credits",
    "CreditsPlayed",
    "CreditsWon",
    "GamesPlayed",
    "GamesWon",
    "hora_orden",
    "FechaJornada",
    "sesion_original"
).distinct()

print(f"Registros despuÃ©s de DISTINCT: {df_final.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga a tabla destino

# COMMAND ----------

print(f"ðŸ’¾ Escribiendo registros en {target_table}...")

if RECREATE_TABLE:
    print("   Modo: OVERWRITE (recreando tabla con nuevo esquema)")
    df_final.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(target_table)
else:
    print("   Modo: APPEND (incremental)")
    df_final.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable(target_table)

print("âœ… Carga completada exitosamente")

# COMMAND ----------

# MAGIC %md
# MAGIC ## VerificaciÃ³n final

# COMMAND ----------

total_registros = spark.sql(f"SELECT COUNT(*) as total FROM {target_table}").collect()[0]["total"]
print(f"ðŸ“Š Total registros en {target_table}: {total_registros:,}")

# Mostrar muestra de los Ãºltimos registros cargados
print("\nðŸ“‹ Muestra de registros cargados:")
spark.sql(f"""
    SELECT sesion, id_maquina, hora_correcta, FechaJornada, Credits, sesion_original
    FROM {target_table}
    ORDER BY FechaJornada DESC, id_maquina
    LIMIT 10
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## âœ… Bug corregido
# MAGIC
# MAGIC La query SQL original tenÃ­a un bug en la lÃ­nea de `SalidaMonedas1`:
# MAGIC ```sql
# MAGIC iif(sesion='Inicio',[S_Mon_100],[S_Mon_100]) as [SalidaMonedas1]
# MAGIC ```
# MAGIC
# MAGIC Usaba `S_Mon_100` en ambos casos. Este bug ha sido **corregido** en la implementaciÃ³n PySpark:
# MAGIC ```python
# MAGIC F.when(F.col("sesion") == "Inicio", F.col("S_Mon_100")).otherwise(F.col("S_Mon_100_2"))
# MAGIC ```
# MAGIC
# MAGIC Ahora usa correctamente `S_Mon_100_2` en el otherwise.

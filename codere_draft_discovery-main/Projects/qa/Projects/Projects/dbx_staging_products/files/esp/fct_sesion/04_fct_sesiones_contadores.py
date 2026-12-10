# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de fct_sesiones_contadores
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `fct_sesiones_contadores`.
# MAGIC
# MAGIC **LÃ³gica de Negocio:**
# MAGIC 1.  **Fuente:** `dv_silver_staging.ibm.sesion_contadores_2` (Delta Lake).
# MAGIC 2.  **TransformaciÃ³n:**
# MAGIC     * Aplica LEAD a todas las columnas para obtener valores de fin de sesiÃ³n (_fin)
# MAGIC     * Filtra registros donde hora_correcta_fin >= hora_correcta
# MAGIC     * Filtra solo sesion='Inicio' para tener pares completos
# MAGIC     * Calcula ROW_NUMBER, claves de sesiÃ³n y timestamps completos
# MAGIC 3.  **Carga (Incremental):**
# MAGIC     * **DELETE + INSERT:** Borra registros >= fecha - 2 dÃ­as, luego inserta.
# MAGIC 4.  **Destino:** `dv_silver_staging.ibm.fct_sesiones_contadores`.
# MAGIC
# MAGIC **Flujo:**
# MAGIC - sesion_contadores_2 â†’ fct_sesiones_contadores
# MAGIC - Esta es la cuarta tabla del flujo de sesiones

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import IntegerType, StringType, DateType, TimestampType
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

source_table = f"{source_catalog}.{target_schema}.sesion_contadores_2"
target_table = f"{target_catalog}.{target_schema}.fct_sesiones_contadores"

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
    hora_correcta STRING,
    hora_correcta_fin STRING,
    fecha DATE,
    id STRING,
    id_maquina STRING,
    DeviceId STRING,
    EntradaBilletes10 INT,
    EntradaBilletes10_fin INT,
    EntradaBilletes20 INT,
    EntradaBilletes20_fin INT,
    EntradaBilletes5 INT,
    EntradaBilletes5_fin INT,
    EntradaBilletes50 INT,
    EntradaBilletes50_fin INT,
    EntradaMonedas010 INT,
    EntradaMonedas010_fin INT,
    EntradaMonedas1 INT,
    EntradaMonedas1_fin INT,
    EntradaMonedas020 INT,
    EntradaMonedas020_fin INT,
    EntradaMonedas2 INT,
    EntradaMonedas2_fin INT,
    EntradaMonedas050 INT,
    EntradaMonedas050_fin INT,
    protocolo STRING,
    protocolo_fin STRING,
    ContadorParcialEntradas INT,
    ContadorParcialEntradas_fin INT,
    ContadorParcialSalidas INT,
    ContadorParcialSalidas_fin INT,
    ContadorTotalEntradas INT,
    ContadorTotalEntradas_fin INT,
    ContadorTotalSalidas INT,
    ContadorTotalSalidas_fin INT,
    SalidaBilletes10 INT,
    SalidaBilletes10_fin INT,
    SalidaBilletes20 INT,
    SalidaBilletes20_fin INT,
    SalidaBilletes5 INT,
    SalidaBilletes5_fin INT,
    SalidaBilletes50 INT,
    SalidaBilletes50_fin INT,
    SalidaMonedas010 INT,
    SalidaMonedas010_fin INT,
    SalidaMonedas1 INT,
    SalidaMonedas1_fin INT,
    SalidaMonedas020 INT,
    SalidaMonedas020_fin INT,
    SalidaMonedas2 INT,
    SalidaMonedas2_fin INT,
    SalidaMonedas050 INT,
    SalidaMonedas050_fin INT,
    Partidas1A BIGINT,
    Partidas1A_fin BIGINT,
    Partidas2A BIGINT,
    Partidas2A_fin BIGINT,
    Partidas3A BIGINT,
    Partidas3A_fin BIGINT,
    hora_inicio STRING,
    hora_fin STRING,
    orden BIGINT,
    clave_fecha_sesion STRING,
    clave_maq_fecha_sesion STRING,
    clave_maq_fecha STRING,
    numero INT,
    Credits BIGINT,
    Credits_fin BIGINT,
    CreditsPlayed BIGINT,
    CreditsWon BIGINT,
    GamesPlayed BIGINT,
    GamesWon BIGINT,
    CreditsPlayed_fin BIGINT,
    CreditsWon_fin BIGINT,
    GamesPlayed_fin BIGINT,
    GamesWon_fin BIGINT,
    hora_orden INT,
    FechaJornada DATE,
    fecha_fin DATE,
    fecha_h_1 TIMESTAMP,
    fecha_h_2 TIMESTAMP,
    sesion_original INT
)
USING DELTA
COMMENT 'Tabla de hechos de sesiones con pares inicio/fin usando LEAD'
""")

print(f"âœ… Tabla {target_table} verificada/creada")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Obtener Ãºltima fecha para carga incremental (- 2 dÃ­as)

# COMMAND ----------

if RECREATE_TABLE:
    print("ðŸ”„ RECREATE_TABLE=true â†’ Carga completa (OVERWRITE)")
    ultima_fecha = "1900-01-01"
else:
    try:
        max_fecha_result = spark.sql(f"""
            SELECT DATE_SUB(COALESCE(MAX(CAST(fecha AS DATE)), CAST('1900-01-03' AS DATE)), 2) AS UltimaFecha
            FROM {target_table}
        """).collect()
        
        ultima_fecha = max_fecha_result[0]["UltimaFecha"]
        print(f"ðŸ“… Ãšltima fecha en destino (- 2 dÃ­as): {ultima_fecha}")
        print(f"   â†’ Se borrarÃ¡n y recargarÃ¡n los Ãºltimos 2 dÃ­as de datos")
    except Exception as e:
        print(f"âš ï¸ No se pudo obtener Ãºltima fecha, iniciando carga completa: {e}")
        ultima_fecha = "1900-01-01"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Borrar registros a reprocesar (solo si modo incremental)

# COMMAND ----------

if not RECREATE_TABLE:
    try:
        print(f"ðŸ—‘ï¸ Borrando registros con fecha >= {ultima_fecha}...")
        spark.sql(f"""
            DELETE FROM {target_table}
            WHERE CAST(fecha AS DATE) >= '{ultima_fecha}'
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

print("ðŸ“– Leyendo datos desde tabla sesion_contadores_2...")
df_sesion_contadores_2 = read_catalog(spark, source_catalog, target_schema, "sesion_contadores_2")

print(f"Total registros en sesion_contadores_2: {df_sesion_contadores_2.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aplicar DISTINCT

# COMMAND ----------

df_distinct = df_sesion_contadores_2.distinct()

print(f"Registros despuÃ©s de DISTINCT: {df_distinct.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aplicar LEAD para todas las columnas (_fin)

# COMMAND ----------

print("ðŸ”„ Aplicando window functions LEAD para columnas _fin...")

# Definir ventana: PARTITION BY id_maquina ORDER BY fecha, hora_correcta
window_spec = Window.partitionBy("id_maquina").orderBy("fecha", "hora_correcta")

# Aplicar LEAD a todas las columnas que necesitan versiÃ³n "_fin"
df_with_lead = df_distinct \
    .withColumn("hora_correcta_fin", F.lead("hora_correcta").over(window_spec)) \
    .withColumn("fecha_fin", F.lead("fecha").over(window_spec)) \
    .withColumn("EntradaBilletes10_fin", F.lead("EntradaBilletes10").over(window_spec)) \
    .withColumn("EntradaBilletes20_fin", F.lead("EntradaBilletes20").over(window_spec)) \
    .withColumn("EntradaBilletes5_fin", F.lead("EntradaBilletes5").over(window_spec)) \
    .withColumn("EntradaBilletes50_fin", F.lead("EntradaBilletes50").over(window_spec)) \
    .withColumn("EntradaMonedas010_fin", F.lead("EntradaMonedas010").over(window_spec)) \
    .withColumn("EntradaMonedas1_fin", F.lead("EntradaMonedas1").over(window_spec)) \
    .withColumn("EntradaMonedas020_fin", F.lead("EntradaMonedas020").over(window_spec)) \
    .withColumn("EntradaMonedas2_fin", F.lead("EntradaMonedas2").over(window_spec)) \
    .withColumn("EntradaMonedas050_fin", F.lead("EntradaMonedas050").over(window_spec)) \
    .withColumn("protocolo_fin", F.lead("protocolo").over(window_spec)) \
    .withColumn("ContadorParcialEntradas_fin", F.lead("ContadorParcialEntradas").over(window_spec)) \
    .withColumn("ContadorParcialSalidas_fin", F.lead("ContadorParcialSalidas").over(window_spec)) \
    .withColumn("ContadorTotalEntradas_fin", F.lead("ContadorTotalEntradas").over(window_spec)) \
    .withColumn("ContadorTotalSalidas_fin", F.lead("ContadorTotalSalidas").over(window_spec)) \
    .withColumn("SalidaBilletes10_fin", F.lead("SalidaBilletes10").over(window_spec)) \
    .withColumn("SalidaBilletes20_fin", F.lead("SalidaBilletes20").over(window_spec)) \
    .withColumn("SalidaBilletes5_fin", F.lead("SalidaBilletes5").over(window_spec)) \
    .withColumn("SalidaBilletes50_fin", F.lead("SalidaBilletes50").over(window_spec)) \
    .withColumn("SalidaMonedas010_fin", F.lead("SalidaMonedas010").over(window_spec)) \
    .withColumn("SalidaMonedas1_fin", F.lead("SalidaMonedas1").over(window_spec)) \
    .withColumn("SalidaMonedas020_fin", F.lead("SalidaMonedas020").over(window_spec)) \
    .withColumn("SalidaMonedas2_fin", F.lead("SalidaMonedas2").over(window_spec)) \
    .withColumn("SalidaMonedas050_fin", F.lead("SalidaMonedas050").over(window_spec)) \
    .withColumn("Partidas1A_fin", F.lead("Partidas1A").over(window_spec)) \
    .withColumn("Partidas2A_fin", F.lead("Partidas2A").over(window_spec)) \
    .withColumn("Partidas3A_fin", F.lead("Partidas3A").over(window_spec)) \
    .withColumn("Credits_fin", F.lead("Credits").over(window_spec)) \
    .withColumn("CreditsPlayed_fin", F.lead("CreditsPlayed").over(window_spec)) \
    .withColumn("CreditsWon_fin", F.lead("CreditsWon").over(window_spec)) \
    .withColumn("GamesPlayed_fin", F.lead("GamesPlayed").over(window_spec)) \
    .withColumn("GamesWon_fin", F.lead("GamesWon").over(window_spec)) \
    .withColumn("sesion_original", F.lead("sesion_original").over(window_spec))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filtrar registros vÃ¡lidos

# COMMAND ----------

print("ðŸ” Aplicando filtros...")

# Filtro 1: hora_correcta_fin >= hora_correcta
# Filtro 2: sesion = 'Inicio'
df_filtered = df_with_lead.filter(
    (F.col("hora_correcta_fin") >= F.col("hora_correcta")) &
    (F.col("sesion") == "Inicio")
)

print(f"Registros despuÃ©s de filtros (hora_fin >= hora_inicio y sesion='Inicio'): {df_filtered.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular campos adicionales

# COMMAND ----------

print("ðŸ”„ Calculando campos adicionales...")

# Recrear window_spec para ROW_NUMBER (misma particiÃ³n y orden)
window_row_number = Window.partitionBy("id_maquina").orderBy("hora_correcta", "hora_correcta_fin")

df_with_calcs = df_filtered \
    .withColumn("hora_inicio", F.col("hora_correcta").cast("string")) \
    .withColumn("hora_fin", F.col("hora_correcta_fin").cast("string")) \
    .withColumn("orden", F.row_number().over(window_row_number).cast("bigint")) \
    .withColumn("numero", F.lit(1))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular claves compuestas

# COMMAND ----------

# Window para ROW_NUMBER en claves (PARTITION BY id_maquina ORDER BY hora_correcta)
window_clave = Window.partitionBy("id_maquina").orderBy("hora_correcta")

df_with_keys = df_with_calcs \
    .withColumn("row_num_clave", F.row_number().over(window_clave)) \
    .withColumn("clave_fecha_sesion", 
        F.concat(F.col("fecha"), F.lit(""), F.col("row_num_clave"))
    ) \
    .withColumn("clave_maq_fecha_sesion",
        F.concat(F.col("id_maquina"), F.lit(""), F.col("fecha"), F.lit(""), F.col("row_num_clave"))
    ) \
    .withColumn("clave_maq_fecha",
        F.concat(F.col("id_maquina"), F.lit(""), F.col("fecha"))
    ) \
    .drop("row_num_clave")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calcular timestamps completos

# COMMAND ----------

# fecha_h_1 = CAST(CONVERT(varchar(10), fecha) +' '+ CONVERT(varchar(11), hora_correcta) AS datetime)
# fecha_h_2 = CAST(CONVERT(varchar(10), fecha_fin) +' '+ CONVERT(varchar(11), hora_correcta_fin) AS datetime)

df_with_timestamps = df_with_keys \
    .withColumn("fecha_h_1_str", 
        F.concat(
            F.substring(F.col("fecha"), 1, 10),
            F.lit(" "),
            F.substring(F.col("hora_correcta"), 1, 11)
        )
    ) \
    .withColumn("fecha_h_2_str",
        F.concat(
            F.substring(F.col("fecha_fin"), 1, 10),
            F.lit(" "),
            F.substring(F.col("hora_correcta_fin"), 1, 11)
        )
    ) \
    .withColumn("fecha_h_1", F.to_timestamp(F.col("fecha_h_1_str"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("fecha_h_2", F.to_timestamp(F.col("fecha_h_2_str"), "yyyy-MM-dd HH:mm:ss")) \
    .drop("fecha_h_1_str", "fecha_h_2_str")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filtro incremental

# COMMAND ----------

print(f"ðŸ” Aplicando filtro incremental...")

if RECREATE_TABLE:
    print("   Modo OVERWRITE: procesando TODOS los registros")
    df_incremental = df_with_timestamps
else:
    print(f"   Modo INCREMENTAL: filtrando fecha >= {ultima_fecha}")
    df_incremental = df_with_timestamps.filter(
        F.to_date(F.col("fecha"), "yyyy-MM-dd") >= F.lit(ultima_fecha)
    )

print(f"Registros despuÃ©s de filtro incremental: {df_incremental.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## SelecciÃ³n de columnas finales

# COMMAND ----------

df_final = df_incremental.select(
    "sesion",
    "hora_correcta",
    "hora_correcta_fin",
    "fecha",
    "id",
    "id_maquina",
    "DeviceId",
    "EntradaBilletes10",
    "EntradaBilletes10_fin",
    "EntradaBilletes20",
    "EntradaBilletes20_fin",
    "EntradaBilletes5",
    "EntradaBilletes5_fin",
    "EntradaBilletes50",
    "EntradaBilletes50_fin",
    "EntradaMonedas010",
    "EntradaMonedas010_fin",
    "EntradaMonedas1",
    "EntradaMonedas1_fin",
    "EntradaMonedas020",
    "EntradaMonedas020_fin",
    "EntradaMonedas2",
    "EntradaMonedas2_fin",
    "EntradaMonedas050",
    "EntradaMonedas050_fin",
    "protocolo",
    "protocolo_fin",
    "ContadorParcialEntradas",
    "ContadorParcialEntradas_fin",
    "ContadorParcialSalidas",
    "ContadorParcialSalidas_fin",
    "ContadorTotalEntradas",
    "ContadorTotalEntradas_fin",
    "ContadorTotalSalidas",
    "ContadorTotalSalidas_fin",
    "SalidaBilletes10",
    "SalidaBilletes10_fin",
    "SalidaBilletes20",
    "SalidaBilletes20_fin",
    "SalidaBilletes5",
    "SalidaBilletes5_fin",
    "SalidaBilletes50",
    "SalidaBilletes50_fin",
    "SalidaMonedas010",
    "SalidaMonedas010_fin",
    "SalidaMonedas1",
    "SalidaMonedas1_fin",
    "SalidaMonedas020",
    "SalidaMonedas020_fin",
    "SalidaMonedas2",
    "SalidaMonedas2_fin",
    "SalidaMonedas050",
    "SalidaMonedas050_fin",
    F.col("Partidas1A").cast("bigint").alias("Partidas1A"),
    F.col("Partidas1A_fin").cast("bigint").alias("Partidas1A_fin"),
    F.col("Partidas2A").cast("bigint").alias("Partidas2A"),
    F.col("Partidas2A_fin").cast("bigint").alias("Partidas2A_fin"),
    F.col("Partidas3A").cast("bigint").alias("Partidas3A"),
    F.col("Partidas3A_fin").cast("bigint").alias("Partidas3A_fin"),
    "hora_inicio",
    "hora_fin",
    "orden",
    "clave_fecha_sesion",
    "clave_maq_fecha_sesion",
    "clave_maq_fecha",
    "numero",
    "Credits",
    "Credits_fin",
    "CreditsPlayed",
    "CreditsWon",
    "GamesPlayed",
    "GamesWon",
    "CreditsPlayed_fin",
    "CreditsWon_fin",
    "GamesPlayed_fin",
    "GamesWon_fin",
    "hora_orden",
    "FechaJornada",
    "fecha_fin",
    "fecha_h_1",
    "fecha_h_2",
    "sesion_original"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga a tabla destino

# COMMAND ----------

print(f"ðŸ’¾ Escribiendo {df_final.count():,} registros en {target_table}...")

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
    SELECT id_maquina, fecha, hora_inicio, hora_fin, 
           Credits, Credits_fin, clave_maq_fecha_sesion
    FROM {target_table}
    ORDER BY fecha DESC, id_maquina, hora_inicio
    LIMIT 10
""").display()

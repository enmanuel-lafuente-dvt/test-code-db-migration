# Databricks notebook source
# MAGIC %md
# MAGIC # Carga de sesion_contadores_aux
# MAGIC
# MAGIC Este notebook implementa la carga de la tabla `sesion_contadores_aux`.
# MAGIC
# MAGIC **LÃ³gica de Negocio:**
# MAGIC 1.  **Fuente:** `dv_silver_staging.ibm.sesion_contadores` (Delta Lake).
# MAGIC 2.  **TransformaciÃ³n:**
# MAGIC     * Utiliza window functions (LEAD, LAG) para obtener valores del siguiente/anterior registro por DeviceCode
# MAGIC     * Calcula inicio_sesion y sesion_original basados en InSession
# MAGIC     * Genera columnas duplicadas con sufijo "_2" para el siguiente registro
# MAGIC     * Aplica filtros complejos para identificar inicio/fin de sesiones
# MAGIC 3.  **Carga (Incremental):**
# MAGIC     * **DELETE + INSERT:** Borra registros >= fecha jornada mÃ¡xima - 2 dÃ­as, luego inserta.
# MAGIC 4.  **Destino:** `dv_silver_staging.ibm.sesion_contadores_aux`.
# MAGIC
# MAGIC **Flujo:**
# MAGIC - sesion_contadores â†’ sesion_contadores_aux
# MAGIC - Esta es la segunda tabla del flujo de sesiones

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window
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

source_table = f"{source_catalog}.{target_schema}.sesion_contadores"
target_table = f"{target_catalog}.{target_schema}.sesion_contadores_aux"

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
    DeviceCode STRING,
    DeviceId STRING,
    E_Bill_1000 INT,
    E_Bill_2000 INT,
    E_Bill_500 INT,
    E_Bill_5000 INT,
    E_Mon_10 INT,
    E_Mon_100 INT,
    E_Mon_20 INT,
    E_Mon_200 INT,
    E_Mon_50 INT,
    Protocol STRING,
    R_Parcial_Ent INT,
    R_Parcial_Sal INT,
    R_total___ent INT,
    R_total___sal INT,
    long STRING,
    hora_1 STRING,
    RowKey STRING,
    S_Bill_1000 INT,
    S_Bill_2000 INT,
    S_Bill_500 INT,
    S_Bill_5000 INT,
    S_Mon_10 INT,
    S_Mon_100 INT,
    S_Mon_20 INT,
    S_Mon_200 INT,
    S_Mon_50 INT,
    status BOOLEAN,
    Tot_Partidas1A INT,
    Tot_Partidas2A INT,
    Tot_Partidas3A INT,
    inicio_sesion BIGINT,
    Fech_hor TIMESTAMP,
    RowKey_2 STRING,
    fecha_1 DATE,
    fin_sesion BIGINT,
    hora_sesion TIMESTAMP,
    fecha_2 DATE,
    E_Bill_1000_2 INT,
    E_Bill_2000_2 INT,
    E_Bill_500_2 INT,
    E_Bill_5000_2 INT,
    E_Mon_10_2 INT,
    E_Mon_100_2 INT,
    E_Mon_50_2 INT,
    E_Mon_20_2 INT,
    E_Mon_200_2 INT,
    R_Parcial_Ent_2 INT,
    R_Parcial_Sal_2 INT,
    R_total___ent_2 INT,
    R_total___sal_2 INT,
    hora_2 STRING,
    Protocol_2 STRING,
    S_Bill_1000_2 INT,
    S_Bill_2000_2 INT,
    S_Bill_500_2 INT,
    S_Bill_5000_2 INT,
    S_Mon_100_2 INT,
    S_Mon_10_2 INT,
    S_Mon_20_2 INT,
    S_Mon_200_2 INT,
    S_Mon_50_2 INT,
    Tot_Partidas1A_2 BIGINT,
    Tot_Partidas2A_2 BIGINT,
    Tot_Partidas3A_2 BIGINT,
    sesion STRING,
    Credits BIGINT,
    Credits_2 BIGINT,
    CreditsPlayed BIGINT,
    CreditsWon BIGINT,
    GamesPlayed BIGINT,
    GamesWon BIGINT,
    CreditsPlayed_2 BIGINT,
    CreditsWon_2 BIGINT,
    GamesPlayed_2 BIGINT,
    GamesWon_2 BIGINT,
    hora_orden INT,
    FechaJornada DATE,
    hora_orden_2 INT,
    FechaJornada_2 DATE,
    sesion_original INT,
    sesion_original_final INT
)
USING DELTA
COMMENT 'Tabla staging auxiliar de sesiones con window functions para detectar inicio/fin de sesiÃ³n'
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

print("ðŸ“– Leyendo datos desde tabla sesion_contadores...")
df_sesion_contadores = read_catalog(spark, source_catalog, target_schema, "sesion_contadores")

print(f"Total registros en sesion_contadores: {df_sesion_contadores.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformaciones con Window Functions

# COMMAND ----------

print("ðŸ”„ Aplicando transformaciones con window functions...")

# IMPORTANTE: La tabla puede tener columna "Protocol" o puede no tenerla
# Verificar si existe en el dataframe
columnas_disponibles = df_sesion_contadores.columns

# AÃ±adir Protocol si no existe
if "Protocol" not in columnas_disponibles:
    df_sesion_contadores = df_sesion_contadores.withColumn("Protocol", F.lit(None).cast(StringType()))

if "status" not in columnas_disponibles:
    df_sesion_contadores = df_sesion_contadores.withColumn("status", F.lit(None).cast("boolean"))

# Eliminar duplicados (la query original hace SELECT DISTINCT *)
df_distinct = df_sesion_contadores.distinct()

print(f"Registros despuÃ©s de DISTINCT: {df_distinct.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Paso 1: Window Specification

# COMMAND ----------

# Definir ventana: PARTITION BY DeviceCode ORDER BY long, fecha
window_spec = Window.partitionBy("DeviceCode").orderBy("long", "fecha")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Paso 2: Calcular campos derivados base

# COMMAND ----------

# inicio_sesion = IIF(InSession=2, 0, InSession)
# sesion_original = IIF(InSession=2, 1, 0)
# fecha_1 = CAST(long as date)
# hora_1 = fecha

df_base = df_distinct \
    .withColumn("inicio_sesion", 
        F.when(F.col("InSession") == 2, 0).otherwise(F.col("InSession"))
    ) \
    .withColumn("sesion_original",
        F.when(F.col("InSession") == 2, 1).otherwise(0)
    ) \
    .withColumn("fecha_1", F.to_date(F.col("long"), "yyyy-MM-dd")) \
    .withColumn("hora_1", F.col("fecha"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Paso 3: Aplicar LEAD para siguiente registro (_2)

# COMMAND ----------

# Aplicar LEAD para todas las columnas que necesitan versiÃ³n "_2"
df_with_lead = df_base \
    .withColumn("RowKey_2", F.lead("RowKey").over(window_spec)) \
    .withColumn("Credits_2", F.lead("Credits").over(window_spec)) \
    .withColumn("E_Bill_1000_2", F.lead("E_Bill_1000").over(window_spec)) \
    .withColumn("E_Bill_2000_2", F.lead("E_Bill_2000").over(window_spec)) \
    .withColumn("E_Bill_500_2", F.lead("E_Bill_500").over(window_spec)) \
    .withColumn("E_Bill_5000_2", F.lead("E_Bill_5000").over(window_spec)) \
    .withColumn("E_Mon_10_2", F.lead("E_Mon_10").over(window_spec)) \
    .withColumn("E_Mon_100_2", F.lead("E_Mon_100").over(window_spec)) \
    .withColumn("E_Mon_20_2", F.lead("E_Mon_20").over(window_spec)) \
    .withColumn("E_Mon_200_2", F.lead("E_Mon_200").over(window_spec)) \
    .withColumn("E_Mon_50_2", F.lead("E_Mon_50").over(window_spec)) \
    .withColumn("R_Parcial_Ent_2", F.lead("R_Parcial_Ent").over(window_spec)) \
    .withColumn("R_Parcial_Sal_2", F.lead("R_Parcial_Sal").over(window_spec)) \
    .withColumn("R_total___ent_2", F.lead("R_total___ent").over(window_spec)) \
    .withColumn("R_total___sal_2", F.lead("R_total___sal").over(window_spec)) \
    .withColumn("Protocol_2", F.lead("Protocol").over(window_spec)) \
    .withColumn("S_Bill_1000_2", F.lead("S_Bill_1000").over(window_spec)) \
    .withColumn("S_Bill_2000_2", F.lead("S_Bill_2000").over(window_spec)) \
    .withColumn("S_Bill_500_2", F.lead("S_Bill_500").over(window_spec)) \
    .withColumn("S_Bill_5000_2", F.lead("S_Bill_5000").over(window_spec)) \
    .withColumn("S_Mon_10_2", F.lead("S_Mon_10").over(window_spec)) \
    .withColumn("S_Mon_20_2", F.lead("S_Mon_20").over(window_spec)) \
    .withColumn("S_Mon_50_2", F.lead("S_Mon_50").over(window_spec)) \
    .withColumn("S_Mon_100_2", F.lead("S_Mon_100").over(window_spec)) \
    .withColumn("S_Mon_200_2", F.lead("S_Mon_200").over(window_spec)) \
    .withColumn("Tot_Partidas1A_2", F.lead("Tot_Partidas1A").over(window_spec)) \
    .withColumn("Tot_Partidas2A_2", F.lead("Tot_Partidas2A").over(window_spec)) \
    .withColumn("Tot_Partidas3A_2", F.lead("Tot_Partidas3A").over(window_spec)) \
    .withColumn("CreditsPlayed_2", F.lead("CreditsPlayed").over(window_spec)) \
    .withColumn("CreditsWon_2", F.lead("CreditsWon").over(window_spec)) \
    .withColumn("GamesPlayed_2", F.lead("GamesPlayed").over(window_spec)) \
    .withColumn("GamesWon_2", F.lead("GamesWon").over(window_spec))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Paso 4: Calcular campos condicionales con LEAD

# COMMAND ----------

# LÃ³gica: IIF(InSession=2 OR InSession=1, LEAD(columna), columna)
# Esto significa: si inicio_sesion es 1 o InSession es 2, tomar el siguiente valor, sino el actual

df_with_conditional_lead = df_with_lead \
    .withColumn("fin_sesion",
        F.when((F.col("InSession") == 2) | (F.col("InSession") == 1),
            F.lead("InSession").over(window_spec)
        ).otherwise(F.col("InSession"))
    ) \
    .withColumn("hora_sesion",
        F.when((F.col("InSession") == 2) | (F.col("InSession") == 1),
            F.lead("Fech_hor").over(window_spec)
        ).otherwise(F.col("Fech_hor"))
    ) \
    .withColumn("fecha_2",
        F.when((F.col("InSession") == 2) | (F.col("InSession") == 1),
            F.lead(F.to_date(F.col("long"), "yyyy-MM-dd")).over(window_spec)
        ).otherwise(F.to_date(F.col("long"), "yyyy-MM-dd"))
    ) \
    .withColumn("hora_2",
        F.when((F.col("InSession") == 2) | (F.col("InSession") == 1),
            F.lead("fecha").over(window_spec)
        ).otherwise(F.col("fecha"))
    ) \
    .withColumn("hora_orden_2",
        F.when((F.col("InSession") == 2) | (F.col("InSession") == 1),
            F.lead("hora_orden").over(window_spec)
        ).otherwise(F.col("hora_orden"))
    ) \
    .withColumn("FechaJornada_2",
        F.when((F.col("InSession") == 2) | (F.col("InSession") == 1),
            F.lead("FechaJornada").over(window_spec)
        ).otherwise(F.col("FechaJornada"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Paso 5: Aplicar LAG para fin_sesion_2

# COMMAND ----------

# fin_sesion_2 = LAG(InSession) OVER (PARTITION BY DeviceCode ORDER BY long, fecha)
df_with_lag = df_with_conditional_lead \
    .withColumn("fin_sesion_2", F.lag("InSession").over(window_spec))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filtrados complejos

# COMMAND ----------

print("ðŸ” Aplicando filtros complejos...")

# Filtro 1: ((inicio_sesion=0 and (fin_sesion_2<>0)) or (fin_sesion_2<>1 and inicio_sesion=1))
# Filtro 2: (fecha_1=fecha_2 or (fecha_1<>fecha_2 and substring(hora_2,1,1)=0 and substring(hora_2,2,1)<4))
# Filtro 3: cast(FechaJornada as date) >= ultima_fecha_jornada (solo si incremental)

df_base_filtered = df_with_lag.filter(
    # Filtro 1
    (
        ((F.col("inicio_sesion") == 0) & (F.col("fin_sesion_2") != 0)) |
        ((F.col("fin_sesion_2") != 1) & (F.col("inicio_sesion") == 1))
    ) &
    # Filtro 2: validaciÃ³n de fechas consecutivas
    (
        (F.col("fecha_1") == F.col("fecha_2")) |
        (
            (F.col("fecha_1") != F.col("fecha_2")) &
            (F.substring(F.col("hora_2"), 1, 1) == "0") &
            (F.substring(F.col("hora_2"), 2, 1).cast("int") < 4)
        )
    )
)

# Filtro 3: Incremental - Solo si NO es RECREATE_TABLE
if RECREATE_TABLE:
    print("   Modo OVERWRITE: procesando TODOS los registros")
    df_filtered = df_base_filtered
else:
    print(f"   Modo INCREMENTAL: filtrando FechaJornada >= {ultima_fecha_jornada}")
    df_filtered = df_base_filtered.filter(
        F.col("FechaJornada") >= F.lit(ultima_fecha_jornada)
    )

print(f"Registros despuÃ©s de filtros: {df_filtered.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Paso 6: Calcular columnas finales

# COMMAND ----------

# sesion = IIF(inicio_sesion=1, 'Inicio', 'Fin')
# sesion_original_final = IIF(sesion_original=1 AND inicio_sesion<>1, 1, 0)

df_final = df_filtered \
    .withColumn("sesion",
        F.when(F.col("inicio_sesion") == 1, F.lit("Inicio")).otherwise(F.lit("Fin"))
    ) \
    .withColumn("sesion_original_final",
        F.when((F.col("sesion_original") == 1) & (F.col("inicio_sesion") != 1), 1).otherwise(0)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## SelecciÃ³n de columnas finales

# COMMAND ----------

# Seleccionar columnas en el orden del DDL
df_output = df_final.select(
    "DeviceCode",
    "DeviceId",
    "E_Bill_1000",
    "E_Bill_2000",
    "E_Bill_500",
    "E_Bill_5000",
    "E_Mon_10",
    "E_Mon_100",
    "E_Mon_20",
    "E_Mon_200",
    "E_Mon_50",
    "Protocol",
    "R_Parcial_Ent",
    "R_Parcial_Sal",
    "R_total___ent",
    "R_total___sal",
    "long",
    "hora_1",
    "RowKey",
    "S_Bill_1000",
    "S_Bill_2000",
    "S_Bill_500",
    "S_Bill_5000",
    "S_Mon_10",
    "S_Mon_100",
    "S_Mon_20",
    "S_Mon_200",
    "S_Mon_50",
    "status",
    "Tot_Partidas1A",
    "Tot_Partidas2A",
    "Tot_Partidas3A",
    "inicio_sesion",
    "Fech_hor",
    "RowKey_2",
    "fecha_1",
    "fin_sesion",
    "hora_sesion",
    "fecha_2",
    "E_Bill_1000_2",
    "E_Bill_2000_2",
    "E_Bill_500_2",
    "E_Bill_5000_2",
    "E_Mon_10_2",
    "E_Mon_100_2",
    "E_Mon_50_2",
    "E_Mon_20_2",
    "E_Mon_200_2",
    "R_Parcial_Ent_2",
    "R_Parcial_Sal_2",
    "R_total___ent_2",
    "R_total___sal_2",
    "hora_2",
    "Protocol_2",
    "S_Bill_1000_2",
    "S_Bill_2000_2",
    "S_Bill_500_2",
    "S_Bill_5000_2",
    "S_Mon_100_2",
    "S_Mon_10_2",
    "S_Mon_20_2",
    "S_Mon_200_2",
    "S_Mon_50_2",
    "Tot_Partidas1A_2",
    "Tot_Partidas2A_2",
    "Tot_Partidas3A_2",
    "sesion",
    "Credits",
    "Credits_2",
    "CreditsPlayed",
    "CreditsWon",
    "GamesPlayed",
    "GamesWon",
    "CreditsPlayed_2",
    "CreditsWon_2",
    "GamesPlayed_2",
    "GamesWon_2",
    "hora_orden",
    "FechaJornada",
    "hora_orden_2",
    "FechaJornada_2",
    "sesion_original",
    "sesion_original_final"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Carga a tabla destino

# COMMAND ----------

print(f"ðŸ’¾ Escribiendo {df_output.count():,} registros en {target_table}...")

if RECREATE_TABLE:
    print("   Modo: OVERWRITE (recreando tabla con nuevo esquema)")
    df_output.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(target_table)
else:
    print("   Modo: APPEND (incremental)")
    df_output.write \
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
    SELECT DeviceCode, DeviceId, inicio_sesion, sesion, FechaJornada, sesion_original_final
    FROM {target_table}
    ORDER BY FechaJornada DESC, DeviceCode
    LIMIT 10
""").display()

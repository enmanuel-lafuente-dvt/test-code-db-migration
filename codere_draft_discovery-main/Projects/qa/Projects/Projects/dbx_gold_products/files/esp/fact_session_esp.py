# Databricks notebook source
# MAGIC %md
# MAGIC # fct_sessions_esp - Sesiones de Juego
# MAGIC
# MAGIC **Query original:** `dataset20_sesions` &nbsp;|&nbsp; **Tabla Gold:** `fact_session_esp`
# MAGIC
# MAGIC ## Descripción
# MAGIC Este informe extrae información detallada de sesiones de juego,
# MAGIC incluyendo CoinIn, CoinOut, Win y partidas jugadas por sesión.
# MAGIC
# MAGIC ## Fuentes de datos
# MAGIC - `dv_silver_staging.ibm.fct_sesion`
# MAGIC - `dv_silver_staging.ibm.dim_punto_de_venta` 
# MAGIC - `dv_silver_staging.ibm.dim_equipamiento`
# MAGIC
# MAGIC ## Destino
# MAGIC - **Tabla Gold**: `{catalog}_gold_products.slots.fact_session_esp`
# MAGIC
# MAGIC ## Estrategia de Carga
# MAGIC - **Carga Incremental**: DELETE + INSERT de últimos 2 días
# MAGIC - **Parámetros**: FECHA_INICIO (default: 2025-01-01) y FECHA_FIN (default: hoy)
# MAGIC - **Filtro**: Mantiene datos desde FECHA_INICIO hasta FECHA_FIN
# MAGIC - **Carga física**: Solo reprocesa últimos 2 días (eficiente)

# COMMAND ----------

import pyspark.sql.functions as F
from datetime import datetime, timedelta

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

# Parámetros
dbutils.widgets.dropdown("ENV", "dev", ["dev", "qa", "prod"])
dbutils.widgets.dropdown("RECREATE_TABLE", "false", ["false", "true"])
dbutils.widgets.text("FECHA_INICIO", "2025-01-01")  # Inicio histórico por defecto
dbutils.widgets.text("FECHA_FIN", "")  # Vacío = hasta hoy

ENV = dbutils.widgets.get("ENV")
RECREATE_TABLE = dbutils.widgets.get("RECREATE_TABLE") == "true"
FECHA_INICIO = dbutils.widgets.get("FECHA_INICIO")
FECHA_FIN = dbutils.widgets.get("FECHA_FIN")

# Si FECHA_FIN está vacía, usar fecha actual
if not FECHA_FIN or FECHA_FIN.strip() == "":
    FECHA_FIN = datetime.now().strftime("%Y-%m-%d")
    print(f"📅 FECHA_FIN no especificada, usando hoy: {FECHA_FIN}")

# Source: Silver Staging  
BASE_SOURCE_CATALOG = "silver_staging"
SOURCE_CATALOG = get_catalog_name(base_catalog=BASE_SOURCE_CATALOG, env=ENV)
SOURCE_SCHEMA = "ibm"

# Target: Gold Products
BASE_TARGET_CATALOG = "gold_products"
TARGET_CATALOG = get_catalog_name(base_catalog=BASE_TARGET_CATALOG, env=ENV)
TARGET_SCHEMA = "slots"
TARGET_TABLE = "fact_session_esp"


# Referencias completas
source_fct_sesion = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.fct_sesion"
dim_pdv = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_punto_de_venta"
dim_maquina = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.dim_equipamiento"
target_full = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"

print(f"País: ESP")
print(f"Env: {ENV}")
print(f"RECREATE_TABLE: {RECREATE_TABLE}")
print(f"Fuente Sesiones: {source_fct_sesion}")
print(f"Dim PdV: {dim_pdv}")
print(f"Dim Máquina: {dim_maquina}")
print(f"Destino: {target_full}")
print(f"Rango Completo: {FECHA_INICIO} a {FECHA_FIN}")

# COMMAND ----------

# MAGIC %md
# MAGIC # DDL - Crear/Verificar Tabla Destino

# COMMAND ----------

# Dropar tabla si se solicita recreación (para carga histórica inicial)
if RECREATE_TABLE:
    print(f"⚠️ RECREATE_TABLE=true, eliminando tabla {target_full}...")
    spark.sql(f"DROP TABLE IF EXISTS {target_full}")
    print("✅ Tabla eliminada")

# Crear tabla si no existe (Delta Lake la creará automáticamente en el primer write)
print(f"✅ Tabla {target_full} será creada/verificada al escribir")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Obtener última fecha para carga incremental

# COMMAND ----------

try:
    # Obtener fecha máxima - 2 días para reprocesar ventana de seguridad
    max_fecha_result = spark.sql(f"""
        SELECT DATE_SUB(COALESCE(MAX(CAST(start_date AS DATE)), CAST('1900-01-03' AS DATE)), 2) AS UltimaFecha
        FROM {target_full}
    """).collect()
    
    ultima_fecha = max_fecha_result[0]["UltimaFecha"]
    print(f"📅 Última fecha en destino (- 2 días): {ultima_fecha}")
    print(f"   → Se borrarán y recargarán los últimos 2 días de datos")
except Exception as e:
    print(f"⚠️ No se pudo obtener última fecha (tabla vacía o no existe): {e}")
    ultima_fecha = FECHA_INICIO  # Si no existe la tabla, usar FECHA_INICIO
    print(f"   → Se usará FECHA_INICIO como punto de partida: {ultima_fecha}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificar existencia de tablas

# COMMAND ----------

# Verificar si existen las tablas
tables_info = {}

for table_name, table_path in [
    ("fct_sesion", source_fct_sesion),
    ("dim_punto_de_venta", dim_pdv),
    ("dim_equipamiento", dim_maquina)
]:
    if spark.catalog.tableExists(table_path):
        print(f"✅ {table_name} encontrada: {table_path}")
        tables_info[table_name] = {"exists": True, "path": table_path}
    else:
        # Buscar en silver_staging como alternativa
        alt_path = f"{SOURCE_CATALOG}.{SOURCE_SCHEMA}.{table_name}"
        if spark.catalog.tableExists(alt_path):
            print(f"✅ {table_name} encontrada (alternativa): {alt_path}")
            tables_info[table_name] = {"exists": True, "path": alt_path}
        else:
            print(f"❌ {table_name} NO encontrada")
            tables_info[table_name] = {"exists": False, "path": None}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Leer datos fuente

# COMMAND ----------

print("📖 Leyendo datos desde fct_sesion...")

if not tables_info["fct_sesion"]["exists"]:
    raise Exception(f"Tabla fuente fct_sesion no encontrada")

df_sesion = spark.table(tables_info["fct_sesion"]["path"])

print(f"Total registros en fct_sesion: {df_sesion.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## JOIN con dimensiones

# COMMAND ----------

print("🔗 Realizando JOINs con dimensiones...")

# JOIN con dim_punto_de_venta
if tables_info["dim_punto_de_venta"]["exists"]:
    df_pdv = spark.table(tables_info["dim_punto_de_venta"]["path"])
    df_with_pdv = df_sesion.alias("A").join(
        df_pdv.alias("B"),
        F.col("A.id_local") == F.col("B.id_local"),
        "left"
    ).select(
        F.col("A.*"),
        F.col("B.canal_de_negocio")
    )
else:
    print("⚠️ dim_punto_de_venta no encontrada, continuando sin canal_de_negocio")
    df_with_pdv = df_sesion.withColumn("canal_de_negocio", F.lit(None).cast("string"))

# JOIN con dim_equipamiento (dim_maquina)
if tables_info["dim_equipamiento"]["exists"]:
    df_maquina = spark.table(tables_info["dim_equipamiento"]["path"])
    df_with_dims = df_with_pdv.alias("A").join(
        df_maquina.alias("D"),
        F.col("A.id_maquina") == F.col("D.id_maquina"),
        "left"
    ).select(
        F.col("A.*"),
        F.col("D.tipo_maquina")
    )
else:
    print("⚠️ dim_equipamiento no encontrada, continuando sin tipo_maquina")
    df_with_dims = df_with_pdv.withColumn("tipo_maquina", F.lit(None).cast("string"))

print(f"Registros después de JOINs: {df_with_dims.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filtros iniciales

# COMMAND ----------

print("🔍 Aplicando filtros iniciales...")

df_filtered = df_with_dims.filter(
    # fecha_h_1 >= '2022-08-01'
    (F.col("fecha_h_1") >= F.lit("2022-08-01")) &
    # sesion_original IN (0, 1)
    (F.col("sesion_original").isin([0, 1])) &
    # canal_de_negocio IN ('HOSTELERIA', 'HOTELES', 'OTROS')
    (F.col("canal_de_negocio").isin(['HOSTELERIA', 'HOTELES', 'OTROS'])) &
    # tipo_maquina = 'B'
    (F.col("tipo_maquina") == 'B')
)

print(f"Registros después de filtros iniciales: {df_filtered.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transformaciones y cálculos

# COMMAND ----------

print("💶 Calculando CoinIn, CoinOut y Win...")

# CoinIn = suma de todas las entradas multiplicadas por su valor
df_calcs = df_filtered \
    .withColumn("CoinIn",
        F.round(
            (0.1 * F.col("diferencias_EntradaMonedas010").cast("decimal(18,2)")) +
            (0.2 * F.col("diferencias_EntradaMonedas020").cast("decimal(18,2)")) +
            (0.5 * F.col("diferencias_EntradaMonedas050").cast("decimal(18,2)")) +
            (1.0 * F.col("diferencias_EntradaMonedas1").cast("decimal(18,2)")) +
            (2.0 * F.col("diferencias_EntradaMonedas2").cast("decimal(18,2)")) +
            (5.0 * F.col("diferencias_EntradaBilletes5").cast("decimal(18,2)")) +
            (10.0 * F.col("diferencias_EntradaBilletes10").cast("decimal(18,2)")) +
            (20.0 * F.col("diferencias_EntradaBilletes20").cast("decimal(18,2)")) +
            (50.0 * F.col("diferencias_EntradaBilletes50").cast("decimal(18,2)"))
        , 2)
    ) \
    .withColumn("CoinOut",
        F.round(
            (0.1 * F.col("diferencias_SalidaMonedas010").cast("decimal(18,2)")) +
            (0.2 * F.col("diferencias_SalidaMonedas020").cast("decimal(18,2)")) +
            (0.5 * F.col("diferencias_SalidaMonedas050").cast("decimal(18,2)")) +
            (1.0 * F.col("diferencias_SalidaMonedas1").cast("decimal(18,2)")) +
            (2.0 * F.col("diferencias_SalidaMonedas2").cast("decimal(18,2)")) +
            (5.0 * F.col("diferencias_SalidaBilletes5").cast("decimal(18,2)")) +
            (10.0 * F.col("diferencias_SalidaBilletes10").cast("decimal(18,2)")) +
            (20.0 * F.col("diferencias_SalidaBilletes20").cast("decimal(18,2)")) +
            (50.0 * F.col("diferencias_SalidaBilletes50").cast("decimal(18,2)"))
        , 2)
    ) \
    .withColumn("Win",
        F.round(F.col("CoinIn") - F.col("CoinOut"), 2)
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Selección y renombrado de columnas finales

# COMMAND ----------

print("📋 Seleccionando columnas finales...")

df_final = df_calcs.select(
    F.lit("España").alias("country"),
    F.col("id_maquina").alias("slot_id"),
    F.col("id_local").alias("hall_id"),
    F.col("fecha_h_1").alias("start_date"),
    F.col("fecha_h_2").alias("end_date"),
    F.col("CoinIn").alias("coins_in"),
    F.col("CoinOut").alias("coins_out"),
    F.col("Win").alias("win"),
    F.col("partidas1a_calculada").cast("bigint").alias("slot_games_020"),
    F.col("partidas2a_calculada").cast("bigint").alias("slot_games_060"),
    F.col("partidas3a_calculada").cast("bigint").alias("slot_games_1"),
    (
        F.col("partidas1a_calculada").cast("bigint") + 
        F.col("partidas2a_calculada").cast("bigint") + 
        F.col("partidas3a_calculada").cast("bigint")
    ).alias("slot_games_played"),
    F.col("precio_partida").cast("bigint").alias("slot_game_price"),
    F.col("diferencias_EntradaMonedas010").cast("bigint").alias("coins_in_010"),
    F.col("diferencias_EntradaMonedas020").cast("bigint").alias("coins_in_020"),
    F.col("diferencias_EntradaMonedas050").cast("bigint").alias("coins_in_050"),
    F.col("diferencias_EntradaMonedas1").cast("bigint").alias("coins_in_1"),
    F.col("diferencias_EntradaMonedas2").cast("bigint").alias("coins_in_2"),
    F.col("diferencias_EntradaBilletes5").cast("bigint").alias("bills_in_5"),
    F.col("diferencias_EntradaBilletes10").cast("bigint").alias("bills_in_10"),
    F.col("diferencias_EntradaBilletes20").cast("bigint").alias("bills_in_20"),
    F.col("diferencias_EntradaBilletes50").cast("bigint").alias("bills_in_50"),
    F.col("diferencias_SalidaMonedas010").cast("bigint").alias("coins_out_010"),
    F.col("diferencias_SalidaMonedas020").cast("bigint").alias("coins_out_020"),
    F.col("diferencias_SalidaMonedas050").cast("bigint").alias("coins_out_050"),
    F.col("diferencias_SalidaMonedas1").cast("bigint").alias("coins_out_1"),
    F.col("diferencias_SalidaMonedas2").cast("bigint").alias("coins_out_2"),
    F.col("diferencias_SalidaBilletes5").cast("bigint").alias("bills_out_5"),
    F.col("diferencias_SalidaBilletes10").cast("bigint").alias("bills_out_10"),
    F.col("diferencias_SalidaBilletes20").cast("bigint").alias("bills_out_20"),
    F.col("diferencias_SalidaBilletes50").cast("bigint").alias("bills_out_50"),
    F.current_timestamp().alias("update_date")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filtro: Start_timestamp not null

# COMMAND ----------

df_not_null = df_final.filter(F.col("start_date").isNotNull())

print(f"Registros después de filtrar Start_timestamp not null: {df_not_null.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filtro paramétrico por fechas

# COMMAND ----------

print(f"🔍 Aplicando filtro paramétrico de fechas: {FECHA_INICIO} a {FECHA_FIN}...")

# Filtro 1: Rango completo de fechas parametrizadas (mantiene datos históricos)
df_rango_completo = df_not_null.filter(
    (F.col("start_date") >= F.lit(FECHA_INICIO)) &
    (F.col("start_date") < F.lit(FECHA_FIN))
)

print(f"Registros en rango completo ({FECHA_INICIO} a {FECHA_FIN}): {df_rango_completo.count():,}")

# Filtro 2: Solo últimos 2 días para carga incremental (DELETE + INSERT)
df_incremental = df_rango_completo.filter(
    F.to_date(F.col("start_date")) >= F.lit(ultima_fecha)
)

print(f"Registros incrementales (>= {ultima_fecha}): {df_incremental.count():,}")

df_output = df_incremental

# COMMAND ----------

# MAGIC %md 
# MAGIC # Carga

# COMMAND ----------

# MAGIC %md
# MAGIC ## Borrar registros a reprocesar

# COMMAND ----------

try:
    print(f"🗑️ Borrando registros con Start_timestamp >= {ultima_fecha}...")
    spark.sql(f"""
        DELETE FROM {target_full}
        WHERE CAST(start_date AS DATE) >= '{ultima_fecha}'
    """)
    print(f"✅ Registros borrados correctamente")
except Exception as e:
    print(f"⚠️ Error al borrar registros (puede ser normal si la tabla está vacía): {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Escribir a Gold (Incremental)

# COMMAND ----------

print(f"💾 Insertando {df_output.count():,} registros incrementales en {target_full}...")

# Carga incremental con APPEND (solo últimos 2 días)
df_output.write \
    .format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .saveAsTable(target_full)

print(f"✅ dataset20_sesions cargado exitosamente (modo incremental)")

# COMMAND ----------

# MAGIC %md
# MAGIC # Verificación

# COMMAND ----------

total_registros = spark.sql(f"SELECT COUNT(*) as total FROM {target_full}").collect()[0]["total"]
print(f"📊 Total registros en {target_full}: {total_registros:,}")

# Estadísticas del informe
print("\n📈 Estadísticas del informe:")
spark.sql(f"""
    SELECT 
        COUNT(DISTINCT slot_id) as total_maquinas,
        COUNT(DISTINCT hall_id) as total_locales,
        CAST(SUM(CAST(slot_games_played AS BIGINT)) AS BIGINT) as total_partidas,
        ROUND(SUM(CAST(coins_in AS DECIMAL(20,2))), 2) as total_coin_in,
        ROUND(SUM(CAST(coins_out AS DECIMAL(20,2))), 2) as total_coin_out,
        ROUND(SUM(CAST(win AS DECIMAL(20,2))), 2) as total_win,
        ROUND(AVG(win), 2) as promedio_win_por_sesion
    FROM {target_full}
""").display()

# Muestra de registros
print("\n📋 Muestra de registros:")
spark.sql(f"""
    SELECT slot_id, hall_id, start_date, end_date, 
           coins_in, coins_out, win, slot_games_played
    FROM {target_full}
    ORDER BY start_date DESC
    LIMIT 10
""").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Column Comments

# COMMAND ----------

tabla = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
comentarios = {
    "country":       "Country the record belongs to",
    "slot_id":       "Machine ID in SICCOD",
    "hall_id":       "Local ID in SICCOD",
    "start_date":    "Start time of the game session",
    "end_date":      "End time of the game session (may be calculated if the session was not closed correctly)",
    "coins_in":      "Cash in euros during the session: sum of all input denominations",
    "coins_out":     "Cash out in euros during the session: sum of all output denominations",
    "win":           "Difference between inputs and outputs in euros during the session (CoinIn - CoinOut)",
    "slot_games_020": "Number of 0.20 euro games played in the session (type 1A)",
    "slot_games_060": "Number of 0.60 euro games played in the session (type 2A)",
    "slot_games_1":   "Number of 1 euro games played in the session (type 3A)",
    "slot_games_played": "Total number of games played in the session: sum of 1A, 2A and 3A games",
    "slot_game_price": "Price per game of the machine in SICCOD",
    "coins_in_010":  "Counter difference for 0.10 euro coin entries between session end and start",
    "coins_in_020":  "Counter difference for 0.20 euro coin entries between session end and start",
    "coins_in_050":  "Counter difference for 0.50 euro coin entries between session end and start",
    "coins_in_1":    "Counter difference for 1 euro coin entries between session end and start",
    "coins_in_2":    "Counter difference for 2 euro coin entries between session end and start",
    "bills_in_5":    "Counter difference for 5 euro bill entries between session end and start",
    "bills_in_10":   "Counter difference for 10 euro bill entries between session end and start",
    "bills_in_20":   "Counter difference for 20 euro bill entries between session end and start",
    "bills_in_50":   "Counter difference for 50 euro bill entries between session end and start",
    "coins_out_010": "Counter difference for 0.10 euro coin exits between session end and start",
    "coins_out_020": "Counter difference for 0.20 euro coin exits between session end and start",
    "coins_out_050": "Counter difference for 0.50 euro coin exits between session end and start",
    "coins_out_1":   "Counter difference for 1 euro coin exits between session end and start",
    "coins_out_2":   "Counter difference for 2 euro coin exits between session end and start",
    "bills_out_5":   "Counter difference for 5 euro bill exits between session end and start",
    "bills_out_10":  "Counter difference for 10 euro bill exits between session end and start",
    "bills_out_20":  "Counter difference for 20 euro bill exits between session end and start",
    "bills_out_50":  "Counter difference for 50 euro bill exits between session end and start",
    "update_date":   "Date and time of the last update of the record in the gold table",
}

for col, desc in comentarios.items():
    spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN `{col}` COMMENT '{desc}'")

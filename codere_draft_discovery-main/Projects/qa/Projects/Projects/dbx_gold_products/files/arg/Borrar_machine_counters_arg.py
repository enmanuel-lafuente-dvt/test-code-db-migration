# Databricks notebook source
# MAGIC %md
# MAGIC # 🎰 Machine Counters Argentina — Capa Gold
# MAGIC
# MAGIC ## 📋 Descripción
# MAGIC Este notebook procesa los contadores de máquinas tragamonedas de Argentina, combinando datos horarios con ajustes diarios
# MAGIC para generar métricas consolidadas en la capa Gold.
# MAGIC
# MAGIC ## 🔄 Flujo de Datos
# MAGIC ```
# MAGIC ┌─────────────────────────────┐     ┌──────────────────────────────┐
# MAGIC │ sie_ods_hourly_stats        │     │ sie_ods_hourly_adjustments   │
# MAGIC │ (datos horarios franjas 0-6)│     │ (ajustes diarios franja 7)   │
# MAGIC └──────────┬──────────────────┘     └────────────┬─────────────────┘
# MAGIC            │                                     │
# MAGIC            └──────────────┬──────────────────────┘
# MAGIC                           │ UNION ALL
# MAGIC                           ▼
# MAGIC            ┌───────────────────────────┐
# MAGIC            │  Agregación por máquina   │
# MAGIC            │  + día + sala             │
# MAGIC            └───────────┬───────────────┘
# MAGIC                        │ JOIN
# MAGIC                        ▼
# MAGIC         ┌──────────────────────────────┐
# MAGIC         │ dim_slot_machine_siebel_arg  │
# MAGIC         │ (atributos de máquinas)      │
# MAGIC         └──────────┬───────────────────┘
# MAGIC                    │ MERGE Incremental
# MAGIC                    ▼
# MAGIC    ┌────────────────────────────────────┐
# MAGIC    │ dv_gold_products.slots.            │
# MAGIC    │ machine_counters_arg               │
# MAGIC    └────────────────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC ## 📊 Tablas Origen
# MAGIC | Tabla | Schema | Descripción |
# MAGIC |-------|--------|-------------|
# MAGIC | `sie_ods_hourly_stats` | dv_silver_staging.siebel | Datos horarios originales (franjas 0-6, sin ajustes) |
# MAGIC | `sie_ods_hourly_adjustments` | dv_silver_staging.siebel | Ajustes diarios (franja 7, diferencias detectadas) |
# MAGIC | `dim_slot_machine_siebel_arg` | dv_pre_enrch_codata.siebel | Dimensión de máquinas (fabricante, tema, denominación, etc.) |
# MAGIC
# MAGIC ## 🎯 Tabla Destino
# MAGIC - **Gold:** `dv_gold_products.slots.machine_counters_arg`
# MAGIC
# MAGIC ## 🔑 Métricas Calculadas
# MAGIC - **CoinIn**: Total apostado (créditos × denominación)
# MAGIC - **CoinOut**: Total pagado (créditos × denominación)
# MAGIC - **Win**: Ganancia = CoinIn - CoinOut - Jackpot
# MAGIC - **Spins**: Número de partidas jugadas
# MAGIC - **Theoretical Hold %**: Porcentaje de retención teórico
# MAGIC
# MAGIC ## ⚙️ Modo de Carga
# MAGIC - **MERGE Incremental** por (Country, Hall_ID, operation_id, Start_Date)
# MAGIC - Solo actualiza si detecta cambios en contadores (CoinIn, CoinOut, Win, Spins)
# MAGIC - Actualiza atributos de máquina en cada ejecución

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, when, coalesce, upper, expr, current_timestamp, row_number, desc, year
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# COMMAND ----------

# Widgets de Fecha
dbutils.widgets.text("FechaInicio", "2023-01-01", "Fecha Inicio (YYYY-MM-DD)")
dbutils.widgets.text("FechaFin", "2023-01-31", "Fecha Fin (YYYY-MM-DD)")
fecha_inicio = dbutils.widgets.get("FechaInicio")
fecha_fin = dbutils.widgets.get("FechaFin")

# COMMAND ----------

catalog_source = "dv_silver_siebel.psieaparg"
catalog_target = "dv_silver_staging.siebel"


# COMMAND ----------

# ============================================================
# CARGAR TABLAS TEMPORALES
# ============================================================
# Datos horarios de máquinas (franjas 0-6, sin ajustes)
spark.table("dv_silver_siebel.psieaparg.sie_ods_hourly_stats_borrar").createOrReplaceTempView("sie_ods_hourly_stats")

# Ajustes diarios calculados (franja 7, diferencia entre diario y suma horaria)
spark.table("dv_silver_siebel.psieaparg.sie_ods_hourly_adjustments_borrar").createOrReplaceTempView("sie_ods_hourly_adjustments")

# Dimensión de máquinas Siebel
spark.table("dv_gold_products.slots.dim_slot_machine_arg").createOrReplaceTempView("dim_slot_machine_siebel_arg")

print("✅ Tablas temporales creadas correctamente")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW source_siebel_clean AS
SELECT *
FROM (
    SELECT 
    sie.slot_id,
    sie.manufacturer                      AS manufacturer,
    CASE
        WHEN (Hall_ID = 760) THEN 201
        WHEN (Hall_ID = 761) THEN 402
        WHEN (Hall_ID = 762) THEN 401
        WHEN (Hall_ID = 763) THEN 403
        WHEN (Hall_ID = 764) THEN 404
        WHEN (Hall_ID = 765) THEN 2001
        WHEN (Hall_ID = 766) THEN 2301
        WHEN (Hall_ID = 767) THEN 101
        WHEN (Hall_ID = 768) THEN 2101
        WHEN (Hall_ID = 769) THEN 301
        WHEN (Hall_ID = 770) THEN 2401
        WHEN (Hall_ID = 771) THEN 2501
        WHEN (Hall_ID = 772) THEN 2201
        ELSE 0
    END                                     AS Hall_ID,
    operation_id,
    sie.theme                             AS theme,
    sie.denomination                      AS denomination,
    sie.theoretical_hold                  AS theoretical_hold,
    sie.progressive                       AS progressive,
    sie.start_date,
    sie.end_date,
    ROW_NUMBER() OVER (
        PARTITION BY operation_id
        ORDER BY 
            -- Priorizar registros con todas las columnas clave informadas
            (CASE WHEN sie.manufacturer IS NOT NULL THEN 1 ELSE 0 END +
             CASE WHEN sie.theme IS NOT NULL THEN 1 ELSE 0 END +
             CASE WHEN sie.denomination IS NOT NULL THEN 1 ELSE 0 END +
             CASE WHEN sie.theoretical_hold IS NOT NULL THEN 1 ELSE 0 END +
             CASE WHEN sie.progressive IS NOT NULL THEN 1 ELSE 0 END) DESC,
            -- Luego ordenar por fechas (más reciente primero)
            COALESCE(sie.end_date, current_date()) DESC NULLS LAST, 
            sie.start_date DESC
    ) AS rn
    FROM dim_slot_machine_siebel_arg sie
    WHERE slot_id IS NOT NULL 
      AND slot_id NOT LIKE 'S/N%'
)
WHERE rn = 1
""")

# COMMAND ----------

# ============================================================
# QUERY FINAL: Machine Counters con Ajustes
# ============================================================
# Esta query combina:
# 1. sie_ods_hourly_stats (datos horarios originales, franjas 0-6)
# 2. sie_ods_hourly_adjustments (ajustes diarios, franja 7)
# Usando UNION ALL para obtener el total correcto (suma horaria + ajustes)
# ============================================================

query = f"""
SELECT 
    'ARG'                                   AS Country,
   CASE
    WHEN A.HALL_CODE = 201  THEN 760
    WHEN A.HALL_CODE = 402  THEN 761
    WHEN A.HALL_CODE = 401  THEN 762
    WHEN A.HALL_CODE = 403  THEN 763
    WHEN A.HALL_CODE = 404  THEN 764
    WHEN A.HALL_CODE = 2001 THEN 765
    WHEN A.HALL_CODE = 2301 THEN 766
    WHEN A.HALL_CODE = 101  THEN 767
    WHEN A.HALL_CODE = 2101 THEN 768
    WHEN A.HALL_CODE = 301  THEN 769
    WHEN A.HALL_CODE = 2401 THEN 770
    WHEN A.HALL_CODE = 2501 THEN 771
    WHEN A.HALL_CODE = 2201 THEN 772
    ELSE A.HALL_CODE
END as    Hall_ID,
   -- A.HALL_CODE                               AS Hall_ID,
    a.uid                                  AS operation_id,
   /* T.slot_id                               AS NumSerieFabricante,
 
    T.Manufacturer                          AS Manufacturer,
    T.Theme                                 AS Theme,
    T.Denomination                          AS Denomination,
    T.Theoretical_Hold                      AS Theo_Hold,*/
    to_date(cast(coalesce(A.journey_date_id, 19000101) as string), 'yyyyMMdd') AS Start_Date,
    A.hour_slot_code                        AS Start_time,
    SUM(A.Coin_In)                          AS CoinIn,
    SUM(A.Coin_Out)                         AS CoinOut,
    SUM(A.calculated_win)                   AS Win,
    SUM(A.games_played)                     AS Spins

FROM (
    -- 1️⃣ Datos horarios normales (franjas 0-6, sin ajustes)
    SELECT uid, journey_date_id, Coin_In, Coin_Out, calculated_win, games_played , HALL_CODE,hour_slot_code
    FROM sie_ods_hourly_stats
    WHERE adjustment_flag = 0 
      AND to_date(cast(journey_date_id as string), 'yyyyMMdd') >= '{fecha_inicio}'
      AND to_date(cast(journey_date_id as string), 'yyyyMMdd') < '{fecha_fin}'

    UNION ALL

    -- 2️⃣ Ajustes diarios (franja 7, diferencia entre total diario y suma horaria)
    SELECT uid, journey_date_id, Coin_In, Coin_Out, calculated_win, games_played, HALL_CODE, hour_slot_code
    FROM sie_ods_hourly_adjustments
    WHERE adjustment_flag = 1
      AND to_date(cast(journey_date_id as string), 'yyyyMMdd') >= '{fecha_inicio}'
      AND to_date(cast(journey_date_id as string), 'yyyyMMdd') < '{fecha_fin}'
) A
/*LEFT JOIN source_siebel_clean T
       ON try_cast(A.uid as BIGINT) = try_cast(T.operation_id as BIGINT)
       AND A.HALL_CODE = T.HALL_ID*/
WHERE to_date(cast(coalesce(A.journey_date_id, 19000101) as string), 'yyyyMMdd') >= '{fecha_inicio}' 
  AND to_date(cast(coalesce(A.journey_date_id, 19000101) as string), 'yyyyMMdd') < '{fecha_fin}'
  and A.HALL_CODE <> 0
GROUP BY Country, Hall_ID, operation_id, Start_Date, Start_time
ORDER BY Start_Date ASC
"""

print("🔍 Ejecutando query con UNION ALL (horarios + ajustes)...")
df_result = spark.sql(query)
print(f"✅ Query ejecutada: {df_result.count():,} registros")



# COMMAND ----------

# ============================================================
# FASE 1: MERGE INCREMENTAL DE CONTADORES
# ============================================================
# Inserta nuevos registros o actualiza contadores existentes
# sin perder datos históricos fuera del rango de fechas
# ============================================================

target_table = f"{catalog_target}.machine_counters_borrar"
print(f"🔄 Iniciando MERGE incremental en {target_table}...")

# Verificar si la tabla existe, si no, crear con la primera carga
if not spark.catalog.tableExists(target_table):
    print(f"⚠️  Tabla {target_table} no existe. Creando con primera carga...")
    df_result.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(target_table)
    print(f"✅ Tabla {target_table} creada con {df_result.count():,} registros")
else:
    # MERGE incremental usando DeltaTable API
    deltaTable = DeltaTable.forName(spark, target_table)
    merge_result = deltaTable.alias("T").merge(
        df_result.alias("S"),
        """T.Country = S.Country
           AND T.Hall_ID = S.Hall_ID
           AND T.operation_id = S.operation_id
           AND T.Start_Date = S.Start_Date
           AND T.Start_time = S.Start_time"""
    ).whenMatchedUpdate(set = {
        "CoinIn": "S.CoinIn",
        "CoinOut": "S.CoinOut",
        "Win": "S.Win",
        "Spins": "S.Spins"
    }).whenNotMatchedInsert(values = {
        "Country": "S.Country",
        "Hall_ID": "S.Hall_ID",
        "operation_id": "S.operation_id",
        "Start_Date": "S.Start_Date",
        "Start_time": "S.Start_time",
        "CoinIn": "S.CoinIn",
        "CoinOut": "S.CoinOut",
        "Win": "S.Win",
        "Spins": "S.Spins"
    }).execute()
    
    print(f"✅ MERGE completado en {target_table}")

print("Fase 1 finalizada: Contadores actualizados")

# COMMAND ----------

# DBTITLE 1,Cell 9
# ============================================================
# FASE 2: MERGE DE ATRIBUTOS DE MÁQUINA
# ============================================================
# Actualiza atributos de las máquinas (Manufacturer, Theme, etc.)
# usando la dimensión de Siebel limpia y deduplicada
# ============================================================

spark.sql("""
MERGE INTO dv_silver_staging.siebel.machine_counters_borrar AS G
USING (
    SELECT
        'ARG' AS Country,
        HALL_ID,
        slot_id,
        Manufacturer,
        Theme,
        Denomination,
        Theoretical_Hold
        ,operation_id
        ,progressive
    FROM source_siebel_clean
) AS S
ON try_cast(G.operation_id as string) = try_cast(s.operation_id as string)
      -- AND g.Hall_ID = s.HALL_ID
WHEN MATCHED THEN UPDATE SET
    G.NumSerieFabricante = S.slot_id,
    G.Manufacturer       = S.Manufacturer,
    G.Theme              = S.Theme,
    G.Denomination       = S.Denomination,
    G.Theo_Hold          = S.Theoretical_Hold,
    g.progressive        = coalesce(s.progressive, 0.00);
""")

print("✅ Fase 2 finalizada: Atributos de máquina actualizados")

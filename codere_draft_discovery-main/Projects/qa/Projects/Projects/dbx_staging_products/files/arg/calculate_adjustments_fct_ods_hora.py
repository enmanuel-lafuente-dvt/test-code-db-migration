# Databricks notebook source
# MAGIC %md
# MAGIC # calculate_adjustments_fct_ods_hora — Ajustes (test copy)
# MAGIC
# MAGIC **Purpose:** Test version of `../calculate_adjustments_fct_ods_hora.py` that reads
# MAGIC the daily source of truth from the **counter-adjusted** table instead of raw Silver Siebel.
# MAGIC
# MAGIC ## Key difference vs original
# MAGIC | | Original | This version |
# MAGIC |---|---|---|
# MAGIC | `bt_maquinas` (daily truth) | `dv_silver_siebel.psieaparg.bt_maquinas` | `dv_silver_staging.siebel.bt_maquinas_adjusted` |
# MAGIC | `sie_ods_hourly_stats` (hourly) | `dv_silver_siebel.psieaparg.sie_ods_hourly_stats` | same |
# MAGIC | Adjustments target | `dv_silver_siebel.psieaparg.sie_ods_hourly_adjustments` | same |
# MAGIC
# MAGIC ## Pipeline position
# MAGIC ```
# MAGIC sie_ods_hourly_stats (this folder)
# MAGIC   -> calls THIS notebook per monthly window
# MAGIC         |
# MAGIC         ├── reads: dv_silver_siebel.*.sie_ods_hourly_stats   (hourly agg)
# MAGIC         └── reads: dv_silver_staging.siebel.bt_maquinas_adjusted  (daily truth, ADJUSTED)
# MAGIC                    |
# MAGIC                    v
# MAGIC         dv_silver_siebel.*.sie_ods_hourly_adjustments  (hour_slot_code=7)
# MAGIC ```
# MAGIC
# MAGIC **Equivalente SQL Server:** `dwh.uspCargaHoraAjustes`
# MAGIC
# MAGIC ## Flujo de Datos
# MAGIC ```
# MAGIC sie_ods_hourly_stats (GROUP BY maquina+dia)
# MAGIC   + bt_maquinas_adjusted (fuente de verdad — contadores corregidos)
# MAGIC   -> LEFT JOIN
# MAGIC   -> Calcular Diferencias (Ajuste = Diario - SumaHoraria)
# MAGIC   -> Filtrar donde Ajuste != 0
# MAGIC   -> sie_ods_hourly_adjustments (hour_slot_code=7, adjustment_flag=1)
# MAGIC ```
# MAGIC
# MAGIC ## Authors / change log
# MAGIC | Date | Author | Change |
# MAGIC |------|--------|--------|
# MAGIC | 2026-02-20 | mc | Created as test copy — daily source changed to bt_maquinas_adjusted |

# COMMAND ----------

# MAGIC %md
# MAGIC # Imports

# COMMAND ----------

import os
import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType, DecimalType, StringType
from datetime import datetime

from dbx_library.catalog import get_catalog_name
from dbx_library.utils import get_spark, get_dbutils
from dbx_library.writers import upsert_to_table

# COMMAND ----------

# MAGIC %md
# MAGIC # Setup

# COMMAND ----------

spark   = get_spark()
dbutils = get_dbutils(spark=spark)

# Parametros (recibidos desde sie_ods_hourly_stats mediante dbutils.notebook.run)
ENV = os.getenv("ENV", "dev")
dbutils.widgets.text("PAIS", "ARG")
dbutils.widgets.text("fec_inicio", "", "Fecha Inicio (YYYYMMDD)")
dbutils.widgets.text("fec_fin",    "", "Fecha Fin (YYYYMMDD)")

PAIS        = dbutils.widgets.get("PAIS").upper()
fec_ini_str = dbutils.widgets.get("fec_inicio")
fec_fin_str = dbutils.widgets.get("fec_fin")

# Configuracion por pais
PAIS_CONFIG = {
    "PAN": "psieappan",
    "ARG": "psieaparg",
    "ESP": "psieaapesp",
}

# ---------------------------------------------------------------------------
# Hourly stats source + adjustments target: Silver Siebel (same as original)
# ---------------------------------------------------------------------------
SIEBEL_CATALOG = get_catalog_name("silver_siebel", ENV)
SIEBEL_SCHEMA  = PAIS_CONFIG[PAIS]

# ---------------------------------------------------------------------------
# Daily source of truth: counter-adjusted table in dv_silver_staging.siebel
# (replaces raw dv_silver_siebel.psieaparg.bt_maquinas used in the original)
# ---------------------------------------------------------------------------
STAGING_CATALOG = get_catalog_name("silver_staging", ENV)
STAGING_SCHEMA  = "siebel"

TABLE_HOURLY      = f"{SIEBEL_CATALOG}.{SIEBEL_SCHEMA}.sie_ods_hourly_stats"
TABLE_DAILY       = f"{STAGING_CATALOG}.{STAGING_SCHEMA}.bt_maquinas_adjusted"   # KEY CHANGE
TABLE_ADJUSTMENTS = f"{SIEBEL_CATALOG}.{SIEBEL_SCHEMA}.sie_ods_hourly_adjustments"

# Validar inputs
if not fec_ini_str or not fec_fin_str:
    raise ValueError("fec_inicio y fec_fin son obligatorios (formato YYYYMMDD)")

fec_ini_int  = int(fec_ini_str)
fec_fin_int  = int(fec_fin_str)
process_date = F.current_timestamp()

# Convertir a formato fecha para filtros
fec_ini_date = f"{fec_ini_str[:4]}-{fec_ini_str[4:6]}-{fec_ini_str[6:8]}"
fec_fin_date = f"{fec_fin_str[:4]}-{fec_fin_str[4:6]}-{fec_fin_str[6:8]}"

print(f"Pais: {PAIS}")
print(f"Env: {ENV}")
print(f"Rango: {fec_ini_int} - {fec_fin_int}")
print(f"Tabla Horaria: {TABLE_HOURLY}")
print(f"Tabla Diaria (adjusted): {TABLE_DAILY}")
print(f"Destino: {TABLE_ADJUSTMENTS}")

# COMMAND ----------

# MAGIC %md
# MAGIC # ETL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate source tables

# COMMAND ----------

if not spark.catalog.tableExists(TABLE_HOURLY):
    msg = f"Tabla horaria {TABLE_HOURLY} no encontrada"
    #logger.error(msg)
    dbutils.notebook.exit("ERROR_NO_HOURLY_TABLE")

if not spark.catalog.tableExists(TABLE_DAILY):
    msg = f"Tabla diaria ajustada {TABLE_DAILY} no encontrada — ejecuta primero adjust_bt_maquinas_counters_arg"
    #logger.error(msg)
    dbutils.notebook.exit("ERROR_NO_DAILY_TABLE")

#logger.info("Tablas origen validadas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregate hourly data by machine/day

# COMMAND ----------

# Leer y filtrar datos horarios (excluyendo ajustes previos)
df_hourly = spark.read.table(TABLE_HOURLY).filter(
    (F.col("journey_date_id") >= fec_ini_int) &
    (F.col("journey_date_id") <  fec_fin_int) &
    (F.col("adjustment_flag") == 0)
)

# Agregacion por maquina y dia
df_hourly_agg = df_hourly.groupBy(
    "uid",
    "journey_date_id",
    "hall_code"
).agg(
    F.sum("games_played").alias("sum_games_played"),
    F.sum("credit_in").alias("sum_credit_in"),
    F.sum("credit_out").alias("sum_credit_out"),
    F.sum("credit_jackpot").alias("sum_credit_jackpot"),
    F.sum("jackpot").alias("sum_jackpot"),
    F.sum("coin_in").alias("sum_coin_in"),
    F.sum("coin_out").alias("sum_coin_out"),
    F.sum("calculated_win").alias("sum_calculated_win"),
    F.sum("theoretical_win").alias("sum_theoretical_win"),
    F.sum("denomination_volume").alias("sum_denomination_volume"),
    F.sum("max_bet_volume").alias("sum_max_bet_volume")
)

hourly_count = df_hourly_agg.count()
print(f"Registros horarios agregados: {hourly_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read daily data (adjusted source of truth)

# COMMAND ----------

# Leer bt_maquinas_adjusted y aplicar transformaciones
# NOTE: i_partidas and i_total_in/out are already overflow-corrected here
df_daily_raw = spark.read.table(TABLE_DAILY).filter(
    (F.to_date(F.col("id_tie_dia")) >= fec_ini_date) &
    (F.to_date(F.col("id_tie_dia")) <  fec_fin_date)
)

# Transformaciones (identicas al original — los valores ya vienen corregidos)
df_daily = (
    df_daily_raw
    .withColumn("i_valor_credito_safe", F.coalesce(F.col("i_valor_credito"), F.lit(0.0)))
    .withColumn("coin_in",          F.col("i_total_in")  * F.col("i_valor_credito_safe"))
    .withColumn("coin_out",         F.col("i_total_out") * F.col("i_valor_credito_safe"))
    .withColumn("jackpot",          F.col("i_jackpots")  * F.col("i_valor_credito_safe"))
    .withColumn("calculated_win",   F.col("coin_in") - F.col("coin_out") - F.col("jackpot"))
    .withColumn("theoretical_win",  F.col("coin_in") * (F.lit(1) - F.coalesce(F.col("i_porc_dev_teorico"), F.lit(0))))
    .withColumn("denomination_volume", F.col("i_valor_credito_safe") * F.col("i_partidas"))
    .withColumn("max_bet_volume",   F.coalesce(F.col("i_max_bet"), F.lit(0.0)) * F.col("i_partidas"))
    .withColumn("journey_date_id",  F.substring(F.regexp_replace(F.col("id_tie_dia"),      "-", ""), 1, 8).cast(IntegerType()))
    .select(
        F.col("uid").alias("uid"),
        F.col("journey_date_id"),
        F.col("id_maq_sala").alias("hall_code"),
        F.col("i_partidas").alias("games_played"),
        F.col("i_total_in").alias("credit_in"),
        F.col("i_total_out").alias("credit_out"),
        F.col("i_jackpots").alias("credit_jackpot"),
        F.col("jackpot"),
        F.col("coin_in"),
        F.col("coin_out"),
        F.col("calculated_win"),
        F.col("theoretical_win"),
        F.col("denomination_volume"),
        F.col("max_bet_volume"),
        F.col("i_valor_credito_safe").alias("denomination"),
        F.coalesce(F.col("i_max_bet"), F.lit(0.0)).alias("max_bet"),
        F.col("i_porc_dev_teorico").alias("theoretical_payout_pct"),
        F.col("i_win").alias("win_direct"),
        F.col("i_drop").alias("revenue")
    )
)

daily_count = df_daily.count()
print(f"Registros diarios ajustados (fuente de verdad): {daily_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Calculate differences (Adjustment = Daily - Hourly)

# COMMAND ----------

# JOIN: Diario LEFT JOIN Horario Agregado
df_comparison = df_daily.alias("d").join(
    df_hourly_agg.alias("h"),
    (F.col("d.uid") == F.col("h.uid")) &
    (F.col("d.journey_date_id")     == F.col("h.journey_date_id"))     &
    (F.col("d.hall_code")           == F.col("h.hall_code")),
    "left"
)

# Metricas a comparar
metrics = [
    "games_played", "credit_in", "credit_out", "credit_jackpot",
    "jackpot", "coin_in", "coin_out", "calculated_win",
    "theoretical_win", "denomination_volume", "max_bet_volume"
]

# Calcular ajustes: Diario - SumaHoraria
df_adjustments = df_comparison.select(
    F.col("d.uid"),
    F.col("d.journey_date_id"),
    F.col("d.hall_code"),
    F.lit(7).alias("hour_slot_code"),
    F.lit(1).alias("adjustment_flag"),
    F.col("d.denomination"),
    F.col("d.max_bet"),
    F.col("d.theoretical_payout_pct"),
    F.col("d.win_direct"),
    F.col("d.revenue"),
    *[
        (F.coalesce(F.col(f"d.{m}"), F.lit(0)) - F.coalesce(F.col(f"h.sum_{m}"), F.lit(0))).alias(m)
        for m in metrics
    ],
    process_date.alias("process_date"),
    F.current_timestamp().alias("creation_date")
)

# Filtrar solo registros con diferencias
filter_condition = F.expr(" OR ".join([f"{m} <> 0" for m in metrics]))
df_to_insert     = df_adjustments.filter(filter_condition)

adjustment_count = df_to_insert.count()
print(f"Ajustes detectados: {adjustment_count}")

# COMMAND ----------

# ============================================================
# NUEVO BLOQUE: DETECCION DE HORAS HUERFANAS (TipoAjuste = 2)
# ============================================================

# 1) Horario LEFT JOIN Diario
df_orphan_hours = df_hourly_agg.alias("h").join(
    df_daily.alias("d"),
    (F.col("h.uid") == F.col("d.uid")) &
    (F.col("h.journey_date_id")     == F.col("d.journey_date_id"))     &
    (F.col("h.hall_code")           == F.col("d.hall_code")),
    "left"
).filter(
    F.col("d.uid").isNull()
)

orphan_count = df_orphan_hours.count()
print(f"Horas huerfanas detectadas: {orphan_count}")

# 2) Convertir horas huerfanas en ajustes negativos
df_orphan_adjustments = df_orphan_hours.select(
    F.col("h.uid"),
    F.col("h.journey_date_id"),
    F.col("h.hall_code"),
    F.lit(7).alias("hour_slot_code"),
    F.lit(1).alias("adjustment_flag"),
    F.lit(0.0).alias("denomination"),
    F.lit(0.0).alias("max_bet"),
    F.lit(0.0).alias("theoretical_payout_pct"),
    F.lit(0.0).alias("win_direct"),
    F.lit(0.0).alias("revenue"),
    *[
        (-F.col(f"h.sum_{m}")).alias(m)
        for m in metrics
    ],
    process_date.alias("process_date"),
    F.current_timestamp().alias("creation_date")
)

# ============================================================
# UNION FINAL (Tipo 1 + Tipo 2)
# ============================================================

df_final_adjustments = df_to_insert.unionByName(df_orphan_adjustments)

total_adjustments = df_final_adjustments.count()

print("--------------------------------------------------")
print(f"Ajustes Tipo 1 (Descuadre Dia vs Hora): {adjustment_count}")
print(f"Ajustes Tipo 2 (Horas sin Dia): {orphan_count}")
print(f"Total Ajustes a insertar: {total_adjustments}")
print("--------------------------------------------------")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Insert adjustments

# COMMAND ----------

if total_adjustments > 0:
    if not spark.catalog.tableExists(TABLE_ADJUSTMENTS):
        print(f"Creando tabla {TABLE_ADJUSTMENTS}...")
        df_final_adjustments.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .saveAsTable(TABLE_ADJUSTMENTS)
        #logger.info(f"Tabla creada con {total_adjustments} registros")
    else:
        result = upsert_to_table(
            spark,
            df_final_adjustments,
            catalog_name=SIEBEL_CATALOG,
            schema_name=SIEBEL_SCHEMA,
            table_name="sie_ods_hourly_adjustments",
            primary_keys=["uid", "journey_date_id", "hall_code", "hour_slot_code"],
            exclude_update_columns=["creation_date"],
        )
        #logger.info(f"upsert_to_table: {result}")

    # Resumen
    print(f"\nResumen de ajustes por metrica:")
    df_final_adjustments.select(
        *[F.sum(F.col(m)).alias(f"total_{m}") for m in metrics]
    ).show(truncate=False)

else:
    print("No se detectaron diferencias. No se requieren ajustes.")
    #logger.info("Sin diferencias detectadas")

# COMMAND ----------

# MAGIC %md
# MAGIC # Send metrics

# COMMAND ----------

print(f"OK - Proceso de ajustes finalizado")
#logger.info(f"Proceso completado: {total_adjustments} ajustes")

dbutils.notebook.exit("SUCCESS")

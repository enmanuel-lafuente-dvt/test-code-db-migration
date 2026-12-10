# Databricks notebook source
# MAGIC %md
# MAGIC ### Cobros - Post-procesamiento de Campos Calculados
# MAGIC
# MAGIC Calcula campos que dependen de la tabla de hechos ya cargada.
# MAGIC Equivalente a los SP de SQL Server que se ejecutan después de la carga principal.
# MAGIC
# MAGIC **Campos que calcula:**
# MAGIC 1. FechaConfirmacionCobroCompletadoAnterior - fecha del cobro anterior del jugador
# MAGIC 2. CantidadDepositosCompletadosDesdeCobroCompletadoAnterior - suma de depósitos entre cobros
# MAGIC 3. GrossWinInOut - ganancia/pérdida del jugador (cobro - depósitos)
# MAGIC
# MAGIC **Fuentes:**
# MAGIC - fact_withdraws_transactions (la tabla de hechos)
# MAGIC - fact_deposits (tabla de depósitos, para el cálculo de suma)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Buscar cobros con campos NULL (o todos si es Full)
# MAGIC 2. Calcular FechaConfirmacionCobroCompletadoAnterior (self-join con depósitos)
# MAGIC 3. UPDATE en tabla de hechos
# MAGIC 4. Calcular CantidadDepositosCompletados (cross-join con depósitos)
# MAGIC 5. Calcular GrossWinInOut
# MAGIC 6. UPDATE en tabla de hechos
# MAGIC
# MAGIC **SQL Server equivalente:**
# MAGIC - sp_CobrosOnline_Carga_Campo_FechaConfirmacionCobroCompletadoAnterior
# MAGIC - sp_CobrosOnline_DepositosDesdeCobroAnterior

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta
from utils.logs import Log
from utils import functions_util, functions_delta

# COMMAND ----------

# MAGIC %md
# MAGIC ### Constants

# COMMAND ----------

# MAGIC %run ../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros

# COMMAND ----------

# Modo de ejecución
dbutils.widgets.text("MODE", "Incremental")          # Incremental | Full
dbutils.widgets.text("PROCESS_NULL_ONLY", "True")    # True: solo NULL, False: todo

MODE = dbutils.widgets.get("MODE")
PROCESS_NULL_ONLY = dbutils.widgets.get("PROCESS_NULL_ONLY") == "True"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START POST-PROCESS ##")
log.info(f"MODE={MODE} | PROCESS_NULL_ONLY={PROCESS_NULL_ONLY}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Config de tablas

# COMMAND ----------

# Tabla de hechos de cobros (origen y destino)
TABLE_FACT_WITHDRAWS = f"{CATALOG_PREFIX}gold_products.online.fact_withdraws_transactions"

# Tabla de hechos de depósitos (necesaria para cálculos)
TABLE_FACT_DEPOSITS = f"{CATALOG_PREFIX}gold_products.online.fact_deposits_transactions"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Determinar rango de proceso

# COMMAND ----------

try:
    log.info("Determinando rango de proceso")
    
    if MODE == "Full" and not PROCESS_NULL_ONLY:
        # Recalcula TODOS los cobros
        START_DATE = '2021-01-01 00:00:00'
        log.info("Modo FULL: procesando TODOS los cobros")
    else:
        # Busca fecha máxima de cobros con campo NULL
        # SQL Server: @FechaCarga = MAX(creation_date_utc) WHERE previous_completed_withdraw_confirmation_date IS NULL
        fecha_carga = spark.sql(f"""
            SELECT MAX(creation_date_utc) AS max_fecha
            FROM {TABLE_FACT_WITHDRAWS}
            WHERE previous_completed_withdraw_confirmation_date IS NULL
        """).first().max_fecha
        
        if fecha_carga:
            START_DATE = str(fecha_carga)
            log.info(f"Procesando cobros desde: {START_DATE} (fecha con NULLs)")
        else:
            log.info("No hay cobros con campos NULL, nada que procesar")
            START_DATE = None
    
    if START_DATE:
        # Contar cuántos cobros hay que procesar
        has_to_process = len(spark.sql(f"""
            SELECT 1
            FROM {TABLE_FACT_WITHDRAWS}
            WHERE creation_date_utc >= '{START_DATE}'
              AND id_status = 1
            LIMIT 1
        """).take(1)) > 0
        
        log.info(f"Cobros a procesar: {'con registros' if has_to_process else 'sin registros'}")
    
except Exception as e:
    log.error(f"ERROR determinando rango: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 1: Calcular FechaConfirmacionCobroCompletadoAnterior

# COMMAND ----------

# SQL Server: sp_CobrosOnline_Carga_Campo_FechaConfirmacionCobroCompletadoAnterior
# Busca la fecha del cobro anterior completado del mismo jugador
# Si no hay cobro anterior, busca el primer depósito completado

if START_DATE:
    try:
        log.info("PASO 1: Calculando FechaConfirmacionCobroCompletadoAnterior")
        
        # Crear vista temporal con el cálculo
        spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW v_fecha_cobro_anterior AS
            WITH withdraws_all AS (
                SELECT
                    id_withdraw_dyn,
                    confirmation_date_utc,
                    id_contact,
                    source_code,
                    creation_date_utc,
                    LAG(confirmation_date_utc) OVER (
                        PARTITION BY id_contact
                        ORDER BY confirmation_date_utc
                    ) AS prev_withdraw_date
                FROM {TABLE_FACT_WITHDRAWS}
                WHERE id_status = 1
            ),
            first_deposit AS (
                SELECT
                    id_contact,
                    MIN(confirmation_date_utc) AS first_deposit_date
                FROM {TABLE_FACT_DEPOSITS}
                WHERE id_status = 1
                GROUP BY id_contact
            )
            SELECT 
                w.id_withdraw_dyn,
                w.confirmation_date_utc,
                w.id_contact,
                w.source_code,
                CASE 
                    WHEN w.confirmation_date_utc IS NOT NULL
                    THEN COALESCE(w.prev_withdraw_date, fd.first_deposit_date)
                    ELSE NULL
                END AS previous_completed_withdraw_confirmation_date
            FROM withdraws_all w
            LEFT JOIN first_deposit fd
                ON w.id_contact = fd.id_contact
            WHERE w.creation_date_utc >= '{START_DATE}'
        """)
        
        has_paso1 = len(spark.sql("SELECT 1 FROM v_fecha_cobro_anterior LIMIT 1").take(1)) > 0
        log.info(f"Vista temporal creada: {'con registros' if has_paso1 else 'sin registros'}")
        
        # UPDATE usando MERGE
        log.info("Actualizando campo previous_completed_withdraw_confirmation_date en tabla de hechos")
        
        spark.sql(f"""
            MERGE INTO {TABLE_FACT_WITHDRAWS} AS target
            USING v_fecha_cobro_anterior AS source
            ON target.id_withdraw_dyn = source.id_withdraw_dyn
               AND target.confirmation_date_utc = source.confirmation_date_utc
               AND target.id_contact = source.id_contact
               AND target.source_code = source.source_code
            WHEN MATCHED THEN 
                UPDATE SET target.previous_completed_withdraw_confirmation_date = source.previous_completed_withdraw_confirmation_date
        """)
        
        log.info("PASO 1 completado - FechaConfirmacionCobroCompletadoAnterior actualizado")
        
    except Exception as e:
        log.error(f"ERROR en PASO 1: {e}")
        raise e
else:
    log.info("PASO 1 omitido - No hay datos que procesar")

# COMMAND ----------

# MAGIC %md
# MAGIC ### PASO 2: Calcular CantidadDepositosCompletados y GrossWinInOut

# COMMAND ----------

# SQL Server: sp_CobrosOnline_DepositosDesdeCobroAnterior
# Calcula suma de depósitos entre el cobro anterior y el actual
# GrossWinInOut = Cantidad del cobro - Suma de depósitos (ganancia/pérdida neta)

if START_DATE:
    try:
        log.info("PASO 2: Calculando completed_deposits_amount y gross_win_in_out")
        
        # Crear vista temporal con el cálculo
        # Suma depósitos del jugador entre previous_completed_withdraw_confirmation_date y confirmation_date_utc
        spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW v_depositos_desde_anterior AS
            WITH deposits_cum AS (
                SELECT
                    id_contact,
                    confirmation_date_utc,
                    SUM(amount) OVER (
                        PARTITION BY id_contact
                        ORDER BY confirmation_date_utc
                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    ) AS cum_amount
                FROM {TABLE_FACT_DEPOSITS}
                WHERE id_status = 1
                  AND confirmation_date_utc IS NOT NULL
            ),
            withdraws_to_process AS (
                SELECT
                    id_withdraw_dyn,
                    confirmation_date_utc,
                    id_contact,
                    source_code,
                    amount,
                    previous_completed_withdraw_confirmation_date,
                    creation_date_utc
                FROM {TABLE_FACT_WITHDRAWS}
                WHERE id_status = 1
                  AND creation_date_utc >= '{START_DATE}'
                  AND previous_completed_withdraw_confirmation_date IS NOT NULL
            )
            SELECT 
                w.id_withdraw_dyn,
                w.confirmation_date_utc,
                w.id_contact,
                w.source_code,
                w.amount,
                COALESCE(
                    MAX(CASE WHEN d.confirmation_date_utc < w.confirmation_date_utc THEN d.cum_amount END),
                    0.0
                ) - COALESCE(
                    MAX(CASE WHEN d.confirmation_date_utc < w.previous_completed_withdraw_confirmation_date THEN d.cum_amount END),
                    0.0
                ) AS completed_deposits_amount
            FROM withdraws_to_process w
            LEFT JOIN deposits_cum d
                ON w.id_contact = d.id_contact
            GROUP BY
                w.id_withdraw_dyn,
                w.confirmation_date_utc,
                w.id_contact,
                w.source_code,
                w.amount
        """)
        
        has_paso2 = len(spark.sql("SELECT 1 FROM v_depositos_desde_anterior LIMIT 1").take(1)) > 0
        log.info(f"Vista temporal creada: {'con registros' if has_paso2 else 'sin registros'}")
        
        # UPDATE usando MERGE - actualiza 2 campos a la vez
        log.info("Actualizando campos CantidadDepositosCompletados y GrossWinInOut en tabla de hechos")
        
        spark.sql(f"""
            MERGE INTO {TABLE_FACT_WITHDRAWS} AS target
            USING v_depositos_desde_anterior AS source
            ON target.id_withdraw_dyn = source.id_withdraw_dyn
               AND target.confirmation_date_utc = source.confirmation_date_utc
               AND target.id_contact = source.id_contact
               AND target.source_code = source.source_code
            WHEN MATCHED THEN 
                UPDATE SET 
                    target.completed_deposits_count_since_previous_withdraw = source.completed_deposits_amount,
                    target.gross_win_in_out = source.amount - COALESCE(source.completed_deposits_amount, 0.0)
        """)
        
        log.info("PASO 2 completado - completed_deposits_count_since_previous_withdraw y gross_win_in_out actualizados")
        
    except Exception as e:
        log.error(f"ERROR en PASO 2: {e}")
        raise e
else:
    log.info("PASO 2 omitido - No hay datos que procesar")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validación final

# COMMAND ----------

if START_DATE:
    try:
        log.info("Ejecutando validaciones finales")
        
        # Contar cobros que aún tienen NULL después del proceso
        cnt_null_fecha = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {TABLE_FACT_WITHDRAWS}
            WHERE previous_completed_withdraw_confirmation_date IS NULL
              AND id_status = 1
              AND creation_date_utc >= '{START_DATE}'
        """).first().cnt
        
        cnt_null_depositos = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM {TABLE_FACT_WITHDRAWS}
            WHERE completed_deposits_count_since_previous_withdraw IS NULL
              AND id_status = 1
              AND creation_date_utc >= '{START_DATE}'
        """).first().cnt
        
        log.info(f"Cobros con previous_completed_withdraw_confirmation_date NULL: {cnt_null_fecha:,}")
        log.info(f"Cobros con completed_deposits_count_since_previous_withdraw NULL: {cnt_null_depositos:,}")
        
        if cnt_null_fecha > 0 or cnt_null_depositos > 0:
            log.warning(f"ADVERTENCIA: Aún hay {cnt_null_fecha + cnt_null_depositos} cobros con campos NULL")
            log.warning("Posibles causas: cobros sin depósitos previos, datos incompletos, etc")
        else:
            log.info("Validación OK: Todos los cobros procesados tienen campos calculados")
        
    except Exception as e:
        log.warning(f"Warning en validación: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limpieza

# COMMAND ----------

try:
    log.info("START - Limpieza de vistas temporales")
    
    temp_views = [
        "v_fecha_cobro_anterior",
        "v_depositos_desde_anterior"
    ]
    
    for view in temp_views:
        try:
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        except Exception as e:
            log.warning(f"Warning dropping view {view}: {e}")
    
    log.info("Limpieza de vistas completada")
    log.info(f"Total vistas eliminadas: {len(temp_views)}")

except Exception as e:
    log.warning(f"Limpieza con warnings: {e}")

log.info("## POST-PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------



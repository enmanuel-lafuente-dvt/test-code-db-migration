# Databricks notebook source
# MAGIC %md
# MAGIC ### Cache Dispositivo por Transacción - Proceso Incremental
# MAGIC
# MAGIC Genera la tabla cache de dispositivos por transacción para el notebook principal
# MAGIC de Fact Online Casino Game Transaction.
# MAGIC
# MAGIC **Fuente:**
# MAGIC - gametransactionbase + gamesessionbase + logintracebase
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Cargar transacciones del período
# MAGIC 2. Obtener dispositivo desde cdr_browser (logintracebase)
# MAGIC 3. Clasificar dispositivo (Mobile, Desktop, Tablet, etc.)
# MAGIC 4. Guardar tabla temporal
# MAGIC
# MAGIC **Destino:** aux_cache_dispositivo_transaccion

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

# MAGIC %run ../../../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros

# COMMAND ----------

# Modo de ejecución
dbutils.widgets.text("MODE", "Incremental")          # Incremental | Full | ByDate
dbutils.widgets.text("DATE_INI", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)
dbutils.widgets.text("DATE_FIN", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y constantes

# COMMAND ----------

# =============================================================================
# TABLAS ORIGEN
# =============================================================================

TABLE_GAMETRANSACTION = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_gametransactionbase"
TABLE_GAME_SESSION_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_gamesessionbase"
TABLE_LOGIN_TRACE_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_logintracebase"

# =============================================================================
# DESTINO
# =============================================================================

DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "etl"
DST_TABLE = "aux_fact_online_casino_game_transaction_dispositivo"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
CHECKPOINT_DATE_COLUMN = "created_on"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"MODE={MODE} | DATE_INI={DATE_INI} | DATE_FIN={DATE_FIN}")
log.info(f"DESTINO: {DST_FULL_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoints y rangos de fechas

# COMMAND ----------

try:
    log.info("Creando tabla checkpoint si no existe")
    functions_delta.create_checkpoint_table_if_not_exists(
        spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT
    )

    if MODE == "ByDate":
        ini = DATE_INI
        fin = DATE_FIN
        if ini and len(ini) == 10:
            ini += " 00:00:00"
        if fin and len(fin) == 10:
            fin += " 23:59:59"
        if not ini or not fin:
            raise ValueError("ByDate requiere DATE_INI y DATE_FIN")
        
        START_DATE = ini
        END_DATE = fin
        
        start_dt = datetime.strptime(ini, "%Y-%m-%d %H:%M:%S")
        end_dt = datetime.strptime(fin, "%Y-%m-%d %H:%M:%S")
        
        if start_dt > end_dt:
            raise ValueError("START_DATE > END_DATE")
        
        log.info(f"Modo ByDate: Reprocesando rango {START_DATE} -> {END_DATE}")

    elif MODE == "Full":
        START_DATE = '2021-01-01 00:00:00'
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
        log.info("Modo FULL: Reprocesando todas las transacciones desde 2021-01-01")

    else:  # Incremental
        cp_result = spark.sql(f"""
            SELECT IFNULL(MAX(last_data_date), '2021-01-01 00:00:00') AS last_date
            FROM {DST_CATALOG}.{SCHEMA_CHECKPOINT}.{TABLE_NAME_CHECKPOINT}
            WHERE schema_name = '{DST_SCHEMA}' 
              AND table_name = '{DST_TABLE}'
              AND column_name_data_date = '{CHECKPOINT_DATE_COLUMN}'
        """).first().last_date
        
        START_DATE = str(cp_result) if cp_result else (datetime.utcnow() - timedelta(days=DAYS_BACK)).strftime('%Y-%m-%d %H:%M:%S')
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

    log.info(f"Rango fechas: {START_DATE} -> {END_DATE}")

except Exception as ex:
    log.error(f"ERROR en checkpoint: {ex}")
    raise ex

# COMMAND ----------

# MAGIC %md
# MAGIC ### Extracción y Transformación

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CREANDO CACHE DE DISPOSITIVO POR TRANSACCIÓN")
    log.info("=" * 80)
    
    # ===================================================================
    # Cache de Dispositivo por Transacción
    # Replica la lógica de sp_FactApuestasSlotsCasino_TablaCacheDispositivos
    # y la vista CDRID_vSlotCasinoDispositivoOnline
    # Mapea: transaction_id -> dispositivo_online (desde cdr_browser)
    # ===================================================================
    log.info("Creando cache de dispositivo por transacción")
    
    df_dispositivos = spark.sql(f"""
        SELECT 
            gmt.cdr_gametransactionId AS transaction_id,
            CASE 
                WHEN lt.cdr_browser IS NULL 
                     OR LOWER(lt.cdr_browser) LIKE '%mobile%' 
                     OR LOWER(lt.cdr_browser) LIKE '%phone%' 
                     OR LOWER(lt.cdr_browser) LIKE '%tactil%' 
                     OR LOWER(lt.cdr_browser) LIKE '%robot%' 
                THEN 'Mobile'
                WHEN lt.cdr_browser IN ('PC', 'Desktop') 
                THEN 'Desktop'
                WHEN lt.cdr_browser = 'Smart-TV' OR LOWER(lt.cdr_browser) LIKE '%tv%' 
                THEN 'Smart-TV'
                WHEN lt.cdr_browser = 'Tablet' 
                THEN 'Tablet'
                WHEN lt.cdr_browser IN ('Native', 'ANDROID', 'IOS') 
                THEN 'Native'
                ELSE 'Mobile'
            END AS dispositivo_online,
            2 AS source_code,
            gmt.CreatedOn AS created_on
        FROM {TABLE_GAMETRANSACTION} gmt
        INNER JOIN {TABLE_GAME_SESSION_BASE} gms
            ON gms.cdr_gamesessionId = gmt.cdr_gamesessionId
        INNER JOIN {TABLE_LOGIN_TRACE_BASE} lt
            ON gms.cdr_sesionid = lt.cdr_logintraceId
        WHERE gmt.CreatedOn >= '{START_DATE}'
          AND gmt.CreatedOn < '{END_DATE}'
    """)
    
    cnt_dispositivos = df_dispositivos.count()
    log.info(f"Registros extraídos: {cnt_dispositivos}")
    
    if cnt_dispositivos == 0:
        log.warning("No hay registros para procesar en el rango de fechas")
    
except Exception as e:
    log.error(f"ERROR creando cache dispositivo-transaccion: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Guardar tabla temporal

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info(f"GUARDANDO TABLA: {DST_FULL_TABLE_NAME}")
    log.info("=" * 80)
    
    if cnt_dispositivos > 0:
        # Borrar tabla si existe
        log.info("Borrando tabla temporal si existe...")
        spark.sql(f"DROP TABLE IF EXISTS {DST_FULL_TABLE_NAME}")
        
        # Reparticionar para mejor rendimiento
        df_dispositivos = df_dispositivos.repartition(100)
        
        # Crear tabla
        log.info("Escribiendo tabla temporal...")
        df_dispositivos.write.mode("overwrite").saveAsTable(DST_FULL_TABLE_NAME)
        
        log.info(f"Tabla {DST_FULL_TABLE_NAME} creada con {cnt_dispositivos} registros")
    else:
        log.warning("No se creó tabla porque no hay registros")
   
except Exception as e:
    log.error(f"ERROR guardando tabla temporal: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Actualización de checkpoint

# COMMAND ----------

try:
    if MODE == 'Incremental' and cnt_dispositivos > 0:
        log.info("Actualizando checkpoint")
        
        max_date = df_dispositivos.agg(max("created_on")).first()[0]
        
        if max_date:
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="CACHE_DISPOSITIVO_TRANSACCION",
                schema_name=DST_SCHEMA,
                table_name=DST_TABLE,
                last_id='',
                last_data_date=str(max_date),
                column_name_data_date=CHECKPOINT_DATE_COLUMN,
                load_type=MODE,
                type_key="Single date column"
            )
            log.info(f"Checkpoint actualizado: {max_date}")
    else:
        log.info(f"Checkpoint no actualizado (modo {MODE} o sin registros)")
        
except Exception as e:
    log.error(f"ERROR actualizando checkpoint: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Resumen

# COMMAND ----------

log.info("=" * 80)
log.info("RESUMEN DE EJECUCIÓN")
log.info("=" * 80)
log.info(f"Modo: {MODE}")
log.info(f"Rango: {START_DATE} -> {END_DATE}")
log.info(f"Registros procesados: {cnt_dispositivos}")
log.info(f"Tabla destino: {DST_FULL_TABLE_NAME}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------



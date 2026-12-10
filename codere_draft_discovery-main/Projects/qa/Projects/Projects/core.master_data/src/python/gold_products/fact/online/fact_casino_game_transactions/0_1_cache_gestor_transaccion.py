# Databricks notebook source
# MAGIC %md
# MAGIC ### Cache Gestor por Transacción - Proceso Incremental
# MAGIC
# MAGIC Genera la tabla cache de gestores por transacción para el notebook principal
# MAGIC de Fact Online Casino Game Transaction.
# MAGIC
# MAGIC **Fuente:**
# MAGIC - gametransactionbase + playermanagerbase + vipmanagerbase + contactbase
# MAGIC - Incluye datos de CodereID, CABA y ARME
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Cargar relación jugador-gestor vigente
# MAGIC 2. Mapear transacciones a gestores por source_code
# MAGIC 3. Unir todas las fuentes (CodereID, CABA, ARME)
# MAGIC 4. Guardar tabla temporal
# MAGIC
# MAGIC **Destino:** aux_cache_gestor_transaccion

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
# TABLAS ORIGEN - CODERE ID
# =============================================================================

TABLE_GAMETRANSACTION = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_gametransactionbase"
TABLE_PLAYER_MANAGER_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_playermanagerbase"
TABLE_VIP_MANAGER_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_vipmanagerbase"
TABLE_CONTACT_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.contactbase"

# =============================================================================
# TABLAS ORIGEN - CABA/ARME
# =============================================================================

TABLE_CABA_PLAYER_MANAGER_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_playermanagerbase"
TABLE_CABA_VIP_MANAGER_BASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_vipmanagerbase"
TABLE_CABA_GAMETRANSACTION_CABA = f"{CATALOG_PREFIX}silver_casino.cdr_gametransactions.cdr_gametransactionbasecaba"
TABLE_CABA_GAMETRANSACTION_ARME = f"{CATALOG_PREFIX}silver_casino.cdr_gametransactions.cdr_gametransactionbasearme"
TABLE_CABA_CONTACT_BASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.contactbase"

# =============================================================================
# CONSTANTES
# =============================================================================

SOURCE_CODE_CDRID = 2
SOURCE_CODE_CABA = 5

PARTNER_ID_CABA = 'B5234A41-3D90-EA11-9505-000D3A226503'
PARTNER_ID_ARME = '0E5FF616-01A2-ED11-93FE-00155DB40E24'

# =============================================================================
# DESTINO
# =============================================================================

DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "etl"
DST_TABLE = "aux_fact_casino_game_transaction_manager"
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
    log.info("CREANDO CACHE DE GESTOR POR TRANSACCIÓN")
    log.info("=" * 80)
    
    # ===================================================================
    # Cache de Gestor por Transacción
    # Replica la lógica de sp_FactApuestasSlotsCasino_TablaCacheGestor
    # Mapea: transaction_id -> gestor_id (por source_code)
    # ===================================================================
    log.info("Creando cache de gestor por transacción")
    
    df_gestores = spark.sql(f"""
        -- ===============================================================
        -- CTE: Relación jugador-gestor vigente para CodereID
        -- ===============================================================
        WITH datos_player_gestor_codereid AS (
            SELECT 
                cdr_playerid,
                cdr_vipmanagerid,
                cdr_stardate,
                cdr_FechaFin,
                ROW_NUMBER() OVER(PARTITION BY cdr_playerid ORDER BY cdr_stardate DESC) AS num_orden
            FROM {TABLE_PLAYER_MANAGER_BASE}
            WHERE '{START_DATE}' BETWEEN cdr_stardate AND COALESCE(cdr_FechaFin, CURRENT_TIMESTAMP())
        ),
        
        -- ===============================================================
        -- CTE: Gestores para transacciones CodereID (gametransactionbase)
        -- ===============================================================
        datos_gestor_cdrid AS (
            SELECT DISTINCT
                gmt.cdr_gametransactionId AS transaction_id,
                mgr.cdr_vipmanagerId AS gestor_id,
                {SOURCE_CODE_CDRID} AS source_code,
                gmt.CreatedOn AS created_on
            FROM {TABLE_GAMETRANSACTION} gmt
            INNER JOIN datos_player_gestor_codereid ply
                ON gmt.CreatedOn BETWEEN ply.cdr_stardate AND COALESCE(ply.cdr_FechaFin, CURRENT_TIMESTAMP())
                AND ply.num_orden = 1
            INNER JOIN {TABLE_VIP_MANAGER_BASE} mgr
                ON mgr.cdr_vipmanagerId = ply.cdr_vipmanagerid
            INNER JOIN {TABLE_CONTACT_BASE} c
                ON ply.cdr_playerid = c.ContactId 
                AND gmt.cdr_contactid = c.ContactId
            WHERE gmt.CreatedOn >= '{START_DATE}'
              AND gmt.CreatedOn < '{END_DATE}'
        ),
        
        -- ===============================================================
        -- CTE: Relación jugador-gestor vigente para CABA (con deduplicación)
        -- ===============================================================
        datos_player_gestor_caba AS (
            SELECT 
                ply.cdr_vipmanagerid,
                ply.cdr_playerid,
                ply.cdr_stardate,
                ply.cdr_FechaFin
            FROM {TABLE_CABA_PLAYER_MANAGER_BASE} ply
            INNER JOIN (
                SELECT 
                    cdr_playerid, 
                    MAX(CreatedOn) AS CreatedOn
                FROM {TABLE_CABA_PLAYER_MANAGER_BASE}
                GROUP BY cdr_playerid
            ) a
                ON a.cdr_playerid = ply.cdr_playerid 
                AND a.CreatedOn = ply.CreatedOn
        ),
        
        -- ===============================================================
        -- CTE: Gestores para transacciones CABA
        -- ===============================================================
        datos_gestor_caba AS (
            SELECT DISTINCT
                gmt.cdr_gametransactionId AS transaction_id,
                mgr.cdr_vipmanagerId AS gestor_id,
                {SOURCE_CODE_CABA} AS source_code,
                gmt.CreatedOn AS created_on
            FROM {TABLE_CABA_GAMETRANSACTION_CABA} gmt
            INNER JOIN datos_player_gestor_caba ply
                ON gmt.CreatedOn BETWEEN ply.cdr_stardate AND COALESCE(ply.cdr_FechaFin, CURRENT_TIMESTAMP())
            INNER JOIN {TABLE_CABA_VIP_MANAGER_BASE} mgr
                ON mgr.cdr_vipmanagerId = ply.cdr_vipmanagerid
            INNER JOIN {TABLE_CABA_CONTACT_BASE} c
                ON ply.cdr_playerid = c.ContactId 
                AND gmt.cdr_contactid = c.ContactId
                AND c.cdr_partnerid = '{PARTNER_ID_CABA}'
            WHERE gmt.CreatedOn >= '{START_DATE}'
              AND gmt.CreatedOn < '{END_DATE}'
        ),
        
        -- ===============================================================
        -- CTE: Gestores para transacciones ARME (Mendoza)
        -- ===============================================================
        datos_gestor_arme AS (
            SELECT DISTINCT
                gmt.cdr_gametransactionId AS transaction_id,
                mgr.cdr_vipmanagerId AS gestor_id,
                {SOURCE_CODE_CABA} AS source_code,
                gmt.CreatedOn AS created_on
            FROM {TABLE_CABA_GAMETRANSACTION_ARME} gmt
            INNER JOIN {TABLE_CABA_PLAYER_MANAGER_BASE} ply
                ON gmt.CreatedOn BETWEEN ply.cdr_stardate AND COALESCE(ply.cdr_FechaFin, CURRENT_TIMESTAMP())
            INNER JOIN {TABLE_CABA_VIP_MANAGER_BASE} mgr
                ON mgr.cdr_vipmanagerId = ply.cdr_vipmanagerid
            INNER JOIN {TABLE_CABA_CONTACT_BASE} c
                ON ply.cdr_playerid = c.ContactId 
                AND gmt.cdr_contactid = c.ContactId
                AND c.cdr_partnerid = '{PARTNER_ID_ARME}'
            WHERE gmt.CreatedOn >= '{START_DATE}'
              AND gmt.CreatedOn < '{END_DATE}'
        )
        
        -- ===============================================================
        -- UNION de todas las fuentes
        -- ===============================================================
        SELECT transaction_id, gestor_id, source_code, created_on FROM datos_gestor_cdrid
        UNION ALL
        SELECT transaction_id, gestor_id, source_code, created_on FROM datos_gestor_caba
        UNION ALL
        SELECT transaction_id, gestor_id, source_code, created_on FROM datos_gestor_arme
    """)
    
    cnt_gestores = df_gestores.count()
    log.info(f"Registros extraídos: {cnt_gestores}")
    
    if cnt_gestores == 0:
        log.warning("No hay registros para procesar en el rango de fechas")
    
except Exception as e:
    log.error(f"ERROR creando cache gestor-transaccion: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Guardar tabla temporal

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info(f"GUARDANDO TABLA: {DST_FULL_TABLE_NAME}")
    log.info("=" * 80)
    
    if cnt_gestores > 0:
        # Borrar tabla si existe
        log.info("Borrando tabla temporal si existe...")
        spark.sql(f"DROP TABLE IF EXISTS {DST_FULL_TABLE_NAME}")
        
        # Reparticionar para mejor rendimiento
        df_gestores = df_gestores.repartition(100)
        
        # Crear tabla
        log.info("Escribiendo tabla temporal...")
        df_gestores.write.mode("overwrite").saveAsTable(DST_FULL_TABLE_NAME)
        
        log.info(f"Tabla {DST_FULL_TABLE_NAME} creada con {cnt_gestores} registros")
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
    if MODE == 'Incremental' and cnt_gestores > 0:
        log.info("Actualizando checkpoint")
        
        max_date = df_gestores.agg(max("created_on")).first()[0]
        
        if max_date:
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="CACHE_GESTOR_TRANSACCION",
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
log.info(f"Registros procesados: {cnt_gestores}")
log.info(f"Tabla destino: {DST_FULL_TABLE_NAME}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------



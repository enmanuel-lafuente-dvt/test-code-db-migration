# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Online Casino Game Transaction (España) - Proceso Incremental
# MAGIC
# MAGIC Migración de los procedimientos SQL Server:
# MAGIC - `sp_FactApuestasSlotsCasino_GetDatos_ES_Incremental`
# MAGIC - `sp_FactApuestasSlotsCasino_Transformacion_Datos_ES`
# MAGIC
# MAGIC **Fuente:**
# MAGIC - gametransactionbase España (UNION de tabla principal + tabla JackpotFix)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Cargar transacciones del período desde gametransactionbase ES (UNION de 2 tablas)
# MAGIC 2. Aplicar lógica de BonusCode y CobroBonoSlot con CASE WHEN
# MAGIC 3. Enriquecer con dimensiones (juegos, contactos, dispositivos, gestores)
# MAGIC 4. Calcular zonas horarias y fechas locales
# MAGIC 5. Crear tabla temporal destino
# MAGIC
# MAGIC **Destino:** aux_fact_online_casino_game_transaction_espana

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
dbutils.widgets.text("MODE", "Incremental")          # Incremental | Full | ByDate
dbutils.widgets.text("DATE_INI", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)
dbutils.widgets.text("DATE_FIN", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)
dbutils.widgets.text("DAYS_BACK", "3")               # Fallback si no hay checkpoint

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
DAYS_BACK = int(dbutils.widgets.get("DAYS_BACK"))

# País fijo para este notebook
COUNTRY = "ESP"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y constantes

# COMMAND ----------

# =============================================================================
# TABLAS ORIGEN - TRANSACCIONES CASINO (ESPAÑA)
# NOTA: España usa DOS tablas con UNION ALL
# =============================================================================

# Tabla principal de transacciones España
TABLE_GAMETRANSACTION_ES = f"{CATALOG_PREFIX}silver_casino.cdr_gametransactions.cdr_gametransactionbasees"  

# Tabla de fix de Jackpot (fechas 2022-09-15, 2022-10-01, 2022-11-01)
TABLE_GAMETRANSACTION_ES_JACKPOT_FIX = f"{CATALOG_PREFIX}silver_casino.cdr_gametransactions.cdr_gametransactionbaseesjackpotfix"  

dv_lhf_gametransactions.dbo.cdr_gametransactionbaseesjackpotfix

# =============================================================================
# TABLAS ORIGEN - MAESTROS CODERE ID
# =============================================================================

TABLE_CONTACT_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.contactbase"                   
TABLE_PARTNER_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_partnerbase"                 
TABLE_SISTEMA_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.iav_sistemabase"                 
TABLE_STRING_MAP = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.stringmapbase"                     
TABLE_TRANSACTION_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_transactionbase"         

# Sistema Root (mapeo de sistemas)
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"                            

# =============================================================================
# TABLAS PARA CACHE DE GESTORES (CodereID)
# =============================================================================

TABLE_PLAYER_MANAGER_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_playermanagerbase"    
TABLE_VIP_MANAGER_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_vipmanagerbase"         

# =============================================================================
# TABLAS PARA CACHE DE DISPOSITIVOS
# =============================================================================

TABLE_GAME_SESSION_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_gamesessionbase"         
TABLE_LOGIN_TRACE_BASE = f"{CATALOG_PREFIX}silver_dynamics.codereid_cdrid_mscrm.cdr_logintracebase"           

# =============================================================================
# TABLAS DE DIMENSIONES 
# =============================================================================

TABLE_DIM_JUEGOS = f"{CATALOG_PREFIX}gold_products.online.dim_casino_games"                          
TABLE_DIM_CONTACTOS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"                    
TABLE_DIM_DISPOSITIVOS = f"{CATALOG_PREFIX}gold_products.online.dim_online_device"            
TABLE_DIM_GESTORES = f"{CATALOG_PREFIX}gold_products.online.dim_managers_online"                    
TABLE_NODOS_ACTIVOS = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"                       

# Lookup de países por nodo
TABLE_ROOT_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt"
TABLE_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"
TABLE_NODE_ROOT_CALENDAR_COUNTRIES = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# =============================================================================
# DESTINO (tabla temporal que se borra cada ejecución)
# =============================================================================

DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "etl"
DST_TABLE = "aux_fact_online_casino_game_transaction_espana"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
CHECKPOINT_DATE_COLUMN = "created_on_utc"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{COUNTRY}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY} (fijo para España)")
log.info(f"MODE={MODE} | DATE_INI={DATE_INI} | DATE_FIN={DATE_FIN} | DAYS_BACK={DAYS_BACK}")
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
# MAGIC ### Lookups de País (filtrado para España)

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CREANDO LOOKUPS DE PAÍS PARA ESPAÑA")
    log.info("=" * 80)
    
    # Para casino online siempre es is_node_online = 1
    FILTER_IS_NODE_ONLINE = 1
    log.info(f"Filtro is_node_online: {FILTER_IS_NODE_ONLINE} (esquema=online)")

    # ===================================================================
    # 1. Lookup maestro: qué país tiene cada node_root_bgt_id (filtrado ESP)
    # ===================================================================
    log.info("Cargando mapeo maestro de node_root -> país (con time_zone y offset)")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_root_to_country_master AS
        SELECT DISTINCT
            src_system_id,
            node_root_bgt_id,
            cod_country,
            country,
            time_zone,
            offset_business_time
        FROM {TABLE_NODE_ROOT_CALENDAR_COUNTRIES}
        WHERE cod_country = '{COUNTRY}'
    """)
    spark.sql("CACHE TABLE v_root_to_country_master")
    
    cnt_master = spark.sql("SELECT COUNT(DISTINCT src_system_id, node_root_bgt_id) AS cnt FROM v_root_to_country_master").first().cnt
    log.info(f"Raíces maestras filtradas por país {COUNTRY}: {cnt_master}")

    if cnt_master == 0:
        log.warning(f"No se encontró ningún node_root para {COUNTRY}")

    # ===================================================================
    # 2. Nodos raíz activos + filtro online + filtro por país
    # ===================================================================
    log.info("Filtrando nodos raíz activos")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_root_active_nodes AS
        SELECT 
            r.src_system_id,
            r.node_root_bgt_id,
            m.cod_country,
            m.country,
            r.is_node_online,
            m.time_zone,
            m.offset_business_time
        FROM {TABLE_ROOT_ACTIVE_NODES_BGT} r
        INNER JOIN v_root_to_country_master m
          ON CAST(r.src_system_id AS INT) = CAST(m.src_system_id AS INT)
          AND CAST(r.node_root_bgt_id AS INT) = CAST(m.node_root_bgt_id AS INT)
        WHERE r.is_node_online = {FILTER_IS_NODE_ONLINE}
    """)
    spark.sql("CACHE TABLE v_lookup_root_active_nodes")
    
    cnt_root_nodes = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_root_active_nodes").first().cnt
    log.info(f"Nodos raíz activos para {COUNTRY}-online: {cnt_root_nodes}")

    if cnt_root_nodes == 0:
        log.warning(f"No hay nodos raíz activos para {COUNTRY}-online")

    # ===================================================================
    # 3. Lookup de jerarquía: nodos hijos → nodo raíz
    # ===================================================================
    log.info("Cargando jerarquía de nodos")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_active_nodes AS
        SELECT 
            bgt_nodes_id,
            src_system_id,
            node_root_bgt_id
        FROM {TABLE_ACTIVE_NODES_BGT}
        WHERE is_test = false
    """)
    spark.sql("CACHE TABLE v_lookup_active_nodes")
    
    cnt_active = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_active_nodes").first().cnt
    log.info(f"Lookup active_nodes cacheado: {cnt_active} registros")

    # ===================================================================
    # 4. Lookup final: bgt_nodes_id → país + canal
    # ===================================================================
    log.info("Creando lookup final: bgt_nodes_id -> (cod_country, country, is_node_online, time_zone, offset_business_time)")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_node_to_country AS
        SELECT 
            an.bgt_nodes_id,
            an.src_system_id,
            rn.country,
            rn.cod_country,
            rn.is_node_online,
            rn.time_zone,
            rn.offset_business_time
        FROM v_lookup_active_nodes an
        INNER JOIN v_lookup_root_active_nodes rn
          ON an.src_system_id = rn.src_system_id
         AND an.node_root_bgt_id = rn.node_root_bgt_id
    """)
    
    cnt_lookup = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_node_to_country").first().cnt
    log.info(f"Nodos BGT mapeados para {COUNTRY}-online: {cnt_lookup}")

except Exception as e:
    log.error(f"ERROR creando lookups: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cache de Dimensiones

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CACHEANDO DIMENSIONES")
    log.info("=" * 80)
    
    # ===================================================================
    # Cache de Juegos
    # ===================================================================
    log.info("Cacheando dim_juegos")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_juegos AS
        SELECT 
            id_game,
            id_game_provider,
            src_game_id
        FROM {TABLE_DIM_JUEGOS}
        WHERE source_code = 2  -- Codere ID (España usa Codere ID)
    """)
    spark.sql("CACHE TABLE v_cache_juegos")
    cnt_juegos = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_juegos").first().cnt
    log.info(f"Cache dim_juegos: {cnt_juegos} registros")

except Exception as e:
    log.error(f"ERROR creando cache de juegos: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de Contactos (con datos de nodo, partner, sala, etc.)
    # ===================================================================
    log.info("Cacheando dim_contactos")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_contactos AS
        SELECT 
            id_node,
            system_id,
            nodes_id,
            id_partnership,
            id_terminal,
            id_customercard,
            id_customer,
            id_thirdparties,
            id_hall,
            id_license,
            id_geography
        FROM {TABLE_DIM_CONTACTOS}
    """)
    spark.sql("CACHE TABLE v_cache_contactos")
    cnt_contactos = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_contactos").first().cnt
    log.info(f"Cache dim_contactos: {cnt_contactos} registros")

except Exception as e:
    log.error(f"ERROR creando cache de contactos: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de Dispositivos Online
    # ===================================================================
    log.info("Cacheando dim_dispositivo_online")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dispositivos AS
        SELECT 
            id_online_device,
            online_device
        FROM {TABLE_DIM_DISPOSITIVOS}
    """)
    spark.sql("CACHE TABLE v_cache_dispositivos")
    cnt_dispositivos = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_dispositivos").first().cnt
    log.info(f"Cache dim_dispositivos: {cnt_dispositivos} registros")

except Exception as e:
    log.error(f"ERROR creando cache de dispositivos: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de Gestores Online
    # ===================================================================
    log.info("Cacheando dim_gestor_online")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_gestores AS
        SELECT 
            id_manager_online,
            manager_online_id
        FROM {TABLE_DIM_GESTORES}
    """)
    spark.sql("CACHE TABLE v_cache_gestores")
    cnt_gestores = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_gestores").first().cnt
    log.info(f"Cache dim_gestores: {cnt_gestores} registros")

except Exception as e:
    log.error(f"ERROR creando cache de gestores: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de Gestor por Transacción
    # Mapea: transaction_id -> gestor_id
    # NOTA: España usa UNION de dos tablas fuente
    # ===================================================================
    log.info("Creando cache de gestor por transacción (UNION de dos tablas)")
    
    SOURCE_CODE_CDRID = 2
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_gestor_transaccion AS
        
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
        
        -- Gestores para tabla principal ES
        datos_gestor_es_principal AS (
            SELECT DISTINCT
                gmt.cdr_gametransactionId AS transaction_id,
                mgr.cdr_vipmanagerId AS gestor_id,
                {SOURCE_CODE_CDRID} AS source_code
            FROM {TABLE_GAMETRANSACTION_ES} gmt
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
        
        -- Gestores para tabla JackpotFix
        datos_gestor_es_jackpotfix AS (
            SELECT DISTINCT
                gmt.cdr_gametransactionId AS transaction_id,
                mgr.cdr_vipmanagerId AS gestor_id,
                {SOURCE_CODE_CDRID} AS source_code
            FROM {TABLE_GAMETRANSACTION_ES_JACKPOT_FIX} gmt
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
        )
        
        SELECT transaction_id, gestor_id, source_code FROM datos_gestor_es_principal
        UNION ALL
        SELECT transaction_id, gestor_id, source_code FROM datos_gestor_es_jackpotfix
    """)
    
    spark.sql("CACHE TABLE v_cache_gestor_transaccion")
    cnt_gestor_trans = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_gestor_transaccion").first().cnt
    log.info(f"Cache gestor-transaccion: {cnt_gestor_trans} registros")

except Exception as e:
    log.error(f"ERROR creando cache gestor-transaccion: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de Dispositivo por Transacción
    # NOTA: España usa UNION de dos tablas fuente
    # ===================================================================
    log.info("Creando cache de dispositivo por transacción (UNION de dos tablas)")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dispositivo_transaccion AS
        
        -- Dispositivos para tabla principal ES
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
            2 AS source_code
        FROM {TABLE_GAMETRANSACTION_ES} gmt
        INNER JOIN {TABLE_GAME_SESSION_BASE} gms
            ON gms.cdr_gamesessionId = gmt.cdr_gamesessionId
        INNER JOIN {TABLE_LOGIN_TRACE_BASE} lt
            ON gms.cdr_sesionid = lt.cdr_logintraceId
        WHERE gmt.CreatedOn >= '{START_DATE}'
          AND gmt.CreatedOn < '{END_DATE}'
        
        UNION ALL
        
        -- Dispositivos para tabla JackpotFix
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
            2 AS source_code
        FROM {TABLE_GAMETRANSACTION_ES_JACKPOT_FIX} gmt
        INNER JOIN {TABLE_GAME_SESSION_BASE} gms
            ON gms.cdr_gamesessionId = gmt.cdr_gamesessionId
        INNER JOIN {TABLE_LOGIN_TRACE_BASE} lt
            ON gms.cdr_sesionid = lt.cdr_logintraceId
        WHERE gmt.CreatedOn >= '{START_DATE}'
          AND gmt.CreatedOn < '{END_DATE}'
    """)
    
    spark.sql("CACHE TABLE v_cache_dispositivo_transaccion")
    cnt_disp_trans = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_dispositivo_transaccion").first().cnt
    log.info(f"Cache dispositivo-transaccion: {cnt_disp_trans} registros")

except Exception as e:
    log.error(f"ERROR creando cache dispositivo-transaccion: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de StringMap (descripciones de códigos de acción)
    # NOTA: España usa ObjectTypeCode = 10037
    # ===================================================================
    log.info("Cacheando string_map para action_code (ObjectTypeCode = 10037 para España)")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_string_map AS
        SELECT 
            AttributeValue AS attribute_value,
            Value AS action_description
        FROM {TABLE_STRING_MAP}
        WHERE ObjectTypeCode = 10037 
          AND AttributeName = 'cdr_actioncode'
    """)
    spark.sql("CACHE TABLE v_cache_string_map")
    cnt_sm = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_string_map").first().cnt
    log.info(f"Cache string_map: {cnt_sm} registros")

except Exception as e:
    log.error(f"ERROR creando cache de string_map: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PARTE 1: Extracción de Transacciones (UNION de dos tablas España)
# MAGIC
# MAGIC **NOTA:** España usa DOS tablas con UNION ALL:
# MAGIC - Tabla principal: `CDRID_cdr_gametransactionBaseES`
# MAGIC - Tabla JackpotFix: `CDRID_cdr_gametransactionBaseESJackpotFix`
# MAGIC
# MAGIC **IMPORTANTE:** España NO tiene ajuste de bono en `Cantidad` (usa `cdr_amount` directo).
# MAGIC Solo `BonusCode` y `CobroBonoSlot` usan CASE WHEN.

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("PARTE 1: EXTRACCIÓN DE TRANSACCIONES (UNION de dos tablas España)")
    log.info("=" * 80)
    
    # ===================================================================
    # España usa UNION ALL de dos tablas
    # NOTA: Cantidad NO tiene ajuste de bono (a diferencia de Colombia)
    # ===================================================================
    log.info("Extrayendo transacciones de España (tabla principal + JackpotFix)")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_transactions_all AS
        
        -- ===============================================================
        -- TABLA PRINCIPAL ES
        -- ===============================================================
        SELECT
            gmt.cdr_gametransactionId AS transaction_id,
            gmt.CreatedOn AS created_on_utc,
            2 AS source_code,  -- España usa Codere ID (source_code = 2)
            gmt.cdr_contactid AS contact_id,
            c.cdr_playernodeid AS contact_node_id,
            sstm.iav_name AS sistema_name,
            sr.src_system_id,
            COALESCE(gmt.cdr_gameid, CAST('00000000-0000-0000-0000-000000000000' AS STRING)) AS game_id,
            gmt.cdr_actioncode AS transaction_code,
            gmt.cdr_Reason AS reason,
            gmt.cdr_Description AS description,
            gmt.cdr_jackpotbet AS jackpot_bet,
            gmt.cdr_jackpotwin AS jackpot_win,
            gmt.cdr_wadamountbet AS bonus_bet,
            gmt.cdr_wadamountwin AS bonus_win,
            
            -- =========================================================
            -- CANTIDAD: España usa cdr_amount directo (SIN ajuste de bono)
            -- =========================================================
            gmt.cdr_amount AS amount,
            
            gmt.cdr_TransactionRef AS transaction_ref,
            gmt.cdr_jackpotinstancecode AS jackpot_instance_code,
            gmt.cdr_jackpotnetworkId AS jackpot_network_id,
            gmt.cdr_internaltransactioncode AS internal_transaction_code,
            gmt.cdr_GameRoundRef AS game_round_ref,
            gmt.cdr_currentbalance AS current_balance,
            
            -- =========================================================
            -- BONUS_CODE con CASE WHEN
            -- =========================================================
            CAST(
                CASE 
                    WHEN (gmt.cdr_Reason = 'WAGERED_BONUS' AND gmt.cdr_ActionCode = 754310001)
                         OR (gmt.cdr_Reason IN ('AWARD_TOURNAMENT_WIN', 'AWARD_DROPWIN') 
                             AND gmt.cdr_ActionCode = 754310001 
                             AND gmt.CreatedOn >= '2023-06-01')
                    THEN CASE 
                            WHEN SUBSTRING(gmt.cdr_description, 1, 
                                 INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1) RLIKE '^[0-9]+$'
                            THEN SUBSTRING(gmt.cdr_description, 1, 
                                 INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1)
                            ELSE NULL
                         END
                    ELSE NULL
                END 
            AS INT) AS bonus_code,
            
            -- =========================================================
            -- BONUS_SLOT_PAYMENT con CASE WHEN
            -- =========================================================
            CAST(
                CASE 
                    WHEN (gmt.cdr_Reason = 'WAGERED_BONUS' AND gmt.cdr_ActionCode = 754310001)
                         OR (gmt.cdr_Reason IN ('AWARD_TOURNAMENT_WIN', 'AWARD_DROPWIN') 
                             AND gmt.cdr_ActionCode = 754310001 
                             AND gmt.CreatedOn >= '2023-06-01')
                    THEN t.cdr_Amount
                    ELSE NULL
                END 
            AS DECIMAL(23,10)) AS bonus_slot_payment,
            
            gmt.cdr_lobby AS lobby,
            gmt.cdr_Product AS product,
            gmt.cdr_AppPlatform AS app_platform
            
        FROM {TABLE_GAMETRANSACTION_ES} gmt
        LEFT JOIN {TABLE_CONTACT_BASE} c 
            ON gmt.cdr_contactid = c.contactid 
        LEFT JOIN {TABLE_PARTNER_BASE} prtnr 
            ON prtnr.iav_partnerid = c.cdr_partnerid
        LEFT JOIN {TABLE_SISTEMA_BASE} sstm 
            ON sstm.iav_sistemaid = prtnr.iav_sistemaid 
        LEFT JOIN {TABLE_SYSTEM_ROOT} sr 
            ON CAST(sr.src_system_dyn_cdr_id AS STRING) = CAST(sstm.iav_sistemaid AS STRING)
            AND sr.src_system_dyn_cdr_id IS NOT NULL
        LEFT JOIN {TABLE_TRANSACTION_BASE} t 
            ON t.cdr_TranactionId = gmt.cdr_contactid
            AND t.cdr_TransactionType = 754310000
            AND t.cdr_PaymentMethod = 754310020
            AND t.statuscode = 754310001
            AND t.cdr_bankAccount = SUBSTRING(gmt.cdr_description, 1, 
                INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1)
        LEFT JOIN v_lookup_node_to_country lkp
            ON c.cdr_playernodeid = lkp.bgt_nodes_id
            AND CAST(sr.src_system_id AS INT) = CAST(lkp.src_system_id AS INT)
        WHERE gmt.CreatedOn >= '{START_DATE}'
          AND gmt.CreatedOn < '{END_DATE}'
          AND (
              COALESCE(ABS(gmt.cdr_currentbalance), 0) + 
              COALESCE(ABS(gmt.cdr_wadamountbet), 0) + 
              COALESCE(ABS(gmt.cdr_wadamountwin), 0) + 
              COALESCE(ABS(gmt.cdr_jackpotbet), 0) + 
              COALESCE(ABS(gmt.cdr_jackpotwin), 0) + 
              COALESCE(ABS(gmt.cdr_amount), 0)
          ) <> 0.0
        
        UNION ALL
        
        -- ===============================================================
        -- TABLA JACKPOTFIX (misma estructura)
        -- ===============================================================
        SELECT
            gmt.cdr_gametransactionId AS transaction_id,
            gmt.CreatedOn AS created_on_utc,
            2 AS source_code,
            gmt.cdr_contactid AS contact_id,
            c.cdr_playernodeid AS contact_node_id,
            sstm.iav_name AS sistema_name,
            sr.src_system_id,
            COALESCE(gmt.cdr_gameid, CAST('00000000-0000-0000-0000-000000000000' AS STRING)) AS game_id,
            gmt.cdr_actioncode AS transaction_code,
            gmt.cdr_Reason AS reason,
            gmt.cdr_Description AS description,
            gmt.cdr_jackpotbet AS jackpot_bet,
            gmt.cdr_jackpotwin AS jackpot_win,
            gmt.cdr_wadamountbet AS bonus_bet,
            gmt.cdr_wadamountwin AS bonus_win,
            gmt.cdr_amount AS amount,
            gmt.cdr_TransactionRef AS transaction_ref,
            gmt.cdr_jackpotinstancecode AS jackpot_instance_code,
            gmt.cdr_jackpotnetworkId AS jackpot_network_id,
            gmt.cdr_internaltransactioncode AS internal_transaction_code,
            gmt.cdr_GameRoundRef AS game_round_ref,
            gmt.cdr_currentbalance AS current_balance,
            CAST(
                CASE 
                    WHEN (gmt.cdr_Reason = 'WAGERED_BONUS' AND gmt.cdr_ActionCode = 754310001)
                         OR (gmt.cdr_Reason IN ('AWARD_TOURNAMENT_WIN', 'AWARD_DROPWIN') 
                             AND gmt.cdr_ActionCode = 754310001 
                             AND gmt.CreatedOn >= '2023-06-01')
                    THEN CASE 
                            WHEN SUBSTRING(gmt.cdr_description, 1, 
                                 INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1) RLIKE '^[0-9]+$'
                            THEN SUBSTRING(gmt.cdr_description, 1, 
                                 INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1)
                            ELSE NULL
                         END
                    ELSE NULL
                END 
            AS INT) AS bonus_code,
            CAST(
                CASE 
                    WHEN (gmt.cdr_Reason = 'WAGERED_BONUS' AND gmt.cdr_ActionCode = 754310001)
                         OR (gmt.cdr_Reason IN ('AWARD_TOURNAMENT_WIN', 'AWARD_DROPWIN') 
                             AND gmt.cdr_ActionCode = 754310001 
                             AND gmt.CreatedOn >= '2023-06-01')
                    THEN t.cdr_Amount
                    ELSE NULL
                END 
            AS DECIMAL(23,10)) AS bonus_slot_payment,
            gmt.cdr_lobby AS lobby,
            gmt.cdr_Product AS product,
            gmt.cdr_AppPlatform AS app_platform
            
        FROM {TABLE_GAMETRANSACTION_ES_JACKPOT_FIX} gmt
        LEFT JOIN {TABLE_CONTACT_BASE} c 
            ON gmt.cdr_contactid = c.contactid 
        LEFT JOIN {TABLE_PARTNER_BASE} prtnr 
            ON prtnr.iav_partnerid = c.cdr_partnerid
        LEFT JOIN {TABLE_SISTEMA_BASE} sstm 
            ON sstm.iav_sistemaid = prtnr.iav_sistemaid 
        LEFT JOIN {TABLE_SYSTEM_ROOT} sr 
            ON CAST(sr.src_system_dyn_cdr_id AS STRING) = CAST(sstm.iav_sistemaid AS STRING)
            AND sr.src_system_dyn_cdr_id IS NOT NULL
        LEFT JOIN {TABLE_TRANSACTION_BASE} t 
            ON t.cdr_TranactionId = gmt.cdr_contactid
            AND t.cdr_TransactionType = 754310000
            AND t.cdr_PaymentMethod = 754310020
            AND t.statuscode = 754310001
            AND t.cdr_bankAccount = SUBSTRING(gmt.cdr_description, 1, 
                INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1)
        LEFT JOIN v_lookup_node_to_country lkp
            ON c.cdr_playernodeid = lkp.bgt_nodes_id
            AND CAST(sr.src_system_id AS INT) = CAST(lkp.src_system_id AS INT)
        WHERE gmt.CreatedOn >= '{START_DATE}'
          AND gmt.CreatedOn < '{END_DATE}'
          AND (
              COALESCE(ABS(gmt.cdr_currentbalance), 0) + 
              COALESCE(ABS(gmt.cdr_wadamountbet), 0) + 
              COALESCE(ABS(gmt.cdr_wadamountwin), 0) + 
              COALESCE(ABS(gmt.cdr_jackpotbet), 0) + 
              COALESCE(ABS(gmt.cdr_jackpotwin), 0) + 
              COALESCE(ABS(gmt.cdr_amount), 0)
          ) <> 0.0
    """)
    
    log.info("Cacheando v_transactions_all...")
    # spark.sql("CACHE TABLE v_transactions_all")
    
    # Contar registros
    counts = spark.sql("""
        SELECT 
            COUNT(*) AS total,
            MAX(created_on_utc) AS max_created_on
        FROM v_transactions_all
    """).first()
    
    cnt_total = counts.total
    max_created_on = counts.max_created_on
    
    log.info(f"Registros totales (UNION de 2 tablas): {cnt_total}")
    log.info(f"Fecha máxima: {max_created_on}")

except Exception as e:
    log.error(f"ERROR extrayendo transacciones: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transformación y Enriquecimiento

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("TRANSFORMACIÓN Y ENRIQUECIMIENTO")
    log.info("=" * 80)
    
    # NOTA: España NO incluye bonos liberados (bonus_redeemed_amount)
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_transactions_enriched AS
        SELECT 
            -- =====================================================
            -- CAMPOS BASE DE LA TRANSACCIÓN
            -- =====================================================
            t.transaction_id,
            t.created_on_utc,
            t.source_code,
            t.contact_id,
            t.contact_node_id,
            t.sistema_name,
            t.src_system_id,
            t.game_id,
            t.transaction_code,
            COALESCE(sm.action_description, CAST(t.transaction_code AS STRING)) AS action_description,
            t.reason,
            t.description,
            t.jackpot_bet,
            t.jackpot_win,
            t.bonus_bet,
            t.bonus_win,
            t.amount,
            t.transaction_ref,
            t.jackpot_instance_code,
            t.jackpot_network_id,
            t.internal_transaction_code,
            t.game_round_ref,
            t.current_balance,
            t.bonus_code,
            t.bonus_slot_payment,
            t.lobby,
            t.product,
            t.app_platform,
            
            -- =====================================================
            -- ENRIQUECIMIENTO DESDE DIMENSIONES
            -- =====================================================
            
            -- Juegos
            COALESCE(j.id_game, 0) AS id_game,
            COALESCE(j.id_game_provider, 0) AS id_game_provider,
            
            -- Contactos
            COALESCE(c.id_node, 0) AS id_node,
            COALESCE(c.id_terminal, 0) AS id_terminal,
            COALESCE(c.id_customercard, 0) AS id_customercard,
            COALESCE(c.id_customer, 0) AS id_customer,
            COALESCE(c.id_partnership, 0) AS id_partnership,
            COALESCE(c.id_hall, 0) AS id_hall,
            COALESCE(c.id_license, 0) AS id_license,
            COALESCE(c.id_geography, 0) AS id_geography,
            COALESCE(c.id_thirdparties, 0) AS id_thirdparties,
            
            -- Gestores
            COALESCE(g.id_manager_online, 0) AS id_manager_online,
            
            -- Dispositivos (default 'Mobile' si no existe)
            COALESCE(d.id_online_device, 0) AS id_online_device,
            COALESCE(cd.dispositivo_online, 'Mobile') AS online_device,
            
            -- =====================================================
            -- ZONAS HORARIAS Y FECHAS LOCALES
            -- =====================================================
            lkp.country,
            lkp.time_zone,
            lkp.offset_business_time,
            
            -- Fecha local natural (con timezone)
            from_utc_timestamp(t.created_on_utc, COALESCE(lkp.time_zone, 'UTC')) AS fecha_creacion_local_natural,
            
            -- Fecha de jornada de negocio (restando offset_business_time en horas)
            from_utc_timestamp(t.created_on_utc, COALESCE(lkp.time_zone, 'UTC')) 
                - MAKE_INTERVAL(0, 0, 0, 0, COALESCE(lkp.offset_business_time, 0), 0, 0) AS fecha_creacion_local_jornada_negocio,
            
            -- Clave de fecha local natural (YYYYMMDDHH)
            CAST(
                YEAR(from_utc_timestamp(t.created_on_utc, COALESCE(lkp.time_zone, 'UTC'))) * 1000000 +
                MONTH(from_utc_timestamp(t.created_on_utc, COALESCE(lkp.time_zone, 'UTC'))) * 10000 +
                DAY(from_utc_timestamp(t.created_on_utc, COALESCE(lkp.time_zone, 'UTC'))) * 100 +
                HOUR(from_utc_timestamp(t.created_on_utc, COALESCE(lkp.time_zone, 'UTC')))
            AS BIGINT) AS fecha_creacion_local_natural_key,
            
            -- Hora de negocio (hora local - offset)
            HOUR(
                from_utc_timestamp(t.created_on_utc, COALESCE(lkp.time_zone, 'UTC')) 
                - MAKE_INTERVAL(0, 0, 0, 0, COALESCE(lkp.offset_business_time, 0), 0, 0)
            ) AS hora_negocio,
            
            -- Hora natural
            HOUR(from_utc_timestamp(t.created_on_utc, COALESCE(lkp.time_zone, 'UTC'))) AS hora
            
        FROM v_transactions_all t
        
        -- JOIN con juegos
        LEFT JOIN v_cache_juegos j
            ON t.game_id = j.src_game_id
        
        -- JOIN con contactos
        LEFT JOIN v_cache_contactos c
            ON t.contact_node_id = c.nodes_id
            AND t.src_system_id = c.system_id
        
        -- JOIN con gestores (2 pasos)
        LEFT JOIN v_cache_gestor_transaccion cg
            ON cg.transaction_id = t.transaction_id
            AND cg.source_code = t.source_code
        LEFT JOIN v_cache_gestores g
            ON g.manager_online_id = cg.gestor_id
        
        -- JOIN con dispositivos (2 pasos)
        LEFT JOIN v_cache_dispositivo_transaccion cd
            ON cd.transaction_id = t.transaction_id
            AND cd.source_code = t.source_code
        LEFT JOIN v_cache_dispositivos d
            ON d.online_device = COALESCE(cd.dispositivo_online, 'Mobile')
        
        -- JOIN con lookup de país
        LEFT JOIN v_lookup_node_to_country lkp
            ON t.contact_node_id = lkp.bgt_nodes_id
        
        -- JOIN con string_map para descripción de action_code
        LEFT JOIN v_cache_string_map sm
            ON CAST(t.transaction_code AS INT) = CAST(sm.attribute_value AS INT)
    """)
    
    # spark.sql("CACHE TABLE v_transactions_enriched")
    
    cnt_enriched = spark.sql("SELECT COUNT(*) AS cnt FROM v_transactions_enriched").first().cnt
    log.info(f"Registros enriquecidos: {cnt_enriched}")
    
except Exception as e:
    log.error(f"ERROR en enriquecimiento: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Crear tabla temporal destino

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info(f"CREANDO TABLA TEMPORAL: {DST_FULL_TABLE_NAME}")
    log.info("=" * 80)
    
    # Borrar tabla si existe
    log.info("Borrando tabla temporal si existe...")
    spark.sql(f"DROP TABLE IF EXISTS {DST_FULL_TABLE_NAME}")
    
    # Obtener DataFrame enriquecido
    df_final = spark.sql("SELECT * FROM v_transactions_enriched")
    
    # Reparticionar para mejor rendimiento
    df_final = df_final.repartition(200)
    
    # Crear tabla
    log.info("Escribiendo tabla temporal...")
    df_final.write.mode("overwrite").saveAsTable(DST_FULL_TABLE_NAME)
    
    log.info(f"Tabla {DST_FULL_TABLE_NAME} creada con {cnt_enriched} registros")
   
except Exception as e:
    log.error(f"ERROR creando tabla temporal: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Actualización de checkpoint

# COMMAND ----------

try:
    if MODE == 'Incremental' and cnt_total > 0:
        log.info("Actualizando checkpoint")
        
        max_date = spark.sql("SELECT MAX(created_on_utc) AS mx FROM v_transactions_enriched").first().mx
        
        if max_date:
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="CASINO_GAME_TRANSACTION_ESPANA",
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
# MAGIC ### Limpieza

# COMMAND ----------

try:
    log.info("Limpiando vistas y cachés")
    
    cache_tables = [
        "v_transactions_all",
        "v_transactions_enriched",
        "v_cache_juegos",
        "v_cache_contactos",
        "v_cache_dispositivos",
        "v_cache_dispositivo_transaccion",
        "v_cache_gestores",
        "v_cache_gestor_transaccion",
        "v_cache_string_map",
        "v_root_to_country_master",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes"
    ]
    
    for table in cache_tables:
        try:
            spark.sql(f"UNCACHE TABLE IF EXISTS {table}")
        except:
            pass
    
    temp_views = [
        "v_root_to_country_master",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes",
        "v_lookup_node_to_country",
        "v_cache_juegos",
        "v_cache_contactos",
        "v_cache_dispositivos",
        "v_cache_dispositivo_transaccion",
        "v_cache_gestores",
        "v_cache_gestor_transaccion",
        "v_cache_string_map",
        "v_transactions_all",
        "v_transactions_enriched"
    ]
    
    for view in temp_views:
        try:
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        except:
            pass
    
    log.info("Limpieza completada")
    
except Exception as e:
    log.warning(f"Warning en limpieza: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Resumen

# COMMAND ----------

log.info("=" * 80)
log.info("RESUMEN DE EJECUCIÓN")
log.info("=" * 80)
log.info(f"País: {COUNTRY} (España)")
log.info(f"Modo: {MODE}")
log.info(f"Rango: {START_DATE} -> {END_DATE}")
log.info(f"Registros procesados (UNION 2 tablas): {cnt_enriched}")
log.info(f"Tabla destino: {DST_FULL_TABLE_NAME}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()


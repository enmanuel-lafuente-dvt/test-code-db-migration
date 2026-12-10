# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Online Casino Game Transaction (Codere ID) - Proceso Incremental
# MAGIC
# MAGIC Migración de los procedimientos SQL Server:
# MAGIC - `sp_FactApuestasSlotsCasino_GetDatos_CodereID_Incremental`
# MAGIC - `sp_FactApuestasSlotsCasino_Transformacion_Datos_CodereID`
# MAGIC
# MAGIC **Fuente:**
# MAGIC - gametransactionbase (unión de todas las transacciones de casino Codere ID)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Cargar transacciones del período desde gametransactionbase
# MAGIC 2. Aplicar lógica de bonos ringfence
# MAGIC 3. Filtrar por país
# MAGIC 4. Enriquecer con dimensiones (juegos, contactos, dispositivos, gestores)
# MAGIC 5. Calcular zonas horarias y fechas locales
# MAGIC 6. Crear tabla temporal destino
# MAGIC
# MAGIC **Destino:** temp_fact_online_casino_game_transaction_codere_id_{country}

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

# Parámetros de segmentación por país
dbutils.widgets.text("COUNTRY", "ESP")               # Código de país: ESP, MEX, COL, PAN, ARG, etc.

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
COUNTRY = dbutils.widgets.get("COUNTRY")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y constantes

# COMMAND ----------

# =============================================================================
# TABLAS ORIGEN - TRANSACCIONES CASINO (CODERE ID)
# =============================================================================

# Transacciones de juegos de casino/slots (unión de todas las fuentes)
TABLE_GAMETRANSACTION = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.cdr_gametransactionbase"  # Unión de GameTransac + gametransaction2Base + gametransaction3Base

# =============================================================================
# TABLAS ORIGEN - MAESTROS CODERE ID
# =============================================================================

TABLE_CONTACT_BASE = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.contactbase"                   
TABLE_PARTNER_BASE = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.iav_partnerbase"                 
TABLE_SISTEMA_BASE = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.iav_sistemabase"                 
TABLE_STRING_MAP = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.stringmapbase"                     
TABLE_TRANSACTION_BASE = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.cdr_transactionbase"         

# Sistema Root (mapeo de sistemas)
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}pre_enrch_codata.config.system_root"                            

# =============================================================================
# TABLAS ORIGEN - BONOS
# =============================================================================

TABLE_CASINO_BONUS = f"{CATALOG_PREFIX}stnd_casino.cdr_gametransactions.casinobonus" 

# =============================================================================
# TABLAS PARA CACHE DE GESTORES (CodereID)
# =============================================================================

TABLE_PLAYER_MANAGER_BASE = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.cdr_playermanagerbase"    
TABLE_VIP_MANAGER_BASE = f"{CATALOG_PREFIX}stnd_dynamics.codereid_cdrid_mscrm.cdr_vipmanagerbase"         

# =============================================================================
# TABLAS TEMP CACHE
# =============================================================================

TABLE_CACHE_GESTOR = f"{CATALOG_PREFIX}pre_enrch_codata.stg.temp_fact_casino_game_transaction_manager"
TABLE_CACHE_DISPOSITIVO = f"{CATALOG_PREFIX}pre_enrch_codata.stg.temp_fact_online_casino_game_transaction_dispositivo"

# =============================================================================
# TABLAS DE DIMENSIONES 
# =============================================================================

TABLE_DIM_JUEGOS = f"{CATALOG_PREFIX}enrch_products.online.dim_casino_games"                          
TABLE_DIM_CONTACTOS = f"{CATALOG_PREFIX}enrch_products.sportbook.dim_nodes"                    
TABLE_DIM_DISPOSITIVOS = f"{CATALOG_PREFIX}enrch_products.online.dim_online_device"            
TABLE_DIM_GESTORES = f"{CATALOG_PREFIX}enrch_products.online.dim_managers_online"                    
TABLE_NODOS_ACTIVOS = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.active_nodes_bgt"                       

# Lookup de países por nodo (para filtrar por COUNTRY)
TABLE_ROOT_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.root_active_nodes_bgt"
TABLE_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.active_nodes_bgt"
TABLE_NODE_ROOT_CALENDAR_COUNTRIES = f"{CATALOG_PREFIX}pre_enrch_codata.aadd.nodes_root_countries_calendar"

# Constantes de SourceCode
SOURCE_CODE_CDRID = 2
SOURCE_CODE_CABA = 5

# Partner IDs para CABA y ARME
PARTNER_ID_CABA = 'B5234A41-3D90-EA11-9505-000D3A226503'
PARTNER_ID_ARME = '0E5FF616-01A2-ED11-93FE-00155DB40E24'

# =============================================================================
# DESTINO (tabla temporal que se borra cada ejecución)
# =============================================================================

DST_CATALOG = f"{CATALOG_PREFIX}pre_enrch_codata"
DST_SCHEMA = "stg"
DST_TABLE = f"temp_fact_online_casino_game_transaction_codere_id_{COUNTRY.lower()}"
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
LogFileName = f"{notebook_name}_{COUNTRY}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/enrch/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY}")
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
        START_DATE = '2021-01-01 00:00:00'  # Fecha mínima según el SP original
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
# MAGIC ### Lookups de País y Esquema

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CREANDO LOOKUPS DE PAÍS Y ESQUEMA")
    log.info("=" * 80)
    
    # Para casino online siempre es is_node_online = 1
    FILTER_IS_NODE_ONLINE = 1
    log.info(f"Filtro is_node_online: {FILTER_IS_NODE_ONLINE} (esquema=online)")

    # ===================================================================
    # 1. Lookup maestro: qué país tiene cada node_root_bgt_id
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
        WHERE source_code = 2  -- Codere ID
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
    # Lee desde tabla temporal generada por notebook 1_2_cache_gestor_transaccion
    # ===================================================================
    
    
    log.info("Cargando cache de gestor por transacción desde tabla temporal")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_gestor_transaccion AS
        SELECT 
            transaction_id,
            gestor_id,
            source_code
        FROM {TABLE_CACHE_GESTOR}
    """)
    
    cnt_gestor_trans = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_gestor_transaccion").first().cnt
    log.info(f"Cache gestor-transaccion: {cnt_gestor_trans} registros")

except Exception as e:
    log.error(f"ERROR cargando cache gestor-transaccion: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de Dispositivo por Transacción
    # Lee desde tabla temporal generada por notebook 1_2_cache_dispositivo_transaccion
    # ===================================================================

    log.info("Cargando cache de dispositivo por transacción desde tabla temporal")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dispositivo_transaccion AS
        SELECT 
            transaction_id,
            dispositivo_online,
            source_code
        FROM {TABLE_CACHE_DISPOSITIVO}
    """)
    
    cnt_disp_trans = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_dispositivo_transaccion").first().cnt
    log.info(f"Cache dispositivo-transaccion: {cnt_disp_trans} registros")

except Exception as e:
    log.error(f"ERROR cargando cache dispositivo-transaccion: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de Bonos Liberados
    # ===================================================================
    log.info("Cacheando bonos liberados (casino_bonus)")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_bonos_liberados AS
        SELECT 
            BonusCode AS bonus_code,
            BonusRedeemedAmount AS bonus_redeemed_amount
        FROM {TABLE_CASINO_BONUS}
    """)
    cnt_bonos = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_bonos_liberados").first().cnt
    log.info(f"Cache bonos liberados: {cnt_bonos} registros")

except Exception as e:
    log.error(f"ERROR creando cache de bonos liberados: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de StringMap (descripciones de códigos de acción)
    # ===================================================================
    log.info("Cacheando string_map para action_code")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_string_map AS
        SELECT 
            AttributeValue AS attribute_value,
            Value AS action_description
        FROM {TABLE_STRING_MAP}
        WHERE ObjectTypeCode = 10021 
          AND AttributeName = 'cdr_actioncode'
    """)
    cnt_sm = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_string_map").first().cnt
    log.info(f"Cache string_map: {cnt_sm} registros")

except Exception as e:
    log.error(f"ERROR creando cache de string_map: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### PARTE 1: Extracción de Transacciones (gametransactionbase)

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("PARTE 1: EXTRACCIÓN DE TRANSACCIONES (gametransactionbase)")
    log.info("=" * 80)
    
    # ===================================================================
    # 1A. Registros NORMALES (excluyendo bonos especiales)
    # ===================================================================
    log.info("Extrayendo registros normales de gametransactionbase")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_transactions_normal AS
        SELECT
           -- gmt.cdr_gametransactionIdPK AS transaction_pk,
            gmt.cdr_gametransactionId AS bet_slot_id,
            gmt.CreatedOn AS created_on,
            2 AS source_code,  -- Codere ID
            gmt.cdr_contactid AS contact_dyn_id,
            -- Lógica de cambio de licencia (Madrid a Nacional)
            CASE 
                WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid 
                WHEN gmt.CreatedOn >= c.cdr_licensechangedate THEN c.cdr_playernodeid 
                ELSE c.cdr_oldplayernodeid 
            END AS contact_node_id,
            sstm.iav_name AS system,
            -- sr.src_system_id,
            COALESCE(gmt.cdr_gameid, CAST('00000000-0000-0000-0000-000000000000' AS STRING)) AS game_dyn_id,
            gmt.cdr_actioncode AS transaction_code,
            sm.attribute_value AS transaction_type_description,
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
            CAST(NULL AS INT) AS bonus_code,
            CAST(NULL AS DECIMAL(23,10)) AS bonus_slot_payment,
            gmt.cdr_lobby AS lobby,
            gmt.cdr_Product AS product,
            gmt.cdr_AppPlatform AS app_platform

        FROM {TABLE_GAMETRANSACTION} gmt
        INNER JOIN {TABLE_CONTACT_BASE} c 
            ON gmt.cdr_contactid = c.contactid
               AND (coalesce(abs(gmt.cdr_currentbalance),0) + coalesce(abs(gmt.cdr_wadamountbet),0) + coalesce(abs(gmt.cdr_wadamountwin),0) + coalesce(abs(gmt.cdr_jackpotbet),0) +  coalesce(abs(gmt.cdr_jackpotwin),0) + coalesce(abs(gmt.cdr_amount),0)) <> 0.0
        INNER JOIN {TABLE_PARTNER_BASE} prtnr 
            ON prtnr.iav_partnerid = c.cdr_partnerid
        INNER JOIN {TABLE_SISTEMA_BASE} sstm 
            ON sstm.iav_sistemaid = prtnr.iav_sistemaid 
        INNER JOIN {TABLE_SYSTEM_ROOT} sr 
            ON CAST(sr.src_system_dyn_cdr_id AS STRING) = CAST(sstm.iav_sistemaid AS STRING)
            AND sr.src_system_dyn_cdr_id IS NOT NULL

        -- JOIN con StringMap para descripción de acción
        LEFT JOIN v_cache_string_map sm
            ON gmt.cdr_actioncode = sm.attribute_value
        
        -- Filtro por país
        INNER JOIN v_lookup_node_to_country lkp
            ON CASE 
                WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid 
                WHEN gmt.CreatedOn >= c.cdr_licensechangedate THEN c.cdr_playernodeid 
                ELSE c.cdr_oldplayernodeid 
            END = lkp.bgt_nodes_id
            AND CAST(sr.src_system_id AS INT) = CAST(lkp.src_system_id AS INT)
            -- ON c.cdr_playernodeid = lkp.bgt_nodes_id
            -- AND CAST(sr.src_system_id AS INT) = CAST(lkp.src_system_id AS INT)

        WHERE gmt.CreatedOn >= '{START_DATE}'
          AND gmt.CreatedOn < '{END_DATE}'
          AND gmt.CreatedOn > '2021-01-01'
        -- WHERE gmt.CreatedOn > '2022-01-01'
          AND c.cdr_IsTestAccount = 0
          AND c.lastname NOT LIKE '%X_TEST%'
          AND gmt.cdr_Reason NOT IN ('WAGERED_BONUS', 'AWARD_TOURNAMENT_WIN', 'AWARD_DROPWIN')
          -- Excluir registros con todos los importes a cero
          AND (
              COALESCE(ABS(gmt.cdr_currentbalance), 0) + 
              COALESCE(ABS(gmt.cdr_wadamountbet), 0) + 
              COALESCE(ABS(gmt.cdr_wadamountwin), 0) + 
              COALESCE(ABS(gmt.cdr_jackpotbet), 0) + 
              COALESCE(ABS(gmt.cdr_jackpotwin), 0) + 
              COALESCE(ABS(gmt.cdr_amount), 0)
          ) <> 0.0
    """)
    
    log.info("Vista v_transactions_normal creada")

except Exception as e:
    log.error(f"ERROR extrayendo transacciones normales: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # 1B. Registros BONOS RINGFENCE
    # ===================================================================
    log.info("Extrayendo registros de bonos ringfence de gametransactionbase")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_transactions_bonus AS
        SELECT
           -- gmt.cdr_gametransactionIdPK AS transaction_pk,
            gmt.cdr_gametransactionId AS bet_slot_id,
            gmt.CreatedOn AS created_on,
            2 AS source_code,
            gmt.cdr_contactid AS contact_dyn_id,
            CASE 
                WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid 
                WHEN gmt.CreatedOn >= c.cdr_licensechangedate THEN c.cdr_playernodeid 
                ELSE c.cdr_oldplayernodeid 
            END AS contact_node_id,
            sstm.iav_name AS system,
            sr.src_system_id AS src_system_id,
            COALESCE(gmt.cdr_gameid, CAST('00000000-0000-0000-0000-000000000000' AS STRING)) AS game_dyn_id,
            gmt.cdr_actioncode AS transaction_code,
            gmt.cdr_Reason AS reason,
            gmt.cdr_Description AS description,
            gmt.cdr_jackpotbet AS jackpot_bet,
            gmt.cdr_jackpotwin AS jackpot_win,
            gmt.cdr_wadamountbet AS bonus_bet,
            gmt.cdr_wadamountwin AS bonus_win,
            -- Cantidad ajustada para bonos ringfence
            CAST(
                gmt.cdr_Amount 
                - COALESCE(gmt.cdr_currentbalance, 0) 
                + COALESCE(gmt.cdr_wadamountbet, 0) 
            AS DECIMAL(23,10)) AS amount,
            gmt.cdr_TransactionRef AS transaction_ref,
            gmt.cdr_jackpotinstancecode AS jackpot_instance_code,
            gmt.cdr_jackpotnetworkId AS jackpot_network_id,
            gmt.cdr_internaltransactioncode AS internal_transaction_code,
            gmt.cdr_GameRoundRef AS game_round_ref,
            gmt.cdr_currentbalance AS current_balance,
            -- Extracción de BonusCode desde descripción
            CAST(
                CASE 
                    WHEN SUBSTRING(gmt.cdr_description, 1, INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1) RLIKE '^[0-9]+$'
                    THEN SUBSTRING(gmt.cdr_description, 1, INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1)
                    ELSE NULL
                END 
            AS INT) AS bonus_code,
            CAST(t.cdr_Amount AS DECIMAL(23,10)) AS bonus_slot_payment,
            gmt.cdr_lobby AS lobby,
            gmt.cdr_Product AS product,
            gmt.cdr_AppPlatform AS app_platform
        FROM {TABLE_GAMETRANSACTION} gmt
        INNER JOIN {TABLE_CONTACT_BASE} c 
            ON gmt.cdr_contactid = c.contactid 
        INNER JOIN {TABLE_PARTNER_BASE} prtnr 
            ON prtnr.iav_partnerid = c.cdr_partnerid
        INNER JOIN {TABLE_SISTEMA_BASE} sstm 
            ON sstm.iav_sistemaid = prtnr.iav_sistemaid 
        INNER JOIN {TABLE_SYSTEM_ROOT} sr 
            ON CAST(sr.src_system_dyn_cdr_id AS STRING) = CAST(sstm.iav_sistemaid AS STRING)
            AND sr.src_system_dyn_cdr_id IS NOT NULL
        -- Filtro por país (usando lookup igual que fact_bet_unit_activity)
        INNER JOIN v_lookup_node_to_country lkp
            ON CASE 
                WHEN c.cdr_licensechangedate IS NULL THEN c.cdr_playernodeid 
                WHEN gmt.CreatedOn >= c.cdr_licensechangedate THEN c.cdr_playernodeid 
                ELSE c.cdr_oldplayernodeid 
            END = lkp.bgt_nodes_id
            AND CAST(sr.src_system_id AS INT) = CAST(lkp.src_system_id AS INT)
        -- JOIN para obtener el cobro del bono
        LEFT JOIN {TABLE_TRANSACTION_BASE} t 
            ON t.cdr_TranactionId = gmt.cdr_contactid
            AND t.cdr_TransactionType = 754310000   -- Cobro
            AND t.cdr_PaymentMethod = 754310020     -- Bono Slot
            AND t.statuscode = 754310001            -- Confirmado
            AND t.cdr_bankAccount = CASE 
                WHEN SUBSTRING(gmt.cdr_description, 1, INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1) RLIKE '^[0-9]+$'
                THEN SUBSTRING(gmt.cdr_description, 1, INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1)
                ELSE NULL
            END
        WHERE gmt.CreatedOn >= '{START_DATE}'
          AND gmt.CreatedOn < '{END_DATE}'
          AND gmt.CreatedOn > '2021-01-01'
          AND c.cdr_IsTestAccount = 0
          AND c.lastname NOT LIKE '%X_TEST%'
          -- Filtro para bonos ringfence (incluye torneos desde 2023-06-01)
          AND (
              (gmt.cdr_Reason = 'WAGERED_BONUS' AND gmt.cdr_ActionCode = 754310001) 
              OR (gmt.cdr_Reason IN ('AWARD_TOURNAMENT_WIN', 'AWARD_DROPWIN') 
                  AND gmt.cdr_ActionCode = 754310001 
                  AND gmt.CreatedOn >= '2023-06-01')
          )
          AND (
              COALESCE(ABS(gmt.cdr_currentbalance), 0) + 
              COALESCE(ABS(gmt.cdr_wadamountbet), 0) + 
              COALESCE(ABS(gmt.cdr_wadamountwin), 0) + 
              COALESCE(ABS(gmt.cdr_jackpotbet), 0) + 
              COALESCE(ABS(gmt.cdr_jackpotwin), 0) + 
              COALESCE(ABS(gmt.cdr_amount), 0)
          ) <> 0.0
    """)
    
    log.info("Vista v_transactions_bonus creada")

except Exception as e:
    log.error(f"ERROR extrayendo transacciones bonus: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### UNION de transacciones normales y bonos

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("REALIZANDO UNION DE TRANSACCIONES")
    log.info("=" * 80)
    
    df_normal = spark.table("v_transactions_normal")
    df_bonus = spark.table("v_transactions_bonus")
    
    # UNION de las 2 vistas (normal + bonos ringfence)
    df_union = df_normal.unionByName(df_bonus, allowMissingColumns=True)
    
    df_union.createOrReplaceTempView("v_transactions_all")
    
    # log.info("Cacheando v_transactions_all...")
    # spark.sql("CACHE TABLE v_transactions_all")
    
    # Contar registros
    counts = spark.sql("""
        SELECT 
            COUNT(*) AS total,
            MAX(created_on) AS max_created_on
        FROM v_transactions_all
    """).first()
    
    cnt_total = counts.total
    max_created_on = counts.max_created_on
    
    log.info(f"Registros totales: {cnt_total}")
    log.info(f"Fecha máxima: {max_created_on}")
    
except Exception as e:
    log.error(f"ERROR en UNION: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transformación y Enriquecimiento

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("TRANSFORMACIÓN Y ENRIQUECIMIENTO")
    log.info("=" * 80)
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_transactions_enriched AS
        SELECT 
            -- =====================================================
            -- CAMPOS BASE DE LA TRANSACCIÓN
            -- =====================================================
            -- t.transaction_pk,
            t.bet_slot_id,
            t.created_on,
            t.source_code,
            t.contact_dyn_id,
            t.contact_node_id,
            t.system,
            t.src_system_id,
            t.game_dyn_id,
            t.transaction_code,
            sm.action_description AS transaction_type_description,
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
            COALESCE(d.online_device, 'Mobile') AS online_device,
            
            -- Bonos liberados
            bl.bonus_redeemed_amount,
            
            -- =====================================================
            -- ZONAS HORARIAS Y FECHAS LOCALES
            -- (time_zone y offset_business_time de v_lookup_node_to_country)
            -- =====================================================
            lkp.country,
            lkp.time_zone,
            lkp.offset_business_time,
            
            -- Fecha local natural (con timezone)
            from_utc_timestamp(t.created_on, COALESCE(lkp.time_zone, 'UTC')) AS creation_date_local_natural,
            
            -- Fecha de jornada de negocio (restando offset_business_time en horas)
            from_utc_timestamp(t.created_on, COALESCE(lkp.time_zone, 'UTC')) 
                - MAKE_INTERVAL(0, 0, 0, 0, COALESCE(lkp.offset_business_time, 0), 0, 0) AS creation_date_offset_business_time,
            
            -- Clave de fecha local natural (YYYYMMDDHH)
            CAST(
                YEAR(from_utc_timestamp(t.created_on, COALESCE(lkp.time_zone, 'UTC'))) * 1000000 +
                MONTH(from_utc_timestamp(t.created_on, COALESCE(lkp.time_zone, 'UTC'))) * 10000 +
                DAY(from_utc_timestamp(t.created_on, COALESCE(lkp.time_zone, 'UTC'))) * 100 +
                HOUR(from_utc_timestamp(t.created_on, COALESCE(lkp.time_zone, 'UTC')))
            AS BIGINT) AS creation_date_local_natural_key,
            
            -- Hora de negocio (hora local - offset)
            HOUR(
                from_utc_timestamp(t.created_on, COALESCE(lkp.time_zone, 'UTC')) 
                - MAKE_INTERVAL(0, 0, 0, 0, COALESCE(lkp.offset_business_time, 0), 0, 0)
            ) AS business_hour,
            
            -- Hora natural
            HOUR(from_utc_timestamp(t.created_on, COALESCE(lkp.time_zone, 'UTC'))) AS hour
            
        FROM v_transactions_all t

        -- JOIN con StringMap para descripción de acción
        LEFT JOIN v_cache_string_map sm
            ON t.transaction_code = sm.attribute_value
        
        -- JOIN con juegos
        LEFT JOIN v_cache_juegos j
            ON t.game_dyn_id = j.src_game_id
        
        -- JOIN con contactos
        LEFT JOIN v_cache_contactos c
            ON t.contact_node_id = c.nodes_id
            AND t.src_system_id = c.system_id
        
        -- JOIN con gestores (2 pasos como en el SP original)
        -- Paso 1: Obtener gestor_id desde cache_gestor_transaccion
        LEFT JOIN v_cache_gestor_transaccion cg
            ON cg.transaction_id = t.bet_slot_id
            AND cg.source_code = t.source_code
        -- Paso 2: Obtener id_manager_online desde dim_managers_online
        LEFT JOIN v_cache_gestores g
            ON g.manager_online_id = cg.gestor_id
        
        -- JOIN con dispositivos (2 pasos como en el SP original)
        -- Paso 1: Obtener dispositivo_online desde cache_dispositivo_transaccion (usa cdr_browser de logintracebase)
        LEFT JOIN v_cache_dispositivo_transaccion cd
            ON cd.transaction_id = t.bet_slot_id
            AND cd.source_code = t.source_code
        -- Paso 2: Obtener id_online_device desde dim_online_device
        LEFT JOIN v_cache_dispositivos d
            ON d.online_device = COALESCE(cd.dispositivo_online, 'Mobile')
        
        -- JOIN con lookup de país (contiene time_zone y offset_business_time)
        LEFT JOIN v_lookup_node_to_country lkp
            ON t.contact_node_id = lkp.bgt_nodes_id
        
        -- JOIN con bonos liberados
        LEFT JOIN v_cache_bonos_liberados bl
            ON t.bonus_code = bl.bonus_code
    """)
      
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
        
        max_date = spark.sql("SELECT MAX(created_on) AS mx FROM v_transactions_enriched").first().mx
        
        if max_date:
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name=f"CASINO_GAME_TRANSACTION_{COUNTRY}",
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
        "v_cache_bonos_liberados",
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
        "v_cache_bonos_liberados",
        "v_cache_string_map",
        "v_transactions_normal",
        "v_transactions_bonus",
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
log.info(f"País: {COUNTRY}")
log.info(f"Modo: {MODE}")
log.info(f"Rango: {START_DATE} -> {END_DATE}")
log.info(f"Registros procesados: {cnt_enriched}")
log.info(f"Tabla destino: {DST_FULL_TABLE_NAME}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------

# MAGIC %md
# MAGIC INFO ; 09-01-2026-09:58:42 ; ================================================================================
# MAGIC INFO ; 09-01-2026-09:58:42 ; RESUMEN DE EJECUCIÓN
# MAGIC INFO ; 09-01-2026-09:58:42 ; ================================================================================
# MAGIC INFO ; 09-01-2026-09:58:42 ; País: MEX
# MAGIC INFO ; 09-01-2026-09:58:42 ; Modo: ByDate
# MAGIC INFO ; 09-01-2026-09:58:42 ; Rango: 2022-06-01 00:00:00 -> 2022-06-10 23:59:59
# MAGIC INFO ; 09-01-2026-09:58:42 ; Registros procesados: 20795364
# MAGIC INFO ; 09-01-2026-09:58:42 ; Tabla destino: dv_pre_enrch_codata.stg.temp_fact_online_casino_game_transaction_codere_id_mex
# MAGIC INFO ; 09-01-2026-09:58:42 ; ================================================================================
# MAGIC INFO ; 09-01-2026-09:58:42 ; ## PROCESS COMPLETED SUCCESSFULLY ##
# MAGIC Wrote 5840 bytes.

# COMMAND ----------



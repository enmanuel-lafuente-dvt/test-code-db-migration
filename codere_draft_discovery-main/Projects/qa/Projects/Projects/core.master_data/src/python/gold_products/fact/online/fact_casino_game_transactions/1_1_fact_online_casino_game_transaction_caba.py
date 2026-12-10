# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Online Casino Game Transaction (CABA) - Proceso Incremental
# MAGIC
# MAGIC Migración de los procedimientos SQL Server:
# MAGIC - `sp_FactApuestasSlotsCasino_GetDatos_CABA_Incremental`
# MAGIC - `sp_FactApuestasSlotsCasino_Transformacion_Datos_CABA`
# MAGIC
# MAGIC **Fuente:**
# MAGIC - gametransactionbasecaba (transacciones de casino CABA - Buenos Aires)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Cargar transacciones del período desde gametransactionbasecaba
# MAGIC 2. Aplicar lógica de bonos ringfence (inline con CASE)
# MAGIC 3. Crear lookups de país y nodos (filtrado por node_root CABA)
# MAGIC 4. Enriquecer con dimensiones (juegos, contactos, dispositivos, gestores)
# MAGIC 5. Calcular zonas horarias (desde lookup) y fechas locales
# MAGIC 6. Filtrar por nodos activos de CABA
# MAGIC 7. Crear tabla temporal destino
# MAGIC
# MAGIC **Destino:** aux_fact_online_casino_game_transaction_caba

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

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y constantes CABA

# COMMAND ----------

# =============================================================================
# CONSTANTES ESPECÍFICAS CABA
# =============================================================================
SOURCE_CODE_CABA = 5
NODO_ROOT_ID_CABA = 1721584  # Argentina Ciudad de Buenos Aires

# =============================================================================
# TABLAS ORIGEN - TRANSACCIONES CASINO (CABA)
# =============================================================================
TABLE_GAMETRANSACTION_CABA = f"{CATALOG_PREFIX}silver_casino.cdr_gametransactions.cdr_gametransactionbasecaba"

# =============================================================================
# TABLAS ORIGEN - MAESTROS CABA
# =============================================================================
TABLE_CABA_CONTACT_BASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.contactbase"
TABLE_CABA_PARTNER_BASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.iav_partnerbase"
TABLE_CABA_SISTEMA_BASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.iav_sistemabase"
TABLE_CABA_STRING_MAP = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.stringmapbase"
TABLE_CABA_TRANSACTION_BASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_transactionbase"

# Sistema Root (mapeo de sistemas - compartida)
TABLE_SYSTEM_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# =============================================================================
# TABLAS PARA CACHE DE GESTORES (CABA)
# =============================================================================
TABLE_CABA_PLAYER_MANAGER_BASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_playermanagerbase"
TABLE_CABA_VIP_MANAGER_BASE = f"{CATALOG_PREFIX}silver_dynamics.caba_mscrm.cdr_vipmanagerbase"

# =============================================================================
# TABLAS DE DIMENSIONES (compartidas)
# =============================================================================
TABLE_DIM_JUEGOS = f"{CATALOG_PREFIX}gold_products.online.dim_casino_games"
TABLE_DIM_CONTACTOS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"
TABLE_DIM_DISPOSITIVOS = f"{CATALOG_PREFIX}gold_products.online.dim_online_device"
TABLE_DIM_GESTORES = f"{CATALOG_PREFIX}gold_products.online.dim_managers_online"

# =============================================================================
# TABLAS PARA LOOKUP DE NODOS Y PAIS
# =============================================================================
TABLE_ROOT_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt"
TABLE_ACTIVE_NODES_BGT = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"
TABLE_NODE_ROOT_CALENDAR_COUNTRIES = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# =============================================================================
# DESTINO (tabla temporal que se borra cada ejecución)
# =============================================================================
DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "etl"
DST_TABLE = "aux_fact_online_casino_game_transaction_arg"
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
LogFileName = f"{notebook_name}_CABA_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"SOURCE_CODE_CABA={SOURCE_CODE_CABA}")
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
# MAGIC ### Lookups de País y Nodos (CABA)

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CREANDO LOOKUPS DE PAÍS Y NODOS PARA CABA")
    log.info("=" * 80)
    
    FILTER_IS_NODE_ONLINE = 1
    log.info(f"Filtro is_node_online: {FILTER_IS_NODE_ONLINE}")

    # ===================================================================
    # 1. Lookup maestro: node_root -> país (filtrado por CABA)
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
        WHERE node_root_bgt_id = {NODO_ROOT_ID_CABA}
    """)
    
    cnt_master = spark.sql("SELECT COUNT(DISTINCT src_system_id, node_root_bgt_id) AS cnt FROM v_root_to_country_master").first().cnt
    log.info(f"Raíces maestras para CABA: {cnt_master}")

    if cnt_master == 0:
        log.warning(f"No se encontró node_root para CABA ({NODO_ROOT_ID_CABA})")

    # ===================================================================
    # 2. Nodos raíz activos + filtro online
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
    
    cnt_root_nodes = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_root_active_nodes").first().cnt
    log.info(f"Nodos raíz activos CABA-online: {cnt_root_nodes}")

    # ===================================================================
    # 3. Lookup de jerarquía: nodos hijos -> nodo raíz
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
    
    cnt_active = spark.sql("SELECT COUNT(*) AS cnt FROM v_lookup_active_nodes").first().cnt
    log.info(f"Lookup active_nodes: {cnt_active} registros")

    # ===================================================================
    # 4. Lookup final: bgt_nodes_id -> país + timezone + offset
    # ===================================================================
    log.info("Creando lookup final: bgt_nodes_id -> (country, time_zone, offset_business_time)")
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
    log.info(f"Nodos BGT mapeados para CABA-online: {cnt_lookup}")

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
    # Cache de Juegos (source_code = 5 para CABA)
    # ===================================================================
    log.info("Cacheando dim_juegos para CABA")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_juegos AS
        SELECT 
            id_game,
            id_game_provider,
            src_game_id
        FROM {TABLE_DIM_JUEGOS}
        WHERE source_code = {SOURCE_CODE_CABA}
    """)
    spark.sql("CACHE TABLE v_cache_juegos")
    cnt_juegos = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_juegos").first().cnt
    log.info(f"Cache dim_juegos (CABA): {cnt_juegos} registros")

except Exception as e:
    log.error(f"ERROR creando cache de juegos: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de Contactos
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
    # No cachear - tabla grande
    cnt_contactos = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_contactos").first().cnt
    log.info(f"Vista dim_contactos: {cnt_contactos} registros")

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
    # No cachear según indicación
    cnt_dispositivos = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_dispositivos").first().cnt
    log.info(f"Vista dim_dispositivos: {cnt_dispositivos} registros")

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
    # Cache de Gestor por Transacción (CABA)
    # Mapea: transaction_id -> gestor_id
    # ===================================================================
    log.info("Creando cache de gestor por transacción CABA")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_gestor_transaccion AS
        
        WITH datos_player_gestor_caba AS (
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
        )
        
        SELECT DISTINCT
            gmt.cdr_gametransactionId AS bet_slots_id,
            mgr.cdr_vipmanagerId AS gestor_id,
            {SOURCE_CODE_CABA} AS source_code
        FROM {TABLE_GAMETRANSACTION_CABA} gmt
        INNER JOIN datos_player_gestor_caba ply
            ON gmt.CreatedOn BETWEEN ply.cdr_stardate AND COALESCE(ply.cdr_FechaFin, CURRENT_TIMESTAMP())
        INNER JOIN {TABLE_CABA_VIP_MANAGER_BASE} mgr
            ON mgr.cdr_vipmanagerId = ply.cdr_vipmanagerid
        LEFT JOIN {TABLE_CABA_CONTACT_BASE} c -- ### PONGO LEFT PROVISIONAL ||||| HAY QUE REVISAR ####
            ON gmt.cdr_contactid = c.ContactId

        WHERE gmt.CreatedOn >= '{START_DATE}'
          AND gmt.CreatedOn < '{END_DATE}'
    """)
    
    
    cnt_gestor_trans = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_gestor_transaccion").first().cnt
    log.info(f"Vista gestor-transaccion CABA: {cnt_gestor_trans} registros")

except Exception as e:
    log.error(f"ERROR creando cache gestor-transaccion: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Extracción de Transacciones CABA

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("EXTRACCIÓN DE TRANSACCIONES CABA")
    log.info("=" * 80)
    log.info("Extrayendo transacciones CABA con lógica de bonos inline")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_transactions_caba AS
        SELECT
            gmt.cdr_gametransactionId AS bet_slots_id,
            CAST(DATE_FORMAT(gmt.CreatedOn, 'yyyy-MM-dd HH:mm:ss') AS TIMESTAMP) AS created_on,
            {SOURCE_CODE_CABA} AS source_code,
            gmt.cdr_contactid AS contact_dyn_id,
            -- CABA: No hay cambio de licencia, siempre usa cdr_playernodeid
            c.cdr_playernodeid AS contact_node_id,
            sstm.iav_name AS system,
            sr.src_system_id,
            COALESCE(gmt.cdr_gameid, CAST('00000000-0000-0000-0000-000000000000' AS STRING)) AS game_id,
            gmt.cdr_actioncode AS transaction_code,
            gmt.cdr_Reason AS reason,
            gmt.cdr_Description AS description,
            gmt.cdr_jackpotbet AS jackpot_bet,
            gmt.cdr_jackpotwin AS jackpot_win,
            gmt.cdr_wadamountbet AS bonus_bet,
            gmt.cdr_wadamountwin AS bonus_win,
            
            -- Cantidad: Lógica de bonos inline con CASE
            CAST(
                CASE 
                    WHEN (gmt.cdr_Reason = 'WAGERED_BONUS' AND gmt.cdr_ActionCode = 754310001)
                         OR (gmt.cdr_Reason IN ('AWARD_TOURNAMENT_WIN', 'AWARD_DROPWIN') 
                             AND gmt.cdr_ActionCode = 754310001 
                             AND gmt.CreatedOn >= '2023-06-01')
                    THEN gmt.cdr_Amount - COALESCE(gmt.cdr_currentbalance, 0.0) 
                         + COALESCE(gmt.cdr_wadamountbet, 0.0)
                    ELSE gmt.cdr_amount
                END 
            AS DECIMAL(23,10)) AS amount,
            
            gmt.cdr_TransactionRef AS transaction_ref,
            gmt.cdr_jackpotinstancecode AS jackpot_instance_code,
            gmt.cdr_jackpotnetworkId AS jackpot_network_id,
            gmt.cdr_internaltransactioncode AS internal_transaction_code,
            gmt.cdr_GameRoundRef AS game_round_ref,
            gmt.cdr_currentbalance AS current_balance,
            
            -- BonusCode: Solo si es bono ringfence
            CAST(
                CASE 
                    WHEN (gmt.cdr_Reason = 'WAGERED_BONUS' AND gmt.cdr_ActionCode = 754310001)
                         OR (gmt.cdr_Reason IN ('AWARD_TOURNAMENT_WIN', 'AWARD_DROPWIN') 
                             AND gmt.cdr_ActionCode = 754310001 
                             AND gmt.CreatedOn >= '2023-06-01')
                    THEN 
                        CASE 
                            WHEN SUBSTRING(gmt.cdr_description, 1, INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1) RLIKE '^[0-9]+$'
                            THEN SUBSTRING(gmt.cdr_description, 1, INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1)
                            ELSE NULL
                        END
                    ELSE NULL
                END 
            AS INT) AS bonus_code,
            
            -- CobroBonoSlot: Solo si es bono ringfence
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
            
        FROM {TABLE_GAMETRANSACTION_CABA} gmt
        LEFT JOIN {TABLE_CABA_CONTACT_BASE} c 
            ON TRIM(UPPER(REGEXP_REPLACE(gmt.cdr_contactid, '[^A-Z0-9-]', ''))) = TRIM(UPPER(REGEXP_REPLACE(c.contactid, '[^A-Z0-9-]', '')))
        LEFT JOIN {TABLE_CABA_PARTNER_BASE} prtnr 
            ON prtnr.iav_partnerid = c.cdr_partnerid
        LEFT JOIN {TABLE_CABA_SISTEMA_BASE} sstm 
            ON sstm.iav_sistemaid = prtnr.iav_sistemaid
        LEFT JOIN {TABLE_SYSTEM_ROOT} sr 
            ON CAST(sr.src_system_dyn_cdr_id AS STRING) = CAST(sstm.iav_sistemaid AS STRING)
            AND sr.src_system_dyn_cdr_id IS NOT NULL
        -- JOIN para CobroBonoSlot
        LEFT JOIN {TABLE_CABA_TRANSACTION_BASE} t 
            ON t.cdr_TranactionId = gmt.cdr_contactid
            AND t.cdr_TransactionType = 754310000   -- Cobro
            AND t.cdr_PaymentMethod = 754310020     -- Bono Slot
            AND t.statuscode = 754310001            -- Confirmado
            AND t.cdr_bankAccount = SUBSTRING(gmt.cdr_description, 1, INSTR(CONCAT(gmt.cdr_description, '|'), '|') - 1)
        WHERE gmt.CreatedOn >= '{START_DATE}'
          AND gmt.CreatedOn < '{END_DATE}'
          -- Excluir registros con todos los importes a cero
          AND (
              COALESCE(ABS(gmt.cdr_currentbalance), 0) + 
              COALESCE(ABS(gmt.cdr_wadamountbet), 0) + 
              COALESCE(ABS(gmt.cdr_wadamountwin), 0) + 
              COALESCE(ABS(gmt.cdr_jackpotbet), 0) + 
              COALESCE(ABS(gmt.cdr_jackpotwin), 0) + 
              COALESCE(ABS(gmt.cdr_amount), 0)
          ) <> 0.0
          -- NOTA: CABA no filtra cuentas de test (diferencia vs Codere ID)
    """)
    
    
    # Contar registros
    counts = spark.sql("""
        SELECT 
            COUNT(*) AS total,
            MAX(created_on) AS max_created_on
        FROM v_transactions_caba
    """).first()
    
    cnt_total = counts.total
    max_created_on = counts.max_created_on
    
    log.info(f"Transacciones CABA extraídas: {cnt_total}")
    log.info(f"Fecha máxima: {max_created_on}")

except Exception as e:
    log.error(f"ERROR extrayendo transacciones CABA: {e}")
    raise e

# COMMAND ----------

START_DATE

# COMMAND ----------

END_DATE

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT min(created_on), max(created_on) FROM v_transactions_caba

# COMMAND ----------

# MAGIC %md
# MAGIC ### Transformación y Enriquecimiento

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("TRANSFORMACIÓN Y ENRIQUECIMIENTO CABA")
    log.info("=" * 80)
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_transactions_enriched AS
        SELECT 
            -- =====================================================
            -- CAMPOS BASE DE LA TRANSACCIÓN
            -- =====================================================
            t.bet_slots_id,
            t.created_on,
            t.source_code,
            t.contact_dyn_id,
            t.contact_node_id,
            t.system,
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
            
            -- =====================================================
            -- ZONAS HORARIAS Y FECHAS LOCALES (desde lookup)
            -- =====================================================
            lkp.country,
            lkp.time_zone,
            lkp.offset_business_time,
            
            -- Fecha local natural (con timezone de lookup)
            from_utc_timestamp(t.created_on, lkp.time_zone) AS fecha_creacion_local_natural,
            
            -- Fecha de jornada de negocio (restando offset en horas)
            from_utc_timestamp(t.created_on, lkp.time_zone) 
                - MAKE_INTERVAL(0, 0, 0, 0, lkp.offset_business_time, 0, 0) AS fecha_creacion_local_jornada_negocio,
            
            -- Clave de fecha local natural (YYYYMMDDHH)
            CAST(
                YEAR(from_utc_timestamp(t.created_on, lkp.time_zone)) * 1000000 +
                MONTH(from_utc_timestamp(t.created_on, lkp.time_zone)) * 10000 +
                DAY(from_utc_timestamp(t.created_on, lkp.time_zone)) * 100 +
                HOUR(from_utc_timestamp(t.created_on, lkp.time_zone))
                AS BIGINT
            ) AS fecha_creacion_local_natural_key,
            
            -- Hora de negocio
            HOUR(
                from_utc_timestamp(t.created_on, lkp.time_zone) 
                - MAKE_INTERVAL(0, 0, 0, 0, lkp.offset_business_time, 0, 0)
            ) AS hora_negocio,
            
            -- Hora natural
            HOUR(from_utc_timestamp(t.created_on, lkp.time_zone)) AS hora
            
        FROM v_transactions_caba t
        
        -- JOIN con juegos (SourceCode = 5)
        LEFT JOIN v_cache_juegos j
            ON t.game_id = j.src_game_id
        
        -- JOIN con contactos
        LEFT JOIN v_cache_contactos c
            ON t.contact_node_id = c.nodes_id
            AND t.src_system_id = c.system_id
        
        -- JOIN con gestores
        LEFT JOIN v_cache_gestor_transaccion cg
            ON cg.bet_slots_id = t.bet_slots_id
            AND cg.source_code = t.source_code
        LEFT JOIN v_cache_gestores g
            ON g.manager_online_id = cg.gestor_id
        
        -- JOIN con dispositivos (default Mobile)
        LEFT JOIN v_cache_dispositivos d
            ON d.online_device = 'Mobile'
        
        -- JOIN con lookup de país (contiene time_zone y offset_business_time)
        LEFT JOIN v_lookup_node_to_country lkp
            ON t.contact_node_id = lkp.bgt_nodes_id
            AND CAST(t.src_system_id AS INT) = CAST(lkp.src_system_id AS INT)
    """)
    
    log.info("Vista v_transactions_enriched creada")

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
    
    # Obtener DataFrame final
    df_final = spark.sql("SELECT * FROM v_transactions_enriched")
    
    # Reparticionar para mejor rendimiento
    df_final = df_final.repartition(200)
    
    # Crear tabla
    log.info("Escribiendo tabla temporal...")
    df_final.write.mode("overwrite").saveAsTable(DST_FULL_TABLE_NAME)
    
    # log.info(f"Tabla {DST_FULL_TABLE_NAME} creada con {cnt_enriched} registros")
   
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
        
        max_date = spark.sql("SELECT MAX(created_on) AS mx FROM v_transactions_final").first().mx
        
        if max_date:
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="CASINO_GAME_TRANSACTION_CABA",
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
    
    # Solo las vistas que tienen cache
    cache_tables = [
        "v_cache_juegos",
        "v_cache_gestores"
    ]
    
    for table in cache_tables:
        try:
            spark.sql(f"UNCACHE TABLE IF EXISTS {table}")
        except:
            pass
    
    # Todas las vistas temporales creadas
    temp_views = [
        "v_root_to_country_master",
        "v_lookup_root_active_nodes",
        "v_lookup_active_nodes",
        "v_lookup_node_to_country",
        "v_cache_juegos",
        "v_cache_contactos",
        "v_cache_dispositivos",
        "v_cache_gestores",
        "v_cache_gestor_transaccion",
        "v_transactions_caba",
        "v_transactions_enriched",
        "v_transactions_final"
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
log.info("RESUMEN DE EJECUCIÓN CABA")
log.info("=" * 80)
log.info(f"Source Code: {SOURCE_CODE_CABA}")
log.info(f"Modo: {MODE}")
log.info(f"Rango: {START_DATE} -> {END_DATE}")
log.info(f"Registros procesados: {cnt_enriched}")
log.info(f"Tabla destino: {DST_FULL_TABLE_NAME}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()


# COMMAND ----------



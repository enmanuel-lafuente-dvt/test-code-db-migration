# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Online Casino Game Transaction (Playtech MX) - Proceso Incremental
# MAGIC
# MAGIC Migración de los procedimientos SQL Server:
# MAGIC - `sp_FactApuestasSlotsCasino_GetDatos_Playtech_Incremental`
# MAGIC - `sp_FactApuestasSlotsCasino_Transformacion_Datos_Playtech`
# MAGIC
# MAGIC **Fuente:**
# MAGIC - games, wallethourlystats, walletactionfacts (Playtech MX)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Construir vista base vApuestasSlotsCasinoOnline (UNION de transacciones)
# MAGIC 2. Unir con nodos activos Playtech México
# MAGIC 3. Enriquecer con dimensiones (juegos, contactos, dispositivos, salas)
# MAGIC 4. Calcular zonas horarias y fechas locales
# MAGIC 5. Crear tabla temporal destino
# MAGIC
# MAGIC **Destino:** aux_fact_online_casino_game_transaction_playtech_mx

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

# País fijo: México
COUNTRY = "MEX"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y constantes

# COMMAND ----------

# =============================================================================
# CONSTANTES FIJAS PLAYTECH (del SQL original)
# =============================================================================

NODO_ROOT_ID = 23749
COD_SISTEMA = 'MX_PLAYTECH'
SOURCE_CODE_PLAYTECH = 6
CONTACT_SOURCE_CODE_CODEREID = 2
CASINO_CODE_MX = 1435
ID_PROVEEDOR_JUEGOS_PLAYTECH = -2
ID_PARTNER_MX = 21
DEFAULT_SISTEMA_ID = 13

# =============================================================================
# TABLAS ORIGEN PLAYTECH 
# =============================================================================

# Tabla principal de juegos Playtech
TABLE_GAMES = f"{CATALOG_PREFIX}silver_playtech.coderemex.games"  

# Tablas auxiliares Playtech
TABLE_WALLET_HOURLY_STATS = f"{CATALOG_PREFIX}silver_playtech.coderemex.wallethourlystats"  
TABLE_WALLET_ACTION_FACTS = f"{CATALOG_PREFIX}silver_playtech.coderemex.walletactionfacts"  
TABLE_PLAYER_LOGIN_SESSIONS = f"{CATALOG_PREFIX}silver_playtech.coderemex.playerloginsessions"  
TABLE_DEVICE_CONTEXTS = f"{CATALOG_PREFIX}silver_playtech.coderemex.devicecontexts"  
TABLE_NETWORKS = f"{CATALOG_PREFIX}silver_playtech.coderemex.networks"  

# Nodos activos Playtech México
TABLE_NODOS_ACTIVOS_PLAYTECH = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_actives_nodes_mx"  

# =============================================================================
# TABLAS DE DIMENSIONES 
# =============================================================================

TABLE_DIM_JUEGOS = f"{CATALOG_PREFIX}gold_products.online.dim_casino_games"
TABLE_DIM_DISPOSITIVOS = f"{CATALOG_PREFIX}gold_products.online.dim_online_device"
TABLE_DIM_CONTACTOS = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"
TABLE_NODE_ROOT_CALENDAR_COUNTRIES = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"

# =============================================================================
# DESTINO (tabla temporal que se borra cada ejecución)
# =============================================================================

DST_CATALOG = f"{CATALOG_PREFIX}silver_staging"
DST_SCHEMA = "etl"
DST_TABLE = "aux_fact_online_casino_game_transaction_playtech_mx"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
CHECKPOINT_DATE_COLUMN = "creation_date_utc"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{COUNTRY}_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY} (fijo)")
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
# MAGIC ### Construcción de vistas base Playtech

# COMMAND ----------

# MAGIC %md
# MAGIC #### Vista v_games_all_history

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CREANDO VISTA v_games_all_history")
    log.info("=" * 80)
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_games_all_history AS
        SELECT 
            YEAR(GAMEDATE) * 100 + MONTH(GAMEDATE) AS tabla_year_month_key,
            *
        FROM {TABLE_GAMES}
        WHERE 
            GAMEDATE >= '{START_DATE}' AND GAMEDATE <= '{END_DATE}'
    """)
    
    log.info("Vista v_games_all_history creada")

except Exception as e:
    log.error(f"ERROR creando v_games_all_history: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC #### Vista v_apuestas_slots_casino_online (UNION de 6 partes)

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CREANDO VISTA v_apuestas_slots_casino_online")
    log.info("=" * 80)
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_apuestas_slots_casino_online AS
        
        -- ===============================================================
        -- PARTE 1: BET (cod_tipo_transaccion = 754310000)
        -- ===============================================================
        SELECT 
            PLAYERCODE AS cust_casino_id,
            CASINOCODE AS casino_code,
            GAMEDATE AS creation_date_utc,
            -- GAMES_STG_ID AS apuesta_slots_dyn_id,
            SESSIONID AS sesion_id,
            TYPE AS game_id,
            GAMECODE AS game_code,
            CONTEXTCODE AS context_code,
            GAMEID AS game_order,
            CAST(BET - BONUSBET AS DECIMAL(23,10)) AS cantidad,
            CAST(JACKPOTBET AS DECIMAL(23,10)) AS jackpot_bet,
            CAST(NULL AS DECIMAL(23,10)) AS jackpot_win,
            CAST(BONUSBET AS DECIMAL(23,10)) AS bonus_bet,
            CAST(NULL AS DECIMAL(23,10)) AS bonus_win,
            754310000 AS cod_tipo_transaccion,
            'BET' AS tipo_transaccion_desc,
            'GAME_PLAY_FINAL' AS reason,
            CAST(NULL AS DECIMAL(23,10)) AS wagered_bonus,
            CAST(BALANCE + BET - BONUSBET AS DECIMAL(23,10)) AS initial_balance,
            CAST(BALANCE AS DECIMAL(23,10)) AS final_balance,
            tabla_year_month_key
        FROM v_games_all_history
        WHERE BET <> 0.0 OR JACKPOTBET <> 0.0 OR BONUSBET <> 0.0
        
        UNION ALL
        
        -- ===============================================================
        -- PARTE 2: WIN (cod_tipo_transaccion = 754310001)
        -- ===============================================================
        SELECT 
            PLAYERCODE AS cust_casino_id,
            CASINOCODE AS casino_code,
            GAMEDATE AS creation_date_utc,
            -- GAMES_STG_ID AS apuesta_slots_dyn_id,
            SESSIONID AS sesion_id,
            TYPE AS game_id,
            GAMECODE AS game_code,
            CONTEXTCODE AS context_code,
            GAMEID AS game_order,
            CAST(WIN - BONUSWIN AS DECIMAL(23,10)) AS cantidad,
            CAST(NULL AS DECIMAL(23,10)) AS jackpot_bet,
            CAST(JACKPOTWIN AS DECIMAL(23,10)) AS jackpot_win,
            CAST(NULL AS DECIMAL(23,10)) AS bonus_bet,
            CAST(BONUSWIN AS DECIMAL(23,10)) AS bonus_win,
            754310001 AS cod_tipo_transaccion,
            'WIN' AS tipo_transaccion_desc,
            'GAME_PLAY_FINAL' AS reason,
            CAST(NULL AS DECIMAL(23,10)) AS wagered_bonus,
            CAST(BALANCE - (WIN - BONUSWIN) AS DECIMAL(23,10)) AS initial_balance,
            CAST(BALANCE AS DECIMAL(23,10)) AS final_balance,
            tabla_year_month_key
        FROM v_games_all_history
        WHERE WIN <> 0.0 OR JACKPOTWIN <> 0.0 OR BONUSWIN <> 0.0
        
        UNION ALL
        
        -- ===============================================================
        -- PARTE 3: BONUSJACKPOTWIN (cod_tipo_transaccion = 754318888)
        -- ===============================================================
        SELECT 
            PLAYERCODE AS cust_casino_id,
            CASINOCODE AS casino_code,
            GAMEDATE AS creation_date_utc,
            -- GAMES_STG_ID AS apuesta_slots_dyn_id,
            SESSIONID AS sesion_id,
            TYPE AS game_id,
            GAMECODE AS game_code,
            CONTEXTCODE AS context_code,
            GAMEID AS game_order,
            CAST(BONUSJACKPOTWIN AS DECIMAL(23,10)) AS cantidad,
            CAST(NULL AS DECIMAL(23,10)) AS jackpot_bet,
            CAST(NULL AS DECIMAL(23,10)) AS jackpot_win,
            CAST(NULL AS DECIMAL(23,10)) AS bonus_bet,
            CAST(NULL AS DECIMAL(23,10)) AS bonus_win,
            754318888 AS cod_tipo_transaccion,
            'WIN' AS tipo_transaccion_desc,
            'BONUSJACKPOTWIN' AS reason,
            CAST(NULL AS DECIMAL(23,10)) AS wagered_bonus,
            CAST(NULL AS DECIMAL(23,10)) AS inital_balance,
            CAST(NULL AS DECIMAL(23,10)) AS final_balance,
            tabla_year_month_key
        FROM v_games_all_history
        WHERE BONUSJACKPOTWIN <> 0.0
        
        UNION ALL
        
        -- ===============================================================
        -- PARTE 4: CANCELADAS (cod_tipo_transaccion = 754310008)
        -- ===============================================================
        SELECT 
            PLAYERCODE AS cust_casino_id,
            CASINOCODE AS casino_code,
            STATSDATE AS creation_date_utc,
            -- CAST('00000000-0000-0000-0000-000000000000' AS STRING) AS apuesta_slots_dyn_id,
            CAST(NULL AS STRING) AS sesion_id,
            GAMETYPE AS game_id,
            CAST(NULL AS STRING) AS game_code,
            DEVICECONTEXTCODE AS context_code,
            CAST(NULL AS BIGINT) AS game_order,
            CAST(AMOUNT AS DECIMAL(23,10)) AS cantidad,
            CAST(NULL AS DECIMAL(23,10)) AS jackpot_bet,
            CAST(NULL AS DECIMAL(23,10)) AS jackpot_win,
            CAST(NULL AS DECIMAL(23,10)) AS bonus_bet,
            CAST(NULL AS DECIMAL(23,10)) AS bonus_win,
            754310008 AS cod_tipo_transaccion,
            'WIN' AS tipo_transaccion_desc,
            'CANCELADA' AS reason,
            CAST(NULL AS DECIMAL(23,10)) AS wagered_bonus,
            CAST(NULL AS DECIMAL(23,10)) AS initial_balance,
            CAST(NULL AS DECIMAL(23,10)) AS final_balance,
            YEAR(STATSDATE) * 100 + MONTH(STATSDATE) AS tabla_year_month_key
        FROM {TABLE_WALLET_HOURLY_STATS}
        WHERE WALLETGAMEACTIONTYPECODE IN (23, 61)
          AND LEDGERENTRYTYPECODE IN (804, 817)
          AND CASINOCODE = {CASINO_CODE_MX}
          AND INTERNALACCOUNT = 0
        
        UNION ALL
        
        -- ===============================================================
        -- PARTE 5: WAGERED_BONUS (cod_tipo_transaccion = 754310001)
        -- ===============================================================
        SELECT 
            waf.PLAYERCODE AS cust_casino_id,
            waf.PLAYERCASINOCODE AS casino_code,
            waf.EVENTDATE AS creation_date_utc,
            -- CAST('00000000-0000-0000-0000-000000000000' AS STRING) AS apuesta_slots_dyn_id,
            CAST(NULL AS STRING) AS sesion_id,
            CAST(NULL AS STRING) AS game_id,
            CAST(NULL AS STRING) AS game_code,
            waf.CONTEXTCODE AS context_code,
            CAST(NULL AS BIGINT) AS game_order,
            CAST(waf.AMOUNT AS DECIMAL(23,10)) AS cantidad,
            CAST(NULL AS DECIMAL(23,10)) AS jackpot_bet,
            CAST(NULL AS DECIMAL(23,10)) AS jackpot_win,
            CAST(NULL AS DECIMAL(23,10)) AS bonus_bet,
            CAST(NULL AS DECIMAL(23,10)) AS bonus_win,
            754310001 AS cod_tipo_transaccion,
            'WIN' AS tipo_transaccion_desc,
            'WAGERED_BONUS' AS reason,
            CAST(waf.AMOUNT AS DECIMAL(23,10)) AS wagered_bonus,
            CAST(NULL AS DECIMAL(23,10)) AS inital_balance,
            CAST(NULL AS DECIMAL(23,10)) AS final_balance,
            YEAR(waf.EVENTDATE) * 100 + MONTH(waf.EVENTDATE) AS tabla_year_month_key
        FROM {TABLE_WALLET_ACTION_FACTS} waf
        INNER JOIN {TABLE_NETWORKS} n
            ON waf.NETWORKCODE = n.CODE
        WHERE waf.WAT_CODE = 31
          AND waf.PLAYERCASINOCODE = {CASINO_CODE_MX}
          AND n.NAME = 'Casino'
        
        UNION ALL
        
        -- ===============================================================
        -- PARTE 6: OTROS BONOS (cod_tipo_transaccion = 754319999)
        -- ===============================================================
        SELECT 
            waf.PLAYERCODE AS cust_casino_id,
            waf.PLAYERCASINOCODE AS casino_code,
            waf.EVENTDATE AS creation_date_utc,
            -- CAST('00000000-0000-0000-0000-000000000000' AS STRING) AS apuesta_slots_dyn_id,
            CAST(NULL AS STRING) AS sesion_id,
            CAST(NULL AS STRING) AS game_id,
            CAST(NULL AS STRING) AS game_code,
            waf.CONTEXTCODE AS context_code,
            CAST(NULL AS BIGINT) AS game_order,
            CAST(waf.AMOUNT AS DECIMAL(23,10)) AS cantidad,
            CAST(NULL AS DECIMAL(23,10)) AS jackpot_bet,
            CAST(NULL AS DECIMAL(23,10)) AS jackpot_win,
            CAST(NULL AS DECIMAL(23,10)) AS bonus_bet,
            CAST(NULL AS DECIMAL(23,10)) AS bonus_win,
            754319999 AS cod_tipo_transaccion,
            'WIN' AS tipo_transaccion_desc,
            CASE waf.WAT_CODE
                WHEN 3 THEN 'REDEMPTION_PREWAGER_BONUS'
                WHEN 30 THEN 'REDEEM_PREWAGER_PENDING_BONUS'
                WHEN 175 THEN 'WAGERED_CASH_BONUS'
            END AS reason,
            CAST(NULL AS DECIMAL(23,10)) AS wagered_bonus,
            CAST(NULL AS DECIMAL(23,10)) AS initial_balance,
            CAST(NULL AS DECIMAL(23,10)) AS final_balance,
            YEAR(waf.EVENTDATE) * 100 + MONTH(waf.EVENTDATE) AS tabla_year_month_key
        FROM {TABLE_WALLET_ACTION_FACTS} waf
        INNER JOIN {TABLE_NETWORKS} n
            ON waf.NETWORKCODE = n.CODE
        WHERE waf.WAT_CODE IN (3, 30, 175)
          AND waf.PLAYERCASINOCODE = {CASINO_CODE_MX}
          AND n.NAME = 'Casino'
    """)
    
    log.info("Vista v_apuestas_slots_casino_online creada (UNION de 6 partes)")

except Exception as e:
    log.error(f"ERROR creando v_apuestas_slots_casino_online: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC #### Agregar JOINs de playerloginsessions, devicecontexts y DispositivoOnline

# COMMAND ----------

try:
    log.info("Agregando JOINs de playerloginsessions y devicecontexts")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_apuestas_con_device AS
        SELECT 
            tb.*,
            -- login_id desde playerloginsessions (primer match)
            pls.login_id,
            -- dispositivo_online calculado desde devicecontexts (equivalente a f_getDispositivoOnline)
            CASE 
                WHEN dc.DEVICETYPE = 'SmartTV' OR UPPER(COALESCE(dc.OSNAME, '')) LIKE '%TV%' THEN 'Smart-TV'
                WHEN dc.DEVICETYPE = 'Tablet' THEN 'Tablet'
                WHEN dc.DEVICETYPE = 'Desktop' OR UPPER(COALESCE(dc.OSNAME, '')) IN ('WINDOWS', 'MACOS', 'LINUX') THEN 'Desktop'
                WHEN dc.DEVICETYPE IN ('Mobile', 'Phone') OR UPPER(COALESCE(dc.OSNAME, '')) IN ('IOS', 'ANDROID') THEN 'Mobile'
                WHEN UPPER(COALESCE(dc.PRIMARYHARDWARETYPE, '')) LIKE '%MOBILE%' THEN 'Mobile'
                WHEN UPPER(COALESCE(dc.PRIMARYHARDWARETYPE, '')) LIKE '%TABLET%' THEN 'Tablet'
                WHEN UPPER(COALESCE(dc.PRIMARYHARDWARETYPE, '')) LIKE '%DESKTOP%' THEN 'Desktop'
                ELSE 'Mobile'
            END AS dispositivo_online
        FROM v_apuestas_slots_casino_online tb
        -- JOIN devicecontexts para obtener info del dispositivo
        LEFT JOIN {TABLE_DEVICE_CONTEXTS} dc
            ON tb.context_code = dc.ContextCode
        -- JOIN playerloginsessions para obtener login_id (primera sesión que cubra el timestamp)
        LEFT JOIN (
            SELECT 
                PLAYERCODE,
                CASINOCODE,
                SESSIONSTARTTIME,
                SESSIONENDTIME,
                code AS login_id,
                ROW_NUMBER() OVER (PARTITION BY PLAYERCODE, CASINOCODE, SESSIONSTARTTIME ORDER BY code ASC) AS rn
            FROM {TABLE_PLAYER_LOGIN_SESSIONS}
        ) pls
            ON tb.cust_casino_id = pls.PLAYERCODE
            AND tb.casino_code = pls.CASINOCODE
            AND tb.creation_date_utc >= pls.SESSIONSTARTTIME
            AND tb.creation_date_utc <= pls.SESSIONENDTIME
            AND pls.rn = 1
    """)
    
    log.info("Vista v_apuestas_con_device creada con JOINs y DispositivoOnline")

except Exception as e:
    log.error(f"ERROR creando v_apuestas_con_device: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC #### Vista v_datos_playtech con JOIN a nodos activos

# COMMAND ----------

try:
    log.info("=" * 80)
    log.info("CREANDO VISTA v_datos_playtech")
    log.info("=" * 80)
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_datos_playtech AS
        SELECT
            CAST(COALESCE(tb.game_code, '-1') AS STRING) AS apuesta_slots_id,
            -- COALESCE(tb.apuesta_slots_dyn_id, '00000000-0000-0000-0000-000000000000') AS apuesta_slots_dyn_id,
            {SOURCE_CODE_PLAYTECH} AS source_code,
            tb.creation_date_utc,
            -- CAST(NULL AS TIMESTAMP) AS fecha_creacion_local_jornada_negocio,
            -- CAST(NULL AS TIMESTAMP) AS fecha_creacion_local_natural,
            -- contact_id: si existe customer_cdrid usar ese, sino cust_casino_id
            CASE 
                WHEN n.customer_cdrid IS NOT NULL THEN CAST(n.customer_cdrid AS STRING)
                ELSE CAST(tb.cust_casino_id AS STRING)
            END AS contact_id,
            -- contact_source_code: 2 si viene de CdrId, 6 si es Playtech
            CASE 
                WHEN n.customer_cdrid IS NOT NULL THEN {CONTACT_SOURCE_CODE_CODEREID}
                ELSE {SOURCE_CODE_PLAYTECH}
            END AS contact_source_code,
            n.customer_node_id,
            n.customer_system_id,
           -- n.mexos_player_code AS external_player_id,
           -- CAST(n.mexos_player_code AS STRING) AS player_internal_code,
            CAST({DEFAULT_SISTEMA_ID} AS INT) AS id_sistema,
            {SOURCE_CODE_PLAYTECH} AS id_proveedor,
            tb.dispositivo_online,
            CAST(tb.game_id AS STRING) AS juego_business_key,
            tb.cod_tipo_transaccion AS codigo_transaccion,
            tb.tipo_transaccion_desc,
            tb.reason,
            CAST(NULL AS STRING) AS descripcion,
            CAST(NULL AS STRING) AS transaction_ref,
            CAST(NULL AS STRING) AS game_round_ref,
            CAST(NULL AS STRING) AS internal_transaction_code,
            CAST(NULL AS STRING) AS jackpot_network_id,
            CAST(NULL AS STRING) AS jackpot_instance_code,
            tb.jackpot_bet,
            tb.jackpot_win,
            tb.bonus_bet,
            tb.bonus_win,
            tb.cantidad,
            tb.initial_balance,
            tb.final_balance,
            CAST(NULL AS DECIMAL(23,10)) AS current_balance,
            CAST(NULL AS INT) AS bonus_code,
            CAST(NULL AS DECIMAL(23,10)) AS bonus_redeemed_amount,
            CAST(NULL AS DECIMAL(23,10)) AS cobro_bono_slot,
            CAST(NULL AS STRING) AS lobby,
            CAST(NULL AS STRING) AS product,
            CAST(NULL AS STRING) AS cdr_app_platform,
            tb.login_id
        FROM v_apuestas_con_device tb
        INNER JOIN {TABLE_NODOS_ACTIVOS_PLAYTECH} n
            ON tb.cust_casino_id = n.cust_casino_id
        WHERE tb.creation_date_utc >= '{START_DATE}'
          AND tb.creation_date_utc < '{END_DATE}'
    """)
    
    spark.sql("CACHE TABLE v_datos_playtech")
    
    cnt_datos = spark.sql("SELECT COUNT(*) AS cnt FROM v_datos_playtech").first().cnt
    log.info(f"Vista v_datos_playtech creada con {cnt_datos} registros")

except Exception as e:
    log.error(f"ERROR creando v_datos_playtech: {e}")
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
    # Cache de Juegos (Playtech = IdProveedorJuegos = -2)
    # ===================================================================
    log.info("Cacheando dim_juegos (Playtech)")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_juegos AS
        SELECT 
            id_game,
            id_game_provider,
            src_game_id,
            game
        FROM {TABLE_DIM_JUEGOS}
        WHERE id_game_provider = {ID_PROVEEDOR_JUEGOS_PLAYTECH}
    """)
    spark.sql("CACHE TABLE v_cache_juegos")
    cnt_juegos = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_juegos").first().cnt
    log.info(f"Cache dim_juegos (Playtech): {cnt_juegos} registros")

except Exception as e:
    log.error(f"ERROR creando cache de juegos: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de Dispositivos Online
    # ===================================================================
    log.info("Cacheando dim_dispositivos")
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
    # Cache de Contactos (filtro IdPartner = 21 para MX)
    # ===================================================================
    log.info("Cacheando dim_contactos (MX)")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_contactos AS
        SELECT 
            id_node,
            nodes_id,
            system_id,
            id_partnership,
            id_hall
        FROM {TABLE_DIM_CONTACTOS}
        WHERE id_partnership = {ID_PARTNER_MX}
    """)
    spark.sql("CACHE TABLE v_cache_contactos")
    cnt_contactos = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_contactos").first().cnt
    log.info(f"Cache dim_contactos (MX): {cnt_contactos} registros")

except Exception as e:
    log.error(f"ERROR creando cache de contactos: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de Salas
    # ===================================================================
    log.info("Cacheando dim_salas")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_salas AS
        SELECT DISTINCT
            id_hall,
            id_license,
            id_geography
        FROM {TABLE_DIM_CONTACTOS}
       -- WHERE id_partnership = {ID_PARTNER_MX}
    """)
    spark.sql("CACHE TABLE v_cache_salas")
    cnt_salas = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_salas").first().cnt
    log.info(f"Cache dim_salas: {cnt_salas} registros")

except Exception as e:
    log.error(f"ERROR creando cache de salas: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de Sociedad
    # ===================================================================
    log.info("Cacheando dim_sociedad")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_sociedad AS
        SELECT DISTINCT
            id_license,
            id_thirdparties
        FROM {TABLE_DIM_CONTACTOS}
        WHERE id_partnership = {ID_PARTNER_MX}
    """)
    spark.sql("CACHE TABLE v_cache_sociedad")
    cnt_sociedad = spark.sql("SELECT COUNT(*) AS cnt FROM v_cache_sociedad").first().cnt
    log.info(f"Cache dim_sociedad: {cnt_sociedad} registros")

except Exception as e:
    log.error(f"ERROR creando cache de sociedad: {e}")
    raise e

# COMMAND ----------

try:
    # ===================================================================
    # Cache de Timezone (fijo para MX)
    # ===================================================================
    log.info("Cacheando lookup timezone (MX)")
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_timezone AS
        SELECT DISTINCT
            country,
            time_zone,
            offset_business_time
        FROM {TABLE_NODE_ROOT_CALENDAR_COUNTRIES}
        WHERE node_root_bgt_id = {NODO_ROOT_ID}
    """)
    spark.sql("CACHE TABLE v_cache_timezone")
    log.info("Cache timezone (MX) creado")

except Exception as e:
    log.error(f"ERROR creando cache de timezone: {e}")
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
        CREATE OR REPLACE TEMPORARY VIEW v_playtech_enriched AS
        SELECT 
            -- =====================================================
            -- CAMPOS BASE DE LA TRANSACCIÓN
            -- =====================================================
            t.apuesta_slots_id,
            -- t.apuesta_slots_dyn_id,
            t.source_code,
            t.creation_date_utc,
            t.contact_id,
            t.contact_source_code,
            t.customer_node_id,
            t.customer_system_id,
            -- t.external_player_id, -- CAMPO ID NEXO
            -- t.player_internal_code, -- CAMPO ID NEXO (LLAMADO DE OTRA MANERA)
            COALESCE(t.id_sistema, {DEFAULT_SISTEMA_ID}) AS system,
            COALESCE(t.id_proveedor, {SOURCE_CODE_PLAYTECH}) AS id_proveedor,
            t.dispositivo_online,
            t.juego_business_key,
            t.codigo_transaccion,
            t.tipo_transaccion_desc,
            t.reason,
            t.descripcion,
            t.transaction_ref,
            t.game_round_ref,
            t.internal_transaction_code,
            t.jackpot_network_id,
            t.jackpot_instance_code,
            t.jackpot_bet,
            t.jackpot_win,
            t.bonus_bet,
            t.bonus_win,
            t.cantidad,
            t.initial_balance,
            t.final_balance,
            t.current_balance,
            t.bonus_code,
            t.bonus_redeemed_amount,
            t.cobro_bono_slot,
            
            -- =====================================================
            -- ENRIQUECIMIENTO DESDE DIMENSIONES
            -- =====================================================
            
            -- Dispositivo Online (JOIN)
            COALESCE(DO.id_online_device, 0) AS id_online_device,
            
            -- Contacto (JOIN)
            COALESCE(CO.id_node, 0) AS id_node,
            COALESCE(CO.nodes_id, '00000000-0000-0000-0000-000000000000') AS nodes_id_dim,
            COALESCE(CO.id_partnership, 0) AS id_partnership,
            COALESCE(CO.id_hall, 0) AS id_hall,
            
            -- Salas (JOIN)
            COALESCE(SA.id_license, 0) AS id_license,
            COALESCE(SA.id_geography, 0) AS id_geography,
            
            -- Socios (JOIN)
            COALESCE(SOC.id_thirdparties, 0) AS id_thirdparties,
            
            -- Juegos (JOIN)
            COALESCE(JU.id_game, 0) AS id_game,
            JU.game,
            COALESCE(JU.id_game_provider, 0) AS id_game_provider,
            COALESCE(JU.src_game_id, '00000000-0000-0000-0000-000000000000') AS src_game_id,
            
            -- =====================================================
            -- TIMEZONE Y FECHAS LOCALES (fijo MX)
            -- =====================================================
            tz.country,
            tz.time_zone,
            tz.offset_business_time,
            
            -- Fecha local natural key (YYYYMMDDHH)
            CAST(
                YEAR(from_utc_timestamp(t.creation_date_utc, tz.time_zone)) * 1000000 +
                MONTH(from_utc_timestamp(t.creation_date_utc, tz.time_zone)) * 10000 +
                DAY(from_utc_timestamp(t.creation_date_utc, tz.time_zone)) * 100 +
                HOUR(from_utc_timestamp(t.creation_date_utc, tz.time_zone))
            AS BIGINT) AS fecha_creacion_local_natural_key,
            
            -- Hora de negocio
            HOUR(
                from_utc_timestamp(t.creation_date_utc, tz.time_zone) 
                - MAKE_INTERVAL(0, 0, 0, 0, tz.offset_business_time, 0, 0)
            ) AS hora_negocio,
            
            -- Hora natural
            HOUR(from_utc_timestamp(t.creation_date_utc, tz.time_zone)) AS hora,
            
            -- Fecha local jornada negocio
            from_utc_timestamp(t.creation_date_utc, tz.time_zone) 
                - MAKE_INTERVAL(0, 0, 0, 0, tz.offset_business_time, 0, 0) AS fecha_creacion_local_jornada_negocio,
            
            -- Fecha local natural
            from_utc_timestamp(t.creation_date_utc, tz.time_zone) AS fecha_creacion_local_natural,
            
            
            -- =====================================================
            -- CAMPOS FIJOS A 0
            -- =====================================================
            0 AS id_nodo,
            0 AS id_gestor,
            0 AS id_terminal,
            0 AS id_tarjeta,
            
            t.lobby,
            t.product,
            t.cdr_app_platform
            
        FROM v_datos_playtech t
        LEFT JOIN v_cache_dispositivos DO
            ON DO.online_device = t.dispositivo_online
        LEFT JOIN v_cache_contactos CO
            ON CO.nodes_id = t.customer_node_id
            AND CO.system_id = t.customer_system_id
        LEFT JOIN v_cache_salas SA
            ON SA.id_hall = CO.id_hall
        LEFT JOIN v_cache_sociedad SOC
            ON SOC.id_license = SA.id_license
        LEFT JOIN v_cache_juegos JU
            ON JU.src_game_id = t.juego_business_key
        CROSS JOIN v_cache_timezone tz
    """)
    
    spark.sql("CACHE TABLE v_playtech_enriched")
    
    cnt_enriched = spark.sql("SELECT COUNT(*) AS cnt FROM v_playtech_enriched").first().cnt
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
    df_final = spark.sql("SELECT * FROM v_playtech_enriched")
    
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
    if MODE == 'Incremental' and cnt_enriched > 0:
        log.info("Actualizando checkpoint")
        
        max_date = spark.sql("SELECT MAX(creation_date_utc) AS mx FROM v_playtech_enriched").first().mx
        
        if max_date:
            functions_delta.register_checkpoint(
                spark=spark,
                catalog=DST_CATALOG,
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT,
                source_name="CASINO_GAME_TRANSACTION_PLAYTECH",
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
        "v_datos_playtech",
        "v_playtech_enriched",
        "v_cache_juegos",
        "v_cache_dispositivos",
        "v_cache_contactos",
        "v_cache_salas",
        "v_cache_sociedad",
        "v_cache_timezone"
    ]
    
    for table in cache_tables:
        try:
            spark.sql(f"UNCACHE TABLE IF EXISTS {table}")
        except:
            pass
    
    temp_views = [
        "v_games_all_history",
        "v_apuestas_slots_casino_online",
        "v_apuestas_con_device",
        "v_datos_playtech",
        "v_cache_juegos",
        "v_cache_dispositivos",
        "v_cache_contactos",
        "v_cache_salas",
        "v_cache_sociedad",
        "v_cache_timezone",
        "v_playtech_enriched"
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
log.info(f"País: {COUNTRY} (fijo)")
log.info(f"Modo: {MODE}")
log.info(f"Rango: {START_DATE} -> {END_DATE}")
log.info(f"Registros procesados: {cnt_enriched}")
log.info(f"Tabla destino: {DST_FULL_TABLE_NAME}")
log.info("=" * 80)

log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()

# COMMAND ----------



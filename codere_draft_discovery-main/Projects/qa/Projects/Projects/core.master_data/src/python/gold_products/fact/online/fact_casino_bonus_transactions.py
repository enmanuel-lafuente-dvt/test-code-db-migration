# Databricks notebook source
# MAGIC %md
# MAGIC ### Fact Bonus Casino Online - Proceso Incremental
# MAGIC
# MAGIC Gestión incremental de transacciones de bonos de casino desde CodereID y Playtech.
# MAGIC
# MAGIC **Fuentes:**
# MAGIC - CodereID Global (SourceCode=2)
# MAGIC - Playtech México (SourceCode=6)
# MAGIC
# MAGIC **Flujo:**
# MAGIC 1. Cargar bonos del período (Bloque CodereID + Bloque Playtech)
# MAGIC 2. Unión de fuentes y filtrado por país
# MAGIC 3. Enriquecimiento único con dimensiones (Dim Customer, Dim Nodes, Dim Proveedor Slots)
# MAGIC 4. Calcular fechas locales (Natural y Jornada Negocio)
# MAGIC 5. Merge en tabla destino
# MAGIC
# MAGIC **Destino:** gold_products.{online|sportbook}.fact_bonus_casino_online_{country}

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

# MAGIC %run ../../../constants

# COMMAND ----------

# MAGIC %md
# MAGIC ### Parámetros

# COMMAND ----------

# Modo de ejecución
dbutils.widgets.text("MODE", "Incremental")          # Incremental | Full | ByDate
dbutils.widgets.text("DATE_INI", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)
dbutils.widgets.text("DATE_FIN", "")                 # YYYY-MM-DD o YYYY-MM-DD HH:MM:SS (para ByDate)

# Parámetros de segmentación por país y esquema
dbutils.widgets.text("COUNTRY", "ESP")               # Código de país: ESP, MEX, COL, PAN, ARG

# COMMAND ----------

MODE = dbutils.widgets.get("MODE")
DATE_INI = dbutils.widgets.get("DATE_INI")
DATE_FIN = dbutils.widgets.get("DATE_FIN")
COUNTRY = dbutils.widgets.get("COUNTRY")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Tablas y Constantes

# COMMAND ----------

# === IDs DE SISTEMA ===
SOURCE_CODE_CDRID = 2
SOURCE_CODE_PLAYTECH = 6

# === TABLAS ORIGEN - CODERE ID (GLOBAL) ===
TABLE_CASINO_BONUS_CDRID = f"{CATALOG_PREFIX}silver_casino.cdr_gametransactions.casinobonus"

# === TABLAS ORIGEN - PLAYTECH MEXICO ===
TABLE_BONUS_ACTIONS_PLAYTECH = f"{CATALOG_PREFIX}silver_playtech.coderemex.bonusactions"
TABLE_NODOS_ACTIVOS_PLAYTECH = f"{CATALOG_PREFIX}silver_staging.playtech.playtech_actives_nodes_mx"

# === TABLAS COMUNES ===
TABLE_ROOT = f"{CATALOG_PREFIX}silver_staging.config.system_root"

# === TABLAS DE LOOKUP PAÍS ===
TABLE_NODE_ROOT_CALENDAR_COUNTRIES = f"{CATALOG_PREFIX}silver_staging.bgt.nodes_root_countries_calendar"
TABLE_ROOT_ACTIVE_NODES = f"{CATALOG_PREFIX}silver_staging.bgt.root_active_nodes_bgt"
TABLE_ACTIVE_NODES = f"{CATALOG_PREFIX}silver_staging.bgt.active_nodes_bgt"

# === TABLAS DE ENRIQUECIMIENTO (DIMENSIONES) ===
TABLE_DIM_CUSTOMER = f"{CATALOG_PREFIX}gold_products.online.dim_customer"
TABLE_DIM_NODES = f"{CATALOG_PREFIX}gold_products.sportbook.dim_nodes"
TABLE_DIM_PROVEEDOR_SLOTS = f"{CATALOG_PREFIX}gold_products.online.dim_casino_game_providers"

# === DESTINO ===
DST_CATALOG = f"{CATALOG_PREFIX}gold_products"
DST_SCHEMA = "online"
DST_TABLE = f"fact_casino_bonus_transactions_{COUNTRY.lower()}"
DST_FULL_TABLE_NAME = f"{DST_CATALOG}.{DST_SCHEMA}.{DST_TABLE}"

# Claves de merge
LST_KEY = [
    "bonus_code",
    "bonus_template_code",
    "created_date_utc",
    "game_provider_dyn_id",
    "contact_dyn_id",
    "source_code"
]

# Checkpoint
SCHEMA_CHECKPOINT = "config"
TABLE_NAME_CHECKPOINT = "load_checkpoint"
CHECKPOINT_DATE_COLUMN = "created_date_utc"

# Filtro online
FILTER_IS_NODE_ONLINE = 1 

# COMMAND ----------

# MAGIC %md
# MAGIC ### Logging

# COMMAND ----------

notebook_name = functions_util.get_notebook_name(dbutils)
LogFileName = f"{notebook_name}_{COUNTRY}_online_{TODAY_LOG.strftime('%H%M')}"
ROOT_PATH = f"{ROOT_PATH_LOGS}/gold_products/fact/online/{notebook_name}"
log = Log(ENV, dbutils, ROOT_PATH, TIME_PATH_LOG, LogFileName, stdout=True, save=True)
log.info("## START PROCESS ##")
log.info(f"COUNTRY={COUNTRY} | SCHEMA=online")
log.info(f"MODE={MODE} | DATE_INI={DATE_INI} | DATE_FIN={DATE_FIN}")
log.info(f"DESTINO: {DST_FULL_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoints

# COMMAND ----------

try:
    log.info("Creando tabla checkpoint si no existe")
    functions_delta.create_checkpoint_table_if_not_exists(
        spark=spark, catalog=DST_CATALOG, schema=SCHEMA_CHECKPOINT
    )

    if MODE == "ByDate":
        ini = DATE_INI
        fin = DATE_FIN
        if ini and len(ini) == 10: ini += " 00:00:00"
        if fin and len(fin) == 10: fin += " 23:59:59"
        if not ini or not fin: raise ValueError("ByDate requiere DATE_INI y DATE_FIN")
        
        START_DATE = ini
        END_DATE = fin
        log.info(f"Modo ByDate: Reprocesando rango {START_DATE} -> {END_DATE}")

    elif MODE == "Full":
        START_DATE = '1900-01-01 00:00:00'
        END_DATE = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
        log.info("Modo FULL: Reprocesando todas las transacciones")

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
    log.info("Creando Lookups de País y Esquema")
    
    # 1. Lookup maestro: qué país tiene cada node_root
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_root_to_country_master AS
        SELECT DISTINCT src_system_id, node_root_bgt_id, cod_country, country
        FROM {TABLE_NODE_ROOT_CALENDAR_COUNTRIES}
        WHERE cod_country = '{COUNTRY}'
    """)
    
    # Check rápido
    cnt_master = spark.sql("SELECT COUNT(*) AS cnt FROM v_root_to_country_master").first().cnt
    if cnt_master == 0: log.warning(f"No hay raíces para {COUNTRY}")

    # 2. Lookups de nodos activos
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_root_active_nodes AS
        SELECT r.src_system_id, r.node_root_bgt_id, m.cod_country, m.country, r.is_node_online
        FROM {TABLE_ROOT_ACTIVE_NODES} r
        INNER JOIN v_root_to_country_master m 
          ON CAST(r.src_system_id AS INT) = CAST(m.src_system_id AS INT)
          AND CAST(r.node_root_bgt_id AS STRING) = CAST(m.node_root_bgt_id AS STRING)
        WHERE r.is_node_online = {FILTER_IS_NODE_ONLINE}
    """)
    spark.sql("CACHE TABLE v_lookup_root_active_nodes")
    
    # 3. Lookup final: node_id → país
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_active_nodes AS
        SELECT bgt_nodes_id, src_system_id, node_root_bgt_id
        FROM {TABLE_ACTIVE_NODES}
        WHERE is_test = false
    """)
    spark.sql("CACHE TABLE v_lookup_active_nodes") 
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_lookup_node_to_country AS
        SELECT an.bgt_nodes_id, an.src_system_id, rn.country, rn.cod_country
        FROM v_lookup_active_nodes an
        INNER JOIN v_lookup_root_active_nodes rn
          ON an.src_system_id = rn.src_system_id
         AND an.node_root_bgt_id = rn.node_root_bgt_id
    """) 

except Exception as e:
    log.error(f"ERROR creando lookups: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lookup de Timezone y Hora de Corte

# COMMAND ----------

try:
    log.info("Creando Lookup de Timezone y Hora de Corte")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_timezone_lookup AS
        SELECT DISTINCT 
            cod_country,
            time_zone,
            offset_business_time
        FROM {TABLE_NODE_ROOT_CALENDAR_COUNTRIES}
        WHERE cod_country = '{COUNTRY}'
    """)
    spark.sql("CACHE TABLE v_timezone_lookup")
    
    # Obtener valores para usar en las queries
    tz_row = spark.sql("SELECT time_zone, offset_business_time FROM v_timezone_lookup LIMIT 1").first()
    if tz_row:
        TIMEZONE = tz_row.time_zone
        OFFSET_BUSINESS_TIME = tz_row.offset_business_time
        log.info(f"Timezone: {TIMEZONE}, Offset Business Time: {OFFSET_BUSINESS_TIME}")
    else:
        TIMEZONE = "UTC"
        OFFSET_BUSINESS_TIME = 6
        log.warning(f"No se encontró timezone para {COUNTRY}, usando defaults")

except Exception as e:
    log.error(f"ERROR creando lookup timezone: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cache de Dimensiones

# COMMAND ----------

try:
    log.info("Cacheando dimensiones para enriquecimiento")
    
    # Cache de Dim Customer
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dim_customer AS
        SELECT * FROM {TABLE_DIM_CUSTOMER}
    """)
    spark.sql("CACHE TABLE v_cache_dim_customer")
    
    # Cache de Dim Nodes
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dim_nodes AS
        SELECT * FROM {TABLE_DIM_NODES}
    """)
    spark.sql("CACHE TABLE v_cache_dim_nodes")
    
    # Cache de Dim Proveedor Slots
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_cache_dim_proveedor_slots AS
        SELECT * FROM {TABLE_DIM_PROVEEDOR_SLOTS}
    """)
    spark.sql("CACHE TABLE v_cache_dim_proveedor_slots")
    
    log.info("Dimensiones cacheadas correctamente")

except Exception as e:
    log.error(f"ERROR cacheando dimensiones: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Carga de Bonos: Bloque CodereID (Global)

# COMMAND ----------

if COUNTRY != "MEX":

    try:
        log.info("Cargando Bonos CodereID (Global) - Filtrado por país")
        
        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW v_bonus_raw AS
            SELECT 
                -- =====================================================
                -- IDs y referencias
                -- =====================================================
                cb.BonusCode AS bonus_code,
                cb.BonusTemplateCode AS bonus_template_code,
                cb.BonusName AS bonus_name,
                cb.BonusMarketingName AS bonus_marketing_name,
                
                -- =====================================================
                -- Tipo de Bono
                -- =====================================================
                cb.BonusType AS bonus_type,
                cb.BonusTypeName AS bonus_type_name,
                
                -- =====================================================
                -- Trigger
                -- =====================================================
                cb.BonusTrigger AS bonus_trigger,
                cb.BonusTriggerName AS bonus_trigger_name,
                
                -- =====================================================
                -- Estado
                -- =====================================================
                cb.BonusStatus AS bonus_status,
                cb.BonusStatusName AS bonus_status_name,
                
                -- =====================================================
                -- Razón de eliminación
                -- =====================================================
                cb.RemovalReason AS removal_reason,
                cb.RemovalReasonName AS removal_reason_name,
                
                -- =====================================================
                -- Fechas (limpieza de fechas inválidas < 1999-01-01)
                -- =====================================================
                CASE 
                    WHEN cb.BonusIssuedDate < CAST('1999-01-01 00:00:00' AS TIMESTAMP) THEN NULL 
                    ELSE cb.BonusIssuedDate 
                END AS bonus_issued_date,
                
                CASE 
                    WHEN cb.BonusRequestDate < CAST('1999-01-01 00:00:00' AS TIMESTAMP) THEN NULL 
                    ELSE cb.BonusRequestDate 
                END AS bonus_request_date,
                
                CASE 
                    WHEN cb.BonusRedeemDate < CAST('1999-01-01 00:00:00' AS TIMESTAMP) THEN NULL 
                    ELSE cb.BonusRedeemDate 
                END AS bonus_redeem_date,
                
                CASE 
                    WHEN cb.BonusStartWageringDate < CAST('1999-01-01 00:00:00' AS TIMESTAMP) THEN NULL 
                    ELSE cb.BonusStartWageringDate 
                END AS bonus_start_wagering_date,
                
                CASE 
                    WHEN cb.BonusExpiryDate < CAST('1999-01-01 00:00:00' AS TIMESTAMP) THEN NULL 
                    ELSE cb.BonusExpiryDate 
                END AS bonus_expiry_date,
                
                -- =====================================================
                -- Montos
                -- =====================================================
                cb.BonusAmount AS bonus_amount,
                cb.BonusWageredAmount AS bonus_wagered_amount,
                cb.BonusWageringRemain AS bonus_wagering_remain,
                cb.BonusRedeemedAmount AS bonus_redeemed_amount,
                cb.BonusCurrentBalance AS bonus_current_balance,
                cb.BonusPendingBalance AS bonus_pending_balance,
                cb.BonusFreeSpinAmount AS bonus_free_spin_amount,
                cb.BonusFreeSpinCount AS bonus_free_spin_count,
                cb.BonusFreeSpinRemain AS bonus_free_spin_remain,
                cb.RealTurnover AS ring_fenced_deposit,
                cb.BonusTurnover AS bonus_turnover,
                
                -- =====================================================
                -- Fechas de auditoría
                -- =====================================================
                cb.CreatedOn AS created_date_utc,
                cb.ModifiedOn AS modified_date_utc,
                
                -- =====================================================
                -- Usuario y referencias (para JOIN con dimensiones)
                -- =====================================================
                cb.UserName AS username,
                CAST(cb.UserId AS STRING) AS contact_dyn_id,
                CAST(cb.ProviderId AS STRING) AS game_provider_dyn_id,
                
                -- =====================================================
                -- Campos para filtrado por país (desde Dim Customer)
                -- =====================================================
                COALESCE(dc.customer_node_id, 0) AS cod_nodo_filter,
                COALESCE(dc.id_system, 0) AS id_sistema_filter,

                -- =====================================================
                -- Source Code y período
                -- =====================================================
                {SOURCE_CODE_CDRID} AS source_code,
                CAST('{START_DATE}' AS TIMESTAMP) AS period_start_date,
                CAST('{END_DATE}' AS TIMESTAMP) AS period_end_date

            FROM {TABLE_CASINO_BONUS_CDRID} cb
            
            -- JOIN con Dim Customer para obtener cod_nodo e id_sistema
            INNER JOIN v_cache_dim_customer dc
            ON UPPER(TRIM(cb.UserId)) = UPPER(TRIM(dc.contact_id))
            
            -- INNER JOIN con lookup de nodos por país (FILTRO POR PAÍS)
            INNER JOIN v_lookup_node_to_country lnc
            ON CAST(dc.customer_node_id AS STRING)= CAST(lnc.bgt_nodes_id AS STRING)
            AND CAST(dc.id_system AS STRING) = CAST(lnc.src_system_id AS STRING)

            WHERE (cb.CreatedOn >= '{START_DATE}' OR cb.ModifiedOn >= '{START_DATE}')
        """)
        
        cnt_codereid = spark.sql("SELECT COUNT(*) AS cnt FROM v_bonus_raw").first().cnt
        log.info(f"Registros CodereID filtrados para {COUNTRY}: {cnt_codereid}")
        
    except Exception as e:
        log.error(f"ERROR cargando CodereID: {e}")
        raise e

else:
    log.info(f"Celda omitida: COUNTRY = '{COUNTRY}' (MEX). CodereID no se procesa para este país.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Carga de Bonos: Bloque Playtech México

# COMMAND ----------

if COUNTRY == "MEX":
    try:
        log.info("Cargando Bonos Playtech México - Filtrado por país")
        
        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW v_bonus_raw AS
            WITH last_bonus_action AS (
                -- Obtener la última transacción de cada bono
                SELECT 
                    ba.*,
                    ROW_NUMBER() OVER (PARTITION BY ba.BONUSINSTANCECODE ORDER BY ba.CODE DESC) AS rn
                FROM {TABLE_BONUS_ACTIONS_PLAYTECH} ba
            ),
            bonus_dates AS (
                -- Obtener fechas específicas por estado
                SELECT 
                    BONUSINSTANCECODE,
                    MAX(CASE WHEN STATUS = 'Issued' THEN ACTIONDATE END) AS issued_date,
                    MAX(CASE WHEN STATUS = 'Accepted' THEN ACTIONDATE END) AS request_date,
                    MAX(CASE WHEN STATUS = 'redeemed' THEN ACTIONDATE END) AS redeem_date,
                    MAX(CASE WHEN STATUS = 'Active' THEN ACTIONDATE END) AS start_wagering_date
                FROM {TABLE_BONUS_ACTIONS_PLAYTECH}
                GROUP BY BONUSINSTANCECODE
            )
            SELECT 
                -- =====================================================
                -- IDs y referencias
                -- =====================================================
                cb.BONUSINSTANCECODE AS bonus_code,
                cb.TEMPLATECODE AS bonus_template_code,
                COALESCE(COALESCE(cb.DESCRIPTION, cb.TEMPLATENAME), 'Not defined') AS bonus_name,
                COALESCE(cb.MARKETINGNAME, 'Not defined') AS bonus_marketing_name,
                
                -- =====================================================
                -- Tipo de Bono (mapeo)
                -- =====================================================
                cb.PLAYTYPE AS bonus_type,
                CASE 
                    WHEN cb.PLAYTYPE = 1 THEN 'playable'
                    WHEN cb.PLAYTYPE = 2 THEN 'non-playable'
                    WHEN cb.PLAYTYPE = 3 THEN 'free spins'
                    WHEN cb.PLAYTYPE = 4 THEN 'Spendonly'
                    WHEN cb.PLAYTYPE = 5 THEN 'Golden Chips'
                    WHEN cb.PLAYTYPE = 6 THEN 'Cash'
                    ELSE 'Otros'
                END AS bonus_type_name,
                
                -- =====================================================
                -- Trigger (mapeo)
                -- =====================================================
                CASE 
                    WHEN cb.TRIGGERS IN ('Manual', 'Signup') THEN 1
                    WHEN cb.TRIGGERS = 'Deposit' THEN 2
                    WHEN cb.TRIGGERS = 'PromotionCode' THEN 3
                    WHEN cb.TRIGGERS IN ('CustomEvent', 'Custom event') THEN 4
                    WHEN cb.TRIGGERS = 'BuyBonus' THEN 5
                    WHEN cb.TRIGGERS = 'BonusCompletion' THEN 6
                    WHEN cb.TRIGGERS = 'Campaign' THEN 7
                    WHEN cb.TRIGGERS = 'Gameplay' THEN 8
                    ELSE NULL
                END AS bonus_trigger,
                cb.TRIGGERS AS bonus_trigger_name,
                
                -- =====================================================
                -- Estado (mapeo)
                -- =====================================================
                CASE 
                    WHEN cb.STATUS = 'Issued' THEN 1
                    WHEN cb.STATUS = 'accepted' THEN 2
                    WHEN cb.STATUS = 'Active' THEN 3
                    WHEN cb.STATUS IN ('wagered', 'Wagering completed') THEN 4
                    WHEN cb.STATUS = 'BuyBonus' THEN 5
                    WHEN cb.STATUS = 'expired' THEN 6
                    WHEN cb.STATUS IN ('declined', 'cancelled') THEN 7
                    WHEN cb.STATUS = 'redeemed' THEN 8
                    ELSE NULL
                END AS bonus_status,
                cb.STATUS AS bonus_status_name,
                
                -- =====================================================
                -- Razón de eliminación
                -- =====================================================
                COALESCE(cb.REMOVALREASONCODE, 0) AS removal_reason,
                cb.REMOVALREASON AS removal_reason_name,
                
                -- =====================================================
                -- Fechas (desde subconsulta de estados)
                -- =====================================================
                bd.issued_date AS bonus_issued_date,
                bd.request_date AS bonus_request_date,
                bd.redeem_date AS bonus_redeem_date,
                bd.start_wagering_date AS bonus_start_wagering_date,
                CASE 
                    WHEN cb.ENDDATE < CAST('1999-01-01 00:00:00' AS TIMESTAMP) THEN NULL 
                    ELSE cb.ENDDATE 
                END AS bonus_expiry_date,
                
                -- =====================================================
                -- Montos
                -- =====================================================
                cb.AMOUNT AS bonus_amount,
                cb.INITIALWAGERING AS bonus_wagered_amount,
                cb.WAGERING AS bonus_wagering_remain,
                CASE WHEN cb.STATUS = 'redeemed' THEN cb.ACTIONAMOUNT ELSE NULL END AS bonus_redeemed_amount,
                cb.AMOUNTONBALANCE AS bonus_current_balance,
                cb.AMOUNTONBALANCE AS bonus_pending_balance,
                cb.AMOUNT AS bonus_free_spin_amount,
                cb.FREESPINSCOUNT AS bonus_free_spin_count,
                cb.FREESPINSCOUNTREMAINING AS bonus_free_spin_remain,
                cb.RINGFENCEDAMOUNT AS ring_fenced_deposit,
                0 AS bonus_turnover,
                
                -- =====================================================
                -- Fechas de auditoría
                -- =====================================================
                cb.BSTARTDATE AS created_date_utc,
                cb.ACTIONDATE AS modified_date_utc,
                
                -- =====================================================
                -- Usuario y referencias (desde nodos activos Playtech)
                -- =====================================================
                n.Username AS username,
                CAST(NULL AS STRING) AS contact_dyn_id,
                CAST('00000000-0000-0000-0000-000000000000' AS STRING) AS game_provider_dyn_id,
                
                -- =====================================================
                -- Campos para filtrado por país (desde nodos activos Playtech)
                -- =====================================================
                CAST(n.customer_node_id AS INT) AS cod_nodo_filter,
                CAST(n.customer_system_id AS INT) AS id_sistema_filter,
                
                -- =====================================================
                -- Source Code y período
                -- =====================================================
                {SOURCE_CODE_PLAYTECH} AS source_code,
                CAST('{START_DATE}' AS TIMESTAMP) AS period_start_date,
                CAST('{END_DATE}' AS TIMESTAMP) AS period_end_date

            FROM last_bonus_action cb
            
            -- JOIN con fechas por estado
            LEFT JOIN bonus_dates bd 
            ON cb.BONUSINSTANCECODE = bd.BONUSINSTANCECODE
            
            -- JOIN con nodos activos Playtech
            INNER JOIN {TABLE_NODOS_ACTIVOS_PLAYTECH} n 
            ON cb.PLAYERCODE = n.cust_casino_id
            
            WHERE cb.rn = 1  -- Solo última transacción de cada bono
            AND (cb.BSTARTDATE >= '{START_DATE}' OR cb.ACTIONDATE >= '{START_DATE}')
        """)
        
        cnt_playtech = spark.sql("SELECT COUNT(*) AS cnt FROM v_bonus_raw").first().cnt
        log.info(f"Registros Playtech filtrados para {COUNTRY}: {cnt_playtech}")
        
    except Exception as e:
        log.error(f"ERROR cargando Playtech: {e}")
        raise e

else:
    log.info(f"Celda omitida: COUNTRY = '{COUNTRY}'. Playtech no se procesa para este país.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Enriquecimiento con Dimensiones

# COMMAND ----------

try:
    log.info("Enriqueciendo con Dim Customer, Dim Nodes y Dim Proveedor Slots")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_bonus_enriched_dims AS
        SELECT 
            b.*,
            
            -- =====================================================
            -- Campos de Dim Customer
            -- =====================================================
            COALESCE(dc.id_customer, 0) AS id_customer,
            COALESCE(dc.id_system, 0) AS id_system,
            COALESCE(dc.provider_id, 0) AS provider_id,
            COALESCE(dc.partner_id, 0) AS partner_id,
            COALESCE(dc.id_hall, 0) AS id_hall,
            COALESCE(dc.id_manager, 0) AS id_manager,
            COALESCE(dc.customer_node_id, 0) AS cod_nodo,
            
            -- =====================================================
            -- Campos de Dim Nodes
            -- =====================================================
            COALESCE(dn.id_node, 0) AS id_node,
            COALESCE(dn.id_terminal, 0) AS id_terminal,
            COALESCE(dn.id_customercard, 0) AS id_customercard,
            COALESCE(dn.id_partnership, 0) AS id_partnership,
            COALESCE(dn.id_geography, 0) AS id_geography,
            
            -- =====================================================
            -- Campos de Dim Proveedor Slots
            -- =====================================================
            COALESCE(ps.id_game_provider, 0) AS id_game_provider
            
        FROM v_bonus_raw b
        
        -- JOIN con Dim Customer
        LEFT JOIN v_cache_dim_customer dc
          ON b.contact_dyn_id = CAST(dc.contact_dyn_id AS STRING)
        
        -- JOIN con Dim Nodes (por IdContacto de Dim Customer)
        LEFT JOIN v_cache_dim_nodes dn
          ON dc.id_customer = dn.id_customer
        
        -- JOIN con Dim Proveedor Slots
        LEFT JOIN v_cache_dim_proveedor_slots ps
          ON b.game_provider_dyn_id = CAST(ps.src_game_provider_id AS STRING)
    """)
    
    cnt_enriched_dims = spark.sql("SELECT COUNT(*) AS cnt FROM v_bonus_enriched_dims").first().cnt
    log.info(f"Registros enriquecidos con dimensiones: {cnt_enriched_dims}")
    
except Exception as e:
    log.error(f"ERROR en enriquecimiento: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cálculo de Fechas Locales

# COMMAND ----------

try:
    log.info(f"Calculando fechas locales para timezone {TIMEZONE} con offset {OFFSET_BUSINESS_TIME}")
    
    spark.sql(f"""
        CREATE OR REPLACE TEMPORARY VIEW v_bonus_enriched AS
        SELECT 
            b.*,
            
            -- =====================================================
            -- BonusIssuedDate - Local Natural
            -- =====================================================
            FROM_UTC_TIMESTAMP(b.bonus_issued_date, '{TIMEZONE}') AS bonus_issued_local_natural,
            
            -- BonusIssuedDate - Jornada Negocio
            CASE 
                WHEN b.bonus_issued_date IS NULL THEN NULL
                WHEN HOUR(FROM_UTC_TIMESTAMP(b.bonus_issued_date, '{TIMEZONE}')) < {OFFSET_BUSINESS_TIME}
                THEN DATE_SUB(DATE(FROM_UTC_TIMESTAMP(b.bonus_issued_date, '{TIMEZONE}')), 1)
                ELSE DATE(FROM_UTC_TIMESTAMP(b.bonus_issued_date, '{TIMEZONE}'))
            END AS bonus_issued_local_jornada_negocio,
            
            -- =====================================================
            -- BonusRequestDate - Local Natural
            -- =====================================================
            FROM_UTC_TIMESTAMP(b.bonus_request_date, '{TIMEZONE}') AS bonus_request_local_natural,
            
            -- BonusRequestDate - Jornada Negocio
            CASE 
                WHEN b.bonus_request_date IS NULL THEN NULL
                WHEN HOUR(FROM_UTC_TIMESTAMP(b.bonus_request_date, '{TIMEZONE}')) < {OFFSET_BUSINESS_TIME}
                THEN DATE_SUB(DATE(FROM_UTC_TIMESTAMP(b.bonus_request_date, '{TIMEZONE}')), 1)
                ELSE DATE(FROM_UTC_TIMESTAMP(b.bonus_request_date, '{TIMEZONE}'))
            END AS bonus_request_local_jornada_negocio,
            
            -- =====================================================
            -- BonusRedeemDate - Local Natural
            -- =====================================================
            FROM_UTC_TIMESTAMP(b.bonus_redeem_date, '{TIMEZONE}') AS bonus_redeem_local_natural,
            
            -- BonusRedeemDate - Jornada Negocio
            CASE 
                WHEN b.bonus_redeem_date IS NULL THEN NULL
                WHEN HOUR(FROM_UTC_TIMESTAMP(b.bonus_redeem_date, '{TIMEZONE}')) < {OFFSET_BUSINESS_TIME}
                THEN DATE_SUB(DATE(FROM_UTC_TIMESTAMP(b.bonus_redeem_date, '{TIMEZONE}')), 1)
                ELSE DATE(FROM_UTC_TIMESTAMP(b.bonus_redeem_date, '{TIMEZONE}'))
            END AS bonus_redeem_local_jornada_negocio,
            
            -- =====================================================
            -- BonusStartWageringDate - Local Natural
            -- =====================================================
            FROM_UTC_TIMESTAMP(b.bonus_start_wagering_date, '{TIMEZONE}') AS bonus_start_wagering_local_natural,
            
            -- BonusStartWageringDate - Jornada Negocio
            CASE 
                WHEN b.bonus_start_wagering_date IS NULL THEN NULL
                WHEN HOUR(FROM_UTC_TIMESTAMP(b.bonus_start_wagering_date, '{TIMEZONE}')) < {OFFSET_BUSINESS_TIME}
                THEN DATE_SUB(DATE(FROM_UTC_TIMESTAMP(b.bonus_start_wagering_date, '{TIMEZONE}')), 1)
                ELSE DATE(FROM_UTC_TIMESTAMP(b.bonus_start_wagering_date, '{TIMEZONE}'))
            END AS bonus_start_wagering_local_jornada_negocio,
            
            -- =====================================================
            -- BonusExpiryDate - Local Natural
            -- =====================================================
            FROM_UTC_TIMESTAMP(b.bonus_expiry_date, '{TIMEZONE}') AS bonus_expiry_local_natural,
            
            -- BonusExpiryDate - Jornada Negocio
            CASE 
                WHEN b.bonus_expiry_date IS NULL THEN NULL
                WHEN HOUR(FROM_UTC_TIMESTAMP(b.bonus_expiry_date, '{TIMEZONE}')) < {OFFSET_BUSINESS_TIME}
                THEN DATE_SUB(DATE(FROM_UTC_TIMESTAMP(b.bonus_expiry_date, '{TIMEZONE}')), 1)
                ELSE DATE(FROM_UTC_TIMESTAMP(b.bonus_expiry_date, '{TIMEZONE}'))
            END AS bonus_expiry_local_jornada_negocio,

            -- =====================================================
            -- Claves de tiempo
            -- =====================================================
            CAST(DATE_FORMAT(b.created_date_utc, 'yyyyMMdd') AS INT) AS date_key,
            CAST(DATE_FORMAT(b.created_date_utc, 'yyyyMMddHH') AS BIGINT) AS hour_key
            
        FROM v_bonus_enriched_dims b
    """)
    
    log.info("Fechas locales calculadas correctamente")
    cnt_enriched = spark.sql("SELECT COUNT(*) AS cnt FROM v_bonus_enriched").first().cnt
    log.info(f"Registros enriquecidos listos para merge: {cnt_enriched}")
    
except Exception as e:
    log.error(f"ERROR calculando fechas locales: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Merge a Tabla Destino

# COMMAND ----------

try:
    if cnt_enriched > 0:
        log.info(f"Ejecutando MERGE en {DST_FULL_TABLE_NAME}")
        
        df_source = spark.sql("SELECT * FROM v_bonus_enriched")
        df_source = df_source.repartition(200, *LST_KEY)
        df_source = functions_delta.add_audit_columns(spark, df_source)
        
        # Crear tabla si no existe
        functions_delta.create_table_uc_if_notExist_from_df(
            spark, DST_CATALOG, DST_SCHEMA, DST_TABLE, df_source
        )
        
        # Ejecutar merge
        functions_delta.merge_data_uc_schema_evolution_by_key_for_audit_columns(
            spark, DST_FULL_TABLE_NAME, df_source, LST_KEY
        )
        
        log.info("Merge completado exitosamente")
    else:
        log.warning("No hay registros para hacer merge")

except Exception as e:
    log.error(f"ERROR en merge: {e}")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ### Checkpoint y Cierre

# COMMAND ----------

try:
    if MODE == 'Incremental' and cnt_enriched > 0:
        # Obtener la fecha máxima procesada (GREATEST de created y modified)
        max_date = spark.sql("""
            SELECT MAX(GREATEST(created_date_utc, modified_date_utc)) AS mx 
            FROM v_bonus_enriched
        """).first().mx
        
        if max_date:
            functions_delta.register_checkpoint(
                spark=spark, 
                catalog=DST_CATALOG, 
                schema=SCHEMA_CHECKPOINT,
                table_name_control=TABLE_NAME_CHECKPOINT, 
                source_name=f"BONUS_CASINO_ONLINE_{COUNTRY}",
                schema_name=DST_SCHEMA, 
                table_name=DST_TABLE, 
                last_id='',
                last_data_date=str(max_date), 
                column_name_data_date=CHECKPOINT_DATE_COLUMN,
                load_type=MODE, 
                type_key="Single date column"
            )
            log.info(f"Checkpoint actualizado: {max_date}")
            
except Exception as e:
    log.error(f"ERROR en checkpoint: {e}")

# COMMAND ----------

# Limpieza y cierre
log.info("Limpieza final y cierre")
log.info(f"Total registros procesados: {cnt_enriched}")
log.info("## PROCESS COMPLETED SUCCESSFULLY ##")
log.close()
